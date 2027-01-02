//! The last position rivet confirmed on a stream's slot, as the state keeps it.

use crate::access::RunSessions;
use crate::config::{Config, DestinationType, ExportConfig};
use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::engine_interface::{KeptSlotPosition, SlotPosition};
use crate::state::{RunScope, SlotStream, StateStore};

/// The slot position of one stream in the state `S`.
pub(super) struct StatePosition<S> {
    state: S,
    stream: SlotStream,
    slot: String,
    /// Whether the run takes every baseline again, so what was confirmed before no longer matters.
    anew: bool,
}

/// The stream of `export` in the ledger of slot positions; a local folder is named in full, so two directories with one config are two streams.
pub(super) fn stream_of(config: &Config, export: &ExportConfig) -> SlotStream {
    let to = &export.destination;
    let folder = (to.destination_type == DestinationType::Local)
        .then_some(to.path.as_deref())
        .flatten()
        .and_then(|path| std::path::absolute(path).ok());
    SlotStream {
        export: export.name.clone(),
        source: config.source.state_key(),
        destination: folder.map_or_else(|| to.state_key(), |path| path.display().to_string()),
    }
}

impl<S: std::borrow::Borrow<StateStore>> StatePosition<S> {
    /// The position of the stream of `export` in `state`, `None` where its engine keeps no slot.
    pub(super) fn of(
        sessions: &RunSessions,
        config: &Config,
        export: &ExportConfig,
        state: S,
        anew: bool,
    ) -> Option<Self> {
        sessions.engine(config.source.source_type).cdc_slots()?;
        Some(Self {
            state,
            stream: stream_of(config, export),
            slot: crate::config::cdc_slot(export).to_string(),
            anew,
        })
    }
}

impl<S: std::borrow::Borrow<StateStore>> SlotPosition for StatePosition<S> {
    fn confirmed(&self) -> Result<Vec<Position>> {
        if self.anew {
            return Ok(Vec::new());
        }
        let state = self.state.borrow();
        let kept = state.slot_positions().confirmed(&self.stream, &self.slot)?;
        Ok(kept.into_iter().map(Position::of_text).collect())
    }

    fn record(&self, position: &Position) -> Result<()> {
        let state = self.state.borrow();
        state
            .slot_positions()
            .record(&self.stream, &self.slot, position.text()?)
    }
}

/// A stream the state held no slot position of before its run.
pub(super) struct Unrecorded(Option<SlotStream>);

impl Unrecorded {
    /// The stream of `export` in `state`, before the run records its position.
    pub(super) fn of(config: &Config, export: &ExportConfig, state: &StateStore) -> Self {
        let stream = stream_of(config, export);
        let slot = crate::config::cdc_slot(export);
        let held = state.slot_positions().confirmed(&stream, slot);
        let none = held.is_ok_and(|positions| positions.is_empty());
        Self(none.then_some(stream))
    }

    /// Forget the position a run recorded when `outcome` is a stop and the stream has delivered nothing.
    pub(super) fn forget_after(self, state: &StateStore, outcome: &Result<()>) {
        let (Some(stream), Err(_)) = (self.0, outcome) else {
            return;
        };
        let scope = RunScope::new(&stream.export, &stream.source);
        let forgotten = match state.baselines().cdc_delivery_recorded(scope) {
            Ok(false) => state.slot_positions().forget(&stream),
            Ok(true) => Ok(()),
            Err(e) => Err(e),
        };
        if let Err(e) = forgotten {
            log::warn!(
                "cdc: export '{}' stopped before it delivered anything, and the slot position it recorded stays in the state DB ({e:#}): `rivet state reset` for the export removes it",
                stream.export
            );
        }
    }
}

/// The position an open stream of `export` keeps, over a connection of its own to `state`; `None` where its engine keeps no slot.
pub(super) fn kept_by_a_stream(
    sessions: &RunSessions,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
) -> Result<Option<KeptSlotPosition>> {
    if sessions
        .engine(config.source.source_type)
        .cdc_slots()
        .is_none()
    {
        return Ok(None);
    }
    let own = StateStore::open_at_ref(state.state_ref())?;
    Ok(StatePosition::of(sessions, config, export, own, false)
        .map(|at| KeptSlotPosition(std::sync::Arc::new(std::sync::Mutex::new(at)))))
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig};
    use crate::pipeline::cdc_position::{StatePosition, Unrecorded, kept_by_a_stream, stream_of};
    use crate::pipeline::test_sessions;
    use crate::source::cdc::Position;
    use crate::source::engine_interface::SlotPosition;
    use crate::state::StateStore;

    /// The one stream of a config on `engine` delivering to `destination`.
    fn stream(engine: &str, destination: &str) -> (Config, ExportConfig) {
        let config = Config::from_yaml(&format!(
            "source:\n  type: {engine}\n  url: \"{engine}://u:p@localhost/app\"\nexports:\n  - name: o\n    \
             table: orders\n    mode: cdc\n    format: parquet\n    cdc: {{ slot: s_o, checkpoint: ./c }}\n    \
             destination: {{ {destination} }}\n"
        ))
        .unwrap();
        let export = config.exports[0].clone();
        (config, export)
    }

    /// A stream's record is read back unless the run takes every baseline anew, its row holds the engine's text and nothing else, and it is kept for an engine with slots only.
    #[test]
    fn a_position_is_kept_per_stream_and_read_unless_the_stream_starts_anew() {
        let state = StateStore::open_in_memory().unwrap();
        let (config, export) = stream("postgres", "type: local, path: ./out");
        let of = |anew| StatePosition::of(test_sessions(), &config, &export, &state, anew).unwrap();
        assert_eq!(of(false).confirmed().unwrap(), []);
        of(true).record(&Position::of_text("0/10")).unwrap();
        assert_eq!(of(false).confirmed().unwrap(), [Position::of_text("0/10")]);
        assert_eq!(of(true).confirmed().unwrap(), []);
        let row = state
            .slot_positions()
            .confirmed(&stream_of(&config, &export), "s_o");
        assert_eq!(row.unwrap(), ["0/10"]);
        let json = Position::new(serde_json::json!({ "at": 1 }));
        let refused = of(false).record(&json).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        let (config, export) = stream("mysql", "type: local, path: ./out");
        assert!(StatePosition::of(test_sessions(), &config, &export, &state, false).is_none());
        assert!(
            kept_by_a_stream(test_sessions(), &config, &export, &state)
                .unwrap()
                .is_none()
        );
    }

    /// An open stream records over a connection of its own into the state its run uses.
    #[test]
    fn an_open_stream_records_into_the_state_of_its_run() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        let (config, export) = stream("postgres", "type: local, path: ./out");
        let kept = kept_by_a_stream(test_sessions(), &config, &export, &state).unwrap();
        kept.unwrap().0.record(&Position::of_text("0/10")).unwrap();
        let read = StatePosition::of(test_sessions(), &config, &export, &state, false).unwrap();
        assert_eq!(read.confirmed().unwrap(), [Position::of_text("0/10")]);
    }

    /// A stop forgets the position its own run recorded, unless the stream delivered or held one before; a success keeps it.
    #[test]
    fn a_stop_forgets_the_position_of_a_stream_that_delivered_nothing() {
        let stopped = || Err(test_anyhow!("stop"));
        for (before, delivered, outcome, kept) in [
            (false, false, stopped(), false),
            (true, false, stopped(), true),
            (false, true, stopped(), true),
            (false, false, Ok(()), true),
        ] {
            let state = StateStore::open_in_memory().unwrap();
            let (config, export) = stream("postgres", "type: local, path: ./out");
            let at = StatePosition::of(test_sessions(), &config, &export, &state, false).unwrap();
            if before {
                at.record(&Position::of_text("0/10")).unwrap();
            }
            let unrecorded = Unrecorded::of(&config, &export, &state);
            at.record(&Position::of_text("0/20")).unwrap();
            if delivered {
                state
                    .baselines()
                    .mark_snapshot_done("o", "orders", &config.source.state_key(), "r")
                    .unwrap();
            }
            unrecorded.forget_after(&state, &outcome);
            assert_eq!(
                !at.confirmed().unwrap().is_empty(),
                kept,
                "before {before}, delivered {delivered}, {outcome:?}"
            );
        }
    }

    /// A relative local folder is the stream's by its full path; a bucket is by its name and prefix.
    #[test]
    fn a_stream_is_named_by_the_folder_or_bucket_it_delivers_to() {
        let (config, export) = stream("postgres", "type: local, path: ./out");
        let here = std::env::current_dir().unwrap().join("out");
        assert_eq!(
            stream_of(&config, &export).destination,
            here.display().to_string()
        );
        let (config, export) = stream("postgres", "type: s3, bucket: b, prefix: p/, region: r");
        assert_eq!(stream_of(&config, &export).destination, "b/p/");
    }
}
