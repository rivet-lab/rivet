//! When a run keeps, forgets or refuses to go without the position of a change stream.

use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::manifest::RunManifest;
use crate::pipeline::cdc_admission::Stream;
use crate::pipeline::cdc_job::{captures_changes_only, table_destinations};
use crate::pipeline::{finalize, manifest_writer};
use crate::source::cdc::{KeptPosition, PositionStore as _};
use crate::state::{ProgressKey, RunScope, StateStore};
use rivet_load::facade::cdc_position::StreamPosition;

/// The position an open stream keeps, over a connection of its own to `state`.
pub(super) fn kept_by_a_stream(stream: Stream<'_>, state: &StateStore) -> Result<KeptPosition> {
    let Stream {
        config,
        export,
        config_path,
        ..
    } = stream;
    let own = StateStore::open_at_ref(state.state_ref())?;
    let position = StreamPosition::of(config, export, config_path, Some(own));
    Ok(KeptPosition::in_store(position))
}

/// A stream whose server holds the log for it, and of which the state held no position before its run.
pub(super) struct Unrecorded<'a> {
    position: Option<StreamPosition<&'a StateStore>>,
    scope: (String, String),
}

impl<'a> Unrecorded<'a> {
    /// The stream of `export` in `state`, before the run records its position.
    pub(super) fn of(
        config: &Config,
        export: &ExportConfig,
        config_path: &str,
        state: &'a StateStore,
    ) -> Self {
        let position = StreamPosition::of(config, export, config_path, Some(state));
        let none =
            config.source.source_type.pins_log_for_reader() && matches!(position.load(), Ok(None));
        Self {
            position: none.then_some(position),
            scope: (export.name.clone(), config.source.state_key()),
        }
    }

    /// Forget the position a run recorded when `outcome` is a stop and the stream has delivered nothing.
    pub(super) fn forget_after(self, state: &StateStore, outcome: &Result<()>) {
        let (Some(position), Err(_)) = (self.position, outcome) else {
            return;
        };
        let (export, source) = &self.scope;
        let forgotten = match state
            .baselines()
            .cdc_delivery_recorded(RunScope::new(export, source))
        {
            Ok(false) => position.forget_the_anchor(),
            Ok(true) => Ok(()),
            Err(e) => Err(e),
        };
        if let Err(e) = forgotten {
            log::warn!(
                "cdc: export '{export}' stopped before it delivered anything, and the position it recorded stays in the state DB ({e:#}): `rivet state reset` for the export removes it"
            );
        }
    }
}

/// The capture record of `stream`, and where it delivers.
fn capture_of(stream: Stream<'_>) -> (ProgressKey, String) {
    let Stream { config, export, .. } = stream;
    let tables = crate::config::cdc_captured_tables(export);
    let key = ProgressKey::cdc(&export.name, &config.source.state_key(), &tables);
    (key, export.destination.state_key())
}

/// What says an earlier run of `stream` read up to a position that `state` keeps nothing of; `None` on a true first run.
fn lost_trace(stream: Stream<'_>, state: Option<&StateStore>) -> Result<Option<String>> {
    let position = stream.position(state);
    if !position.is_unknown()? {
        return Ok(None);
    }
    if let Some(file) = position.moved_out_of() {
        return Ok(Some(format!(
            "'{}' says an earlier run moved the position there",
            file.display()
        )));
    }
    let (key, destination) = capture_of(stream);
    let captured = state.map(|s| s.baselines().captured_tables(&key, &destination));
    if captured.transpose()?.flatten().is_some() {
        return Ok(Some("it records that an earlier run wrote one".into()));
    }
    for (table, to) in table_destinations(stream.export)? {
        let of_the_stream = |m: &RunManifest| {
            let older = m.export_family.is_empty() && m.export_name == table;
            m.mode == "cdc" && (m.export_family == stream.export.name || older)
        };
        for run in finalize::success_manifests(&to, of_the_stream) {
            let known = state.map(|s| s.runs().run_status_of(&run.run_id));
            if known.transpose()?.flatten().is_none() {
                return Ok(Some(format!(
                    "the manifest of run {} at `{}`, a run it has no record of, says the stream \
                     was read before",
                    run.run_id,
                    crate::manifest::destination_uri_for_manifest(&to)
                )));
            }
        }
    }
    Ok(None)
}

/// Refuse a changes-only run whose position is gone, where the server does not hold the log for it; a stream with a baseline is judged by that baseline. Writes nothing.
pub(super) fn refuse_a_lost_position(stream: Stream<'_>, state: Option<&StateStore>) -> Result<()> {
    let engine = stream.config.source.source_type;
    if !captures_changes_only(stream.export) || engine.pins_log_for_reader() {
        return Ok(());
    }
    match lost_trace(stream, state)?
        .filter(|_| seeded!("cdc-lost-file-anchor-reanchors", false, true))
    {
        Some(trace) => Err(crate::source::cdc::checkpoint_identity::lost_position(
            engine.label(),
            &trace,
            stream.config_path,
            &stream.export.name,
        )),
        None => Ok(()),
    }
}

/// Record after a run that delivered that the stream has a position.
pub(super) fn record_the_anchor(stream: Stream<'_>, state: &StateStore, outcome: &Result<()>) {
    let engine = stream.config.source.source_type;
    if engine.pins_log_for_reader() || !manifest_writer::landed(outcome) {
        return;
    }
    let (key, destination) = capture_of(stream);
    if matches!(stream.position(Some(state)).load(), Ok(Some(_)))
        && let Err(e) = state.baselines().record_captured_tables(&key, &destination)
    {
        log::warn!(
            "cdc: could not record the anchor of export '{}' in the state DB: {e:#}",
            stream.export.name
        );
    }
}
#[cfg(test)]
mod tests {
    use crate::config::{CdcInitialMode, Config, ExportConfig};
    use crate::pipeline::TEST_ASSEMBLY;
    use crate::pipeline::cdc_admission::Stream;
    use crate::pipeline::cdc_position::{
        Unrecorded, kept_by_a_stream, record_the_anchor, refuse_a_lost_position,
    };
    use crate::source::cdc::{Position, PositionStore as _, ReadTo};
    use crate::state::StateStore;

    /// Every engine whose server does not hold the log for its reader.
    const UNPINNED: [&str; 4] = ["mysql", "mssql", "oracle", "mongo"];

    /// The changes-only stream `o` of a config in `dir` on `engine`, delivering to `out`.
    fn stream(dir: &std::path::Path, engine: &str, out: &str) -> (String, Config, ExportConfig) {
        let scheme = if engine == "mssql" {
            "sqlserver"
        } else {
            engine
        };
        let out = dir.join(out);
        let yaml = format!(
            "source:\n  type: {engine}\n  url: \"{scheme}://u:p@localhost/app\"\nexports:\n  - name: o\n    \
             table: orders\n    mode: cdc\n    format: parquet\n    cdc: {{ slot: s_o, capture_instance: dbo_orders, checkpoint: ./o.ckpt }}\n    \
             destination: {{ type: local, path: \"{}\" }}\n",
            out.display()
        );
        let path = dir.join("rivet.yaml");
        std::fs::write(&path, yaml).unwrap();
        let path = path.display().to_string();
        let mut config = Config::load(&path).unwrap();
        let export = config.exports.remove(0);
        (path, config, export)
    }

    fn at(n: i64) -> Position {
        Position::new(serde_json::json!({ "at": n }))
    }

    /// Leave the manifest of a `mode` run `run_id` of export `family`, empty for a release that named none, over the table `orders` in `dir`.
    fn manifest(dir: &std::path::Path, run_id: &str, mode: &str, family: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let text = format!(
            r#"{{"manifest_version": 1, "run_id": "{run_id}", "export_name": "orders",
            "export_family": "{family}", "mode": "{mode}", "started_at": "", "finished_at": "1",
            "status": "success", "source": {{"engine": "mysql"}},
            "destination": {{"kind": "local", "uri": "x"}}, "format": "parquet",
            "compression": "zstd", "schema_fingerprint": "", "row_count": 0,
            "part_count": 0, "parts": []}}"#
        );
        std::fs::write(dir.join("manifest.json"), text).unwrap();
    }

    /// An open stream records over a connection of its own into the state its run uses.
    #[test]
    fn an_open_stream_records_into_the_state_of_its_run() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        for engine in ["postgres", "mysql"] {
            let (path, config, export) = stream(dir.path(), engine, "out");
            let stream = Stream::alone(TEST_ASSEMBLY, &config, &export, &path);
            kept_by_a_stream(stream, &state)
                .unwrap()
                .save(&ReadTo::delivered(at(1)))
                .unwrap();
            let read = stream.position(Some(&state)).load().unwrap();
            assert_eq!(read, Some(at(1)), "{engine}");
        }
    }

    /// A stop forgets the position its own run recorded on a slot, unless the stream delivered or held one before; a success keeps it, and so does an engine without slots.
    #[test]
    fn a_stop_forgets_the_position_of_a_stream_that_delivered_nothing() {
        let stopped = || Err(test_anyhow!("stop"));
        for (engine, before, delivered, outcome, kept) in [
            ("postgres", false, false, stopped(), false),
            ("postgres", true, false, stopped(), true),
            ("postgres", false, true, stopped(), true),
            ("postgres", false, false, Ok(()), true),
            ("mysql", false, false, stopped(), true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (path, config, export) = stream(dir.path(), engine, "out");
            let position =
                Stream::alone(TEST_ASSEMBLY, &config, &export, &path).position(Some(&state));
            if before {
                position.save(&ReadTo::delivered(at(1))).unwrap();
            }
            let unrecorded = Unrecorded::of(&config, &export, &path, &state);
            position.save(&ReadTo::delivered(at(2))).unwrap();
            if delivered {
                state
                    .baselines()
                    .mark_snapshot_done("o", "orders", &config.source.state_key(), "r")
                    .unwrap();
            }
            unrecorded.forget_after(&state, &outcome);
            assert_eq!(
                position.load().unwrap().is_some(),
                kept,
                "{engine}, before {before}, delivered {delivered}, {outcome:?}"
            );
        }
    }

    /// A true first run goes on; each trace of a position the state does not hold stops it, with and without a state, until the stream is told to start over.
    #[test]
    fn a_position_that_is_gone_is_refused_on_every_trace_an_earlier_run_left() {
        type Trace = fn(&std::path::Path, Stream<'_>, &StateStore);
        let traces: [(&str, bool, Trace); 4] = [
            ("moved the position there", true, |dir, _, _| {
                std::fs::write(dir.join("o.ckpt.moved-to-state"), "{}").unwrap();
            }),
            ("an earlier run wrote one", false, |_, stream, state| {
                let position = stream.position(Some(state));
                position.save(&ReadTo::delivered(at(1))).unwrap();
                record_the_anchor(stream, state, &Ok(()));
                state.exec_for_test("DELETE FROM cdc_position");
            }),
            ("the manifest of run r9", true, |dir, _, _| {
                manifest(&dir.join("out"), "r9", "cdc", "o");
            }),
            ("the manifest of run r8", true, |dir, _, _| {
                manifest(&dir.join("out"), "r8", "cdc", "");
            }),
        ];
        for engine in UNPINNED {
            for (says, without_a_state, leave) in &traces {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let (path, config, export) = stream(dir.path(), engine, "out");
                let stream = Stream::alone(TEST_ASSEMBLY, &config, &export, &path);
                refuse_a_lost_position(stream, Some(&state)).unwrap();
                refuse_a_lost_position(stream, None).unwrap();
                leave(dir.path(), stream, &state);
                let refused = refuse_a_lost_position(stream, Some(&state)).unwrap_err();
                crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
                let said = format!("{refused:#}");
                for want in [
                    *says,
                    &format!("`rivet state reset -c {path} -e o`"),
                    "`.rivet_state.db`",
                    crate::source::cdc::checkpoint_identity::RECOVER,
                ] {
                    assert!(said.contains(want), "{engine}: {want}\n{said}");
                }
                let alone = refuse_a_lost_position(stream, None);
                assert_eq!(alone.is_err(), *without_a_state, "{engine}: {says}");
                stream.position(Some(&state)).start_over().unwrap();
                refuse_a_lost_position(stream, Some(&state)).unwrap();
            }
        }
    }

    /// A record of the captured tables that cannot be read is no first run: the stream stops until it is told to start over; a batch run's row under the name is none.
    #[test]
    fn a_damaged_record_of_the_captured_tables_is_refused() {
        for engine in UNPINNED {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (path, config, export) = stream(dir.path(), engine, "out");
            let stream = Stream::alone(TEST_ASSEMBLY, &config, &export, &path);
            stream
                .position(Some(&state))
                .save(&ReadTo::delivered(at(1)))
                .unwrap();
            record_the_anchor(stream, &state, &Ok(()));
            state.exec_for_test("DELETE FROM cdc_position; UPDATE export_state SET stream = '{'");
            let refused = refuse_a_lost_position(stream, Some(&state)).unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_STATE_RECORD_UNREADABLE", 1);
            assert!(
                refused.to_string().contains("rivet state reset"),
                "{engine}"
            );
            state.exec_for_test("UPDATE export_state SET last_run_at = '2027-01-01'");
            refuse_a_lost_position(stream, Some(&state)).unwrap();
            state.exec_for_test("UPDATE export_state SET last_run_at = NULL");
            let source = config.source.state_key();
            state.cursors().reset(&export.name, &source).unwrap();
            refuse_a_lost_position(stream, Some(&state)).unwrap();
        }
    }

    /// Nothing is lost for a stream with a baseline, a server that holds the log, a run the state knows or a run that was no stream.
    #[test]
    fn what_is_no_lost_position_is_not_refused() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let asked = |engine: &str, baseline: bool| {
            let (path, config, mut export) = stream(dir.path(), engine, "out");
            export.cdc.as_mut().unwrap().initial = baseline.then_some(CdcInitialMode::Snapshot);
            let stream = Stream::alone(TEST_ASSEMBLY, &config, &export, &path);
            refuse_a_lost_position(stream, Some(&state)).is_err()
        };
        manifest(&dir.path().join("out"), "r1", "full", "o");
        assert!(!asked("mysql", false), "a full export of an earlier config");
        manifest(&dir.path().join("out"), "r1", "cdc", "other");
        assert!(!asked("mysql", false), "a stream of another name");
        manifest(&dir.path().join("out"), "r1", "cdc", "o");
        assert!(asked("mysql", false));
        assert!(!asked("mysql", true), "its baseline answers for it");
        assert!(!asked("postgres", false), "its slot answers for it");
        let runs = state.runs();
        runs.begin_run("r1", "o", "out", "2027-01-01").unwrap();
        assert!(!asked("mysql", false), "the state knows that run");
    }

    /// Only a run that delivered records the anchor, only when there is a position, and never for a server that holds the log.
    #[test]
    fn the_anchor_is_recorded_by_a_run_that_delivered_and_has_a_position() {
        let anchored = |engine: &str, position: bool, outcome: crate::error::Result<()>| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (path, config, export) = stream(dir.path(), engine, "out");
            let stream = Stream::alone(TEST_ASSEMBLY, &config, &export, &path);
            if position {
                stream
                    .position(Some(&state))
                    .save(&ReadTo::delivered(at(1)))
                    .unwrap();
            }
            record_the_anchor(stream, &state, &outcome);
            let (key, destination) = crate::pipeline::cdc_position::capture_of(stream);
            let captured = state.baselines().captured_tables(&key, &destination);
            captured.unwrap().is_some()
        };
        for engine in UNPINNED {
            assert!(anchored(engine, true, Ok(())), "{engine}");
            assert!(!anchored(engine, false, Ok(())), "{engine}");
            assert!(!anchored(engine, true, Err(test_anyhow!("x"))), "{engine}");
        }
        assert!(!anchored("postgres", true, Ok(())));
    }
}
