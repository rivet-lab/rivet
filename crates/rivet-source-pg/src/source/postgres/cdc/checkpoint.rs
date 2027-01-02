//! Whether a stored checkpoint still belongs to the slot it is resumed on.

use crate::error::Result;
use crate::source::cdc::{Position, PositionStore, PriorRun, ReadTo};
use crate::source::engine_interface::SourceLink;
use crate::source::postgres::cdc::slot::{
    FoundSlot, SlotAction, refuse_a_foreign_slot_plugin, slot_action, slot_on,
};
use crate::source::postgres::cdc::window::parse_lsn;
use crate::source::postgres::pgoutput_stream::SlotRef;
use crate::source::postgres::slot_move;
use postgres::Client;
use serde_json::json;

/// Whether `lsn` falls outside the pg_lsn charset (hex digits and `/`), so it may not be interpolated into a statement.
pub(super) fn is_malformed_lsn(lsn: &str) -> bool {
    lsn.is_empty() || !lsn.bytes().all(|b| b.is_ascii_hexdigit() || b == b'/')
}

/// The checkpoint key that says it was written by a release that saves the checkpoint before every slot advance (0.32.2 and later).
const CONFIRMED_FIRST: &str = "confirmed_first";

/// `position` as a checkpoint this release writes: marked [`CONFIRMED_FIRST`].
pub(super) fn confirmed_first(position: &Position) -> Position {
    let mut json = position.json().clone();
    if let Some(obj) = json.as_object_mut() {
        obj.insert(CONFIRMED_FIRST.to_string(), json!(true));
    }
    Position::new(json)
}

/// The position `lsn`, confirmed on the slot, as this release keeps it.
pub(super) fn confirmed_at(lsn: &str) -> Position {
    confirmed_first(&Position::new(json!({ "lsn": lsn })))
}

/// The slot a stream goes on with, `None` when its first run creates one; refused when the slot is lost, foreign or read by another; writes nothing.
pub(super) fn resumed_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    prior: PriorRun,
    kept: Option<&dyn PositionStore>,
) -> Result<Option<FoundSlot>> {
    let existing = slot_on(client, at.slot)?;
    slot_move::check_for_an_interrupted_move(client, at, existing.is_some())?;
    match slot_action(at.slot, existing.is_some(), prior) {
        SlotAction::Reuse => {
            refuse_a_foreign_slot_plugin(at.slot, existing.as_ref().map(|s| s.plugin.clone()))?;
            let confirmed = existing.as_ref().and_then(|s| s.confirmed.as_deref());
            refuse_a_slot_another_reader_advanced(at, confirmed, kept)?;
            Ok(existing)
        }
        SlotAction::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        SlotAction::Create => Ok(None),
    }
}

/// Refuse a slot the stream cannot go on with; writes nothing on the server or in the checkpoint.
pub(crate) fn refuse_a_lost_position(
    source: SourceLink<'_>,
    at: SlotRef<'_>,
    prior: PriorRun,
    kept: Option<&dyn PositionStore>,
) -> Result<()> {
    crate::source::postgres::PostgresSource::asked(source, |client| {
        resumed_slot(client, at, prior, kept).map(drop)
    })
}

/// Refuse a slot `confirmed` past the last position rivet confirmed for this export: another reader advanced it.
fn refuse_a_slot_another_reader_advanced(
    at: SlotRef<'_>,
    confirmed: Option<&str>,
    kept: Option<&dyn PositionStore>,
) -> Result<()> {
    open_verdict_of(at, confirmed, kept).map(drop)
}

/// Record where `slot` stands as the stream opens it, so a later advance that is not rivet's shows; the server is asked only for a slot this run made.
pub(super) fn settle_the_position(
    client: &mut Client,
    slot: &str,
    resumed: Option<&FoundSlot>,
    kept: Option<&dyn PositionStore>,
) -> Result<()> {
    let Some(kept) = kept else {
        return Ok(());
    };
    let confirmed = match resumed {
        Some(found) => found.confirmed.clone(),
        None => slot_on(client, slot)?.and_then(|made| made.confirmed),
    };
    match confirmed.as_deref().map(confirmed_at) {
        Some(at) if kept.load()?.as_ref() != Some(&at) => kept.save(&ReadTo::anchor(at)),
        _ => Ok(()),
    }
}

/// The checkpoint of a reused slot and what its open does with it, `None` when it saved no position; refused when another reader advanced the slot past it.
fn open_verdict_of(
    at: SlotRef<'_>,
    confirmed: Option<&str>,
    kept: Option<&dyn PositionStore>,
) -> Result<Option<(Position, OpenVerdict)>> {
    let saved = seeded!(
        "pg-foreign-advance-unseen-without-a-checkpoint",
        None,
        kept.map(|kept| kept.load()).transpose()?.flatten()
    );
    let Some(saved) = saved else {
        return Ok(None);
    };
    let Some(own) = saved.json().get("lsn").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    match open_verdict(at, &saved, own, confirmed) {
        OpenVerdict::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        verdict @ (OpenVerdict::Adopt(_) | OpenVerdict::Mark | OpenVerdict::Keep) => {
            Ok(Some((saved, verdict)))
        }
    }
}

/// Rewrite the checkpoint an older release left beside a reused slot in the form this release writes.
pub(super) fn settle_the_checkpoint(
    of: SlotRef<'_>,
    confirmed: Option<&str>,
    kept: Option<&dyn PositionStore>,
) -> Result<()> {
    let Some(kept) = kept else {
        return Ok(());
    };
    let slot = of.slot;
    match open_verdict_of(of, confirmed, Some(kept))? {
        Some((saved, OpenVerdict::Adopt(at))) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: slot '{slot}' is confirmed at {at}, past {own}, the checkpoint an earlier \
                 rivet wrote: that release advanced its slot over spans without a change before \
                 it saved the checkpoint, so the slot's position is taken this once and the \
                 checkpoint rewritten; from now on a slot past the checkpoint is refused",
                own = saved.json()["lsn"].as_str().unwrap_or_default()
            );
            kept.save(&ReadTo::kept(adopted(&saved, &at)))
        }
        Some((saved, OpenVerdict::Mark)) => kept.save(&ReadTo::kept(confirmed_first(&saved))),
        Some((_, OpenVerdict::Keep | OpenVerdict::Refuse(_))) | None => Ok(()),
    }
}

/// What the open does with a reused slot and the checkpoint `saved` at `own`.
#[derive(Debug, PartialEq)]
enum OpenVerdict {
    /// Another reader advanced the slot past a checkpoint this release wrote.
    Refuse(String),
    /// An older release's checkpoint behind its slot: take the slot's position, once.
    Adopt(String),
    /// An older release's checkpoint at or past its slot: rewrite it in this release's form.
    Mark,
    /// This release's checkpoint, the slot not past it.
    Keep,
}

fn open_verdict(
    at: SlotRef<'_>,
    saved: &Position,
    own: &str,
    confirmed: Option<&str>,
) -> OpenVerdict {
    let marked = saved.json().get(CONFIRMED_FIRST).and_then(|v| v.as_bool()) == Some(true);
    match (slot_advanced_by_another(at, own, confirmed), marked) {
        (Some(why), true) => seeded!(
            "pg-foreign-advance-adopted",
            OpenVerdict::Adopt(confirmed.unwrap_or_default().to_string()),
            OpenVerdict::Refuse(why)
        ),
        (Some(_why), false) => seeded!(
            "pg-upgrade-false-log-gap",
            OpenVerdict::Refuse(_why),
            OpenVerdict::Adopt(confirmed.unwrap_or_default().to_string())
        ),
        (None, false) => OpenVerdict::Mark,
        (None, true) => OpenVerdict::Keep,
    }
}

/// `saved` moved to the slot's position `lsn`, in this release's form.
fn adopted(saved: &Position, lsn: &str) -> Position {
    let mut json = saved.json().clone();
    if let Some(obj) = json.as_object_mut() {
        obj.insert("lsn".to_string(), json!(lsn));
    }
    confirmed_first(&Position::new(json))
}

/// The way to go on from the slot of `at` without the lost changes, where a command does that.
fn accept_the_loss(at: SlotRef<'_>) -> String {
    at.export_args.map_or_else(
        || " Give".to_string(),
        |args| {
            format!(
                " If you moved the slot yourself, or accept the loss of those changes, or the \
                 `__pos` of the last change delivered is where the slot is confirmed (rivet 0.35.0 \
                 could save an older position after it with `until_current: false`, and then \
                 nothing is lost), run `rivet state reset {args}` and the stream goes on from the \
                 slot. Otherwise give"
            )
        },
    )
}

/// The refusal for a slot confirmed past `own`, the position kept for this export; `None` when it is not.
fn slot_advanced_by_another(at: SlotRef<'_>, own: &str, confirmed: Option<&str>) -> Option<String> {
    let slot = at.slot;
    let (own_n, conf_n) = (parse_lsn(own)?, parse_lsn(confirmed?)?);
    (conf_n > own_n
        && seeded!(
            "pg-slot-advanced-by-another-reader",
            own_n == u64::MAX,
            true
        ))
    .then(|| {
        format!(
            "pg cdc: slot '{slot}' is confirmed at {}, past {own}, the last position rivet \
             confirmed for this export: another reader consumed the changes \
             between them from this slot (a second config of this cluster with the same slot \
             name), so they are lost to this stream.{} every config its own slot \
             and state, then {}",
            confirmed.unwrap_or_default(),
            accept_the_loss(at),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::{Position, PositionStore, ReadTo, never_back};
    use crate::source::postgres::cdc::checkpoint::{
        SlotRef, confirmed_at, is_malformed_lsn, refuse_a_slot_another_reader_advanced,
        settle_the_position, slot_advanced_by_another,
    };
    use crate::source::postgres::cdc::slot::{FoundSlot, SlotPlugin, slot_exists_on, slot_on};

    /// An LSN is well formed when it is non-empty hex digits and slashes only.
    #[test]
    fn an_lsn_with_anything_but_hex_and_a_slash_is_malformed() {
        for (lsn, want) in [
            ("0/16B3748", false),
            ("A/FF", false),
            ("", true),
            ("0/16B3748'; DROP", true),
            ("0/G", true),
            ("0 /1", true),
        ] {
            assert_eq!(is_malformed_lsn(lsn), want, "{lsn:?}");
        }
    }

    /// Whether a slot is there is the server's answer; a refused question is an error, also where its position is asked.
    #[test]
    fn a_slot_is_there_as_the_server_says_and_a_refused_question_is_an_error() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let asked = |answer| {
            let (url, _queries) = answering_server(answer);
            crate::connect::postgres::connect_client(&url, None).unwrap()
        };
        for there in [true, false] {
            let mut client = asked(Answer::Scripted(vec![Script {
                statement: "FROM pg_replication_slots",
                params: vec![19],
                columns: vec![16],
                rows: vec![vec![Some(vec![u8::from(there)])]],
            }]));
            assert_eq!(slot_exists_on(&mut client, "s").unwrap(), there);
        }
        let mut client = asked(Answer::Error("42501"));
        let exists = slot_exists_on(&mut client, "s").map(drop);
        let opened = slot_on(&mut client, "s").map(drop);
        for refused in [exists, opened] {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_SOURCE_QUERY_FAILED", 1);
        }
    }

    /// A checkpoint an older release wrote (no `confirmed_first`) behind its slot is adopted once and rewritten.
    #[test]
    fn an_older_releases_checkpoint_behind_its_slot_is_adopted_once_then_the_guard_is_strict() {
        use crate::source::cdc::Position;
        use crate::source::postgres::cdc::checkpoint::{
            CONFIRMED_FIRST, OpenVerdict, adopted, confirmed_first, open_verdict,
        };
        use serde_json::json;
        let old = Position::new(json!({ "lsn": "0/16B3000" }));
        assert_eq!(
            open_verdict("s".into(), &old, "0/16B3000", Some("0/16B3780")),
            OpenVerdict::Adopt("0/16B3780".to_string())
        );
        assert_eq!(
            open_verdict("s".into(), &old, "0/16B3000", Some("0/16B3000")),
            OpenVerdict::Mark
        );
        let rewritten = adopted(&old, "0/16B3780");
        assert_eq!(rewritten.json()["lsn"], "0/16B3780");
        assert_eq!(rewritten.json()[CONFIRMED_FIRST], true);
        assert_eq!(
            open_verdict("s".into(), &rewritten, "0/16B3780", Some("0/16B3780")),
            OpenVerdict::Keep
        );
        for _ in 0..2 {
            assert!(matches!(
                open_verdict("s".into(), &rewritten, "0/16B3780", Some("0/16B4000")),
                OpenVerdict::Refuse(why) if why.contains("another reader consumed")
            ));
        }
        let written_here = confirmed_first(&Position::new(json!({ "lsn": "0/1" })));
        assert!(matches!(
            open_verdict("s".into(), &written_here, "0/1", Some("0/2")),
            OpenVerdict::Refuse(_)
        ));
    }

    #[test]
    fn a_slot_confirmed_past_the_checkpoint_is_refused_and_one_at_or_before_it_reads() {
        let why =
            slot_advanced_by_another("s".into(), "0/16B3740", Some("0/16B3780")).expect("past");
        assert!(
            why.contains("another reader consumed") && why.contains("0/16B3780"),
            "{why}"
        );
        assert!(slot_advanced_by_another("s".into(), "0/16B3740", Some("0/16B3740")).is_none());
        assert!(slot_advanced_by_another("s".into(), "1/0", Some("0/FFFFFFFF")).is_none());
        assert!(slot_advanced_by_another("s".into(), "0/10", None).is_none());
        assert!(slot_advanced_by_another("s".into(), "junk", Some("0/20")).is_none());
    }

    /// A position kept in memory, and how often it was written.
    #[derive(Default)]
    struct Recorded(std::cell::RefCell<Option<Position>>, std::cell::Cell<usize>);

    impl Recorded {
        /// A record that holds `own` and was written by nobody yet.
        fn holding(own: Option<&str>) -> Self {
            Self(
                std::cell::RefCell::new(own.map(confirmed_at)),
                std::cell::Cell::new(0),
            )
        }
    }

    impl PositionStore for Recorded {
        fn load(&self) -> crate::error::Result<Option<Position>> {
            Ok(self.0.borrow().clone())
        }

        fn save(&self, to: &ReadTo) -> crate::error::Result<()> {
            never_back(self, to, || {
                *self.0.borrow_mut() = Some(to.position().clone());
                self.1.set(self.1.get() + 1);
                Ok(())
            })
        }

        fn place(&self) -> String {
            "memory".into()
        }
    }

    /// A client of a server whose `pgoutput` slot is confirmed at `lsn`.
    fn client_at(lsn: &'static str) -> postgres::Client {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let (url, _queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "FROM pg_replication_slots",
            params: vec![19],
            columns: vec![25, 25],
            rows: vec![vec![
                Some(b"pgoutput".to_vec()),
                Some(lsn.as_bytes().to_vec()),
            ]],
        }]));
        crate::connect::postgres::connect_client(&url, None).unwrap()
    }

    /// A slot past the kept position is refused with the command that takes the slot's position; one at or before it, or with nothing kept, reads on.
    #[test]
    fn a_slot_past_the_kept_position_is_refused_with_the_way_on() {
        let verdict = |own: Option<&str>, export_args| {
            let at = SlotRef {
                export_args,
                ..SlotRef::from("s")
            };
            let kept = Recorded::holding(own);
            refuse_a_slot_another_reader_advanced(at, Some("0/20"), Some(&kept))
        };
        for own in [None, Some("0/20"), Some("0/30")] {
            verdict(own, None).unwrap();
        }
        let refused = verdict(Some("0/10"), Some("-c rivet.yaml -e o")).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_LOG_GAP", 5);
        let said = refused.to_string();
        assert!(
            said.contains("confirmed at 0/20, past 0/10")
                && said.contains(
                    "`__pos` of the last change delivered is where the slot is confirmed"
                )
                && said.contains("`rivet state reset -c rivet.yaml -e o`")
                && said.contains("Otherwise give every config its own slot"),
            "{said}"
        );
        let said = verdict(Some("0/10"), None).unwrap_err().to_string();
        assert!(
            said.contains("lost to this stream. Give every config its own slot")
                && !said.contains("If you moved the slot yourself"),
            "{said}"
        );
    }

    /// The open records where the slot stands unless the record it finds is there or past it: a run stopped between the record and the slot delivered what is between them; a slot the run found is not asked for again.
    #[test]
    fn an_opened_stream_records_where_its_slot_stands() {
        for (own, kept, writes) in [
            (None, "0/20", 1),
            (Some("0/10"), "0/20", 1),
            (Some("0/20"), "0/20", 0),
            (Some("0/30"), "0/30", 0),
        ] {
            let found = FoundSlot {
                plugin: SlotPlugin::Pgoutput,
                confirmed: Some("0/20".to_string()),
            };
            for (resumed, on_the_server) in [(None, "0/20"), (Some(&found), "0/99")] {
                let position = Recorded::holding(own);
                let mut client = client_at(on_the_server);
                settle_the_position(&mut client, "s", resumed, Some(&position)).unwrap();
                assert_eq!(*position.0.borrow(), Some(confirmed_at(kept)), "{own:?}");
                assert_eq!(position.1.get(), writes, "{own:?}");
            }
        }
        settle_the_position(&mut client_at("0/20"), "s", None, None).unwrap();
    }
}
