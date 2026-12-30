//! Whether a stored checkpoint still belongs to the slot it is resumed on.

use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::{Position, PriorRun};
use crate::source::engine_interface::SourceLink;
use crate::source::postgres::cdc::slot::{
    SlotAction, SlotPlugin, refuse_a_foreign_slot_plugin, slot_action, slot_plugin_on,
};
use crate::source::postgres::cdc::window::parse_lsn;
use crate::source::postgres::pgoutput_stream::SlotRef;
use crate::source::postgres::slot_move;
use postgres::Client;
use postgres::types::Type;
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

/// The plugin of the slot a stream goes on with, `None` when its first run creates one; refused when the slot is lost, foreign or read by another; writes nothing.
pub(super) fn resumed_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    prior: PriorRun,
    checkpoint: Option<&std::path::Path>,
) -> Result<Option<SlotPlugin>> {
    let existing = slot_plugin_on(client, at.slot)?;
    slot_move::check_for_an_interrupted_move(client, at, existing.is_some())?;
    match slot_action(at.slot, existing.is_some(), prior) {
        SlotAction::Reuse => {
            refuse_a_foreign_slot_plugin(at.slot, existing.clone())?;
            refuse_a_slot_another_reader_advanced(client, at.slot, checkpoint)?;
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
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    crate::source::postgres::PostgresSource::asked(source, |client| {
        resumed_slot(client, at, prior, checkpoint).map(drop)
    })
}

/// Refuse a slot another reader advanced past the last position rivet confirmed for this export.
fn refuse_a_slot_another_reader_advanced(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    open_verdict_of(client, slot, checkpoint).map(drop)
}

/// The checkpoint of a reused slot and what its open does with it, `None` when it saved no position; refused when another reader advanced the slot past it.
fn open_verdict_of(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<Option<(Position, OpenVerdict)>> {
    let Some(saved) = checkpoint.map(Position::load).transpose()?.flatten() else {
        return Ok(None);
    };
    let Some(own) = saved.json().get("lsn").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let confirmed: Option<String> = client
        .query_typed_one(
            "SELECT confirmed_flush_lsn::pg_catalog.text FROM pg_replication_slots WHERE slot_name = $1",
            &[(&slot, Type::NAME)],
        ).pg()?
        .get(0);
    match open_verdict(slot, &saved, own, confirmed.as_deref()) {
        OpenVerdict::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        verdict @ (OpenVerdict::Adopt(_) | OpenVerdict::Mark | OpenVerdict::Keep) => {
            Ok(Some((saved, verdict)))
        }
    }
}

/// Rewrite the checkpoint an older release left beside a reused slot in the form this release writes.
pub(super) fn settle_the_checkpoint(
    client: &mut postgres::Client,
    slot: &str,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    let Some(path) = checkpoint else {
        return Ok(());
    };
    match open_verdict_of(client, slot, checkpoint)? {
        Some((saved, OpenVerdict::Adopt(at))) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: slot '{slot}' is confirmed at {at}, past {own}, the checkpoint an earlier \
                 rivet wrote: that release advanced its slot over spans without a change before \
                 it saved the checkpoint, so the slot's position is taken this once and the \
                 checkpoint rewritten; from now on a slot past the checkpoint is refused",
                own = saved.json()["lsn"].as_str().unwrap_or_default()
            );
            adopted(&saved, &at).save(path)
        }
        Some((saved, OpenVerdict::Mark)) => confirmed_first(&saved).save(path),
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

fn open_verdict(slot: &str, saved: &Position, own: &str, confirmed: Option<&str>) -> OpenVerdict {
    let marked = saved.json().get(CONFIRMED_FIRST).and_then(|v| v.as_bool()) == Some(true);
    match (slot_advanced_by_another(slot, own, confirmed), marked) {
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

/// The refusal for a slot confirmed past `own`, the checkpoint's position; `None` when it is not.
fn slot_advanced_by_another(slot: &str, own: &str, confirmed: Option<&str>) -> Option<String> {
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
             confirmed for this export (its checkpoint): another reader consumed the changes \
             between them from this slot (a second config of this cluster with the same slot \
             name), so they are lost to this stream. Give every config its own slot, \
             checkpoint and state, then {}",
            confirmed.unwrap_or_default(),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::checkpoint::{
        is_malformed_lsn, open_verdict_of, slot_advanced_by_another,
    };
    use crate::source::postgres::cdc::slot::slot_exists_on;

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

    /// Whether a slot is there is the server's answer; a refused question is an error, also for a slot with a checkpoint.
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
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("cp.json");
        std::fs::write(&checkpoint, r#"{"lsn":"0/10"}"#).unwrap();
        let mut client = asked(Answer::Error("42501"));
        let exists = slot_exists_on(&mut client, "s").map(drop);
        let opened = open_verdict_of(&mut client, "s", Some(&checkpoint)).map(drop);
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
            open_verdict("s", &old, "0/16B3000", Some("0/16B3780")),
            OpenVerdict::Adopt("0/16B3780".to_string())
        );
        assert_eq!(
            open_verdict("s", &old, "0/16B3000", Some("0/16B3000")),
            OpenVerdict::Mark
        );
        let rewritten = adopted(&old, "0/16B3780");
        assert_eq!(rewritten.json()["lsn"], "0/16B3780");
        assert_eq!(rewritten.json()[CONFIRMED_FIRST], true);
        assert_eq!(
            open_verdict("s", &rewritten, "0/16B3780", Some("0/16B3780")),
            OpenVerdict::Keep
        );
        for _ in 0..2 {
            assert!(matches!(
                open_verdict("s", &rewritten, "0/16B3780", Some("0/16B4000")),
                OpenVerdict::Refuse(why) if why.contains("another reader consumed")
            ));
        }
        let written_here = confirmed_first(&Position::new(json!({ "lsn": "0/1" })));
        assert!(matches!(
            open_verdict("s", &written_here, "0/1", Some("0/2")),
            OpenVerdict::Refuse(_)
        ));
    }

    #[test]
    fn a_slot_confirmed_past_the_checkpoint_is_refused_and_one_at_or_before_it_reads() {
        let why = slot_advanced_by_another("s", "0/16B3740", Some("0/16B3780")).expect("past");
        assert!(
            why.contains("another reader consumed") && why.contains("0/16B3780"),
            "{why}"
        );
        assert!(slot_advanced_by_another("s", "0/16B3740", Some("0/16B3740")).is_none());
        assert!(slot_advanced_by_another("s", "1/0", Some("0/FFFFFFFF")).is_none());
        assert!(slot_advanced_by_another("s", "0/10", None).is_none());
        assert!(slot_advanced_by_another("s", "junk", Some("0/20")).is_none());
    }
}
