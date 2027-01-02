//! Whether a stored checkpoint still belongs to the slot it is resumed on.

use crate::error::Result;
use crate::source::cdc::{Position, PriorRun};
use crate::source::engine_interface::{CdcAnchor, SlotPosition, SourceLink};
use crate::source::postgres::cdc::slot::{
    FoundSlot, SlotAction, refuse_a_foreign_slot_plugin, slot_action, slot_on,
};
use crate::source::postgres::cdc::window::{later_lsn, parse_lsn};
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

/// Where rivet keeps the position it confirmed on a stream's slot: the export's checkpoint file, then the state.
#[derive(Clone, Copy, Default)]
pub(crate) struct Confirmed<'a> {
    pub(crate) checkpoint: Option<&'a std::path::Path>,
    pub(crate) position: Option<&'a dyn SlotPosition>,
}

impl<'a> From<Option<&'a std::path::Path>> for Confirmed<'a> {
    /// A stream that keeps no state.
    fn from(checkpoint: Option<&'a std::path::Path>) -> Self {
        Self {
            checkpoint,
            position: None,
        }
    }
}

impl<'a> From<&CdcAnchor<'a>> for Confirmed<'a> {
    /// Where the stream of `at` keeps the position it confirmed.
    fn from(at: &CdcAnchor<'a>) -> Self {
        Self {
            checkpoint: at.checkpoint,
            position: at.position,
        }
    }
}

/// The slot a stream goes on with, `None` when its first run creates one; refused when the slot is lost, foreign or read by another; writes nothing.
pub(super) fn resumed_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    prior: PriorRun,
    kept: Confirmed<'_>,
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
    kept: Confirmed<'_>,
) -> Result<()> {
    crate::source::postgres::PostgresSource::asked(source, |client| {
        resumed_slot(client, at, prior, kept).map(drop)
    })
}

/// Refuse a slot `confirmed` past the last position rivet confirmed for this export: another reader advanced it.
fn refuse_a_slot_another_reader_advanced(
    at: SlotRef<'_>,
    confirmed: Option<&str>,
    kept: Confirmed<'_>,
) -> Result<()> {
    if open_verdict_of(at.slot, confirmed, kept.checkpoint)?.is_some() {
        return Ok(());
    }
    let recorded = seeded!(
        "pg-foreign-advance-unseen-without-a-checkpoint",
        None,
        furthest(kept.position)?
    );
    let Some(own) = recorded else {
        return Ok(());
    };
    match slot_advanced_by_another(at.slot, &own, confirmed, KeptIn::State(at)) {
        Some(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        None => Ok(()),
    }
}

/// The furthest of the positions recorded in `position`, `None` when it holds none.
fn furthest(position: Option<&dyn SlotPosition>) -> Result<Option<String>> {
    let recorded = position.map(SlotPosition::confirmed).transpose()?;
    let mut last = None;
    for at in recorded.into_iter().flatten() {
        last = Some(later_lsn(last, at.text()?.to_string()));
    }
    Ok(last)
}

/// Record where `slot` stands as the stream opens it, so a later advance that is not rivet's shows; the server is asked only for a slot this run made.
pub(super) fn settle_the_position(
    client: &mut Client,
    slot: &str,
    resumed: Option<&FoundSlot>,
    position: Option<&dyn SlotPosition>,
) -> Result<()> {
    let Some(position) = position else {
        return Ok(());
    };
    let confirmed = match resumed {
        Some(found) => found.confirmed.clone(),
        None => slot_on(client, slot)?.and_then(|made| made.confirmed),
    }
    .map(Position::of_text);
    match confirmed {
        Some(at) if position.confirmed()? != [at.clone()] => position.record(&at),
        _ => Ok(()),
    }
}

/// The checkpoint of a reused slot and what its open does with it, `None` when it saved no position; refused when another reader advanced the slot past it.
fn open_verdict_of(
    slot: &str,
    confirmed: Option<&str>,
    checkpoint: Option<&std::path::Path>,
) -> Result<Option<(Position, OpenVerdict)>> {
    let Some(saved) = checkpoint.map(Position::load).transpose()?.flatten() else {
        return Ok(None);
    };
    let Some(own) = saved.json().get("lsn").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    match open_verdict(slot, &saved, own, confirmed) {
        OpenVerdict::Refuse(why) => Err(crate::source::cdc::checkpoint_identity::log_gap(why)),
        verdict @ (OpenVerdict::Adopt(_) | OpenVerdict::Mark | OpenVerdict::Keep) => {
            Ok(Some((saved, verdict)))
        }
    }
}

/// Rewrite the checkpoint an older release left beside a reused slot in the form this release writes.
pub(super) fn settle_the_checkpoint(
    slot: &str,
    confirmed: Option<&str>,
    checkpoint: Option<&std::path::Path>,
) -> Result<()> {
    let Some(path) = checkpoint else {
        return Ok(());
    };
    match open_verdict_of(slot, confirmed, checkpoint)? {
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
    match (
        slot_advanced_by_another(slot, own, confirmed, KeptIn::Checkpoint),
        marked,
    ) {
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

/// Where the position a slot is compared with was read.
#[derive(Clone, Copy)]
enum KeptIn<'a> {
    Checkpoint,
    /// The state DB, for the stream of this slot.
    State(SlotRef<'a>),
}

impl KeptIn<'_> {
    /// The name a refusal gives it.
    fn name(self) -> &'static str {
        match self {
            Self::Checkpoint => "its checkpoint",
            Self::State(_) => "recorded in the state DB",
        }
    }

    /// The way to go on from the slot without the lost changes, where a command does that.
    fn accept_the_loss(self) -> String {
        match self {
            Self::State(SlotRef {
                export_args: Some(args),
                ..
            }) => format!(
                " If you moved the slot yourself, or accept the loss of those changes, run \
                 `rivet state reset {args}` and the stream goes on from the slot. Otherwise give"
            ),
            Self::State(_) | Self::Checkpoint => " Give".to_string(),
        }
    }
}

/// The refusal for a slot confirmed past `own`, the position `kept` for this export; `None` when it is not.
fn slot_advanced_by_another(
    slot: &str,
    own: &str,
    confirmed: Option<&str>,
    kept: KeptIn<'_>,
) -> Option<String> {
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
             confirmed for this export ({}): another reader consumed the changes \
             between them from this slot (a second config of this cluster with the same slot \
             name), so they are lost to this stream.{} every config its own slot, \
             checkpoint and state, then {}",
            confirmed.unwrap_or_default(),
            kept.name(),
            kept.accept_the_loss(),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::Position;
    use crate::source::postgres::cdc::checkpoint::{
        Confirmed, KeptIn, SlotPosition, SlotRef, is_malformed_lsn,
        refuse_a_slot_another_reader_advanced, settle_the_position, slot_advanced_by_another,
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
        let why = slot_advanced_by_another("s", "0/16B3740", Some("0/16B3780"), KeptIn::Checkpoint)
            .expect("past");
        assert!(
            why.contains("another reader consumed") && why.contains("0/16B3780"),
            "{why}"
        );
        assert!(
            slot_advanced_by_another("s", "0/16B3740", Some("0/16B3740"), KeptIn::Checkpoint)
                .is_none()
        );
        assert!(
            slot_advanced_by_another("s", "1/0", Some("0/FFFFFFFF"), KeptIn::Checkpoint).is_none()
        );
        assert!(slot_advanced_by_another("s", "0/10", None, KeptIn::Checkpoint).is_none());
        assert!(slot_advanced_by_another("s", "junk", Some("0/20"), KeptIn::Checkpoint).is_none());
    }

    /// The state's record of a slot, in memory.
    #[derive(Default)]
    struct Recorded(std::cell::RefCell<Vec<Position>>, std::cell::Cell<usize>);

    impl Recorded {
        /// A record that holds `own` and was written by nobody yet.
        fn holding<'a>(own: impl IntoIterator<Item = &'a str>) -> Self {
            Self(
                std::cell::RefCell::new(own.into_iter().map(Position::of_text).collect()),
                std::cell::Cell::new(0),
            )
        }
    }

    impl SlotPosition for Recorded {
        fn confirmed(&self) -> crate::error::Result<Vec<Position>> {
            Ok(self.0.borrow().clone())
        }

        fn record(&self, position: &Position) -> crate::error::Result<()> {
            *self.0.borrow_mut() = vec![position.clone()];
            self.1.set(self.1.get() + 1);
            Ok(())
        }
    }

    /// A client of a server whose `pgoutput` slot is confirmed at `lsn`.
    fn confirmed_at(lsn: &'static str) -> postgres::Client {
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

    /// Without a checkpoint file the state's record decides: a slot past it is refused with the command that takes the slot's position, a checkpoint file that holds a position decides alone.
    #[test]
    fn a_slot_past_the_position_in_the_state_is_refused_where_no_checkpoint_file_answers() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cp.json");
        let at = |export_args| SlotRef {
            export_args,
            ..SlotRef::from("s")
        };
        let verdict = |own: &[&str], args, checkpoint| {
            let position = Recorded::holding(own.iter().copied());
            let kept = Confirmed {
                checkpoint,
                position: Some(&position),
            };
            refuse_a_slot_another_reader_advanced(at(args), Some("0/20"), kept)
        };
        for own in [
            &[][..],
            &["0/20"],
            &["0/30"],
            &["0/9", "0/20"],
            &["0/20", "0/9"],
        ] {
            verdict(own, None, Some(&file)).unwrap();
        }
        let refused =
            verdict(&["0/10", "0/9"], Some("-c rivet.yaml -e o"), Some(&file)).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_LOG_GAP", 5);
        let said = refused.to_string();
        assert!(
            said.contains("confirmed at 0/20, past 0/10")
                && said.contains("recorded in the state DB")
                && said.contains("`rivet state reset -c rivet.yaml -e o`")
                && said.contains("Otherwise give every config its own slot"),
            "{said}"
        );
        let said = verdict(&["0/10"], None, None).unwrap_err().to_string();
        assert!(
            said.contains("lost to this stream. Give every config its own slot")
                && !said.contains("state reset"),
            "{said}"
        );
        std::fs::write(&file, r#"{"lsn":"0/20","confirmed_first":true}"#).unwrap();
        verdict(&["0/10"], None, Some(&file)).unwrap();
    }

    /// The checkpoint and the state's record of an anchor are both asked; a stream that keeps no state has its checkpoint alone.
    #[test]
    fn a_stream_asks_its_checkpoint_and_the_record_of_its_anchor() {
        use crate::source::engine_interface::{CdcAnchor, NothingKept, SourceLink};
        let file = std::path::Path::new("cp.json");
        let position = Recorded::holding(Some("0/10"));
        let anchored = Confirmed::from(&CdcAnchor {
            source: SourceLink {
                url: "",
                tls: None,
                kept: &NothingKept,
            },
            slot: "s",
            publication: None,
            tables: &[],
            capture_instance: None,
            checkpoint: Some(file),
            position: Some(&position),
            prior: Default::default(),
            keys_owed: &[],
            anew: false,
            export_args: None,
        });
        assert_eq!(anchored.checkpoint, Some(file));
        let read = anchored.position.unwrap().confirmed().unwrap();
        assert_eq!(read, [Position::of_text("0/10")]);
        let alone = Confirmed::from(Some(file));
        assert_eq!(alone.checkpoint, Some(file));
        assert!(alone.position.is_none());
    }

    /// The open records where the slot stands, behind or ahead of the record it finds, and writes nothing where they agree; a slot the run found is not asked for again.
    #[test]
    fn an_opened_stream_records_where_its_slot_stands() {
        for (own, writes) in [
            (&[][..], 1),
            (&["0/20"], 0),
            (&["0/30"], 1),
            (&["0/20", "0/30"], 1),
        ] {
            let found = FoundSlot {
                plugin: SlotPlugin::Pgoutput,
                confirmed: Some("0/20".to_string()),
            };
            for (resumed, on_the_server) in [(None, "0/20"), (Some(&found), "0/99")] {
                let position = Recorded::holding(own.iter().copied());
                let mut client = confirmed_at(on_the_server);
                settle_the_position(&mut client, "s", resumed, Some(&position)).unwrap();
                assert_eq!(*position.0.borrow(), [Position::of_text("0/20")], "{own:?}");
                assert_eq!(position.1.get(), writes, "{own:?}");
            }
        }
        settle_the_position(&mut confirmed_at("0/20"), "s", None, None).unwrap();
    }
}
