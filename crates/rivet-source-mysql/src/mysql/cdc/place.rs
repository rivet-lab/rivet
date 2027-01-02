//! Where in the binlog the stream stands, where it may stop, and what it tells while the server is quiet.

use crate::error::{Result, codes};
use crate::mysql::cdc::identity::CheckpointIdentity;
use crate::source::cdc::Position;
use serde_json::{Value as Json, json};

/// The checkpoint key holding the start time of a file named with no commit in it, which tells it from a later file of the same name.
pub(super) const FILE_STARTED: &str = "file_started";

/// The offset of a binlog's first event, after its magic number.
pub(super) const BINLOG_START: u64 = 4;

/// Moves the checkpoint of a source with no committed row changes off a binlog the server may purge.
#[derive(Default)]
pub(super) struct QuietEnd {
    /// The bounded drain read everything up to the open-time ceiling.
    pub(super) drained: bool,
    /// The file of the last position resumed from or handed out.
    pub(super) held_file: String,
    /// When the server started the bound's file, read from the file's first event.
    pub(super) bound_started: Option<u32>,
    /// The start time the checkpoint recorded for the file it resumes in.
    pub(super) expected_started: Option<u32>,
}

impl QuietEnd {
    /// Take the start time of `file`, refusing a checkpoint whose file started at another time.
    pub(super) fn note_started(
        &mut self,
        file: &str,
        started: u32,
        bound: Option<&(String, u64)>,
    ) -> Result<()> {
        if let Some(recorded) = self.expected_started.take()
            && seeded!(
                "mysql-cdc-quiet-checkpoint-in-a-renumbered-binlog",
                false,
                recorded != started
            )
        {
            CheckpointIdentity::FileReplaced {
                file: file.to_string(),
                recorded,
                found: started,
            }
            .verdict()
            .enforce()?;
        }
        if bound.is_none_or(|(f, _)| f == file) {
            self.bound_started = Some(started);
        }
        Ok(())
    }

    /// A transaction committed in `file`; one that hands out nothing leaves the held position where it was.
    pub(super) fn hold(&mut self, file: &str, no_head: bool, no_tail: bool) {
        if !(no_head && no_tail) {
            self.held_file = file.to_string();
        }
    }

    /// The open-time end of the log, once a drain read up to it and the held position is in an older file.
    pub(super) fn frontier(
        &self,
        bound: Option<&(String, u64)>,
        identity: &(String, String),
    ) -> Option<Position> {
        let (file, pos) = bound.filter(|_| self.drained)?;
        let started = self.bound_started?;
        let moved_on = seeded!(
            "quiet-source-leaves-the-checkpoint-behind",
            false,
            commit_past_bound(file, 0, Some(&(self.held_file.clone(), 0)))
        );
        moved_on.then(|| {
            Position::new(json!({
                "file": file,
                "pos": pos,
                "server_uuid": identity.0,
                "gtid_executed": identity.1,
                "commit": null,
                FILE_STARTED: started,
            }))
        })
    }
}

/// Where the stream reads in the binary log, and where it stops.
pub(super) struct LogPlace {
    pub(super) file: String,
    /// Open-time `(binlog_file, pos)` ceiling for a bounded run.
    pub(super) bound: Option<(String, u64)>,
    /// Bound tripped — the stream ended at the open-time ceiling.
    pub(super) past_bound: bool,
    /// The wait of a dump that stays up; `None` for a bounded one and one that has ended.
    pub(super) follow: Option<Follow>,
    /// What moves the checkpoint off a binlog the drain read to its end.
    pub(super) quiet: QuietEnd,
    /// The server's `(server_uuid, gtid_executed)` at open, written into EVERY position this stream persists.
    pub(super) identity: (String, String),
}

/// How a dump that stays up waits for more log.
pub(super) struct Follow {
    /// Where the log ended when the dump opened.
    pub(super) opened_at: (String, u64),
    /// The dump has read the log up to there.
    pub(super) caught_up: bool,
    /// The dump read an event since it last paused, and stands outside a transaction.
    pub(super) woke: bool,
}

impl LogPlace {
    /// Note that a dump that stays up read an event that ends at `log_pos`.
    pub(super) fn note_read(&mut self, log_pos: u64) {
        if let Some(follow) = self.follow.as_mut().filter(|f| !f.caught_up) {
            let (file, pos) = &follow.opened_at;
            follow.caught_up = !commit_past_bound(file, *pos, Some(&(self.file.clone(), log_pos)));
        }
    }

    /// Let a dump that stays up pause, once it handed out what it holds, unless a transaction is open.
    pub(super) fn wake(&mut self, in_transaction: bool) {
        if let Some(follow) = &mut self.follow {
            follow.woke = !in_transaction;
        }
    }

    /// Whether the dump pauses here, once for each event read outside a transaction.
    pub(super) fn pauses(&mut self) -> bool {
        self.follow
            .as_mut()
            .is_some_and(|follow| std::mem::take(&mut follow.woke))
    }

    /// A checkpoint position at `log_pos` in the current file, carrying the server identity.
    pub(super) fn position_at(&self, log_pos: u64) -> Position {
        Position::new(json!({
            "file": self.file,
            "pos": log_pos,
            "server_uuid": self.identity.0,
            "gtid_executed": self.identity.1,
        }))
    }

    /// The commit position at `log_pos`, carrying the identity and the fingerprint of the commit event that ends there.
    pub(super) fn commit_position_at(&self, log_pos: u64, commit: Json) -> Position {
        Position::new(json!({
            "file": self.file,
            "pos": log_pos,
            "server_uuid": self.identity.0,
            "gtid_executed": self.identity.1,
            "commit": commit,
        }))
    }

    /// Whether a commit at `log_pos` lies past the open-time ceiling, which ends the drain.
    pub(super) fn ends_before(&mut self, log_pos: u64) -> bool {
        let past = commit_past_bound(&self.file, log_pos, self.bound.as_ref());
        if past {
            self.past_bound = true;
            self.quiet.drained = true;
        }
        past
    }
}

/// The most unread binary log a check reads through for a removed table.
pub(super) const UNREAD_LOOK: u64 = 256 * 1024 * 1024;

/// The replica id a check reads the binary log under, apart from the one a running stream holds.
pub(in crate::mysql) fn look_id() -> u32 {
    look_id_of(std::process::id())
}

/// The replica id of a check that runs as process `pid`: 4,000,000,000 with the low bits of `pid` set.
fn look_id_of(pid: u32) -> u32 {
    0xEE6B_2800 | (pid & 0x00FF_FFFF)
}

/// Where an event of `size` bytes that ends at `end` begins; an end inside the event is no position in the file.
pub(super) fn start_of(end: u64, size: u64) -> Result<u64> {
    end.checked_sub(size).ok_or_else(|| {
        crate::source::cdc::checkpoint_identity::undecodable(format!(
            "mysql cdc: a commit of {size} bytes ends at byte {end} of the binary log"
        ))
    })
}

/// How many bytes the `logs` of a server hold after `pos` of `file`.
pub(super) fn unread_bytes(logs: &[(String, u64)], file: &str, pos: u64) -> u64 {
    let after = logs.iter().skip_while(|(name, _)| name != file);
    let held = after.map(|(_, size)| size).sum::<u64>();
    held - pos.min(held)
}

/// When the file the checkpoint `pos` names was started, for a checkpoint that recorded it.
pub(super) fn file_started(pos: &Position) -> Option<u32> {
    let started = pos.0.get(FILE_STARTED).and_then(Json::as_u64)?;
    u32::try_from(started).ok()
}

/// Whether a refusal of this `code` is about the position the stream reads from, not about one change after it.
pub(super) fn tells_of_the_position(code: Option<&str>) -> bool {
    let of_the_position = [
        codes::SOURCE_CDC_TRUNCATED,
        codes::SOURCE_CDC_LOG_GAP,
        codes::SOURCE_CDC_FOREIGN_CHECKPOINT,
    ];
    of_the_position.iter().any(|c| code == Some(c.id))
}

impl LogPlace {
    /// Whether the event that ends at `log_pos` of this file was written after the stream was opened.
    pub(super) fn past_the_open(&self, log_pos: u64) -> bool {
        let opened_at = self.follow.as_ref().map(|f| &f.opened_at);
        commit_past_bound(&self.file, log_pos, self.bound.as_ref().or(opened_at))
    }
}

/// Is the commit at `(file, pos)` past the open-time bound?
fn commit_past_bound(file: &str, pos: u64, bound: Option<&(String, u64)>) -> bool {
    let Some((bound_file, bound_pos)) = bound else {
        return false;
    };
    let (Some(cur), Some(bnd)) = (
        rivet_core::facade::change_order::binlog_ordinal(file),
        rivet_core::facade::change_order::binlog_ordinal(bound_file),
    ) else {
        return false;
    };
    cur > bnd || (cur == bnd && pos > *bound_pos)
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc;
    use crate::mysql::cdc::place::{
        FILE_STARTED, LogPlace, QuietEnd, commit_past_bound, look_id_of,
    };
    use crate::source::cdc::Position;

    /// An event starts its own size before its end, and one that would start before the file is refused.
    #[test]
    fn an_event_that_would_start_before_its_file_is_refused() {
        assert_eq!(crate::mysql::cdc::start_of(154, 31).unwrap(), 123);
        assert_eq!(crate::mysql::cdc::start_of(31, 31).unwrap(), 0);
        let err = crate::mysql::cdc::start_of(30, 31).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_UNDECODABLE", 5);
    }

    /// What a server holds past a position is the rest of its file and every later file.
    #[test]
    fn unread_bytes_count_from_the_position_to_the_last_file() {
        let logs = [("b.1", 100), ("b.2", 50), ("b.3", 7)].map(|(n, s)| (n.to_string(), s));
        assert_eq!(cdc::unread_bytes(&logs, "b.2", 20), 37);
        assert_eq!(cdc::unread_bytes(&logs, "b.1", 0), 157);
        assert_eq!(cdc::unread_bytes(&logs, "b.3", 7), 0);
        assert_eq!(cdc::unread_bytes(&logs, "gone", 3), 0);
    }

    /// A refusal of the position is told; one of a single value is left to the run.
    #[test]
    fn a_look_tells_what_the_position_is_refused_for() {
        for told in ["TRUNCATED", "LOG_GAP", "FOREIGN_CHECKPOINT"] {
            let code = format!("RIVET_SOURCE_CDC_{told}");
            assert!(cdc::tells_of_the_position(Some(&code)), "{told}");
        }
        assert!(!cdc::tells_of_the_position(Some(
            "RIVET_SOURCE_CDC_UNDECODABLE"
        )));
        assert!(!cdc::tells_of_the_position(None));
    }

    /// A checkpoint names its file's start time only when it recorded one.
    #[test]
    fn a_checkpoint_tells_when_its_file_started() {
        let at = |v| cdc::file_started(&Position::new(v));
        assert_eq!(at(serde_json::json!({ "file_started": 7 })), Some(7));
        assert_eq!(at(serde_json::json!({ "file": "b.1" })), None);
    }

    /// The id a check reads the log under is not the one a stream takes by default.
    #[test]
    fn a_look_reads_under_an_id_of_its_own() {
        assert!(cdc::look_id() >= 4_000_000_000);
        assert_eq!(look_id_of(1), 4_000_000_001);
        assert_eq!(look_id_of(0x2800), 4_000_000_000);
        assert_eq!(look_id_of(0xFF00_0001), 4_000_000_001);
    }

    #[test]
    fn commit_past_bound_matrix() {
        let bound = ("binlog.000042".to_string(), 1000u64);
        assert!(!commit_past_bound("binlog.000099", u64::MAX, None));
        assert!(!commit_past_bound("binlog.000042", 999, Some(&bound)));
        assert!(!commit_past_bound("binlog.000042", 1000, Some(&bound)));
        assert!(commit_past_bound("binlog.000042", 1001, Some(&bound)));
        assert!(!commit_past_bound("binlog.000041", u64::MAX, Some(&bound)));
        assert!(commit_past_bound("binlog.000043", 4, Some(&bound)));
        let wide = ("mysql-bin.999999".to_string(), 1000u64);
        assert!(commit_past_bound("mysql-bin.1000000", 4, Some(&wide)));
        assert!(!commit_past_bound("mysql-bin.999999", 500, Some(&wide)));
        assert!(!commit_past_bound("garbage", 99, Some(&bound)));
        assert!(!commit_past_bound(
            "binlog.000042",
            99,
            Some(&("garbage".to_string(), 0))
        ));
    }

    /// An event is past the open by the end a bounded drain stops at, or by where a continuous one was opened.
    #[test]
    fn an_event_written_after_the_open_is_past_it() {
        let end = ("binlog.000042".to_string(), 1000u64);
        let follow = crate::mysql::cdc::place::Follow {
            opened_at: end.clone(),
            caught_up: false,
            woke: false,
        };
        let place = |bound, follow| LogPlace {
            file: "binlog.000042".into(),
            bound,
            past_bound: false,
            follow,
            quiet: QuietEnd::default(),
            identity: Default::default(),
        };
        for at in [place(Some(end), None), place(None, Some(follow))] {
            assert!(!at.past_the_open(1000) && at.past_the_open(1001));
        }
    }

    /// A drain that ended in the bound's file, last held in `held`.
    fn ended(held: &str) -> QuietEnd {
        QuietEnd {
            drained: true,
            held_file: held.into(),
            bound_started: Some(70),
            expected_started: None,
        }
    }

    /// The checkpoint moves to the open-time end only after a whole drain and only off an older file.
    #[test]
    fn a_drain_moves_the_checkpoint_only_off_an_older_binlog() {
        let id = ("uuid".to_string(), "g:1-5".to_string());
        let bound = ("binlog.000009".to_string(), 157u64);
        let to = ended("binlog.000007").frontier(Some(&bound), &id).unwrap();
        let mut want = serde_json::json!({"file": "binlog.000009", "pos": 157,
            "server_uuid": "uuid", "gtid_executed": "g:1-5", "commit": null});
        want[FILE_STARTED] = 70.into();
        assert_eq!(*to.json(), want);
        for (held, why) in [
            ("binlog.000009", "the commit in the bound's file is kept"),
            ("binlog.000010", "a later file is never left"),
        ] {
            assert!(ended(held).frontier(Some(&bound), &id).is_none(), "{why}");
        }
        let mut cut = ended("binlog.000007");
        cut.drained = false;
        assert!(cut.frontier(Some(&bound), &id).is_none(), "not drained");
        let mut unseen = ended("binlog.000007");
        unseen.bound_started = None;
        assert!(
            unseen.frontier(Some(&bound), &id).is_none(),
            "the bound's file was never reached"
        );
        assert!(ended("binlog.000007").frontier(None, &id).is_none());
    }

    /// Only a commit that hands something out moves the held file.
    #[test]
    fn an_empty_transaction_holds_nothing() {
        let mut q = ended("binlog.000007");
        q.hold("binlog.000008", true, true);
        assert_eq!(q.held_file, "binlog.000007");
        q.hold("binlog.000008", false, true);
        assert_eq!(q.held_file, "binlog.000008");
        q.hold("binlog.000009", true, false);
        assert_eq!(q.held_file, "binlog.000009");
    }

    /// A checkpoint in a file the server started at another time is refused by code; the start of the bound's file is kept.
    #[test]
    fn a_file_started_at_another_time_is_refused() {
        let bound = ("binlog.000009".to_string(), 157u64);
        let mut q = QuietEnd {
            expected_started: Some(70),
            ..QuietEnd::default()
        };
        q.note_started("binlog.000008", 70, Some(&bound)).unwrap();
        assert_eq!(q.bound_started, None);
        q.note_started("binlog.000009", 90, Some(&bound))
            .expect("only the resumed file is compared");
        assert_eq!(q.bound_started, Some(90));
        q.expected_started = Some(70);
        let err = q.note_started("binlog.000009", 71, None).unwrap_err();
        assert_eq!(crate::error::classify_exit(&err), 5);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
        );
        let why = err.to_string();
        assert!(
            why.contains("`binlog.000009`") && why.contains("70") && why.contains("71"),
            "{why}"
        );
    }

    /// The first commit past the open-time ceiling ends the drain and marks it whole.
    #[test]
    fn a_commit_past_the_ceiling_ends_the_drain() {
        let mut place = LogPlace {
            file: "binlog.000007".into(),
            bound: Some(("binlog.000007".into(), 400)),
            past_bound: false,
            follow: None,
            quiet: QuietEnd::default(),
            identity: ("uuid".into(), String::new()),
        };
        for (at, past) in [(400, false), (401, true)] {
            assert_eq!(place.ends_before(at), past, "{at}");
            assert_eq!((place.past_bound, place.quiet.drained), (past, past));
        }
    }
}
