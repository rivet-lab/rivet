//! Whether a stored checkpoint still belongs to the server it is resumed on.

use crate::source::cdc::checkpoint_identity::IdentityVerdict;
use serde_json::Value as Json;

/// One `SHOW BINLOG EVENTS` row: where the event starts and ends, its type, and the server's rendering of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BinlogEventAt {
    pub pos: u64,
    pub kind: String,
    pub end: u64,
    pub info: String,
}

/// Why the server read no event, its error 1220: one number for a file it does not have and for an offset it cannot read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EventUnread {
    FileAbsent,
    Unreadable(String),
}

impl EventUnread {
    /// The reason in the server's `message`, the only place a 1220 gives it.
    pub(crate) fn of(message: String) -> Self {
        match message.contains("Could not find target log") {
            true => Self::FileAbsent,
            false => Self::Unreadable(message),
        }
    }
}

/// Whether the commit the checkpoint recorded still ends at `pos` in `file`.
pub(crate) fn commit_verdict(
    file: &str,
    pos: u64,
    recorded: Option<&Json>,
    found: std::result::Result<Option<BinlogEventAt>, EventUnread>,
) -> CheckpointIdentity {
    let Some(recorded) = recorded else {
        return CheckpointIdentity::CommitUnrecorded {
            file: file.to_string(),
        };
    };
    let Some(at) = recorded.get("at").and_then(Json::as_u64) else {
        return CheckpointIdentity::Ok;
    };
    let moved = |found: String| CheckpointIdentity::CommitMoved {
        file: file.to_string(),
        pos,
        recorded: recorded.to_string(),
        found,
    };
    let event = match found {
        Err(EventUnread::FileAbsent) => return CheckpointIdentity::Ok,
        Err(EventUnread::Unreadable(why)) => return moved(why),
        Ok(None) => return moved("no event".to_string()),
        Ok(Some(event)) => event,
    };
    let same = event.pos == at
        && event.end == pos
        && match (
            recorded.get("xid").and_then(Json::as_u64),
            recorded.get("query").and_then(Json::as_str),
        ) {
            (Some(xid), _) => event.kind == "Xid" && event.info.contains(&format!("xid={xid} ")),
            (None, Some(query)) => event.kind == "Query" && event.info == query,
            (None, None) => false,
        };
    if same {
        CheckpointIdentity::Ok
    } else {
        moved(format!(
            "{} at {}..{}: {}",
            event.kind, event.pos, event.end, event.info
        ))
    }
}

/// The outcome of [`MysqlChangeStream::checkpoint_identity_verdict`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CheckpointIdentity {
    /// Same server, and any recorded GTID set is still present.
    Ok,
    /// The checkpoint predates identity recording.
    Unverifiable,
    /// Written by a DIFFERENT server.
    ForeignServer { checkpoint: String, server: String },
    /// Same server, but the transactions the checkpoint names are gone.
    GtidNotContained { checkpoint: String, server: String },
    /// Same server, but the server gave no containment answer for a non-empty GTID set.
    GtidUnanswered,
    /// The checkpoint predates commit fingerprints, so a renumbered binlog cannot be ruled out.
    CommitUnrecorded { file: String },
    /// The commit the checkpoint ends at is no longer the event at that offset of `file`.
    CommitMoved {
        file: String,
        pos: u64,
        recorded: String,
        found: String,
    },
    /// The file the checkpoint names was started at another time than the server's file of that name.
    FileReplaced {
        file: String,
        recorded: u32,
        found: u32,
    },
}

impl CheckpointIdentity {
    /// The refusal text, or `None` when the resume may proceed.
    pub(crate) fn refusal(&self) -> Option<String> {
        match self {
            Self::Ok
            | Self::Unverifiable
            | Self::GtidUnanswered
            | Self::CommitUnrecorded { .. } => None,
            Self::CommitMoved {
                file,
                pos,
                recorded,
                found,
            } => Some(format!(
                "mysql cdc: the checkpoint resumes at `{file}:{pos}` after the commit {recorded}, \
                 but the server holds {found} there — `{file}` is a different file of the same \
                 name, which is what a `RESET MASTER` leaves once the numbering reaches the \
                 checkpoint's file again. Resuming would skip whatever the new file holds before \
                 that offset, silently."
            )),
            Self::FileReplaced {
                file,
                recorded,
                found,
            } => Some(format!(
                "mysql cdc: the checkpoint resumes in `{file}`, which the server started at Unix \
                 time {recorded}, but the server's `{file}` was started at {found} — it is a \
                 different file of the same name, which is what a `RESET MASTER` leaves once the \
                 numbering reaches the checkpoint's file again. Resuming would skip whatever the \
                 new file holds before that offset, silently."
            )),
            Self::ForeignServer { checkpoint, server } => Some(format!(
                "mysql cdc: this checkpoint was written by server `{checkpoint}` and \
                 the connection is to `{server}`. Binlog coordinates are per-server: \
                 resuming would start at an arbitrary point in a DIFFERENT binlog, \
                 capturing whatever is there and skipping whatever was between — \
                 silently, in both directions. If the source genuinely moved \
                 (a failover, a restore), the old coordinates cannot be carried over."
            )),
            Self::GtidNotContained { checkpoint, server } => Some(format!(
                "mysql cdc: the checkpoint's GTID set `{checkpoint}` is not contained \
                 in the server's executed set `{server}` — the same server no longer \
                 has those transactions, which is what a `RESET MASTER` or a rebuild \
                 leaves behind. The coordinates address a binlog that no longer \
                 exists."
            )),
        }
    }

    /// The shared verdict this outcome enforces.
    pub(crate) fn verdict(&self) -> IdentityVerdict {
        match (self.refusal(), self.warning()) {
            (Some(why), _) => IdentityVerdict::Foreign(why),
            (None, Some(warn)) => IdentityVerdict::Unverifiable(warn),
            (None, None) => IdentityVerdict::Ok,
        }
    }

    /// What to WARN about when the resume proceeds but could not be verified.
    pub(crate) fn warning(&self) -> Option<String> {
        match self {
            Self::Unverifiable => Some(format!(
                "mysql cdc: this checkpoint carries no server identity, so rivet cannot \
                 confirm it belongs to the server it is resuming against. It was written \
                 before rivet recorded one. Binlog coordinates are per-server — if this \
                 config has ever been pointed at a different host, do not trust the resume. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )),
            Self::GtidUnanswered => Some(
                "mysql cdc: the server gave no answer to GTID_SUBSET for this checkpoint's \
                 GTID set, so a RESET MASTER since it was written cannot be ruled out; \
                 resuming on the server uuid alone."
                    .to_string(),
            ),
            Self::CommitUnrecorded { file } => Some(format!(
                "mysql cdc: this checkpoint records no commit fingerprint (it was written before \
                 rivet recorded one), so a `RESET MASTER` that renumbered the binlog back to \
                 `{file}` cannot be ruled out; resuming on the coordinates alone."
            )),
            Self::Ok
            | Self::ForeignServer { .. }
            | Self::GtidNotContained { .. }
            | Self::CommitMoved { .. }
            | Self::FileReplaced { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::identity::{
        BinlogEventAt, CheckpointIdentity, EventUnread, commit_verdict,
    };
    use crate::source::cdc::checkpoint_identity::IdentityVerdict;
    use serde_json::json;

    /// The identity, the containment of a GTID set and the event at a commit are what the server answers.
    #[test]
    fn the_identity_the_gtid_check_and_the_commit_event_are_the_servers_answers() {
        use crate::mysql::fake_server::{preparing, scripted};
        let conn = |url: String| crate::mysql::dial_conn(&url, None).unwrap();
        let mut c = conn(scripted(&[
            ("@@server_uuid", Ok(&["u-1"])),
            ("@@gtid_executed", Ok(&["u-1:1-5"])),
        ]));
        let identity = crate::mysql::cdc_server::server_identity(&mut c).unwrap();
        assert_eq!(identity, ("u-1".to_string(), "u-1:1-5".to_string()));

        for (said, contained) in [("1", true), ("0", false)] {
            let mut c = conn(preparing(2, said));
            let mut ask = |set| crate::mysql::cdc_server::gtid_is_contained(&mut c, set, "u-1:1-5");
            assert_eq!(ask("u-1:1-3").unwrap(), Some(contained));
            assert_eq!(ask("").unwrap(), None);
        }

        let mut c = conn(scripted(&[(
            "SHOW BINLOG EVENTS IN 'b.1' FROM 120 LIMIT 1",
            Ok(&["b.1", "120", "Xid", "1", "151", "COMMIT /* xid=9 */"]),
        )]));
        let commit = serde_json::json!({ "at": 120 });
        let mut at = |commit| crate::mysql::cdc_server::event_at(&mut c, "b.1", commit).unwrap();
        assert_eq!(
            at(Some(&commit)),
            Ok(Some(BinlogEventAt {
                pos: 120,
                kind: "Xid".to_string(),
                end: 151,
                info: "COMMIT /* xid=9 */".to_string(),
            }))
        );
        assert_eq!(at(None), Ok(None));
    }

    #[test]
    fn every_identity_refusal_names_the_anchor_before_the_snapshot() {
        for v in [
            CheckpointIdentity::ForeignServer {
                checkpoint: "a".into(),
                server: "b".into(),
            },
            CheckpointIdentity::GtidNotContained {
                checkpoint: "a:1-5".into(),
                server: "a:1-2".into(),
            },
        ] {
            let err = v.verdict().enforce().expect_err("refuses");
            assert_eq!(crate::error::classify_exit(&err), 5, "{v:?}: {err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
            );
            let why = err.to_string();
            assert!(
                why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "{v:?}: {why}"
            );
        }
        assert_eq!(CheckpointIdentity::Ok.verdict(), IdentityVerdict::Ok);
        assert!(matches!(
            CheckpointIdentity::Unverifiable.verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("per-server")
        ));
    }

    /// An Xid event as `SHOW BINLOG EVENTS` renders it.
    fn xid(pos: u64, end: u64, xid: u64) -> Result<Option<BinlogEventAt>, EventUnread> {
        Ok(Some(BinlogEventAt {
            pos,
            kind: "Xid".into(),
            end,
            info: format!("COMMIT /* xid={xid} */"),
        }))
    }

    /// The fingerprint passes only where the same commit still ends at the checkpoint.
    #[test]
    fn a_resume_passes_only_where_the_recorded_commit_still_ends_at_the_checkpoint() {
        let rec = json!({"at": 457, "xid": 39});
        assert_eq!(
            commit_verdict("binlog.000005", 488, Some(&rec), xid(457, 488, 39)),
            CheckpointIdentity::Ok
        );
        for (found, why) in [
            (xid(457, 488, 3903), "another transaction"),
            (xid(457, 512, 39), "an event of another size"),
            (xid(400, 488, 39), "an event at another start"),
            (Ok(None), "no event"),
            (
                Err(EventUnread::of(
                    "ERROR 1220: Error reading Log_event at position 457".into(),
                )),
                "an unreadable offset",
            ),
            (xid(457, 488, 390), "an xid that only shares a prefix"),
        ] {
            assert!(
                matches!(
                    commit_verdict("binlog.000005", 488, Some(&rec), found),
                    CheckpointIdentity::CommitMoved { .. }
                ),
                "{why}"
            );
        }
    }

    /// A Query `COMMIT` is matched by its text, and a missing file is left to the dump's log-gap refusal.
    #[test]
    fn a_query_commit_matches_by_text_and_a_missing_file_is_the_log_gap() {
        let rec = json!({"at": 900, "query": "COMMIT"});
        let query = |info: &str| {
            Ok(Some(BinlogEventAt {
                pos: 900,
                kind: "Query".into(),
                end: 950,
                info: info.into(),
            }))
        };
        assert_eq!(
            commit_verdict("b.1", 950, Some(&rec), query("COMMIT")),
            CheckpointIdentity::Ok
        );
        assert!(matches!(
            commit_verdict("b.1", 950, Some(&rec), query("BEGIN")),
            CheckpointIdentity::CommitMoved { .. }
        ));
        assert_eq!(
            commit_verdict(
                "b.1",
                950,
                Some(&rec),
                Err(EventUnread::of(
                    "ERROR 1220: Could not find target log".into()
                ))
            ),
            CheckpointIdentity::Ok
        );
    }

    /// An anchor records no commit and passes; a checkpoint from before fingerprints warns.
    #[test]
    fn an_old_checkpoint_warns_and_a_moved_commit_refuses_with_exit_5() {
        assert_eq!(
            commit_verdict("b.1", 4, Some(&serde_json::Value::Null), Ok(None)),
            CheckpointIdentity::Ok
        );
        assert!(matches!(
            commit_verdict("b.1", 4, None, Ok(None)).verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("records no commit fingerprint") && w.contains("`b.1`")
        ));
        let moved = commit_verdict(
            "binlog.000005",
            488,
            Some(&json!({"at": 457, "xid": 39})),
            xid(457, 488, 3903),
        );
        let err = moved.verdict().enforce().expect_err("refuses");
        assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
        );
        let why = err.to_string();
        assert!(
            why.contains("binlog.000005:488") && why.contains("xid=3903"),
            "{why}"
        );
        assert!(
            why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{why}"
        );
    }
}
