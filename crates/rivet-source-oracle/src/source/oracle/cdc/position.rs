//! The position of the stream in the redo, and whether a stored one still belongs to the database it is resumed on.

use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::cdc::PositionStore;
use crate::source::cdc::checkpoint_identity::IdentityVerdict;

/// The database a checkpoint belongs to; the container fields are empty on a non-CDB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OraIdentity {
    pub(crate) dbid: String,
    pub(crate) db_unique_name: String,
    pub(crate) resetlogs: String,
    pub(crate) con_name: String,
    pub(crate) con_dbid: String,
    /// Where the PDB's own incarnation starts; `None` when the account may not read it.
    pub(crate) pdb_incarnation: Option<String>,
}

impl OraIdentity {
    fn from_position(pos: &Position) -> Option<Self> {
        let get = |k: &str| pos.0.get(k)?.as_str().map(str::to_string);
        Some(Self {
            dbid: get("dbid")?,
            db_unique_name: get("db_unique_name").unwrap_or_default(),
            resetlogs: get("resetlogs_change")?,
            con_name: get("con_name").unwrap_or_default(),
            con_dbid: get("con_dbid").unwrap_or_default(),
            pdb_incarnation: get("pdb_incarnation"),
        })
    }

    /// Why a rewind of this pluggable database goes unseen, and the grant that shows it; `None` when it is seen.
    pub(super) fn rewind_unseen(&self) -> Option<String> {
        (!self.con_name.is_empty() && self.pdb_incarnation.is_none()).then(|| {
            format!(
                "oracle cdc: this account cannot read V$PDB_INCARNATION, so rivet cannot see a \
                 flashback or point-in-time recovery of the pluggable database {}, after which \
                 the destination keeps changes the database no longer has. As SYSDBA in \
                 CDB$ROOT: GRANT SELECT ON v_$pdb_incarnation TO the capture user CONTAINER = ALL",
                self.con_name
            )
        })
    }
}

/// Judge a resume: a checkpoint from another database, incarnation or PDB is foreign.
pub(crate) fn identity_verdict(
    checkpoint: Option<&OraIdentity>,
    server: &OraIdentity,
) -> IdentityVerdict {
    let Some(c) = checkpoint else {
        return IdentityVerdict::Unverifiable(
            "oracle cdc: this checkpoint records no database identity, so rivet cannot confirm \
             it belongs to this database"
                .into(),
        );
    };
    if c.dbid != server.dbid {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: this checkpoint was written against another database (DBID {} / {}, \
             this one is {} / {}). An SCN means nothing outside the database that issued it: \
             resuming would start at an arbitrary point and skip changes silently.",
            c.dbid, c.db_unique_name, server.dbid, server.db_unique_name
        ));
    }
    if c.resetlogs != server.resetlogs {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: the database was opened RESETLOGS since this checkpoint was written \
             (incarnation SCN {} is now {}). Its redo history was rewound, so changes the \
             checkpoint covers may no longer exist while the destination still holds them.",
            c.resetlogs, server.resetlogs
        ));
    }
    if c.con_dbid != server.con_dbid {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: this checkpoint belongs to another pluggable database ({} DBID {}, \
             the connection's is {} DBID {}).",
            c.con_name, c.con_dbid, server.con_name, server.con_dbid
        ));
    }
    if let Some(why) = server.rewind_unseen() {
        return IdentityVerdict::Unverifiable(why);
    }
    match (&c.pdb_incarnation, &server.pdb_incarnation) {
        (Some(was), Some(now)) if was != now => IdentityVerdict::Foreign(format!(
            "oracle cdc: the pluggable database {} was rewound (flashback or point-in-time \
             recovery) since this checkpoint was written (incarnation SCN {was} is now {now}). \
             The destination may hold changes the database no longer has.",
            server.con_name
        )),
        (None, Some(_)) => IdentityVerdict::Unverifiable(format!(
            "oracle cdc: this checkpoint does not record the incarnation of the pluggable \
             database {}, so this run cannot tell whether it was rewound since; the next \
             checkpoint records it",
            server.con_name
        )),
        _ => IdentityVerdict::Ok,
    }
}

/// A resume position: mine from `low_water`, deliver only commits after `commit_scn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scns {
    pub(crate) low_water: u64,
    pub(crate) commit_scn: u64,
}

impl Scns {
    /// Read from a checkpoint; a file that parses but lacks either SCN is refused, never treated as absent.
    pub(crate) fn from_position(pos: &Position, path: &str) -> Result<Self> {
        let get = |k: &str| {
            pos.0
                .get(k)
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
        };
        let hollow = seeded!("cdc-hollow-checkpoint-read-as-absent", Some(1), None);
        match (get("low_water").or(hollow), get("commit_scn").or(hollow)) {
            (Some(0), Some(_)) => Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
                format!(
                    "oracle cdc: checkpoint '{path}' records a low-water SCN of 0. A rivet release \
                 up to 0.30 wrote that when it read a transaction whose START_SCN was not \
                 assigned yet: it is not a redo position, and no change was lost to log \
                 retention. The true low-water is unknown, so resuming from any other SCN could \
                 skip a long transaction's early changes. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            )),
            (Some(low_water), Some(commit_scn)) if low_water <= commit_scn => Ok(Self {
                low_water,
                commit_scn,
            }),
            _ => Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
                format!(
                    "oracle cdc: checkpoint '{path}' parses but carries no valid `low_water` / \
                 `commit_scn` pair — refusing to treat it as absent, which would re-anchor at \
                 the current SCN and skip everything since. Restore it, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            )),
        }
    }

    /// What an event carries as `__pos`: the two SCNs only.
    pub(super) fn position(self) -> Position {
        Position::new(serde_json::json!({
            "low_water": self.low_water.to_string(),
            "commit_scn": self.commit_scn.to_string(),
        }))
    }
}

/// `position` with the database identity added, as a checkpoint records it.
pub(super) fn with_identity(position: &Position, id: &OraIdentity) -> Position {
    let mut v = position.json().clone();
    if let Some(o) = v.as_object_mut() {
        o.insert("dbid".into(), id.dbid.clone().into());
        o.insert("db_unique_name".into(), id.db_unique_name.clone().into());
        o.insert("resetlogs_change".into(), id.resetlogs.clone().into());
        o.insert("con_name".into(), id.con_name.clone().into());
        o.insert("con_dbid".into(), id.con_dbid.clone().into());
        if let Some(at) = &id.pdb_incarnation {
            o.insert("pdb_incarnation".into(), at.clone().into());
        }
    }
    Position::new(v)
}

/// Whether an idle or fully acknowledged drain may move the checkpoint to the open-time frontier.
pub(crate) fn frontier_is_due(
    exhausted: bool,
    outstanding: bool,
    frontier: Scns,
    from: Scns,
) -> bool {
    exhausted && !outstanding && frontier.commit_scn > from.commit_scn
}

/// Where the checkpoint `pos` of `path` resumes, refused when it is of another database.
pub(super) fn resumed_from(
    pos: &Position,
    kept: &dyn PositionStore,
    identity: &OraIdentity,
) -> Result<Scns> {
    identity_verdict(OraIdentity::from_position(pos).as_ref(), identity).enforce()?;
    Scns::from_position(pos, &kept.place())
}

/// Whether a kept position is a usable resume position (doctor's check).
pub(crate) fn checkpoint_problem(pos: &Position, path: &str) -> Option<String> {
    Scns::from_position(pos, path).err().map(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::Position;
    use crate::source::cdc::checkpoint_identity::IdentityVerdict;
    use crate::source::oracle::cdc::position::{
        OraIdentity, Scns, frontier_is_due, identity_verdict, with_identity,
    };
    use crate::source::oracle::cdc::root::low_water_of;
    use crate::source::oracle::cdc::test_support::id;

    /// A transaction with no start SCN yet (0) never drags the low-water mark to SCN 0.
    #[test]
    fn an_unassigned_start_scn_is_not_scn_zero() {
        assert_eq!(low_water_of(500, &[]), 500);
        assert_eq!(low_water_of(500, &[0]), 500);
        assert_eq!(low_water_of(500, &[0, 420, 0, 450]), 420);
        assert_eq!(low_water_of(500, &[600]), 500);
    }

    #[test]
    fn a_checkpoint_from_another_database_incarnation_or_pdb_is_refused() {
        let server = id("1", "10", "7");
        assert_eq!(
            identity_verdict(Some(&id("1", "10", "7")), &server),
            IdentityVerdict::Ok
        );
        for other in [id("2", "10", "7"), id("1", "11", "7"), id("1", "10", "8")] {
            let e = identity_verdict(Some(&other), &server)
                .enforce()
                .unwrap_err();
            assert_eq!(crate::error::classify_exit(&e), 5, "{e}");
            let e = e.to_string();
            assert!(
                e.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "{e}"
            );
        }
        let at = |scn: Option<&str>| OraIdentity {
            pdb_incarnation: scn.map(str::to_string),
            ..id("1", "10", "7")
        };
        let rewound = identity_verdict(Some(&at(Some("9"))), &server);
        assert!(
            matches!(&rewound, IdentityVerdict::Foreign(why) if why.contains("was rewound")),
            "{rewound:?}"
        );
        for (was, now, needle) in [
            (Some("10"), None, "v_$pdb_incarnation"),
            (None, None, "v_$pdb_incarnation"),
            (None, Some("10"), "does not record the incarnation"),
        ] {
            let v = identity_verdict(Some(&at(was)), &at(now));
            assert!(
                matches!(&v, IdentityVerdict::Unverifiable(why) if why.contains(needle)),
                "{v:?}"
            );
        }
        let non_cdb = OraIdentity {
            con_name: String::new(),
            ..at(None)
        };
        assert_eq!(
            identity_verdict(Some(&non_cdb), &non_cdb),
            IdentityVerdict::Ok
        );
        assert!(matches!(
            identity_verdict(None, &server),
            IdentityVerdict::Unverifiable(_)
        ));
    }

    #[test]
    fn a_checkpoint_round_trips_its_scns_and_identity_and_a_hollow_one_is_refused() {
        let s = Scns {
            low_water: 5,
            commit_scn: 9,
        };
        let pos = with_identity(&s.position(), &id("1", "10", "7"));
        assert_eq!(Scns::from_position(&pos, "ck").unwrap(), s);
        assert_eq!(OraIdentity::from_position(&pos), Some(id("1", "10", "7")));
        let hollow = Position::new(serde_json::json!({"commit_scn": "9"}));
        let err = Scns::from_position(&hollow, "ck").unwrap_err().to_string();
        assert!(
            err.ends_with(&format!(
                "Restore it, or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )),
            "the remedy must be anchor FIRST, then re-snapshot: {err}"
        );
        let inverted = Position::new(serde_json::json!({"low_water": "10", "commit_scn": "9"}));
        assert!(Scns::from_position(&inverted, "ck").is_err());
    }

    #[test]
    fn the_frontier_moves_only_when_drained_acknowledged_and_ahead() {
        let at = |c| Scns {
            low_water: 1,
            commit_scn: c,
        };
        assert!(frontier_is_due(true, false, at(10), at(5)));
        assert!(!frontier_is_due(false, false, at(10), at(5)));
        assert!(!frontier_is_due(true, true, at(10), at(5)));
        assert!(!frontier_is_due(true, false, at(5), at(5)));
    }
}
