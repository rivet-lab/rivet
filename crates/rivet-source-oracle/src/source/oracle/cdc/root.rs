//! The session in the root container: the rights it needs, the identity it reads and the frontier it pins.

use crate::error::Result;
use crate::source::oracle;
use crate::source::oracle::Ora;
use crate::source::oracle::cdc::position::{OraIdentity, Scns};
use crate::source::oracle::cdc::query::{rows, scalar, scn};
use oracledb::Connection;

/// What an Oracle change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const ORACLE_CDC_HINT: &str = "if this is a permissions/setup error: Oracle CDC mines redo with LogMiner from CDB$ROOT — the URL names the pluggable database's service, the user is a COMMON user (C##…) granted CREATE SESSION, SET CONTAINER, LOGMINING, EXECUTE_CATALOG_ROLE and SELECT on V_$DATABASE, V_$ARCHIVED_LOG, V_$LOG, V_$LOGFILE, V_$LOGMNR_CONTENTS, V_$LOGMNR_LOGS, V_$TRANSACTION, V_$PDB_INCARNATION with CONTAINER=ALL, plus SELECT on the captured tables — see the 'Oracle — LogMiner' section of docs/reference/cdc.md";

/// The SCN the current incarnation of the connected PDB was opened at; `None` without the grant.
fn pdb_incarnation(conn: &Connection) -> Result<Option<String>> {
    none_when_denied(scalar(
        conn,
        "SELECT TO_CHAR(MAX(end_resetlogs_scn)) FROM v$pdb_incarnation \
          WHERE status = 'CURRENT' AND con_id = SYS_CONTEXT('USERENV','CON_ID')",
    ))
}

/// `read`, with a view the account may not read as `None`; any other failure stays one.
fn none_when_denied(read: Result<Option<String>>) -> Result<Option<String>> {
    match read {
        Err(e) if oracle::privilege_denied(&e) => Ok(None),
        other => other,
    }
}

/// Switch a session of the pluggable database `con_name` to the root; a database without containers has none.
fn enter_the_root(conn: &Connection, con_name: &str) -> Result<()> {
    if con_name.is_empty() {
        return Ok(());
    }
    let switched = conn.execute("ALTER SESSION SET CONTAINER = CDB$ROOT", &[]);
    switched.map(drop).ora().map_err(|e| {
        denied_log(e, |e| {
            e.context(crate::source::cdc::Step(
                "oracle cdc: the capture user must be a COMMON user (C##…) with SET \
                 CONTAINER, LOGMINING and EXECUTE_CATALOG_ROLE granted CONTAINER=ALL"
                    .to_string(),
            ))
        })
    })
}

/// `e` as the refusal of an unreadable log when the server denied a right, `otherwise` of it when it did not.
fn denied_log(
    e: anyhow::Error,
    otherwise: impl FnOnce(anyhow::Error) -> anyhow::Error,
) -> anyhow::Error {
    if crate::source::oracle::privilege_denied(&e) {
        crate::source::cdc::log_unreadable("oracle", &format!("{e:#}"), ORACLE_CDC_HINT)
    } else {
        otherwise(e)
    }
}

/// Switch to the root and read the database identity; refuse a source that cannot be mined.
pub(super) fn root_identity(
    conn: &Connection,
    con_name: String,
    con_dbid: String,
) -> Result<OraIdentity> {
    let mut incarnation = None;
    if !con_name.is_empty() {
        incarnation = pdb_incarnation(conn)?;
        enter_the_root(conn, &con_name)?;
    }
    refuse_an_unreadable_log(conn)?;
    let r = rows(
        conn,
        "SELECT TO_CHAR(dbid), db_unique_name, TO_CHAR(resetlogs_change#), log_mode, \
                supplemental_log_data_min FROM v$database",
    )?;
    let r = r.into_iter().next().unwrap_or_default();
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    refuse_unminable_database(&cell(3), &cell(4))?;
    Ok(OraIdentity {
        dbid: cell(0),
        db_unique_name: cell(1),
        resetlogs: cell(2),
        con_name,
        con_dbid,
        pdb_incarnation: incarnation,
    })
}

/// Refuse a database LogMiner cannot capture from: not in ARCHIVELOG mode, or without minimal supplemental logging.
fn refuse_unminable_database(log_mode: &str, supplemental: &str) -> Result<()> {
    if log_mode != "ARCHIVELOG" {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: the database runs in {} mode; LogMiner capture needs ARCHIVELOG so redo \
         survives a log switch. As SYSDBA: SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE \
         ARCHIVELOG; ALTER DATABASE OPEN;",
            log_mode
        )
    }
    if supplemental != "YES" && supplemental != "IMPLICIT" {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: minimal supplemental logging is off, so LogMiner cannot decode DML. As a \
         DBA in CDB$ROOT: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA; (redo written before it \
         stays undecodable)"
        )
    }
    Ok(())
}

/// The oldest open transaction's start SCN (or the current SCN), read in the capture's OWN container.
pub(super) fn low_water_here(conn: &Connection) -> Result<u64> {
    let r = rows(
        conn,
        "SELECT TO_CHAR(d.current_scn), TO_CHAR(t.start_scn) \
           FROM v$database d LEFT JOIN v$transaction t ON 1 = 1",
    )
    .map_err(|e| denied_log(e, |e| e))?;
    let parse = |c: &Option<String>| c.as_deref().and_then(|s| s.parse::<u64>().ok());
    let current = r.first().and_then(|r| r.first().and_then(parse));
    let starts: Option<Vec<u64>> = r
        .iter()
        .filter_map(|r| r.get(1).cloned().flatten())
        .map(|s| s.parse().ok())
        .collect();
    current
        .zip(starts)
        .map(|(current, starts)| low_water_of(current, &starts))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "oracle cdc: could not read the low-water SCN".to_string(),
            )
        })
}

/// The oldest open transaction's start SCN, or `current`.
pub(super) fn low_water_of(current: u64, starts: &[u64]) -> u64 {
    starts
        .iter()
        .copied()
        .filter(|&s| s != 0)
        .fold(current, u64::min)
}

/// Commit an empty transaction and wait for the log writer, so every commit up to now is in the redo files LogMiner reads.
fn flush_redo(conn: &Connection) -> Result<()> {
    conn.execute(
        "DECLARE id VARCHAR2(200); BEGIN id := DBMS_TRANSACTION.LOCAL_TRANSACTION_ID(TRUE); \
         COMMIT WRITE IMMEDIATE WAIT; END;",
        &[],
    )
    .ora()
    .map(drop)
    .map_err(|e| {
        e.context(crate::source::cdc::Step(
            "oracle cdc: could not make the server write its redo to disk before mining; without \
             that, commits still in memory would be skipped"
                .to_string(),
        ))
    })
}

/// `(low_water, bound)`: the low-water mark read first (in the PDB), then the current SCN.
pub(super) fn pin_frontier(conn: &Connection, low_water: u64) -> Result<Scns> {
    let commit_scn = scn(conn, "SELECT TO_CHAR(current_scn) FROM v$database")?;
    flush_redo(conn)?;
    Ok(Scns {
        low_water,
        commit_scn,
    })
}

/// Ends the LogMiner session of the connection.
const END_LOGMNR: &str = "BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;";

/// Ends the LogMiner session, when one is open.
pub(super) fn end_mining(conn: &Connection) {
    crate::error::best_effort(
        "oracle: ending the LogMiner session",
        conn.execute(END_LOGMNR, &[]),
    );
}

/// What the capture reads in the root, as the catalog names it; the login needs a right on each.
const MINED_WITH: [&str; 8] = [
    "DBMS_LOGMNR",
    "V_$ARCHIVED_LOG",
    "V_$DATABASE",
    "V_$LOG",
    "V_$LOGFILE",
    "V_$LOGMNR_CONTENTS",
    "V_$LOGMNR_LOGS",
    "V_$TRANSACTION",
];

/// What `held` (the objects the login may use and its LOGMINING privilege) lacks to mine the redo.
fn rights_missing(held: &[String]) -> Vec<&'static str> {
    let needed = MINED_WITH.into_iter().chain(["LOGMINING"]);
    needed.filter(|n| !held.iter().any(|h| h == n)).collect()
}

/// A block the server compiles only for a login with a right on each of [`MINED_WITH`], and that ends well only when it holds LOGMINING; it reads and calls none of them.
fn mining_probe() -> String {
    let views: Vec<String> = MINED_WITH
        .iter()
        .filter(|n| n.starts_with("V_$"))
        .map(|n| format!("SYS.{n}"))
        .collect();
    format!(
        "DECLARE n NUMBER; BEGIN \
           SELECT 1 INTO n FROM session_privs WHERE privilege = 'LOGMINING'; \
           IF FALSE THEN SYS.DBMS_LOGMNR.END_LOGMNR; SELECT COUNT(*) INTO n FROM {}; END IF; \
         END;",
        views.join(", ")
    )
}

/// Refuse a login that may not mine in the root, where the session is; its rights are listed only when the probe fails, because the list costs the server far more.
fn refuse_an_unreadable_log(conn: &Connection) -> Result<()> {
    if conn.execute(&mining_probe(), &[]).is_ok() {
        return Ok(());
    }
    let named = MINED_WITH.map(|n| format!("'{n}'")).join(", ");
    let held = rows(
        conn,
        &format!(
            "SELECT object_name FROM all_objects \
              WHERE owner = 'SYS' AND object_type IN ('VIEW', 'PACKAGE') AND object_name IN ({named}) \
             UNION SELECT privilege FROM session_privs WHERE privilege = 'LOGMINING'"
        ),
    )?;
    let held: Vec<String> = held.into_iter().flatten().flatten().collect();
    let missing = rights_missing(&held);
    if missing.is_empty() {
        return Ok(());
    }
    Err(crate::source::cdc::log_unreadable(
        "oracle",
        &format!("in CDB$ROOT it lacks {}", missing.join(", ")),
        ORACLE_CDC_HINT,
    ))
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::{Position, assert_setup_hint, with_setup_hint};
    use crate::source::oracle;
    use crate::source::oracle::cdc::logs::log_set_changed_error;
    use crate::source::oracle::cdc::position::Scns;
    use crate::source::oracle::cdc::query::named_container;
    use crate::source::oracle::cdc::root::{
        MINED_WITH, ORACLE_CDC_HINT, mining_probe, none_when_denied, refuse_unminable_database,
        rights_missing,
    };
    use crate::source::oracle::cdc::test_support::code_of;

    /// Each right the capture mines with is missed by its own name, and a login that holds them all lacks nothing.
    #[test]
    fn a_login_lacks_exactly_the_rights_it_does_not_hold() {
        let all: Vec<String> = MINED_WITH
            .into_iter()
            .chain(["LOGMINING"])
            .map(String::from)
            .collect();
        assert!(rights_missing(&all).is_empty());
        for gone in &all {
            let held: Vec<String> = all.iter().filter(|h| *h != gone).cloned().collect();
            assert_eq!(rights_missing(&held), [gone]);
        }
    }

    /// The probe names every object the capture mines with, so a right that is missing fails it.
    #[test]
    fn the_probe_names_every_object_the_capture_mines_with() {
        let probe = mining_probe();
        for name in MINED_WITH {
            assert!(probe.contains(&format!("SYS.{name}")), "{name}: {probe}");
        }
        assert!(probe.contains("privilege = 'LOGMINING'"), "{probe}");
    }

    /// A 0.30 checkpoint with low-water 0 is refused as such, with the anchor-first remedy, never as LOST.
    #[test]
    fn a_low_water_of_zero_is_refused_as_a_release_defect_not_as_lost_changes() {
        let pos = Position::new(serde_json::json!({"low_water": "0", "commit_scn": "9"}));
        let err = Scns::from_position(&pos, "ck").unwrap_err().to_string();
        assert!(err.contains("records a low-water SCN of 0"), "{err}");
        assert!(err.contains("no change was lost to log retention"), "{err}");
        assert!(!err.contains("LOST"), "{err}");
        assert!(
            err.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{err}"
        );
        let one = Position::new(serde_json::json!({"low_water": "1", "commit_scn": "9"}));
        assert_eq!(
            Scns::from_position(&one, "ck").unwrap(),
            Scns {
                low_water: 1,
                commit_scn: 9
            }
        );
    }

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(ORACLE_CDC_HINT);
    }

    /// A pluggable database is named, a database without containers is not, and the root is refused.
    #[test]
    fn the_root_is_refused_and_a_database_without_containers_has_no_name() {
        let of = |id: &str| named_container(id.into(), "PDB".into(), "77".into());
        let named = |id: &str, name: &str, dbid: &str| (id.into(), name.into(), dbid.into());
        assert_eq!(of("3").unwrap(), named("3", "PDB", "77"));
        assert_eq!(of("0").unwrap(), named("0", "", ""));
        let root = of("1").expect_err("the root holds no captured table");
        assert_eq!(code_of(&root), Some("RIVET_SOURCE_CDC_PREREQUISITE"));
    }

    /// Only a denied view means "no incarnation"; a read that failed is not taken for one.
    #[test]
    fn an_incarnation_is_absent_only_when_its_view_is_denied() {
        let read = |e: anyhow::Error| none_when_denied(Err(e));
        assert_eq!(
            none_when_denied(Ok(Some("7".into()))).unwrap(),
            Some("7".into())
        );
        let said = |number, text: &str| oracle::driver_failure(text.into(), Some(number));
        let denied = read(said(1031, "ORA-01031: insufficient privileges"));
        assert_eq!(denied.unwrap(), None);
        assert!(read(said(3113, "ORA-03113: end-of-file")).is_err());
    }

    /// LogMiner needs ARCHIVELOG and minimal supplemental logging, which `ALL COLUMNS` logging implies.
    #[test]
    fn a_database_logminer_cannot_read_is_refused() {
        let vet = refuse_unminable_database;
        vet("ARCHIVELOG", "YES").unwrap();
        vet("ARCHIVELOG", "IMPLICIT").unwrap();
        for (mode, supplemental, said) in [
            ("NOARCHIVELOG", "YES", "runs in NOARCHIVELOG mode"),
            ("ARCHIVELOG", "NO", "minimal supplemental logging is off"),
        ] {
            let err = vet(mode, supplemental).expect_err(said);
            assert_eq!(code_of(&err), Some("RIVET_SOURCE_CDC_PREREQUISITE"));
            assert!(format!("{err:#}").contains(said), "{err:#}");
        }
    }

    /// A redo log that kept changing under LogMiner reaches the operator as that, never as a grants problem.
    #[test]
    fn an_oracle_log_set_change_does_not_get_the_setup_hint() {
        let driver = || {
            oracle::driver_failure(
                "ORA-01368: Redo log file header mismatch".into(),
                Some(1368),
            )
        };
        let shown = format!(
            "{:#}",
            with_setup_hint(log_set_changed_error(driver()), ORACLE_CDC_HINT)
        );
        assert!(
            shown.starts_with("oracle cdc: the redo log changed under LogMiner"),
            "{shown}"
        );
        assert!(
            format!("{:#}", with_setup_hint(driver(), ORACLE_CDC_HINT))
                .starts_with("if this is a permissions/setup error"),
            "the bare driver error is what got the hint before the wrap"
        );
    }
}
