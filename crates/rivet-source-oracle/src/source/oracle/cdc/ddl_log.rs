//! The ALTER statements of one table the log holds after a position.

use crate::error::Result;
use crate::source::catalog::ColumnAlter;
use crate::source::cdc::Position;
use crate::source::engine_interface::CdcAnchor;
use crate::source::oracle::cdc::logs::{
    Records, missing_redo, prove_not_reused, register_logs, spend_remine,
};
use crate::source::oracle::cdc::position::{OraIdentity, Scns, resumed_from};
use crate::source::oracle::cdc::query::{container, lit, rows, scalar};
use crate::source::oracle::cdc::root::{end_mining, pin_frontier, root_identity};
use crate::source::oracle::cdc::statement::{commit_is_after, commit_of_sql, ddl_is_after};
use crate::source::oracle::column_alters::alter_of;
use crate::source::oracle::connect;
use crate::sql::TableName;
use oracledb::Connection;

/// What the redo log made of the columns of `table` after the checkpoint of `at`, up to its end now.
pub(in crate::source::oracle) fn logged_alters(
    at: &CdcAnchor<'_>,
    table: TableName<'_>,
) -> Result<Vec<ColumnAlter>> {
    let Some(path) = at.checkpoint else {
        return Ok(Vec::new());
    };
    let Some(saved) = Position::load(path)? else {
        return Ok(Vec::new());
    };
    let conn = connect(at.source.url, at.source.tls)?;
    let (owner, name) = crate::sql::oracle_catalog_preds(table);
    let owner = scalar(&conn, &format!("SELECT {owner} FROM dual"))?.unwrap_or_default();
    let (_, con_name, con_dbid) = container(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    let from = resumed_from(&saved, path, &identity)?;
    let now = pin_frontier(&conn, from.low_water)?;
    if from.commit_scn >= now.commit_scn {
        return Ok(Vec::new());
    }
    let of = format!("SEG_OWNER = {} AND TABLE_NAME = {name}", lit(&owner));
    let mut remines = 0;
    let statements = loop {
        match mined_statements(&conn, &identity, &of, from, now) {
            Ok(found) => break found,
            Err(e) => {
                let wait = spend_remine(&mut remines, e)?;
                end_mining(&conn);
                std::thread::sleep(wait);
            }
        }
    };
    Ok(statements.iter().map(|sql| alter_of(sql)).collect())
}

/// The DDL statements about the table `of` that committed after `from`, in order.
fn mined_statements(
    conn: &Connection,
    identity: &OraIdentity,
    of: &str,
    from: Scns,
    now: Scns,
) -> Result<Vec<String>> {
    let online = register_logs(conn, identity, (from, now), Records::Committed)?;
    let container = match identity.con_name.as_str() {
        "" => String::new(),
        con_name => format!("SRC_CON_NAME = {} AND ", lit(con_name)),
    };
    let mined = rows(
        conn,
        &format!(
            "SELECT OPERATION, INFO, TO_CHAR(COMMIT_SCN), TO_CHAR(SCN), RAWTOHEX(XID), \
                    TO_CHAR(CSF), SQL_REDO FROM V$LOGMNR_CONTENTS \
              WHERE OPERATION = 'MISSING_SCN' OR ({container}OPERATION = 'DDL' AND {of})"
        ),
    )?;
    let mut statements = Vec::new();
    let mut cut = String::new();
    for row in mined {
        let cell = |i: usize| row.get(i).and_then(Option::as_deref);
        if cell(0) == Some("MISSING_SCN") {
            return Err(missing_redo(cell(1).unwrap_or_default()));
        }
        cut.push_str(cell(6).unwrap_or_default());
        if cell(5) == Some("1") {
            continue;
        }
        let statement = std::mem::take(&mut cut);
        let scn = |i: usize| cell(i).and_then(|s| s.parse().ok());
        if committed_after(conn, from.commit_scn, (scn(2), scn(3)), cell(4))? {
            statements.push(statement);
        }
    }
    for file in online {
        prove_not_reused(conn, file)?;
    }
    end_mining(conn);
    Ok(statements)
}

/// Whether a mined DDL with this commit and own SCN committed after the position `after`; Oracle 21c leaves its COMMIT_SCN empty.
pub(super) fn committed_after(
    conn: &Connection,
    after: u64,
    (commit, scn): (Option<u64>, Option<u64>),
    xid: Option<&str>,
) -> Result<bool> {
    if let Some(known) = ddl_is_after(commit, scn, after) {
        return Ok(known);
    }
    let commit = scalar(conn, &commit_of_sql(xid.unwrap_or_default()))?;
    Ok(commit_is_after(commit.as_deref(), after))
}
