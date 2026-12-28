//! The small questions the reader asks the server, and how their answers are read.

use crate::error::Result;
use crate::source::oracle::{Ora, TextRows, text_rows};
use oracledb::Connection;

pub(super) fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The first column of `sql`'s first row as text.
pub(super) fn scalar(conn: &Connection, sql: &str) -> Result<Option<String>> {
    let row = conn.query(sql, &[]).ora()?.next().transpose().ora()?;
    row.map(|r| r.get::<Option<String>>(0).ora())
        .transpose()
        .map(Option::flatten)
}

/// Every row of `sql`, each cell as text.
pub(super) fn rows(conn: &Connection, sql: &str) -> Result<TextRows> {
    text_rows(conn.query(sql, &[]).ora()?)
}

pub(super) fn scn(conn: &Connection, sql: &str) -> Result<u64> {
    scalar(conn, sql)?
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("oracle cdc: could not read an SCN from `{sql}`"),
            )
        })
}

/// The connection's container: `(CON_ID, name, DBID)`, name and DBID empty on a non-CDB.
pub(super) fn container(conn: &Connection) -> Result<(String, String, String)> {
    let r = rows(
        conn,
        "SELECT SYS_CONTEXT('USERENV','CON_ID'), SYS_CONTEXT('USERENV','CON_NAME'), \
                SYS_CONTEXT('USERENV','CON_DBID') FROM dual",
    )?;
    let r = r.into_iter().next().unwrap_or_default();
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    named_container(cell(0), cell(1), cell(2))
}

/// What [`container`] answers for the session's `CON_ID`, `CON_NAME` and `CON_DBID`; the root itself is refused.
pub(super) fn named_container(
    id: String,
    name: String,
    dbid: String,
) -> Result<(String, String, String)> {
    match id.as_str() {
        "0" => Ok((id, String::new(), String::new())),
        "1" => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: the URL connects to CDB$ROOT — point it at the pluggable database \
             that holds the tables (its service name); rivet switches to the root to mine"
        ),
        _ => Ok((id, name, dbid)),
    }
}
