//! Which added columns hold a value in rows the binlog has no event for.

use mysql::prelude::Queryable as _;

use crate::error::Result;
use crate::sql::dialect::SqlEngine;
use crate::sql::{TableName, quote_ident};

/// `ER_NO_DEFAULT_FOR_FIELD`: the server's answer to `DEFAULT(c)` of a column whose default was dropped.
const NO_DEFAULT_FOR_FIELD: u16 = 1364;

/// The columns among `added` of `table` that are NOT NULL, generated or have a default now, or had one that was dropped.
pub(super) fn filled_without_a_change(
    conn: &mut mysql::Conn,
    table: TableName<'_>,
    added: &[String],
) -> Result<Vec<String>> {
    let (schema, name) = table.schema_and_name();
    let plain: Vec<String> = conn.exec(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ? \
           AND IS_NULLABLE = 'YES' AND COLUMN_DEFAULT IS NULL AND EXTRA NOT LIKE '%GENERATED%'",
        (schema, name),
    )?;
    let mut filled = Vec::new();
    for column in added {
        if !plain.contains(column) || default_was_dropped(conn, table, column)? {
            filled.push(column.clone());
        }
    }
    Ok(filled)
}

/// Whether the default of a nullable `column` was dropped; one that never had a default answers NULL.
fn default_was_dropped(conn: &mut mysql::Conn, table: TableName<'_>, column: &str) -> Result<bool> {
    let column = quote_ident(SqlEngine::Mysql, column);
    let asked = format!(
        "SELECT DEFAULT({column}) FROM {} LIMIT 0",
        table.as_written()
    );
    match conn.query_drop(asked) {
        Ok(()) => Ok(false),
        Err(mysql::Error::MySqlError(e)) if e.code == NO_DEFAULT_FOR_FIELD => Ok(true),
        Err(e) => Err(e.into()),
    }
}
