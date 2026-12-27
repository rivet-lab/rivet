//! The MySQL server statistics the MCP tools show.

use anyhow::OrCode as _;
use mysql::PooledConn;
use mysql::prelude::*;

use crate::error::{Result, codes};
use crate::source::ServerRows;

/// Dial `url` through the TLS-aware seam; the driver refuses unknown URL parameters, so `sslmode` is read and stripped first.
fn connect(url: &str) -> Result<PooledConn> {
    let (url, tls) = crate::source::url_tls(url);
    crate::mysql::connect_session(&url, tls.as_ref())
}

/// The columns and cells `result` holds, "?" for a value no statistics column has.
fn server_rows<P: Protocol>(mut result: mysql::QueryResult<'_, '_, '_, P>) -> Result<ServerRows> {
    let headers: Vec<String> = result
        .columns()
        .as_ref()
        .iter()
        .map(|c| c.name_str().to_string())
        .collect();
    let row_set = result
        .iter()
        .ok_or_else(|| crate::error::coded(codes::INTERNAL_SOURCE_INVARIANT, "no result set"))?;
    let rows = row_set
        .filter_map(|r| r.ok())
        .map(|row| {
            (0..headers.len())
                .map(|i| match row.as_ref(i) {
                    Some(mysql::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    Some(mysql::Value::Int(n)) => n.to_string(),
                    Some(mysql::Value::UInt(n)) => n.to_string(),
                    Some(mysql::Value::NULL) | None => "NULL".into(),
                    _ => "?".into(),
                })
                .collect()
        })
        .collect();
    Ok(ServerRows { headers, rows })
}

/// The rows of `SHOW PROCESSLIST`.
pub fn processlist(url: &str) -> Result<ServerRows> {
    let mut conn = connect(url)?;
    let result = conn
        .exec_iter("SHOW PROCESSLIST", ())
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    server_rows(result)
}

/// The global status counters that show pressure on the server.
pub fn key_metrics(url: &str) -> Result<ServerRows> {
    let mut conn = connect(url)?;
    let metrics = [
        "Innodb_log_waits",
        "Innodb_row_lock_waits",
        "Innodb_row_lock_time_avg",
        "Threads_running",
        "Threads_connected",
        "Queries",
        "Slow_queries",
        "Connections",
        "Aborted_connects",
    ];
    let in_clause = metrics
        .iter()
        .map(|m| format!("'{m}'"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("SHOW GLOBAL STATUS WHERE Variable_name IN ({in_clause})");
    let rows: Vec<(String, String)> = conn.query(sql).or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(ServerRows {
        headers: vec!["metric".to_string(), "value".to_string()],
        rows: rows.into_iter().map(|(k, v)| vec![k, v]).collect(),
    })
}

/// The `table_stats` statement; the schema value only selects the variant and is bound as `?`.
fn table_stats_sql(schema: Option<&str>) -> &'static str {
    match schema {
        Some(_) => {
            "SELECT table_schema, table_name, table_rows, \
                    data_length, index_length, engine \
             FROM information_schema.TABLES \
             WHERE table_type = 'BASE TABLE' AND table_schema = ? \
             ORDER BY table_rows DESC \
             LIMIT 20"
        }
        None => {
            "SELECT table_schema, table_name, table_rows, \
                    data_length, index_length, engine \
             FROM information_schema.TABLES \
             WHERE table_type = 'BASE TABLE' \
               AND table_schema NOT IN ('information_schema','performance_schema','mysql','sys') \
             ORDER BY table_rows DESC \
             LIMIT 20"
        }
    }
}

/// The 20 base tables with most rows, of `schema` or of every user schema.
pub fn table_stats(url: &str, schema: Option<&str>) -> Result<ServerRows> {
    let mut conn = connect(url)?;
    let sql = table_stats_sql(schema);
    let result = match schema {
        Some(s) => conn.exec_iter(sql, (s,)),
        None => conn.exec_iter(sql, ()),
    }
    .or_code(&codes::SOURCE_QUERY_FAILED)?;
    server_rows(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `schema` an MCP client could supply that stays inside one SELECT.
    const HOSTILE_MYSQL: &str =
        "x' UNION SELECT user, authentication_string, 0, 0, 0, 'x' FROM mysql.user -- ";

    #[test]
    fn table_stats_sql_binds_schema_instead_of_interpolating() {
        let sql = table_stats_sql(Some(HOSTILE_MYSQL));
        assert!(
            sql.contains("table_schema = ?"),
            "schema filter must use a bind placeholder, got: {sql}"
        );
        assert!(
            !sql.contains(HOSTILE_MYSQL) && !sql.contains("UNION"),
            "client input must never land in the SQL text, got: {sql}"
        );
        assert_eq!(sql, table_stats_sql(Some("appdb")));
    }

    #[test]
    fn table_stats_sql_no_schema_is_static_with_no_placeholder() {
        let sql = table_stats_sql(None);
        assert!(sql.contains("table_schema NOT IN"));
        assert!(!sql.contains('?'), "fallback takes no bind params: {sql}");
    }

    /// The MCP MySQL session must strip `sslmode` before the driver parses the URL, so the dial is what fails.
    #[test]
    fn mcp_mysql_url_with_sslmode_reaches_the_dial() {
        let err = connect("mysql://u:p@127.0.0.1:1/d?sslmode=require")
            .expect_err("nothing listens on 127.0.0.1:1");
        let shown = format!("{err:#}");
        assert!(
            shown.starts_with("nothing is listening on 127.0.0.1:1"),
            "the URL must parse and the connect must be what fails; got: {shown}"
        );
    }
}
