//! The PostgreSQL and pgBouncer server statistics the MCP tools show.

use anyhow::OrCode as _;
use postgres::{Client, Row, SimpleQueryMessage};

use crate::connect::postgres::{connect_client, read_pinned};
use crate::error::{Result, codes};
use crate::source::ServerRows;

/// Dial `url` through the TLS-aware seam; the URL's `sslmode` is the only policy signal.
fn connect(url: &str) -> Result<Client> {
    connect_client(url, crate::source::url_tls(url).1.as_ref())
}

/// The text of one cell of a statistics row, "?" for a type none of them has.
fn pg_val(row: &postgres::Row, idx: usize) -> String {
    if let Ok(v) = row.try_get::<_, Option<String>>(idx) {
        return v.unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<i64>>(idx) {
        return v.map(|n| n.to_string()).unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<i32>>(idx) {
        return v.map(|n| n.to_string()).unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<f64>>(idx) {
        return v
            .map(|n| format!("{n:.2}"))
            .unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<bool>>(idx) {
        return v.map(|b| b.to_string()).unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(idx) {
        return v
            .map(|t| t.format("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_else(|| "NULL".into());
    }
    if let Ok(v) = row.try_get::<_, Option<chrono::NaiveDateTime>>(idx) {
        return v
            .map(|t| t.format("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_else(|| "NULL".into());
    }
    "?".into()
}

/// The columns and cells of `rows`; no headers without a row.
fn server_rows(rows: &[Row]) -> ServerRows {
    let headers: Vec<String> = rows
        .first()
        .map(|row| row.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();
    let rows = rows
        .iter()
        .map(|row| (0..headers.len()).map(|i| pg_val(row, i)).collect())
        .collect();
    ServerRows { headers, rows }
}

/// Every session that is not idle.
pub fn active_sessions(url: &str) -> Result<ServerRows> {
    let rows = connect(url)?
        .query(
            "SELECT pid::pg_catalog.text, state, COALESCE(wait_event_type,'') AS wait_type,
                COALESCE(wait_event,'') AS wait_event,
                LEFT(COALESCE(query,''),100) AS query_snippet,
                usename, application_name
         FROM pg_stat_activity
         WHERE state IS DISTINCT FROM 'idle'
         ORDER BY state, pid",
            &[],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(server_rows(&rows))
}

/// The counters of `pg_stat_bgwriter`.
pub fn checkpoint_pressure(url: &str) -> Result<ServerRows> {
    let rows = connect(url)?
        .query(
            "SELECT checkpoints_timed, checkpoints_req,
                ROUND(checkpoint_write_time) AS write_ms,
                ROUND(checkpoint_sync_time) AS sync_ms,
                buffers_checkpoint, buffers_clean, buffers_backend,
                maxwritten_clean
         FROM pg_stat_bgwriter",
            &[],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(server_rows(&rows))
}

/// The `table_stats` statement; the schema value only selects the variant and is bound as `$1`.
fn table_stats_sql(schema: Option<&str>) -> &'static str {
    match schema {
        Some(_) => {
            "SELECT schemaname, relname AS tablename, n_live_tup, n_dead_tup,
                    (n_dead_tup * 100 / NULLIF(n_live_tup + n_dead_tup, 0)) AS dead_pct,
                    COALESCE(to_char(last_vacuum, 'YYYY-MM-DD HH24:MI'), '-') AS last_vacuum,
                    COALESCE(to_char(last_analyze, 'YYYY-MM-DD HH24:MI'), '-') AS last_analyze
             FROM pg_stat_user_tables
             WHERE schemaname = $1::pg_catalog.text
             ORDER BY n_live_tup DESC
             LIMIT 20"
        }
        None => {
            "SELECT schemaname, relname AS tablename, n_live_tup, n_dead_tup,
                    (n_dead_tup * 100 / NULLIF(n_live_tup + n_dead_tup, 0)) AS dead_pct,
                    COALESCE(to_char(last_vacuum, 'YYYY-MM-DD HH24:MI'), '-') AS last_vacuum,
                    COALESCE(to_char(last_analyze, 'YYYY-MM-DD HH24:MI'), '-') AS last_analyze
             FROM pg_stat_user_tables
             WHERE schemaname NOT IN ('pg_catalog','information_schema','pg_toast')
             ORDER BY n_live_tup DESC
             LIMIT 20"
        }
    }
}

/// The 20 user tables with most live rows, of `schema` or of every user schema.
pub fn table_stats(url: &str, schema: Option<&str>) -> Result<ServerRows> {
    let mut client = connect(url)?;
    let sql = table_stats_sql(schema);
    let rows = match schema {
        Some(s) => read_pinned(&mut client, |c| c.query(sql, &[&s])),
        None => read_pinned(&mut client, |c| c.query(sql, &[])),
    }
    .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(server_rows(&rows))
}

/// The relation-level locks held or waited for.
pub fn relation_locks(url: &str) -> Result<ServerRows> {
    let rows = connect(url)?
        .query(
            "SELECT l.pid::pg_catalog.text, c.relname AS relation, l.mode, l.granted::pg_catalog.text
         FROM pg_locks l
         LEFT JOIN pg_class c ON c.oid = l.relation
         WHERE l.relation IS NOT NULL
         ORDER BY l.granted, l.pid",
            &[],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(server_rows(&rows))
}

/// The ten statements with most I/O time, or `None` where `pg_stat_statements` is not installed.
pub fn top_queries_by_io(url: &str) -> Result<Option<ServerRows>> {
    let mut client = connect(url)?;
    let available: bool = client
        .query_one(
            "SELECT COUNT(*) > 0 FROM pg_extension WHERE extname = 'pg_stat_statements'",
            &[],
        )
        .ok()
        .and_then(|r| r.try_get::<_, bool>(0).ok())
        .unwrap_or(false);
    if !available {
        return Ok(None);
    }
    let rows = client
        .query(
            "SELECT LEFT(query, 80) AS query, calls,
                ROUND(blk_read_time + blk_write_time) AS io_ms,
                ROUND(total_exec_time) AS total_exec_ms
         FROM pg_stat_statements
         ORDER BY blk_read_time + blk_write_time DESC
         LIMIT 10",
            &[],
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    Ok(Some(server_rows(&rows)))
}

/// The pools of the pgBouncer whose admin console answers at `url`.
pub fn pgbouncer_pools(url: &str) -> Result<ServerRows> {
    console_rows(url, "SHOW POOLS")
}

/// The per-database counters of the pgBouncer whose admin console answers at `url`.
pub fn pgbouncer_stats(url: &str) -> Result<ServerRows> {
    console_rows(url, "SHOW STATS")
}

/// The rows the admin console of pgBouncer answers to `sql`; the console speaks the simple query protocol only.
fn console_rows(url: &str, sql: &str) -> Result<ServerRows> {
    let answer = connect(url)?
        .simple_query(sql)
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let rows: Vec<_> = answer
        .iter()
        .filter_map(|message| {
            if let SimpleQueryMessage::Row(row) = message {
                Some(row)
            } else {
                None
            }
        })
        .collect();
    let headers: Vec<String> = rows
        .first()
        .map(|row| row.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();
    let rows = rows
        .iter()
        .map(|row| {
            (0..headers.len())
                .map(|i| row.get(i).unwrap_or("NULL").to_string())
                .collect()
        })
        .collect();
    Ok(ServerRows { headers, rows })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `schema` an MCP client could supply that stays inside one SELECT.
    const HOSTILE_PG: &str = "x' UNION SELECT usename, passwd, 0, 0, 0, '-', '-' FROM pg_shadow --";

    #[test]
    fn table_stats_sql_binds_schema_instead_of_interpolating() {
        let sql = table_stats_sql(Some(HOSTILE_PG));
        assert!(
            sql.contains("schemaname = $1"),
            "schema filter must use a bind placeholder, got: {sql}"
        );
        assert!(
            !sql.contains(HOSTILE_PG) && !sql.contains("UNION"),
            "client input must never land in the SQL text, got: {sql}"
        );
        assert_eq!(sql, table_stats_sql(Some("public")));
    }

    #[test]
    fn table_stats_sql_no_schema_is_static_with_no_placeholder() {
        let sql = table_stats_sql(None);
        assert!(sql.contains("schemaname NOT IN"));
        assert!(!sql.contains("$1"), "fallback takes no bind params: {sql}");
    }

    #[test]
    fn the_table_stats_are_the_rows_the_server_returns_read_in_a_pinned_transaction() {
        use crate::connect::postgres::wire_recorder::{
            Answer, BEGIN_PINNED, answering_server, sent,
        };
        let cells = ["public", "orders", "2026-10-11 08:45"];
        let (url, queries) = answering_server(Answer::Rows(3, vec![cells.map(Some).to_vec()]));
        assert_eq!(
            table_stats(&url, None).unwrap(),
            ServerRows {
                headers: ["c0", "c1", "c2"].map(String::from).to_vec(),
                rows: vec![cells.map(String::from).to_vec()],
            }
        );
        assert_eq!(
            sent(queries),
            [BEGIN_PINNED, table_stats_sql(None), "COMMIT"]
        );
    }

    /// The top queries are read only where the server says the extension is installed.
    #[test]
    fn the_top_queries_are_read_only_with_the_extension() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let answer = |installed: u8| {
            let (url, _queries) = answering_server(Answer::Scripted(vec![
                Script {
                    statement: "FROM pg_extension",
                    params: Vec::new(),
                    columns: vec![16],
                    rows: vec![vec![Some(vec![installed])]],
                },
                Script {
                    statement: "FROM pg_stat_statements",
                    params: Vec::new(),
                    columns: vec![25],
                    rows: vec![vec![Some(b"SELECT 1".to_vec())]],
                },
            ]));
            top_queries_by_io(&url).unwrap()
        };
        assert_eq!(answer(0), None);
        assert_eq!(
            answer(1),
            Some(ServerRows {
                headers: vec!["c".into()],
                rows: vec![vec!["SELECT 1".into()]],
            })
        );
    }
}
