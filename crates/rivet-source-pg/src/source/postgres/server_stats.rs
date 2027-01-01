//! The PostgreSQL and pgBouncer server statistics the MCP tools show.

use crate::config::dial::postgres::Pg as _;
use postgres::{Client, Row, SimpleQueryMessage};

use crate::connect::postgres::{connect_client, read_pinned};
use crate::error::Result;
use crate::source::ServerRows;
use crate::sql::dialect::SqlEngine;

/// Dial `url` through the TLS-aware seam; the URL's `sslmode` is the only policy signal.
fn connect(url: &str) -> Result<Client> {
    connect_client(url, crate::source::url_tls(url).1.as_ref())
}

/// Run `ask` on the server at `url` in one read-only transaction, so nothing a statement reaches can write.
fn read<T>(
    url: &str,
    ask: impl FnOnce(&mut Client) -> std::result::Result<T, postgres::Error>,
) -> Result<T> {
    let mut client = connect(url)?;
    read_pinned(&mut client, |client| {
        client.batch_execute("SET TRANSACTION READ ONLY")?;
        ask(client)
    })
    .pg()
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
    ServerRows {
        headers,
        rows,
        note: None,
    }
}

/// Every client session that is not idle but this one, the longest running first, with its age and who blocks it.
pub fn active_sessions(url: &str) -> Result<ServerRows> {
    let rows = read(url, |c| {
        c.query(
            "SELECT pid::pg_catalog.text, state,
                CASE WHEN state = 'active'
                     THEN EXTRACT(EPOCH FROM clock_timestamp() - query_start)::pg_catalog.int8 END AS query_s,
                EXTRACT(EPOCH FROM clock_timestamp() - xact_start)::pg_catalog.int8 AS transaction_s,
                CASE WHEN wait_event_type = 'Lock'
                     THEN array_to_string(pg_blocking_pids(pid), ',') ELSE '' END AS blocked_by,
                COALESCE(wait_event_type,'') AS wait_type,
                COALESCE(wait_event,'') AS wait_event,
                LEFT(COALESCE(query,''),4096) AS query_snippet,
                usename::pg_catalog.text, application_name
         FROM pg_stat_activity
         WHERE pid <> pg_backend_pid()
           AND (state <> 'idle' OR (state IS NULL AND query = '<insufficient privilege>'))
         ORDER BY state IS NULL, xact_start, pid",
            &[],
        )
    })?;
    let hidden = rows
        .iter()
        .filter(|row| matches!(row.try_get::<_, Option<String>>(1), Ok(None)))
        .count();
    let note = (hidden > 0).then(|| {
        format!(
            "{hidden} of these sessions are hidden from this login (state NULL), idle ones and \
             server processes among them; membership in pg_read_all_stats shows them"
        )
    });
    Ok(ServerRows {
        note,
        ..server_rows(&rows)
    })
}

/// The checkpoint statement; since PostgreSQL 17 the counters live in `pg_stat_checkpointer`.
fn checkpoint_sql(has_checkpointer: bool) -> &'static str {
    if has_checkpointer {
        "SELECT c.num_timed AS checkpoints_timed, c.num_requested AS checkpoints_req,
                ROUND(c.write_time) AS write_ms, ROUND(c.sync_time) AS sync_ms,
                c.buffers_written AS buffers_checkpoint, b.buffers_clean, b.maxwritten_clean,
                c.stats_reset AS counted_since
         FROM pg_stat_checkpointer c CROSS JOIN pg_stat_bgwriter b"
    } else {
        "SELECT checkpoints_timed, checkpoints_req,
                ROUND(checkpoint_write_time) AS write_ms,
                ROUND(checkpoint_sync_time) AS sync_ms,
                buffers_checkpoint, buffers_clean, buffers_backend,
                maxwritten_clean, stats_reset AS counted_since
         FROM pg_stat_bgwriter"
    }
}

/// The checkpoint counters since the statistics were last reset.
pub fn checkpoint_pressure(url: &str) -> Result<ServerRows> {
    let rows = read(url, |c| {
        let has_checkpointer: bool = c
            .query_one(
                "SELECT to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL",
                &[],
            )?
            .try_get(0)?;
        c.query(checkpoint_sql(has_checkpointer), &[])
    })?;
    Ok(server_rows(&rows))
}

/// The `table_stats` statement; the schema value only selects the variant and is bound as `$1`.
fn table_stats_sql(schema: Option<&str>) -> &'static str {
    match schema {
        Some(_) => {
            "SELECT schemaname, relname AS tablename, n_live_tup, n_dead_tup,
                    (n_dead_tup * 100 / NULLIF(n_live_tup + n_dead_tup, 0)) AS dead_pct,
                    COALESCE(to_char(GREATEST(last_vacuum, last_autovacuum), 'YYYY-MM-DD HH24:MI'), '-') AS last_vacuum,
                    COALESCE(to_char(GREATEST(last_analyze, last_autoanalyze), 'YYYY-MM-DD HH24:MI'), '-') AS last_analyze
             FROM pg_stat_user_tables
             WHERE schemaname = $1::pg_catalog.text
             ORDER BY n_live_tup DESC
             LIMIT 20"
        }
        None => {
            "SELECT schemaname, relname AS tablename, n_live_tup, n_dead_tup,
                    (n_dead_tup * 100 / NULLIF(n_live_tup + n_dead_tup, 0)) AS dead_pct,
                    COALESCE(to_char(GREATEST(last_vacuum, last_autovacuum), 'YYYY-MM-DD HH24:MI'), '-') AS last_vacuum,
                    COALESCE(to_char(GREATEST(last_analyze, last_autoanalyze), 'YYYY-MM-DD HH24:MI'), '-') AS last_analyze
             FROM pg_stat_user_tables
             WHERE schemaname NOT IN ('pg_catalog','information_schema','pg_toast')
             ORDER BY n_live_tup DESC
             LIMIT 20"
        }
    }
}

/// The 20 user tables with most live rows, of `schema` or of every user schema.
pub fn table_stats(url: &str, schema: Option<&str>) -> Result<ServerRows> {
    let sql = table_stats_sql(schema);
    let rows = read(url, |c| match schema {
        Some(s) => c.query(sql, &[&s]),
        None => c.query(sql, &[]),
    })?;
    Ok(server_rows(&rows))
}

/// The relation-level locks other sessions hold or wait for, the waiting ones first.
pub fn relation_locks(url: &str) -> Result<ServerRows> {
    let rows = read(url, |c| {
        c.query(
            "SELECT l.pid::pg_catalog.text,
                COALESCE(d.datname::pg_catalog.text, '(shared)') AS database,
                CASE WHEN l.database IN (0, own.oid) THEN c.relname::pg_catalog.text
                     ELSE 'oid ' || l.relation::pg_catalog.text END AS relation,
                l.mode, l.granted::pg_catalog.text
         FROM pg_locks l
         JOIN pg_database own ON own.datname = current_database()
         LEFT JOIN pg_database d ON d.oid = l.database
         LEFT JOIN pg_class c ON c.oid = l.relation
         WHERE l.relation IS NOT NULL AND l.pid IS DISTINCT FROM pg_backend_pid()
         ORDER BY l.granted, l.pid, l.relation",
            &[],
        )
    })?;
    Ok(server_rows(&rows))
}

/// The statement over the view of the extension installed in `schema` with `columns`; its names changed in 1.8 and 1.11.
fn top_queries_sql(schema: &str, columns: &[String]) -> String {
    let has = |name: &str| columns.iter().any(|c| c == name);
    let (read, write) = if has("shared_blk_read_time") {
        ("shared_blk_read_time", "shared_blk_write_time")
    } else {
        ("blk_read_time", "blk_write_time")
    };
    let exec = if has("total_exec_time") {
        "total_exec_time"
    } else {
        "total_time"
    };
    let schema = crate::sql::quote_ident(SqlEngine::Postgres, schema);
    format!(
        "SELECT LEFT(query, 4096) AS query, calls,
                ROUND({read} + {write}) AS io_ms,
                ROUND({exec}) AS total_exec_ms
         FROM {schema}.pg_stat_statements
         ORDER BY {read} + {write} DESC, {exec} DESC
         LIMIT 10"
    )
}

/// The schema the extension is installed in and the columns of its view; a view of that name elsewhere is another user's.
const STATEMENTS_VIEW_SQL: &str = "SELECT n.nspname::pg_catalog.text, a.attname::pg_catalog.text
     FROM pg_catalog.pg_extension e
     JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
     JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = 'pg_stat_statements'
     JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0
     WHERE e.extname = 'pg_stat_statements'";

/// The ten statements with most I/O time, or `None` where `pg_stat_statements` is not installed.
pub fn top_queries_by_io(url: &str) -> Result<Option<ServerRows>> {
    let found = read(url, |c| {
        let view = c.query(STATEMENTS_VIEW_SQL, &[])?;
        let Some(first) = view.first() else {
            return Ok(None);
        };
        let schema: String = first.try_get(0)?;
        let columns = view
            .iter()
            .map(|row| row.try_get(1))
            .collect::<std::result::Result<Vec<String>, _>>()?;
        let rows = c.query(top_queries_sql(&schema, &columns).as_str(), &[])?;
        let timed: String = c
            .query_one("SELECT current_setting('track_io_timing')", &[])?
            .try_get(0)?;
        Ok(Some((rows, timed)))
    })?;
    let Some((rows, timed)) = found else {
        return Ok(None);
    };
    let note = (timed == "off").then(|| {
        "track_io_timing is off, so the server measures no I/O time: io_ms is 0 and the order is by total_exec_ms"
            .to_string()
    });
    Ok(Some(ServerRows {
        note,
        ..server_rows(&rows)
    }))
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
    let answer = connect(url)?.simple_query(sql).pg()?;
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
    Ok(ServerRows {
        headers,
        rows,
        note: None,
    })
}

#[cfg(test)]
mod tests {
    use crate::source::ServerRows;
    use crate::source::postgres::server_stats::{
        active_sessions, checkpoint_pressure, checkpoint_sql, relation_locks, table_stats,
        table_stats_sql, top_queries_by_io, top_queries_sql,
    };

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

    /// Sessions whose state the server hides are counted, and nothing is said when all are shown.
    #[test]
    fn hidden_sessions_are_counted_in_the_note() {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        let note = |rows: Vec<Vec<Option<&'static str>>>| {
            let (url, _queries) = answering_server(Answer::Rows(2, rows));
            active_sessions(&url).unwrap().note
        };
        let (shown, hidden) = (vec![Some("1"), Some("active")], vec![Some("2"), None]);
        assert_eq!(note(vec![shown.clone()]), None);
        let told = note(vec![shown, hidden.clone(), hidden]).unwrap();
        assert!(told.starts_with("2 of these sessions are hidden"), "{told}");
        assert!(told.contains("pg_read_all_stats"), "{told}");
    }

    /// A table only the server itself vacuums has been vacuumed.
    #[test]
    fn the_last_vacuum_counts_the_automatic_one() {
        for sql in [table_stats_sql(None), table_stats_sql(Some("public"))] {
            assert!(
                sql.contains("GREATEST(last_vacuum, last_autovacuum)"),
                "{sql}"
            );
            assert!(
                sql.contains("GREATEST(last_analyze, last_autoanalyze)"),
                "{sql}"
            );
        }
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
                note: None,
            }
        );
        assert_eq!(
            sent(queries),
            [
                BEGIN_PINNED,
                "SET TRANSACTION READ ONLY",
                table_stats_sql(None),
                "COMMIT"
            ]
        );
    }

    /// The top queries are read only where the extension has its view, and say when no I/O time is measured.
    #[test]
    fn the_top_queries_are_read_only_with_the_extension() {
        use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
        let text = |statement: &'static str, rows: &[&[&str]]| Script {
            statement,
            params: Vec::new(),
            columns: vec![25; rows.first().map_or(2, |row| row.len())],
            rows: rows
                .iter()
                .map(|row| row.iter().map(|c| Some(c.as_bytes().to_vec())).collect())
                .collect(),
        };
        let answer = |view: &[&[&str]], timing: &str| {
            let (url, _queries) = answering_server(Answer::Scripted(vec![
                text("pg_catalog.pg_extension", view),
                text("FROM \"mon\".pg_stat_statements", &[&["SELECT 1"]]),
                text("track_io_timing", &[&[timing]]),
            ]));
            top_queries_by_io(&url).unwrap()
        };
        assert_eq!(answer(&[], "on"), None);
        let found = answer(&[&["mon", "query"]], "on").unwrap();
        assert_eq!(found.rows, [["SELECT 1"]]);
        assert_eq!(found.note, None);
        let untimed = answer(&[&["mon", "query"]], "off").unwrap().note.unwrap();
        assert!(untimed.contains("track_io_timing is off"), "{untimed}");
    }

    /// Every version of the extension is asked for the columns it has.
    #[test]
    fn the_top_queries_name_the_columns_of_the_installed_version() {
        let sql = |columns: &[&str]| {
            top_queries_sql(
                "public",
                &columns.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
            )
        };
        let old = sql(&["total_time", "blk_read_time"]);
        assert!(
            old.contains("ROUND(total_time)") && old.contains("ROUND(blk_read_time"),
            "{old}"
        );
        let middle = sql(&["total_exec_time", "blk_read_time"]);
        assert!(
            middle.contains("ROUND(total_exec_time)") && middle.contains("ROUND(blk_read_time"),
            "{middle}"
        );
        let new = sql(&["total_exec_time", "shared_blk_read_time"]);
        assert!(
            new.contains("ROUND(shared_blk_read_time + shared_blk_write_time)"),
            "{new}"
        );
    }

    /// Every statistics read runs in a read-only transaction.
    #[test]
    fn every_read_is_in_a_read_only_transaction() {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server, sent};
        let reads: [fn(&str); 4] = [
            |url| drop(active_sessions(url)),
            |url| drop(checkpoint_pressure(url)),
            |url| drop(relation_locks(url)),
            |url| drop(top_queries_by_io(url)),
        ];
        for read in reads {
            let (url, queries) = answering_server(Answer::Rows(2, Vec::new()));
            read(&url);
            let sent = sent(queries);
            assert!(sent[0].starts_with("BEGIN"), "{sent:?}");
            assert_eq!(sent[1], "SET TRANSACTION READ ONLY", "{sent:?}");
        }
    }

    /// The checkpoint counters are read where the server keeps them.
    #[test]
    fn the_checkpoint_counters_follow_the_view_that_holds_them() {
        assert!(checkpoint_sql(true).contains("FROM pg_stat_checkpointer"));
        assert!(!checkpoint_sql(false).contains("pg_stat_checkpointer"));
    }
}
