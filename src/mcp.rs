//! MCP (Model Context Protocol) server — read-only DB introspection tools.
//!
//! The public entry point is [`run_stdio`]; it is invoked by the `rivet-mcp`
//! binary in `src/bin/rivet-mcp.rs`. See that file for client integration
//! examples (Claude Desktop, Claude Code).
//!
//! The server speaks JSON-RPC 2.0 over stdin/stdout (one object per line).
//! All tools are read-only — no writes, no DDL.

use crate::error::codes;
use crate::source::ServerRows;
use crate::source::mysql::server_stats as mysql_stats;
use crate::source::postgres::server_stats as pg_stats;
use anyhow::OrCode as _;
use serde_json::{Value, json};
use std::io::{BufRead, Write};

// ─── Public entry point ────────────────────────────────────────────────────

/// Run the MCP server loop on stdin/stdout until EOF.
///
/// `pg_url` and `mysql_url` are used for tool calls against each database.
/// Either (or both) may be `None`; tools for a missing database return an error.
pub fn run_stdio(pg_url: Option<&str>, mysql_url: Option<&str>) -> anyhow::Result<()> {
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();

    for line in stdin.lock().lines() {
        let line = line.or_code(&codes::CLI_INPUT_UNREADABLE)?;
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => continue,
        };

        // Notifications have no `id` and require no response.
        let id = msg.get("id").cloned();
        let Some(id) = id else { continue };

        let method = msg.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let envelope = match dispatch(method, &msg, pg_url, mysql_url) {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            // The MCP client is prompt-injectable (it is an LLM); route every
            // error through the shared redaction chokepoint so a connect error
            // carrying a `scheme://user:password@host` URL never reaches it in
            // cleartext (CWE-209).
            Err(e) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32_000, "message": crate::redact::redact_error(&e) }
            }),
        };

        writeln!(
            stdout,
            "{}",
            serde_json::to_string(&envelope).or_code(&codes::INTERNAL_RUN_INVARIANT)?
        )
        .or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;
        stdout.flush().or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;
    }
    Ok(())
}

// ─── Dispatcher ────────────────────────────────────────────────────────────

fn dispatch(
    method: &str,
    msg: &Value,
    pg_url: Option<&str>,
    mysql_url: Option<&str>,
) -> anyhow::Result<Value> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": "2024-11-05",
            "capabilities": { "tools": {} },
            "serverInfo": {
                "name": "rivet-mcp",
                "version": env!("CARGO_PKG_VERSION")
            }
        })),

        "tools/list" => Ok(json!({ "tools": tools_list() })),

        "tools/call" => {
            let params = msg.get("params").ok_or_else(|| {
                crate::error::coded(crate::error::codes::MCP_REQUEST_INVALID, "missing params")
            })?;
            let name = params.get("name").and_then(|n| n.as_str()).ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::MCP_REQUEST_INVALID,
                    "missing tool name",
                )
            })?;
            let args = params.get("arguments").unwrap_or(&Value::Null);
            // Per MCP spec, tool execution errors are text content, not JSON-RPC errors.
            Ok(match call_tool(name, args, pg_url, mysql_url) {
                Ok(v) => v,
                // Redact before the error reaches the (prompt-injectable) client.
                Err(e) => json!({
                    "content": [{ "type": "text", "text": format!("error: {}", crate::redact::redact_error(&e)) }],
                    "isError": true
                }),
            })
        }

        _ => Err(crate::error::coded(
            crate::error::codes::MCP_REQUEST_INVALID,
            format!("unknown method: {method}"),
        )),
    }
}

// ─── Tool registry ─────────────────────────────────────────────────────────

fn tools_list() -> Value {
    json!([
        {
            "name": "pg_active_sessions",
            "description": "Show non-idle Postgres sessions: pid, state, wait event, query snippet, user, application. Useful to spot blocked or long-running queries during an export.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "pg_checkpoint_pressure",
            "description": "Show pg_stat_bgwriter counters: checkpoints_timed, checkpoints_req (write-pressure indicator), write/sync times, and buffer stats. Rivet adaptive mode reacts to checkpoints_req delta.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "pg_table_stats",
            "description": "Top 20 Postgres tables by live row count: n_live_tup, n_dead_tup, dead ratio, last vacuum/analyze timestamps.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "schema": {
                        "type": "string",
                        "description": "Restrict to a specific schema (default: all user schemas)"
                    }
                },
                "required": []
            }
        },
        {
            "name": "pg_locks",
            "description": "Show relation-level Postgres locks: pid, relation, mode, granted. Useful to diagnose lock contention during an export.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "pg_top_queries_by_io",
            "description": "Top 10 queries by total I/O wait time from pg_stat_statements. Requires the pg_stat_statements extension; returns a clear error if unavailable.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "mysql_processlist",
            "description": "Show MySQL SHOW PROCESSLIST: id, user, db, command, time, state, query snippet.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "mysql_key_metrics",
            "description": "Key MySQL global status counters: Innodb_log_waits, Threads_running, Queries, Slow_queries, Innodb_row_lock_waits, Connections.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "mysql_table_stats",
            "description": "Top 20 MySQL InnoDB tables by row count from information_schema.TABLES.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "schema": {
                        "type": "string",
                        "description": "Restrict to a specific schema/database (default: all non-system schemas)"
                    }
                },
                "required": []
            }
        },
        {
            "name": "pgbouncer_pools",
            "description": "Show pgBouncer pool stats (SHOW POOLS) via the pgBouncer admin interface. Requires PGBOUNCER_ADMIN_URL env var (e.g. postgresql://pgbouncer@127.0.0.1:6432/pgbouncer).",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        },
        {
            "name": "pgbouncer_stats",
            "description": "Show pgBouncer per-database stats (SHOW STATS). Requires PGBOUNCER_ADMIN_URL env var.",
            "inputSchema": { "type": "object", "properties": {}, "required": [] }
        }
    ])
}

// ─── Tool dispatch ──────────────────────────────────────────────────────────

fn call_tool(
    name: &str,
    args: &Value,
    pg_url: Option<&str>,
    mysql_url: Option<&str>,
) -> anyhow::Result<Value> {
    match name {
        "pg_active_sessions" => text(pg_active_sessions(require_pg(pg_url)?)),
        "pg_checkpoint_pressure" => text(pg_checkpoint_pressure(require_pg(pg_url)?)),
        "pg_table_stats" => {
            let schema = args.get("schema").and_then(|v| v.as_str());
            text(pg_table_stats(require_pg(pg_url)?, schema))
        }
        "pg_locks" => text(pg_locks(require_pg(pg_url)?)),
        "pg_top_queries_by_io" => text(pg_top_queries_by_io(require_pg(pg_url)?)),
        "mysql_processlist" => text(mysql_processlist(require_mysql(mysql_url)?)),
        "mysql_key_metrics" => text(mysql_key_metrics(require_mysql(mysql_url)?)),
        "mysql_table_stats" => {
            let schema = args.get("schema").and_then(|v| v.as_str());
            text(mysql_table_stats(require_mysql(mysql_url)?, schema))
        }
        "pgbouncer_pools" => text(pgbouncer(pg_stats::pgbouncer_pools)),
        "pgbouncer_stats" => text(pgbouncer(pg_stats::pgbouncer_stats)),
        other => Err(crate::error::coded(
            crate::error::codes::MCP_REQUEST_INVALID,
            format!("unknown tool: {other}"),
        )),
    }
}

fn require_pg(url: Option<&str>) -> anyhow::Result<&str> {
    url.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_SECRET_UNSET,
            "no Postgres URL configured — pass --pg-url or set DATABASE_URL",
        )
    })
}

fn require_mysql(url: Option<&str>) -> anyhow::Result<&str> {
    url.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_SECRET_UNSET,
            "no MySQL URL configured — pass --mysql-url",
        )
    })
}

fn text(result: anyhow::Result<String>) -> anyhow::Result<Value> {
    // On the error branch the body is a stringified driver/connect error that
    // may embed a `scheme://user:password@host` URL; redact before it reaches
    // the prompt-injectable client (CWE-209). The Ok branch is tool output
    // (already-formatted DB rows), which carries no credential material.
    let body = result.unwrap_or_else(|e| format!("error: {}", crate::redact::redact_error(&e)));
    Ok(json!({ "content": [{ "type": "text", "text": body }] }))
}

// ─── Postgres tools ────────────────────────────────────────────────────────

/// The rows of `found` as a table, "(no rows)" without one.
fn table(found: &ServerRows) -> String {
    if found.rows.is_empty() {
        return "(no rows)".into();
    }
    ascii_table(&found.headers, &found.rows)
}

fn pg_active_sessions(url: &str) -> anyhow::Result<String> {
    let found = pg_stats::active_sessions(url)?;
    Ok(format!(
        "Active sessions ({})\n\n{}",
        found.rows.len(),
        table(&found)
    ))
}

fn pg_checkpoint_pressure(url: &str) -> anyhow::Result<String> {
    let found = pg_stats::checkpoint_pressure(url)?;
    Ok(format!("pg_stat_bgwriter\n\n{}", table(&found)))
}

fn pg_table_stats(url: &str, schema: Option<&str>) -> anyhow::Result<String> {
    let found = pg_stats::table_stats(url, schema)?;
    Ok(format!("Table stats (top 20)\n\n{}", table(&found)))
}

fn pg_locks(url: &str) -> anyhow::Result<String> {
    let found = pg_stats::relation_locks(url)?;
    if found.rows.is_empty() {
        return Ok("No relation-level locks held.".into());
    }
    Ok(format!(
        "Relation locks ({})\n\n{}",
        found.rows.len(),
        table(&found)
    ))
}

fn pg_top_queries_by_io(url: &str) -> anyhow::Result<String> {
    let Some(found) = pg_stats::top_queries_by_io(url)? else {
        return Ok("pg_stat_statements extension is not installed. \
             Run: CREATE EXTENSION IF NOT EXISTS pg_stat_statements;"
            .into());
    };
    Ok(format!("Top 10 queries by I/O time\n\n{}", table(&found)))
}

// ─── MySQL tools ───────────────────────────────────────────────────────────

fn mysql_processlist(url: &str) -> anyhow::Result<String> {
    let found = mysql_stats::processlist(url)?;
    Ok(format!(
        "SHOW PROCESSLIST ({})\n\n{}",
        found.rows.len(),
        table(&found)
    ))
}

fn mysql_key_metrics(url: &str) -> anyhow::Result<String> {
    let found = mysql_stats::key_metrics(url)?;
    if found.rows.is_empty() {
        return Ok("(no metrics returned)".into());
    }
    Ok(format!("MySQL key metrics\n\n{}", table(&found)))
}

fn mysql_table_stats(url: &str, schema: Option<&str>) -> anyhow::Result<String> {
    let found = mysql_stats::table_stats(url, schema)?;
    Ok(format!("Table stats (top 20)\n\n{}", table(&found)))
}

// ─── pgBouncer tools ───────────────────────────────────────────────────────

/// The rows `ask` reads from the admin console PGBOUNCER_ADMIN_URL names.
fn pgbouncer(ask: fn(&str) -> anyhow::Result<ServerRows>) -> anyhow::Result<String> {
    let admin_url = crate::host_env::EnvVar::PgbouncerAdminUrl
        .var()
        .map_err(|e| {
            crate::error::coded(
                crate::error::codes::CONFIG_SECRET_UNSET,
                format!(
                    "PGBOUNCER_ADMIN_URL {}. \
                     Example: postgresql://pgbouncer@127.0.0.1:6432/pgbouncer",
                    crate::host_env::why_unreadable(&e)
                ),
            )
        })?;
    Ok(table(&ask(&admin_url)?))
}

// ─── ASCII table formatter ─────────────────────────────────────────────────

fn ascii_table(headers: &[impl AsRef<str>], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.as_ref().len()).collect();
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.len());
        }
    }

    let fmt_row = |cells: &[String]| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{:<width$}", c, width = widths.get(i).copied().unwrap_or(0)))
            .collect::<Vec<_>>()
            .join(" | ")
    };

    let header: Vec<String> = headers.iter().map(|h| h.as_ref().to_string()).collect();
    let separator = widths
        .iter()
        .map(|w| "-".repeat(*w))
        .collect::<Vec<_>>()
        .join("-+-");
    let body = rows
        .iter()
        .map(|r| fmt_row(r))
        .collect::<Vec<_>>()
        .join("\n");

    if body.is_empty() {
        format!("{}\n{}", fmt_row(&header), separator)
    } else {
        format!("{}\n{}\n{}", fmt_row(&header), separator, body)
    }
}

#[cfg(test)]
mod tests {
    use crate::mcp::{
        ascii_table, pg_active_sessions, pg_checkpoint_pressure, pg_locks, pg_table_stats,
        pg_top_queries_by_io, require_mysql, require_pg, text,
    };

    #[test]
    fn a_configured_url_is_passed_through_and_a_missing_one_names_the_flag() {
        assert_eq!(require_mysql(Some("mysql://h/db")).unwrap(), "mysql://h/db");
        assert_eq!(
            require_mysql(None).unwrap_err().to_string(),
            "no MySQL URL configured — pass --mysql-url"
        );
        assert_eq!(
            require_pg(Some("postgres://h/db")).unwrap(),
            "postgres://h/db"
        );
    }

    #[test]
    fn ascii_table_widens_columns_to_longest_cell() {
        let headers = ["pid", "state"];
        let rows = vec![
            vec!["1".into(), "active".into()],
            vec!["10000".into(), "idle".into()],
        ];
        let out = ascii_table(&headers, &rows);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 4, "header + separator + 2 rows");
        // pid column widened to 5 (len of "10000"); state column to 6 (len of "active").
        // Separator uses "-+-" as the cross — adds an extra dash on each side of '+'.
        assert_eq!(lines[0], "pid   | state ");
        assert_eq!(lines[1], "------+-------");
        assert_eq!(lines[2], "1     | active");
        assert_eq!(lines[3], "10000 | idle  ");
    }

    #[test]
    fn ascii_table_renders_header_only_when_no_rows() {
        let headers = ["col_a", "col_b"];
        let out = ascii_table(&headers, &[]);
        // No body line — header + separator only.
        assert_eq!(out, "col_a | col_b\n------+------");
    }

    // ── V11: MCP error emission must pass through the redaction chokepoint ─────

    #[test]
    fn sec_mcp_error_is_redacted() {
        // A connect error commonly stringifies the URL it failed to reach,
        // including `user:password@host`. The MCP client is an LLM (prompt-
        // injectable), so the tool-output `text()` path must redact before the
        // password reaches it.
        let err = test_anyhow!(
            "could not connect to postgresql://rivet:s3cret@db.prod:5432/orders: timeout"
        );
        let value = text(Err(err)).expect("text() always returns Ok envelope");
        let body = value["content"][0]["text"]
            .as_str()
            .expect("text content present");
        assert!(
            !body.contains("s3cret"),
            "password must be redacted in MCP error output: {body}"
        );
        assert!(
            body.contains("postgresql://REDACTED@db.prod:5432/orders"),
            "host/path retained, userinfo redacted: {body}"
        );
    }

    #[test]
    fn ascii_table_handles_unicode_byte_width() {
        // String::len() returns byte count, not grapheme count. Cyrillic is 2 bytes/char.
        // Documenting current behavior so a future width-aware change is intentional.
        let headers = ["x"];
        let rows = vec![vec!["ы".into()]]; // 2 bytes
        let out = ascii_table(&headers, &rows);
        // Header width = max(1, 2) = 2 bytes — header padded to 2.
        assert!(out.contains("x "), "header padded to byte-width 2");
    }

    #[test]
    fn the_table_stats_are_the_rows_the_server_returns() {
        use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
        let row = vec![Some("public"), Some("orders"), Some("2026-10-11 08:45")];
        let (url, _queries) = answering_server(Answer::Rows(3, vec![row]));
        let out = pg_table_stats(&url, None).unwrap();
        assert_eq!(
            out,
            "Table stats (top 20)\n\n\
             c0     | c1     | c2              \n\
             -------+--------+-----------------\n\
             public | orders | 2026-10-11 08:45"
        );
    }

    /// What `tool` prints when the server answers every statement with `rows` of one column.
    fn shown(tool: fn(&str) -> anyhow::Result<String>, rows: &[&'static str]) -> String {
        use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
        let rows = rows.iter().map(|cell| vec![Some(*cell)]).collect();
        let (url, _queries) = answering_server(Answer::Rows(1, rows));
        tool(&url).unwrap()
    }

    #[test]
    fn each_postgres_tool_titles_its_rows_and_says_when_there_are_none() {
        assert_eq!(
            shown(pg_active_sessions, &["a", "b"]),
            "Active sessions (2)\n\nc0\n--\na \nb "
        );
        assert_eq!(
            shown(pg_active_sessions, &[]),
            "Active sessions (0)\n\n(no rows)"
        );
        assert_eq!(
            shown(pg_checkpoint_pressure, &["7"]),
            "pg_stat_bgwriter\n\nc0\n--\n7 "
        );
        assert_eq!(shown(pg_locks, &["t"]), "Relation locks (1)\n\nc0\n--\nt ");
        assert_eq!(shown(pg_locks, &[]), "No relation-level locks held.");
        assert!(
            shown(pg_top_queries_by_io, &["not a boolean"])
                .starts_with("pg_stat_statements extension is not installed.")
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    #[test]
    fn an_unknown_method_or_tool_is_refused_by_code() {
        let err = crate::mcp::dispatch("nope", &serde_json::json!({}), None, None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_MCP_REQUEST_INVALID", 1);
        let err =
            crate::mcp::dispatch("tools/call", &serde_json::json!({}), None, None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_MCP_REQUEST_INVALID", 1);
        let err = crate::mcp::call_tool("nope", &serde_json::Value::Null, None, None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_MCP_REQUEST_INVALID", 1);
    }
}
