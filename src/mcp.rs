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
            Err(e) => {
                reply(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": null,
                        "error": { "code": -32_700, "message": format!("the line is not JSON: {e}") }
                    }),
                )?;
                continue;
            }
        };

        if !msg.is_object() {
            reply(
                &mut stdout,
                &json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32_600, "message": "a request is one JSON object" }
                }),
            )?;
            continue;
        }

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

        reply(&mut stdout, &envelope)?;
    }
    Ok(())
}

/// Write one message as one line and flush it.
fn reply(out: &mut impl Write, message: &Value) -> anyhow::Result<()> {
    writeln!(
        out,
        "{}",
        serde_json::to_string(message).or_code(&codes::INTERNAL_RUN_INVARIANT)?
    )
    .or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;
    out.flush().or_code(&codes::CLI_OUTPUT_UNWRITABLE)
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

        "ping" => Ok(json!({})),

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
            Ok(
                match call_tool(
                    name,
                    args,
                    Servers {
                        pg: pg_url,
                        mysql: mysql_url,
                    },
                ) {
                    Ok(v) => v,
                    // Redact before the error reaches the (prompt-injectable) client.
                    Err(e) => json!({
                        "content": [{ "type": "text", "text": format!("error: {}", crate::redact::redact_error(&e)) }],
                        "isError": true
                    }),
                },
            )
        }

        _ => Err(crate::error::coded(
            crate::error::codes::MCP_REQUEST_INVALID,
            format!("unknown method: {method}"),
        )),
    }
}

// ─── Tool registry ─────────────────────────────────────────────────────────

/// The servers the process was started for.
#[derive(Clone, Copy)]
struct Servers<'a> {
    pg: Option<&'a str>,
    mysql: Option<&'a str>,
}

/// One tool: what `tools/list` says of it and how it is answered.
struct Tool {
    name: &'static str,
    description: &'static str,
    /// What the optional `schema` argument restricts, for a tool that takes it.
    schema: Option<&'static str>,
    answer: fn(Servers<'_>, Option<&str>) -> anyhow::Result<String>,
}

const TOOLS: &[Tool] = &[
    Tool {
        name: "pg_active_sessions",
        description: "PostgreSQL client sessions that are not idle, the longest transaction first: pid, state, query_s (seconds the running query has taken), transaction_s (seconds its transaction has been open), blocked_by (pids that hold the lock it waits for), wait event, query snippet, user, application. Use it for long-running, blocked and blocking sessions.",
        schema: None,
        answer: |on, _| pg_active_sessions(require_pg(on.pg)?),
    },
    Tool {
        name: "pg_checkpoint_pressure",
        description: "PostgreSQL checkpoint counters, cumulative since counted_since (UTC): checkpoints_timed (by schedule), checkpoints_req (requested, rising under write pressure), write and sync milliseconds, buffers written. One reading shows no rate: call it twice and compare.",
        schema: None,
        answer: |on, _| pg_checkpoint_pressure(require_pg(on.pg)?),
    },
    Tool {
        name: "pg_table_stats",
        description: "The 20 PostgreSQL tables with most live rows; a smaller table is not listed. n_live_tup and n_dead_tup are estimates, not a count; dead_pct; last_vacuum and last_analyze are the later of the manual and the automatic run, '-' for never; times are UTC.",
        schema: Some("Restrict to a specific schema (default: all user schemas)"),
        answer: |on, schema| pg_table_stats(require_pg(on.pg)?, schema),
    },
    Tool {
        name: "pg_locks",
        description: "Relation-level PostgreSQL locks of every other session: pid, database, relation, mode, granted; waiting ones (granted = false) first. Who blocks whom is in pg_active_sessions, column blocked_by.",
        schema: None,
        answer: |on, _| pg_locks(require_pg(on.pg)?),
    },
    Tool {
        name: "pg_top_queries_by_io",
        description: "The 10 PostgreSQL statements with most total I/O time since the statistics were reset, from the pg_stat_statements extension; says so when the extension is missing or the server does not time I/O.",
        schema: None,
        answer: |on, _| pg_top_queries_by_io(require_pg(on.pg)?),
    },
    Tool {
        name: "mysql_processlist",
        description: "MySQL sessions from SHOW PROCESSLIST, without the one that asks: id, user, db, command, time (seconds in the present state), state, query snippet. A login without the PROCESS privilege sees only its own sessions; the answer then says how many are hidden.",
        schema: None,
        answer: |on, _| mysql_processlist(require_mysql(on.mysql)?),
    },
    Tool {
        name: "mysql_key_metrics",
        description: "MySQL global status. Now: Threads_running (the session that asks is one of them), Threads_connected. Cumulative since the server started: Queries, Slow_queries, Connections, Aborted_connects, Innodb_log_waits, Innodb_row_lock_waits; Innodb_row_lock_time_avg is milliseconds. A cumulative counter does not show whether anything waits at this moment.",
        schema: None,
        answer: |on, _| mysql_key_metrics(require_mysql(on.mysql)?),
    },
    Tool {
        name: "mysql_table_stats",
        description: "The 20 MySQL tables with most rows from information_schema.TABLES, of the tables this login may read. table_rows is an estimate for InnoDB, not a count, and MySQL 8 may keep it for a day; data and index length are bytes.",
        schema: Some("Restrict to a specific schema/database (default: all non-system schemas)"),
        answer: |on, schema| mysql_table_stats(require_mysql(on.mysql)?, schema),
    },
    Tool {
        name: "pgbouncer_pools",
        description: "pgBouncer pools (SHOW POOLS): clients active and waiting (cl_waiting), server connections, maxwait (seconds the oldest client has waited). Requires PGBOUNCER_ADMIN_URL env var (e.g. postgresql://pgbouncer@127.0.0.1:6432/pgbouncer).",
        schema: None,
        answer: |_, _| pgbouncer(pg_stats::pgbouncer_pools),
    },
    Tool {
        name: "pgbouncer_stats",
        description: "pgBouncer statistics per database (SHOW STATS): total_* since it started, avg_* over its last stats period. Requires PGBOUNCER_ADMIN_URL env var.",
        schema: None,
        answer: |_, _| pgbouncer(pg_stats::pgbouncer_stats),
    },
];

/// The registry as `tools/list` answers it.
fn tools_list() -> Value {
    TOOLS
        .iter()
        .map(|tool| {
            let input = match tool.schema {
                Some(about) => json!({
                    "type": "object",
                    "properties": { "schema": { "type": "string", "description": about } },
                    "required": [],
                    "additionalProperties": false
                }),
                None => json!({ "type": "object", "properties": {}, "required": [] }),
            };
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": input
            })
        })
        .collect()
}

// ─── Tool dispatch ──────────────────────────────────────────────────────────

/// Answer the tool `name`; an `Err` is what the client gets with `isError`.
fn call_tool(name: &str, args: &Value, on: Servers<'_>) -> anyhow::Result<Value> {
    let tool = TOOLS
        .iter()
        .find(|tool| tool.name == name)
        .ok_or_else(|| refused(format!("unknown tool: {name}")))?;
    let schema = schema_argument(tool, args)?;
    let body = (tool.answer)(on, schema)?;
    Ok(json!({ "content": [{ "type": "text", "text": body }] }))
}

/// A request the client has to correct.
fn refused(why: String) -> anyhow::Error {
    crate::error::coded(crate::error::codes::MCP_REQUEST_INVALID, why)
}

/// The `schema` argument of a call; beside it nothing is accepted, and a tool without arguments ignores the placeholder some clients send.
fn schema_argument<'a>(tool: &Tool, args: &'a Value) -> anyhow::Result<Option<&'a str>> {
    if tool.schema.is_none() {
        return Ok(None);
    }
    if args.is_null() {
        return Ok(None);
    }
    let given = args
        .as_object()
        .ok_or_else(|| refused("arguments must be an object".into()))?;
    let mut schema = None;
    for (key, value) in given {
        if key != "schema" {
            return Err(refused(format!("{} takes no argument `{key}`", tool.name)));
        }
        schema = value.as_str();
        if schema.is_none() && !value.is_null() {
            return Err(refused(format!("`schema` must be a string, got {value}")));
        }
    }
    Ok(schema)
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

// ─── Postgres tools ────────────────────────────────────────────────────────

/// The most rows one answer carries.
const SHOWN_ROWS: usize = 200;

/// The first [`SHOWN_ROWS`] rows of `found` as a table, "(no rows)" without one, then what they do not show.
fn table(found: &ServerRows) -> String {
    let shown: Vec<Vec<String>> = found
        .rows
        .iter()
        .take(SHOWN_ROWS)
        .map(|row| row.iter().map(|cell| shown_cell(cell)).collect())
        .collect();
    let mut out = if shown.is_empty() {
        "(no rows)".into()
    } else {
        ascii_table(&found.headers, &shown)
    };
    if found.rows.len() > shown.len() {
        out.push_str(&format!(
            "\n\nNote: the first {} of {} rows are shown.",
            shown.len(),
            found.rows.len()
        ));
    }
    if let Some(note) = &found.note {
        out.push_str(&format!("\n\nNote: {note}."));
    }
    out
}

/// The most characters one cell shows.
const SHOWN_CHARS: usize = 100;

/// `cell` on one line: its credentials masked first, each run of white space one space, then cut at [`SHOWN_CHARS`].
fn shown_cell(cell: &str) -> String {
    let masked = crate::redact::redact_secrets(cell);
    let line = masked.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(SHOWN_CHARS) {
        Some((end, _)) => format!("{}...", line.get(..end).unwrap_or(&line)),
        None => line,
    }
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
    Ok(format!("Checkpoint counters\n\n{}", table(&found)))
}

fn pg_table_stats(url: &str, schema: Option<&str>) -> anyhow::Result<String> {
    let found = pg_stats::table_stats(url, schema)?;
    Ok(format!("Table stats (top 20)\n\n{}", table(&found)))
}

fn pg_locks(url: &str) -> anyhow::Result<String> {
    let found = pg_stats::relation_locks(url)?;
    if found.rows.is_empty() {
        return Ok("No other session holds a relation-level lock.".into());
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
        pg_top_queries_by_io, require_mysql, require_pg, table,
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

    /// A password is masked in its own cell before the cut, so it neither shows nor takes the rows after it.
    #[test]
    fn a_password_cut_short_takes_no_other_row_with_it() {
        use crate::source::ServerRows;
        let filler = "x".repeat(80);
        let rows = [
            format!(
                "SELECT '{filler}', password = 'hunter2 and a long tail that runs past the cut"
            ),
            format!("/* {filler} */ CALL f('postgresql://u:topsecret@h/db')"),
            "SELECT 'later'".to_string(),
        ];
        let found = ServerRows {
            headers: vec!["q".into()],
            rows: rows.map(|q| vec![q]).to_vec(),
            note: None,
        };
        let out = table(&found);
        assert_eq!(out.lines().count(), 5, "{out}");
        assert!(out.contains("SELECT 'later'"), "{out}");
        assert!(!out.contains("hunter") && !out.contains("topsec"), "{out}");
    }

    /// A statement of several lines stays on its row.
    #[test]
    fn a_cell_stays_on_its_row_and_a_long_answer_says_what_it_leaves_out() {
        use crate::source::ServerRows;
        let found = ServerRows {
            headers: vec!["q".into()],
            rows: vec![vec!["a\n  b".into()]; 201],
            note: Some("more is hidden".into()),
        };
        let out = table(&found);
        assert!(out.starts_with("q  \n---\na b\n"), "{out}");
        assert_eq!(out.matches("a b").count(), 200);
        assert!(
            out.ends_with("Note: the first 200 of 201 rows are shown.\n\nNote: more is hidden."),
            "{out}"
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
    fn the_checkpoint_counters_are_titled() {
        use rivet_source_pg::facade::connect::postgres::wire_recorder::{
            Answer, Script, answering_server,
        };
        let script = |statement, column, cell: &[u8]| Script {
            statement,
            params: Vec::new(),
            columns: vec![column],
            rows: vec![vec![Some(cell.to_vec())]],
        };
        let (url, _queries) = answering_server(Answer::Scripted(vec![
            script("to_regclass", 16, &[1]),
            script("FROM pg_stat_checkpointer", 25, b"7"),
        ]));
        let out = pg_checkpoint_pressure(&url).unwrap();
        assert!(out.starts_with("Checkpoint counters\n\n"), "{out}");
        assert!(out.ends_with("\n7"), "{out}");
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
        assert_eq!(shown(pg_locks, &["t"]), "Relation locks (1)\n\nc0\n--\nt ");
        assert_eq!(
            shown(pg_locks, &[]),
            "No other session holds a relation-level lock."
        );
        assert!(
            shown(pg_top_queries_by_io, &[])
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
        let err = crate::mcp::call_tool("nope", &serde_json::Value::Null, NONE).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_MCP_REQUEST_INVALID", 1);
    }

    const NONE: crate::mcp::Servers<'static> = crate::mcp::Servers {
        pg: None,
        mysql: None,
    };

    /// A tool that takes an argument refuses one it would ignore; a tool without one ignores a client's placeholder.
    #[test]
    fn an_argument_a_tool_would_misread_is_refused() {
        use serde_json::json;
        for tool in crate::mcp::TOOLS {
            for args in [json!({"table": "x"}), json!({"schema": 7}), json!([1])] {
                let read = crate::mcp::schema_argument(tool, &args);
                match tool.schema {
                    Some(_) => crate::error::assert_coded(
                        &read.unwrap_err(),
                        "RIVET_MCP_REQUEST_INVALID",
                        1,
                    ),
                    None => assert_eq!(read.unwrap(), None),
                }
            }
        }
    }

    /// The reference page names every tool.
    #[test]
    fn the_reference_page_lists_every_tool() {
        let page = include_str!("../docs/reference/mcp.md");
        for tool in crate::mcp::TOOLS {
            assert!(
                page.contains(&format!("| `{}` |", tool.name)),
                "{}",
                tool.name
            );
        }
    }

    /// A failure reaches the client as a failure, with no password in it.
    #[test]
    fn a_failed_tool_sets_is_error_and_masks_the_password() {
        let call = serde_json::json!({"params": {"name": "pg_locks"}});
        let url = "postgresql://rivet:s3cret@127.0.0.1:1/orders";
        let answer = crate::mcp::dispatch("tools/call", &call, Some(url), None).unwrap();
        assert_eq!(answer["isError"], true, "{answer}");
        assert!(!answer.to_string().contains("s3cret"), "{answer}");
        assert!(crate::mcp::dispatch("ping", &call, None, None).is_ok());
    }
}
