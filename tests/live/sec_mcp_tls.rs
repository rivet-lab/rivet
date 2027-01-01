//! SEC-RED tests for the `rivet-mcp` server (`src/mcp.rs`).
//!
//! Cluster `mcp-tls` covers three audited issues in the MCP diagnostics
//! server, which talks JSON-RPC 2.0 over stdio to a prompt-injectable client
//! (an LLM such as Claude Desktop / Claude Code):
//!
//!   * V10 (MEDIUM) `src/mcp.rs:400` `mysql_pool` builds `Opts` from the URL
//!     with NO `ssl_opts`, so MySQL MCP diagnostics never use TLS even when the
//!     URL asks for it.
//!   * V18 (LOW)    `src/mcp.rs:219` `pg_connect` (and `pgbouncer_query`)
//!     hardcode `postgres::NoTls`, ignoring `sslmode=require`.
//!   * V11 (LOW)    `src/mcp.rs:43` / `:86` / `:213` error paths return the raw
//!     driver error to the client (`e.to_string()` / `format!("error: {e}")`)
//!     with NO pass through `rivet_core::facade::redact::redact_secrets`.
//!
//! ## Why these are NOT cleanly unit-testable from `tests/` (feasible = false)
//!
//! The two TLS issues live in *private* connection builders — `mcp::mysql_pool`
//! and `mcp::pg_connect` are `fn`, not `pub fn`, so they are unreachable from an
//! integration-test crate. The only public seam is `rivet::mcp::run_stdio`,
//! which is driven here through the `rivet-mcp` binary. But `run_stdio` opens a
//! *live* connection inside each tool call (the builders are not pure
//! constructors — `mysql::Pool::new` / `postgres::Client::connect` dial the
//! socket), so "TLS was negotiated" can only be observed against a
//! TLS-*capable* server. The docker stack is plaintext 127.0.0.1 loopback (the
//! task forbids assuming docker TLS), so there is no environment in which these
//! assertions can be made RED today.
//!
//! For V11, an empirical probe of the built binary (every error shape:
//! connect-refused, URL parse error, bad scheme, bad port, TLS-handshake
//! failure, access-denied) showed neither the `postgres` nor the `mysql`
//! driver ever echoes the password into its error string. rivet itself never
//! interpolates the URL into an mcp error either. So a live "no leak" assertion
//! through `run_stdio` would pass against *today's* vulnerable code — it is not
//! reliably RED, because the (absent) leak depends on third-party driver output
//! that happens to be well-behaved in every reproducible case. The
//! deterministic V11 assertion ("mcp error formatting routes through
//! `redact_secrets`") can only be made once the private `dispatch`/`text`
//! helpers are refactored to a redacting chokepoint — i.e. in the fix wave.
//!
//! ## Fix direction (for the fix wave)
//!
//!   * V10 / V18: route mcp connection construction through the already
//!     TLS-aware source helpers — `crate::source::mysql::connect_pool(url, tls)`
//!     and `crate::source::postgres::connect_with_tls(url, tls)` (which derive a
//!     `TlsConfig` from `sslmode` / `ssl` URL params) — instead of the bare
//!     `Opts::from_url` + `NoTls` builders in `mcp.rs`. Then the existing
//!     `tests/live_pool_safety.rs` / source-level TLS tests cover the path, and
//!     a unit test on the (now shared) builder can assert `ssl_opts.is_some()`
//!     when the URL enforces TLS.
//!   * V11: wrap every mcp error-to-client boundary
//!     (`run_stdio`'s `e.to_string()`, `dispatch`'s `format!("error: {e}")`,
//!     `text`'s `format!("error: {e}")`) in `rivet_core::facade::redact::redact_secrets`,
//!     then unit-test that a credentialed URL embedded in an error is redacted
//!     (the seam `rivet_core::facade::redact::redact_secrets` is already `pub`).
//!
//! The tests below are written against the stable seams that DO exist today
//! (the `rivet-mcp` binary + the `pub` `rivet_core::facade::redact::redact_secrets`) so they
//! compile now and document the SECURE behavior. They carry `#[ignore]` because
//! they cannot be made reliably-RED until the production seam above exists; the
//! fix wave converts them into true assertions on the shared TLS-aware builder.

use crate::common::need::{Mysql, Mysql57, PgBouncer, Postgres, Postgres12, PostgresCdc, needs};
use crate::common::*;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use serde_json::{Value, json};

/// Minimal JSON-RPC-over-stdio driver for the `rivet-mcp` binary, mirroring the
/// harness in `tests/mcp_contract.rs`. Spawned with caller-supplied DB-URL args
/// so each SEC test can point the server at a deliberately hostile URL.
struct McpProc {
    child: Child,
    reader: BufReader<ChildStdout>,
    writer: ChildStdin,
}

impl McpProc {
    fn start(extra_args: &[&str]) -> Self {
        Self::start_with(extra_args, &[])
    }

    fn start_with(extra_args: &[&str], envs: &[(&str, &str)]) -> Self {
        let mut args = vec!["--stdio"];
        args.extend_from_slice(extra_args);
        let mut child = Command::new(rivet_mcp_bin())
            .args(&args)
            .envs(envs.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rivet-mcp");
        let stdout = child.stdout.take().unwrap();
        let writer = child.stdin.take().unwrap();
        Self {
            child,
            reader: BufReader::new(stdout),
            writer,
        }
    }

    fn send(&mut self, msg: &Value) {
        let line = serde_json::to_string(msg).unwrap() + "\n";
        self.writer.write_all(line.as_bytes()).unwrap();
        self.writer.flush().unwrap();
    }

    fn recv(&mut self) -> Value {
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        serde_json::from_str(line.trim()).expect("valid JSON from MCP server")
    }

    fn close(mut self) {
        drop(self.writer); // close stdin → EOF → server exits
        let _ = self.child.wait();
    }
}

/// Initialize the server, call one tool, and return the full JSON-RPC response.
fn call_tool(proc: &mut McpProc, tool: &str) -> Value {
    proc.send(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}));
    proc.recv();
    proc.send(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": { "name": tool, "arguments": {} }
    }));
    proc.recv()
}

/// Flatten the whole response (every text field + the raw envelope) into one
/// string so a leak anywhere in the payload is caught.
fn full_payload(resp: &Value) -> String {
    serde_json::to_string(resp).unwrap_or_default()
}

#[test]
#[ignore = "live: pg (and not reliably RED until mcp routes errors through redact_secrets)"]
fn sec_mcp_error_is_redacted_pg() {
    let _pg_held = needs::<Postgres>();
    let secret = unique_name("leakpwpg");
    // Point at the live PG host but a non-existent database so the connect/auth
    // path errors with a credentialed URL in scope.
    let url = format!(
        "postgresql://rivet:{secret}@127.0.0.1:5432/{}",
        unique_name("nodb")
    );
    let mut proc = McpProc::start(&["--pg-url", &url]);
    let resp = call_tool(&mut proc, "pg_checkpoint_pressure");
    proc.close();

    let payload = full_payload(&resp);
    assert!(
        !payload.contains(&secret),
        "mcp must redact the URL password before returning the error to the client; \
         leaked secret {secret} in: {payload}"
    );
    // And the rivet redactor (the chokepoint the fix must use) does strip it,
    // proving the assertion is about wiring, not about the redactor itself.
    assert!(
        !rivet_core::facade::redact::redact_secrets(&payload).contains(&secret),
        "redact_secrets must strip the embedded URL password"
    );
}

// SEC-RED V11: same invariant for the MySQL tool path.
#[test]
#[ignore = "live: mysql (and not reliably RED until mcp routes errors through redact_secrets)"]
fn sec_mcp_error_is_redacted_mysql() {
    let _mysql = needs::<Mysql>();
    let secret = unique_name("leakpwmy");
    let url = format!(
        "mysql://rivet:{secret}@127.0.0.1:3306/{}",
        unique_name("nodb")
    );
    let mut proc = McpProc::start(&["--mysql-url", &url]);
    let resp = call_tool(&mut proc, "mysql_processlist");
    proc.close();

    let payload = full_payload(&resp);
    assert!(
        !payload.contains(&secret),
        "mcp must redact the URL password before returning the error to the client; \
         leaked secret {secret} in: {payload}"
    );
    assert!(
        !rivet_core::facade::redact::redact_secrets(&payload).contains(&secret),
        "redact_secrets must strip the embedded URL password"
    );
}

// SEC-RED V18: a Postgres MCP URL that requests TLS (`sslmode=require`) must NOT
// fall through to the hardcoded `NoTls` transport. The secure server either
// negotiates TLS or refuses; it must never silently connect in plaintext.
//
// This cannot be made RED against the docker stack (plaintext loopback, no TLS
// listener), so it is gated and documents intent only. The fix routes mcp
// through `crate::source::postgres::connect_with_tls`, after which a
// TLS-capable fixture would let this assert a real handshake.
#[test]
#[ignore = "live: pg with TLS listener — docker pg is plaintext; fix routes mcp through source::postgres::connect_with_tls"]
fn sec_mcp_pg_honors_sslmode() {
    let _pg_held = needs::<Postgres>();
    // sslmode=require against a server that cannot do TLS must error, not
    // silently downgrade to NoTls. (Docker PG is plaintext, so today this hits
    // the hardcoded NoTls path and connects regardless of sslmode — the vuln.)
    let url = "postgresql://rivet:rivet@127.0.0.1:5432/rivet?sslmode=require";
    let mut proc = McpProc::start(&["--pg-url", url]);
    let resp = call_tool(&mut proc, "pg_checkpoint_pressure");
    proc.close();

    let payload = full_payload(&resp);
    let is_error =
        resp["result"]["isError"].as_bool().unwrap_or(false) || payload.contains("error:");
    assert!(
        is_error,
        "pg MCP tool with sslmode=require against a non-TLS server must refuse, \
         not silently connect over NoTls; got: {payload}"
    );
}

// SEC-RED V10: a MySQL MCP URL that requests TLS (`sslmode=require`) must reach
// the TLS-aware seam (`crate::source::mysql::connect_pool` with `ssl_opts`), not
// die in the driver's URL parser — the mysql crate refuses any parameter it does
// not know, so the MCP must strip `sslmode` after reading it (`source::url_tls`).
// The oracle is the ABSENCE of the parse error: any other outcome (a TLS
// handshake failure on a plaintext server, or a TLS connect) is the product.
#[test]
#[ignore = "live: mysql TLS posture depends on the stand's listener; asserts the URL parses"]
fn sec_mcp_mysql_pool_sets_ssl_opts() {
    let mysql = needs::<Mysql>();
    let url = format!("{}?sslmode=require", mysql.url());
    let mut proc = McpProc::start(&["--mysql-url", &url]);
    let resp = call_tool(&mut proc, "mysql_processlist");
    proc.close();

    let payload = full_payload(&resp);
    assert!(!payload.is_empty(), "the tool must answer; got: {resp}");
    assert!(
        !payload.contains("Unknown URL parameter"),
        "the MCP must strip `sslmode` before the mysql driver parses the URL, or every \
         TLS spelling fails as a parse error; got: {payload}"
    );
}

/// The MySQL tools that read the server answer with its rows over the session they dial.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mcp_mysql_tools_answer_with_the_servers_rows() {
    let mysql = needs::<Mysql>();
    let _seeded = seed_mysql_numeric_table(3);
    let ask = |tool: &str| {
        let mut proc = McpProc::start(&["--mysql-url", &mysql.url()]);
        let resp = call_tool(&mut proc, tool);
        proc.close();
        full_payload(&resp)
    };
    let (processes, stats) = (ask("mysql_processlist"), ask("mysql_table_stats"));
    assert!(processes.contains("SHOW PROCESSLIST ("), "{processes}");
    assert!(stats.contains("InnoDB"), "{stats}");
    let metrics = ask("mysql_key_metrics");
    for name in ["Innodb_log_waits", "Threads_connected", "Aborted_connects"] {
        assert!(metrics.contains(name), "{name}: {metrics}");
    }
}

/// Both pgBouncer tools answer with the rows of its admin console.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mcp_pgbouncer_tools_answer_with_the_consoles_rows() {
    let url = needs::<PgBouncer>().url();
    let console = format!("{}pgbouncer", url.trim_end_matches("rivet"));
    for (tool, column) in [
        ("pgbouncer_pools", "cl_waiting"),
        ("pgbouncer_stats", "total_xact_count"),
    ] {
        let mut proc = McpProc::start_with(&[], &[("PGBOUNCER_ADMIN_URL", &console)]);
        let answer = full_payload(&call_tool(&mut proc, tool));
        proc.close();
        assert!(
            answer.contains(column) && answer.contains("pgbouncer"),
            "{answer}"
        );
    }
}

/// Ask `holds` until it is true, ten seconds at most.
fn wait_until(what: &str, mut holds: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !holds() {
        assert!(start.elapsed().as_secs() < 10, "never: {what}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// The tools the server lists.
fn listed(proc: &mut McpProc) -> Vec<String> {
    proc.send(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}));
    let tools = proc.recv()["result"]["tools"].clone();
    let tools = tools.as_array().expect("a tool list");
    tools
        .iter()
        .map(|t| t["name"].as_str().expect("a name").to_string())
        .collect()
}

/// The table rows `tool` answers, each as column name to cell; a failed call fails the test.
fn rows_of(proc: &mut McpProc, tool: &str, args: &Value) -> (Vec<HashMap<String, String>>, String) {
    proc.send(&json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
        "params":{"name":tool,"arguments":args}}));
    let result = proc.recv()["result"].clone();
    let text = result["content"][0]["text"].as_str().unwrap_or_default();
    assert_ne!(result["isError"], true, "{tool}: {text}");
    let lines: Vec<&str> = text.lines().collect();
    let cells =
        |line: &str| -> Vec<String> { line.split(" | ").map(|c| c.trim().to_string()).collect() };
    let Some(rule) = lines.iter().position(|l| l.contains("-+-")) else {
        return (Vec::new(), text.to_string());
    };
    let names = cells(lines[rule - 1]);
    let rows = lines[rule + 1..]
        .iter()
        .take_while(|l| !l.is_empty())
        .map(|l| names.iter().cloned().zip(cells(l)).collect())
        .collect();
    (rows, text.to_string())
}

/// The row whose `column` is `value`.
fn row<'a>(
    rows: &'a [HashMap<String, String>],
    column: &str,
    value: &str,
) -> &'a HashMap<String, String> {
    rows.iter()
        .find(|r| r[column] == value)
        .unwrap_or_else(|| panic!("no {column} = {value} in {rows:?}"))
}

/// One PostgreSQL tool against the same server read by the `postgres` client; a tool without an arm fails.
fn postgres_tool_agrees(tool: &str, url: &str) {
    let connect = || postgres::Client::connect(url, postgres::NoTls).expect("connect");
    let mut c = connect();
    let mut proc = McpProc::start(&["--pg-url", url]);
    let mut ask = |args: Value| rows_of(&mut proc, tool, &args);
    let pid = |c: &mut postgres::Client| -> String {
        let pid: i32 = c.query_one("SELECT pg_backend_pid()", &[]).unwrap().get(0);
        pid.to_string()
    };
    let count =
        |c: &mut postgres::Client, sql: &str| -> i64 { c.query_one(sql, &[]).unwrap().get(0) };
    match tool {
        "pg_active_sessions" | "pg_locks" => {
            let lock = "LOCK TABLE public.users IN SHARE UPDATE EXCLUSIVE MODE";
            let (mut holder, mut waiter) = (connect(), connect());
            let (held, waits) = (pid(&mut holder), pid(&mut waiter));
            let secret = format!("password = 'hunter2 {}'", "and a long tail ".repeat(10));
            holder
                .batch_execute(&format!("BEGIN; {lock} /* {secret} */"))
                .unwrap();
            let sql = format!("BEGIN; {lock}\n/* password=hunter2 */; ROLLBACK");
            let waiting = std::thread::spawn(move || waiter.batch_execute(&sql).unwrap());
            wait_until("the second session waits for the lock", || {
                let sql =
                    format!("SELECT count(*) FROM pg_locks WHERE NOT granted AND pid = {waits}");
                count(&mut c, &sql) > 0
            });
            let (rows, text) = ask(json!({}));
            holder.batch_execute("ROLLBACK").unwrap();
            waiting.join().unwrap();
            let (holds, waits) = (row(&rows, "pid", &held), row(&rows, "pid", &waits));
            if tool == "pg_locks" {
                let told =
                    |r: &HashMap<String, String>| (r["relation"].clone(), r["granted"].clone());
                assert_eq!(told(holds), ("users".into(), "true".into()));
                assert_eq!(told(waits), ("users".into(), "false".into()));
            } else {
                assert_eq!(holds["state"], "idle in transaction");
                assert_eq!(waits["blocked_by"], held, "{text}");
                assert!(
                    text.contains("password=") && !text.contains("hunter2"),
                    "{text}"
                );
            }
        }
        "pg_checkpoint_pressure" => {
            let new: bool = c
                .query_one(
                    "SELECT to_regclass('pg_stat_checkpointer') IS NOT NULL",
                    &[],
                )
                .unwrap()
                .get(0);
            let sql = match new {
                true => "SELECT num_requested FROM pg_stat_checkpointer",
                false => "SELECT checkpoints_req FROM pg_stat_bgwriter",
            };
            let before = count(&mut c, sql);
            let said: i64 = ask(json!({})).0[0]["checkpoints_req"].parse().unwrap();
            let after = count(&mut connect(), sql);
            assert!(
                (before..=after).contains(&said),
                "{before} <= {said} <= {after}"
            );
        }
        "pg_table_stats" => {
            let sql = "SELECT n_live_tup FROM pg_stat_user_tables
                       WHERE schemaname = 'public' AND relname = 'users'";
            let (rows, _) = ask(json!({"schema": "public"}));
            assert!(rows.iter().all(|r| r["schemaname"] == "public"), "{rows:?}");
            let said = &row(&rows, "tablename", "users")["n_live_tup"];
            assert_eq!(*said, count(&mut c, sql).to_string());
        }
        "pg_top_queries_by_io" => {
            let loaded = count(
                &mut c,
                "SELECT count(*) FROM pg_settings WHERE name = 'pg_stat_statements.max'",
            ) > 0;
            if !loaded {
                assert!(ask(json!({})).1.contains("extension is not installed"));
                return;
            }
            c.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                .unwrap();
            let (rows, text) = ask(json!({}));
            assert!(!rows.is_empty(), "{text}");
            for said in rows {
                let calls: i64 = said["calls"].parse().unwrap();
                let io: f64 = said["io_ms"].parse().unwrap();
                assert!(calls > 0 && io >= 0.0, "{text}");
            }
        }
        other => panic!("{other} has no second source: add its arm here"),
    }
    proc.close();
}

/// One MySQL tool against the same server read by the `mysql` client; a tool without an arm fails.
fn mysql_tool_agrees(tool: &str, url: &str) {
    use mysql::prelude::Queryable;
    let connect = || mysql::Conn::new(url).expect("connect");
    let mut c = connect();
    let mut proc = McpProc::start(&["--mysql-url", url]);
    match tool {
        "mysql_processlist" => {
            let mut other = connect();
            let id = other.connection_id().to_string();
            let asleep = std::thread::spawn(move || other.query_drop("SELECT SLEEP(3)").unwrap());
            wait_until("the other session runs", || {
                let n: Option<u8> = c
                    .query_first(format!("SELECT 1 FROM information_schema.processlist WHERE id = {id} AND command = 'Query'"))
                    .unwrap();
                n.is_some()
            });
            let (rows, _) = rows_of(&mut proc, tool, &json!({}));
            asleep.join().unwrap();
            assert_eq!(row(&rows, "Id", &id)["Info"], "SELECT SLEEP(3)");
        }
        "mysql_key_metrics" => {
            let read = |c: &mut mysql::Conn| -> u64 {
                let (_, n): (String, u64) = c
                    .query_first("SHOW GLOBAL STATUS LIKE 'Connections'")
                    .unwrap()
                    .unwrap();
                n
            };
            let before = read(&mut c);
            let (rows, _) = rows_of(&mut proc, tool, &json!({}));
            let said: u64 = row(&rows, "metric", "Connections")["value"]
                .parse()
                .unwrap();
            let after = read(&mut c);
            assert!(
                (before..=after).contains(&said),
                "{before} <= {said} <= {after}"
            );
        }
        "mysql_table_stats" => {
            let sql = "SELECT table_rows FROM information_schema.tables
                       WHERE table_schema = 'rivet' AND table_name = 'users'";
            let truth: u64 = c.query_first(sql).unwrap().unwrap();
            let (rows, _) = rows_of(&mut proc, tool, &json!({"schema": "rivet"}));
            let rows: Vec<HashMap<String, String>> = rows
                .into_iter()
                .map(|r| r.into_iter().map(|(k, v)| (k.to_lowercase(), v)).collect())
                .collect();
            assert!(
                rows.iter().all(|r| r["table_schema"] == "rivet"),
                "{rows:?}"
            );
            assert_eq!(
                row(&rows, "table_name", "users")["table_rows"],
                truth.to_string()
            );
        }
        other => panic!("{other} has no second source: add its arm here"),
    }
    proc.close();
}

/// One pgBouncer tool against the rows the admin console gives the `postgres` client.
fn pgbouncer_tool_agrees(tool: &str, console: &str) {
    let sql = match tool {
        "pgbouncer_pools" => "SHOW POOLS",
        "pgbouncer_stats" => "SHOW STATS",
        other => panic!("{other} has no second source: add its arm here"),
    };
    let mut proc = McpProc::start_with(&[], &[("PGBOUNCER_ADMIN_URL", console)]);
    let (rows, text) = rows_of(&mut proc, tool, &json!({}));
    proc.close();
    let mut c = postgres::Client::connect(console, postgres::NoTls).expect("connect");
    let answer = c.simple_query(sql).unwrap();
    let truth = answer.iter().find_map(|m| {
        let postgres::SimpleQueryMessage::Row(row) = m else {
            return None;
        };
        (row.get("database") == Some("pgbouncer")).then_some(row)
    });
    let truth = truth.expect("the console's own row");
    let said = row(&rows, "database", "pgbouncer");
    let columns: Vec<&str> = truth.columns().iter().map(|c| c.name()).collect();
    assert!(columns.iter().all(|c| said.contains_key(*c)), "{text}");
    assert_eq!(said.len(), columns.len(), "{text}");
}

/// Every PostgreSQL tool the server lists, on the version the CDC stand runs (the nightly scout runs 13 and 17).
#[test]
#[ignore = "live: requires docker compose stand"]
fn mcp_postgres_tools_agree_with_the_server() {
    let url = needs::<PostgresCdc>().url();
    let mut proc = McpProc::start(&[]);
    let tools = listed(&mut proc);
    proc.close();
    for tool in tools.iter().filter(|t| t.starts_with("pg_")) {
        postgres_tool_agrees(tool, &url);
    }
}

/// Every tool the server lists, on the oldest and the default server of its kind.
#[test]
#[ignore = "live: requires docker compose stand"]
fn every_listed_mcp_tool_agrees_with_the_server_it_asks() {
    let ((old, new), (my, my57), pool) =
        needs::<((Postgres12, Postgres), (Mysql, Mysql57), PgBouncer)>();
    let root = |url: String| url.replace("rivet:rivet@", "root:rivet@");
    let console = format!("{}pgbouncer", pool.url().trim_end_matches("rivet"));
    let mut proc = McpProc::start(&[]);
    let tools = listed(&mut proc);
    proc.close();
    assert!(!tools.is_empty());
    for tool in &tools {
        match tool.split('_').next() {
            Some("pg") => [old.url(), new.url()]
                .iter()
                .for_each(|url| postgres_tool_agrees(tool, url)),
            Some("mysql") => [my.url(), my57.url()]
                .into_iter()
                .for_each(|url| mysql_tool_agrees(tool, &root(url))),
            Some("pgbouncer") => pgbouncer_tool_agrees(tool, &console),
            _ => panic!("{tool} has no second source: add its server here"),
        }
    }
}
