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

use crate::common::need::{
    self, MongoAuth, Mysql, Mysql57, PgBouncer, Postgres, Postgres12, PostgresCdc, needs,
};
use crate::common::*;
use crate::server_scene::{PLANTED, PlainLogin, SCENE_SECRET, ServerScene};
use rivet::config::SourceType;
use rivet::config::capability::EngineCapabilities as _;
use rivet_source::facade::source::server_stats::ServerQuestion;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use serde_json::{Value, json};

/// Minimal JSON-RPC-over-stdio driver for the `rivet-mcp` binary, mirroring the
/// harness in `tests/mcp_contract.rs`. Spawned with caller-supplied DB-URL args
/// so each SEC test can point the server at a deliberately hostile URL.
pub(crate) struct McpProc {
    child: Child,
    reader: BufReader<ChildStdout>,
    writer: ChildStdin,
}

impl McpProc {
    fn start(extra_args: &[&str]) -> Self {
        Self::start_with(extra_args, &[])
    }

    pub(crate) fn start_with(extra_args: &[&str], envs: &[(&str, &str)]) -> Self {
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

    pub(crate) fn close(mut self) {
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
    let resp = call_tool(&mut proc, "server_health");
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
    let resp = call_tool(&mut proc, "server_health");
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
    let resp = call_tool(&mut proc, "server_health");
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
    let resp = call_tool(&mut proc, "server_health");
    proc.close();

    let payload = full_payload(&resp);
    assert!(!payload.is_empty(), "the tool must answer; got: {resp}");
    assert!(
        !payload.contains("Unknown URL parameter"),
        "the MCP must strip `sslmode` before the mysql driver parses the URL, or every \
         TLS spelling fails as a parse error; got: {payload}"
    );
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
pub(crate) fn listed(proc: &mut McpProc) -> Vec<String> {
    proc.send(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}));
    let tools = proc.recv()["result"]["tools"].clone();
    let tools = tools.as_array().expect("a tool list");
    tools
        .iter()
        .map(|t| t["name"].as_str().expect("a name").to_string())
        .collect()
}

/// The table rows `tool` answers, each as column name to cell; a failed call fails the test.
pub(crate) fn rows_of(
    proc: &mut McpProc,
    tool: &str,
    args: &Value,
) -> (Vec<HashMap<String, String>>, String) {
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
pub(crate) fn row<'a>(
    rows: &'a [HashMap<String, String>],
    column: &str,
    value: &str,
) -> &'a HashMap<String, String> {
    rows.iter()
        .find(|r| r[column] == value)
        .unwrap_or_else(|| panic!("no {column} = {value} in {rows:?}"))
}

/// `value` as a number.
pub(crate) fn number(value: &str) -> f64 {
    let read = value.parse();
    read.unwrap_or_else(|e| panic!("{value} is no number: {e}"))
}

/// The row of the session an answer names by its id or its client.
fn session<'a>(
    rows: &'a [HashMap<String, String>],
    who: &str,
    text: &str,
) -> &'a HashMap<String, String> {
    rows.iter()
        .find(|r| r["session"] == who || (who.starts_with(' ') && r["client"].contains(who.trim())))
        .unwrap_or_else(|| panic!("no session {who} in {text}"))
}

/// The answer `tool` gives to `question` about `scene` is what the engine's own client saw or made.
fn is_what_the_client_saw(
    question: ServerQuestion,
    tool: &str,
    proc: &mut McpProc,
    scene: &ServerScene,
) {
    let of_schema = question == ServerQuestion::TableSizes;
    let args = if of_schema {
        json!({ "schema": scene.schema })
    } else {
        json!({})
    };
    let (rows, text) = rows_of(proc, tool, &args);
    assert!(!text.contains(SCENE_SECRET), "{text}");
    let measured = |(measure, value): &(String, String)| {
        assert_eq!(&row(&rows, "measure", measure)["value"], value, "{text}");
    };
    match question {
        ServerQuestion::Health => {
            measured(&scene.health);
            let waits = ["blocked_sessions", "row_lock_waits", "blocked_operations"];
            let waiting = rows.iter().find(|r| waits.contains(&r["measure"].as_str()));
            let waiting = waiting.unwrap_or_else(|| panic!("no count of waits in {text}"));
            assert!(number(&waiting["value"]) >= 1.0, "{text}");
        }
        ServerQuestion::ActiveSessions => {
            let (holds, waits) = (
                session(&rows, &scene.blocker, &text),
                session(&rows, &scene.waiter, &text),
            );
            assert_eq!(holds["state"], "idle in transaction", "{text}");
            assert_eq!(waits["state"], "active", "{text}");
            if scene.names_the_holder {
                assert_eq!(waits["blocked_by"], scene.blocker, "{text}");
                let ran = holds["statement"].to_lowercase();
                assert!(ran.contains("update"), "{text}");
            }
        }
        ServerQuestion::BlockedSessions => {
            let of_scene = |r: &&HashMap<String, String>| r["object"] == scene.table;
            let found: Vec<_> = rows.iter().filter(of_scene).collect();
            assert_eq!(found.len(), 1, "{text}");
            assert!(number(&found[0]["waiting_s"]) < 60.0, "{text}");
            if scene.names_the_holder {
                assert_eq!(found[0]["session"], scene.waiter, "{text}");
                assert_eq!(found[0]["blocked_by"], scene.blocker, "{text}");
                assert_eq!(found[0]["blocker_state"], "idle in transaction", "{text}");
            } else {
                assert!(text.contains(scene.blocker.trim()), "{text}");
            }
        }
        ServerQuestion::TableSizes => {
            let said = row(&rows, "table", &scene.table);
            assert_eq!(said["rows_estimate"], "3", "{text}");
            assert!(number(&said["total_bytes"]) > 0.0, "{text}");
        }
        ServerQuestion::TopQueries => {
            assert!(!rows.is_empty() || text.contains("Cannot tell"), "{text}");
            for said in &rows {
                assert!(number(&said["calls"]) >= 0.0, "{text}");
                assert!(number(&said["total_ms"]) >= 0.0, "{text}");
            }
        }
        ServerQuestion::ChangeLog => measured(&scene.change_log),
    }
}

/// The server process for the database at `url`, with the names of its database tools in the order of their questions.
fn asking(url: &str) -> (McpProc, Vec<(ServerQuestion, String)>) {
    let dir = tempfile::tempdir().unwrap();
    let kind = SourceType::from_url_scheme(url).expect("a source URL");
    let config = dir.path().join("rivet.yaml");
    let text = format!(
        "source: {{ type: {}, url: \"{url}\" }}\nexports:\n  - {{ name: e, table: t, format: parquet, \
         destination: {{ type: local, path: ./out }} }}\n",
        kind.key_name()
    );
    std::fs::write(&config, text).unwrap();
    let mut proc = McpProc::start(&["--config", config.to_str().unwrap()]);
    let tools = listed(&mut proc);
    let tools: Vec<_> = ServerQuestion::ALL.into_iter().zip(tools).collect();
    assert_eq!(tools.len(), ServerQuestion::ALL.len());
    (proc, tools)
}

/// Every question to the server of `kind` at `url` while one session waits for another.
fn every_question_agrees(kind: SourceType, url: &str) {
    let scene = ServerScene::on(kind, url);
    let (mut proc, tools) = asking(&scene.url);
    wait_until("the second session waits", || {
        let blocked = &tools[2];
        assert_eq!(blocked.0, ServerQuestion::BlockedSessions);
        let (rows, _) = rows_of(&mut proc, &blocked.1, &json!({}));
        rows.iter().any(|r| r["object"] == scene.table)
    });
    for (question, tool) in &tools {
        is_what_the_client_saw(*question, tool, &mut proc, &scene);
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

/// Every question on the PostgreSQL version the CDC stand runs (the nightly scout runs 13 and 17).
#[test]
#[ignore = "live: requires docker compose stand"]
fn mcp_postgres_tools_agree_with_the_server() {
    let url = needs::<PostgresCdc>().url();
    every_question_agrees(SourceType::Postgres, &url);
}

/// Every question on the change-capture server of every engine and on the oldest one of its kind, and every pgBouncer tool.
#[test]
#[ignore = "live: requires docker compose stand"]
fn every_listed_mcp_tool_agrees_with_the_server_it_asks() {
    let streams = SourceType::ALL.map(need::stream_entry);
    let (old, my57, pool) = need::needs_beside::<(Postgres12, Mysql57, PgBouncer)>(&streams);
    for kind in SourceType::ALL {
        every_question_agrees(kind, &need::stream_url(kind));
    }
    every_question_agrees(SourceType::Postgres, &old.url());
    every_question_agrees(SourceType::Mysql, &my57.url());
    let console = format!("{}pgbouncer", pool.url().trim_end_matches("rivet"));
    for tool in ["pgbouncer_pools", "pgbouncer_stats"] {
        pgbouncer_tool_agrees(tool, &console);
    }
}

/// A login without rights is told what it cannot see, and no question fails.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_login_without_rights_is_told_what_it_cannot_see() {
    let sources: Vec<_> = SourceType::ALL.map(need::source_entry).to_vec();
    need::needs_beside::<MongoAuth>(&sources);
    for kind in SourceType::ALL {
        let login = PlainLogin::on(kind);
        let (mut proc, tools) = asking(login.url());
        for (question, tool) in &tools {
            let (rows, text) = rows_of(&mut proc, tool, &json!({}));
            if *question == ServerQuestion::ActiveSessions {
                let told = ["hidden", "not shown", "Cannot tell", "sees", "only the"];
                assert!(told.iter().any(|t| text.contains(t)), "{kind:?}: {text}");
            }
            assert!(!rows.is_empty() || text.len() > 40, "{kind:?}: {text}");
        }
        proc.close();
    }
}

/// Code another login put where the asking one looks a name up first answers nothing, and the server's own still does.
#[test]
#[ignore = "live: requires docker compose stand"]
fn what_another_login_planted_does_not_answer_for_the_server() {
    let sources: Vec<_> = SourceType::ALL.map(need::source_entry).to_vec();
    need::needs_beside::<()>(&sources);
    let planted = SourceType::ALL.map(|kind| PlainLogin::among_planted(kind).map(|l| (kind, l)));
    for (kind, login) in planted.into_iter().flatten() {
        let (mut proc, tools) = asking(login.url());
        for (question, tool) in &tools {
            let (rows, text) = rows_of(&mut proc, tool, &json!({}));
            assert!(!text.contains(PLANTED), "{kind:?}: {text}");
            if matches!(
                question,
                ServerQuestion::Health | ServerQuestion::TableSizes
            ) {
                assert!(!rows.is_empty(), "{kind:?}: {text}");
            }
        }
        proc.close();
    }
}

/// A name of 0.35 still answers, and says what to call instead.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_former_tool_name_still_answers_and_names_the_new_one() {
    let (pg, my) = needs::<(Postgres, Mysql)>();
    let mut proc = McpProc::start(&["--pg-url", &pg.url(), "--mysql-url", &my.url()]);
    for (former, now) in [
        ("pg_active_sessions", "active_sessions"),
        ("pg_checkpoint_pressure", "server_health"),
        ("pg_table_stats", "table_sizes"),
        ("pg_locks", "blocked_sessions"),
        ("pg_top_queries_by_io", "top_queries"),
        ("mysql_processlist", "active_sessions"),
        ("mysql_key_metrics", "server_health"),
        ("mysql_table_stats", "table_sizes"),
    ] {
        let (_, text) = rows_of(&mut proc, former, &json!({}));
        assert!(text.ends_with(&format!("call {now} instead.")), "{text}");
    }
    proc.close();
}
