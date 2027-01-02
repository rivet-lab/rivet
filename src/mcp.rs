//! MCP (Model Context Protocol) server: read-only questions to a running database server.
//!
//! The public entry point is [`run_stdio`]; it is invoked by the `rivet-mcp`
//! binary in `src/bin/rivet-mcp.rs`. See that file for client integration
//! examples (Claude Desktop, Claude Code).
//!
//! The server speaks JSON-RPC 2.0 over stdin/stdout (one object per line).
//! All tools are read-only — no writes, no DDL.

use crate::config::capability::EngineCapabilities as _;
use crate::config::{Config, SourceType, TlsConfig};
use crate::error::codes;
use crate::load::status::{ReceiverQuestion, ask_receiver};
use crate::secret::Secret;
use crate::source::ServerRows;
use crate::source::engine_interface::SourceLink;
use crate::source::postgres::server_stats as pg_stats;
use crate::source::server_stats::{ServerQuestion, Told, ask};
use anyhow::OrCode as _;
use serde_json::{Value, json};
use std::io::{BufRead, Write};
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

// ─── Public entry point ────────────────────────────────────────────────────

/// One database the process was started for.
#[derive(Clone)]
pub struct Database {
    engine: SourceType,
    url: Secret,
    tls: Option<TlsConfig>,
}

impl Database {
    /// The database at `url`, whose scheme names the engine and whose `sslmode` is the transport policy.
    pub fn at(url: &Secret) -> anyhow::Result<Self> {
        let (url, tls) = crate::config::url::url_tls(url.expose());
        let engine = SourceType::from_url_scheme(&url).ok_or_else(|| {
            refused("--pg-url, --mysql-url or DATABASE_URL names no database rivet-mcp can ask: it must start like postgresql:// or mysql://".into())
        })?;
        Ok(Self {
            engine,
            url: Secret::new(url),
            tls,
        })
    }

    /// The source of the rivet config at `path`, reached as `rivet run` reaches it.
    pub fn of_config(path: &str) -> anyhow::Result<Self> {
        let source = Config::load(path)?.source;
        Ok(Self {
            engine: source.source_type,
            url: source.resolve_url()?,
            tls: source.tls,
        })
    }

    /// Whether a caller cannot tell this database from `other` by name.
    pub fn is_of_engine_of(&self, other: &Self) -> bool {
        self.engine == other.engine
    }

    /// The name a caller picks this database by.
    fn name(&self) -> &'static str {
        self.engine.label()
    }
}

/// What the process was started for: one database per engine, and the config whose loads and stores it may be asked about.
#[derive(Clone, Default)]
pub struct Served {
    pub databases: Vec<Database>,
    pub config: Option<String>,
    /// Held by each [`ReceiverQuestion`] for as long as it runs, also after the client was told that it was given up.
    pub receiving: Running,
}

/// One mark per [`ReceiverQuestion`], which a question that runs holds too.
#[derive(Clone, Default)]
pub struct Running([Arc<()>; ReceiverQuestion::ALL.len()]);

impl Running {
    /// The mark of `question`.
    fn of(&self, question: ReceiverQuestion) -> &Arc<()> {
        let Self([loads, warehouse, stores]) = self;
        match question {
            ReceiverQuestion::Loads => loads,
            ReceiverQuestion::Warehouse => warehouse,
            ReceiverQuestion::Stores => stores,
        }
    }
}

/// Run the MCP server loop on stdin/stdout until EOF, asking what `served` names.
pub fn run_stdio(served: &Served) -> anyhow::Result<()> {
    serve(std::io::stdin().lock(), &mut std::io::stdout(), served)
}

/// Answer each request line of `input` on `out`, asking what `served` names.
fn serve(input: impl BufRead, out: &mut impl Write, served: &Served) -> anyhow::Result<()> {
    for line in input.lines() {
        let line = line.or_code(&codes::CLI_INPUT_UNREADABLE)?;
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                reply(
                    out,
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
                out,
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
        let envelope = match dispatch(method, &msg, served) {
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

        reply(out, &envelope)?;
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

fn dispatch(method: &str, msg: &Value, served: &Served) -> anyhow::Result<Value> {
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

        "tools/list" => Ok(json!({ "tools": tools_list(served) })),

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
            Ok(match call_tool(name, args, served) {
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

/// What a tool asks.
#[derive(Clone, Copy)]
enum Asks {
    /// A database server, whatever its engine.
    Server(ServerQuestion),
    /// The warehouse and the stores of the config.
    Receiver(ReceiverQuestion),
    /// The admin console of pgBouncer.
    PgBouncer(fn(&str) -> anyhow::Result<ServerRows>),
}

/// One tool: what `tools/list` says of it and what it asks.
#[derive(Clone, Copy)]
struct Tool {
    name: &'static str,
    description: &'static str,
    /// What the optional `schema` argument restricts, for a tool that takes it.
    schema: Option<&'static str>,
    asks: Asks,
}

/// The tool that asks `question`.
fn tool_of(question: ServerQuestion) -> Tool {
    let (name, description) = match question {
        ServerQuestion::Health => (
            "server_health",
            "Is this database server healthy enough to be read from now: version, role, open connections and their limit, running statements, blocked sessions, the longest transaction, signs of write or memory pressure. One row per measure with what it means. A counter 'since the start' shows no rate: ask twice and compare.",
        ),
        ServerQuestion::ActiveSessions => (
            "active_sessions",
            "Who works on the server now: every session that runs a statement or holds a transaction open, the oldest transaction first. running_s is the time of the running statement, transaction_s how long its transaction has been open, waits_for what the server says it is doing or waiting on (a lock, the disk, a timer), blocked_by the sessions it waits for. A session 'idle in transaction' runs nothing and still holds its locks; its statement is the last one it ran.",
        ),
        ServerQuestion::BlockedSessions => (
            "blocked_sessions",
            "Who blocks whom: every session that waits for a lock, for how long and on which table, with the session that holds it, its user, client, state and last statement. No row means nothing waits for a lock now.",
        ),
        ServerQuestion::TableSizes => (
            "table_sizes",
            "The 20 largest tables (collections in MongoDB) with indexes: an estimate of the rows, total bytes, and when the statistics the estimate comes from were last renewed. The estimate is not a count.",
        ),
        ServerQuestion::TopQueries => (
            "top_queries",
            "The 10 statements that took most time in all since the server began to count them, with the number of calls, total milliseconds and what they read. Says so when the server keeps no such statistics.",
        ),
        ServerQuestion::ChangeLog => (
            "change_log",
            "Is the server ready for change data capture, and how long may a reader be stopped: the settings capture needs, how much of the change log is kept and from when, and each reader that holds it (replication slots, capture instances).",
        ),
    };
    let schema = match question {
        ServerQuestion::TableSizes => {
            Some("Only the tables of this schema (MySQL and MongoDB: of this database)")
        }
        ServerQuestion::Health
        | ServerQuestion::ActiveSessions
        | ServerQuestion::BlockedSessions
        | ServerQuestion::TopQueries
        | ServerQuestion::ChangeLog => None,
    };
    Tool {
        name,
        description,
        schema,
        asks: Asks::Server(question),
    }
}

const PGBOUNCER_TOOLS: [Tool; 2] = [
    Tool {
        name: "pgbouncer_pools",
        description: "pgBouncer pools (SHOW POOLS): clients active and waiting (cl_waiting), server connections, maxwait (seconds the oldest client has waited). Requires PGBOUNCER_ADMIN_URL env var (e.g. postgresql://pgbouncer@127.0.0.1:6432/pgbouncer).",
        schema: None,
        asks: Asks::PgBouncer(pg_stats::pgbouncer_pools),
    },
    Tool {
        name: "pgbouncer_stats",
        description: "pgBouncer statistics per database (SHOW STATS): total_* since it started, avg_* over its last stats period. Requires PGBOUNCER_ADMIN_URL env var.",
        schema: None,
        asks: Asks::PgBouncer(pg_stats::pgbouncer_stats),
    },
];

/// The tool that asks `question` of the receiving side.
fn receiver_tool(question: ReceiverQuestion) -> Tool {
    let (name, description) = match question {
        ReceiverQuestion::Loads => (
            "load_status",
            "Did the data reach the warehouse: for every table `rivet load` fills, when the last load that succeeded ended and how many rows that load alone wrote (change records for a captured table, not the size of the table), how the last attempt ended (success, failed, refused, or writing when it runs or died), and the finished exports that still wait for a load (waiting_runs, waiting_rows, waiting_since). running_runs counts exports that may still be writing files. An export that failed is not told here, nor is a finished one whose files were removed from the store before a load took them; whether the files of a waiting run still exist is not checked. Read from rivet's state and the manifests beside the files. The ledger keeps the outcome of a load, not its error text.",
        ),
        ReceiverQuestion::Warehouse => (
            "warehouse_status",
            "Does the warehouse let rivet in, and what does it hold: whether the dataset, database or schema of the `load:` block is there, and for every table of the config what stands under its name (table, view, or absent: no such table, or none this login may see; another object: what stands there is not of a kind rivet makes, so look at it in the warehouse before the next load) with a count of its rows where rivet has loaded it, and its change log `<table>__changes` where it has one. The rows are counted now, and of a captured table they include rows deleted in the source, which stay with `__is_deleted` true: compare with the source only after leaving them out. On Snowflake this question wakes the virtual warehouse, which costs credits.",
        ),
        ReceiverQuestion::Stores => (
            "store_status",
            "Does the file store answer, and what lies there: for every place the exports write to, the number of files, how many of them are exported data, their bytes, and the newest exported file with its time. Lists every file under the place, so a store with very many files may take longer than the answer may.",
        ),
    };
    Tool {
        name,
        description,
        schema: None,
        asks: Asks::Receiver(question),
    }
}

/// Every tool the server knows.
fn tools() -> impl Iterator<Item = Tool> {
    let server = ServerQuestion::ALL.into_iter().map(tool_of);
    let receiver = ReceiverQuestion::ALL.into_iter().map(receiver_tool);
    server.chain(receiver).chain(PGBOUNCER_TOOLS)
}

/// The names 0.35 listed, each with the key name of the engine it asked and the question that replaced it; they answer until the next release.
const FORMER_TOOLS: [(&str, &str, ServerQuestion); 8] = [
    (
        "pg_active_sessions",
        "postgres",
        ServerQuestion::ActiveSessions,
    ),
    ("pg_checkpoint_pressure", "postgres", ServerQuestion::Health),
    ("pg_table_stats", "postgres", ServerQuestion::TableSizes),
    ("pg_locks", "postgres", ServerQuestion::BlockedSessions),
    (
        "pg_top_queries_by_io",
        "postgres",
        ServerQuestion::TopQueries,
    ),
    ("mysql_processlist", "mysql", ServerQuestion::ActiveSessions),
    ("mysql_key_metrics", "mysql", ServerQuestion::Health),
    ("mysql_table_stats", "mysql", ServerQuestion::TableSizes),
];

/// The registry as `tools/list` answers it: a tool that asks a server names the ones it can ask.
fn tools_list(served: &Served) -> Value {
    let names: Vec<&str> = served.databases.iter().map(Database::name).collect();
    tools()
        .filter(|tool| served.config.is_some() || !matches!(tool.asks, Asks::Receiver(_)))
        .map(|tool| {
            let mut properties = serde_json::Map::new();
            let mut required = Vec::new();
            if matches!(tool.asks, Asks::Server(_)) && !names.is_empty() {
                let about = "The database to ask, by its engine";
                properties.insert(
                    DATABASE.into(),
                    json!({ "type": "string", "enum": names, "description": about }),
                );
                if names.len() > 1 {
                    required.push(DATABASE);
                }
            }
            if let Some(about) = tool.schema {
                properties.insert(
                    SCHEMA.into(),
                    json!({ "type": "string", "description": about }),
                );
            }
            let takes_any = properties.is_empty();
            json!({
                "name": tool.name,
                "description": tool.description,
                "annotations": { "readOnlyHint": true },
                "inputSchema": {
                    "type": "object",
                    "properties": properties,
                    "required": required,
                    "additionalProperties": takes_any
                }
            })
        })
        .collect()
}

// ─── Tool dispatch ──────────────────────────────────────────────────────────

/// The argument that picks a database.
const DATABASE: &str = "database";

/// The argument that picks a schema.
const SCHEMA: &str = "schema";

/// Answer the tool `name`; an `Err` is what the client gets with `isError`.
fn call_tool(name: &str, args: &Value, served: &Served) -> anyhow::Result<Value> {
    let databases = served.databases.as_slice();
    let former = FORMER_TOOLS.iter().find(|(former, ..)| *former == name);
    let (tool, body) = match former {
        Some((former, engine, question)) => {
            let tool = tool_of(*question);
            let given = match tool.schema {
                Some(_) => arguments(former, &tool, args, false)?,
                None => Arguments::default(),
            };
            let engine = SourceType::from_key_name(engine);
            let database = databases.iter().find(|d| Some(d.engine) == engine);
            let database = database.ok_or_else(|| no_database(former))?;
            let body = answer(database, *question, given.schema)?;
            (
                tool,
                format!(
                    "{body}\n\nNote: {former} goes in the next release; call {} instead.",
                    tool.name
                ),
            )
        }
        None => {
            let tool = tools()
                .find(|tool| tool.name == name)
                .ok_or_else(|| refused(format!("unknown tool: {name}")))?;
            let body = match tool.asks {
                Asks::PgBouncer(read) => pgbouncer(read)?,
                Asks::Receiver(question) => receiver(tool.name, question, served)?,
                Asks::Server(question) => {
                    let given = arguments(name, &tool, args, true)?;
                    answer(
                        picked(name, given.database, databases)?,
                        question,
                        given.schema,
                    )?
                }
            };
            (tool, body)
        }
    };
    log::debug!("mcp: {} answered {} bytes", tool.name, body.len());
    Ok(json!({ "content": [{ "type": "text", "text": body }] }))
}

/// A request the client has to correct.
fn refused(why: String) -> anyhow::Error {
    crate::error::coded(crate::error::codes::MCP_REQUEST_INVALID, why)
}

/// The arguments of one call.
#[derive(Default)]
struct Arguments<'a> {
    database: Option<&'a str>,
    schema: Option<&'a str>,
}

/// The arguments of a call to `name`; one the tool does not take is refused, not ignored.
fn arguments<'a>(
    name: &str,
    tool: &Tool,
    args: &'a Value,
    takes_database: bool,
) -> anyhow::Result<Arguments<'a>> {
    let mut read = Arguments::default();
    if args.is_null() {
        return Ok(read);
    }
    let given = args
        .as_object()
        .ok_or_else(|| refused("arguments must be an object".into()))?;
    for (key, value) in given {
        let slot = match key.as_str() {
            SCHEMA if tool.schema.is_some() => &mut read.schema,
            DATABASE if takes_database => &mut read.database,
            _ => return Err(refused(format!("{name} takes no argument `{key}`"))),
        };
        *slot = value.as_str();
        if slot.is_none() && !value.is_null() {
            return Err(refused(format!("`{key}` must be a string, got {value}")));
        }
    }
    Ok(read)
}

/// The refusal of a question to a database the process was not started for.
fn no_database(tool: &str) -> anyhow::Error {
    crate::error::coded(
        codes::CONFIG_SECRET_UNSET,
        format!(
            "{tool}: rivet-mcp was started without that database; start it with --config <rivet.yaml>, --pg-url, --mysql-url or DATABASE_URL"
        ),
    )
}

/// The database `named` by the caller, or the only one there is.
fn picked<'a>(
    tool: &str,
    named: Option<&str>,
    databases: &'a [Database],
) -> anyhow::Result<&'a Database> {
    let names = || {
        let names: Vec<&str> = databases.iter().map(Database::name).collect();
        names.join(", ")
    };
    match (named, databases) {
        (_, []) => Err(no_database(tool)),
        (None, [only]) => Ok(only),
        (None, _) => Err(refused(format!("name the `database` to ask: {}", names()))),
        (Some(named), _) => databases
            .iter()
            .find(|d| d.name() == named)
            .ok_or_else(|| refused(format!("no database `{named}` here; there is {}", names()))),
    }
}

/// The longest a call waits for a database, under the minute an MCP client gives it.
const ANSWER_WAIT: Duration = Duration::from_secs(50);

/// What `ask` answers within `longest`; a server that falls silent keeps the thread, not the client.
fn within(
    longest: Duration,
    ask: impl FnOnce() -> anyhow::Result<String> + Send + 'static,
) -> anyhow::Result<String> {
    let (tell, told) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("rivet-mcp-ask".into())
        .spawn(move || tell.send(ask()).ok())
        .or_code(&codes::SOURCE_RUNTIME_UNAVAILABLE)?;
    told.recv_timeout(longest).unwrap_or_else(|silent| {
        Err(match silent {
            RecvTimeoutError::Timeout => crate::error::coded(
                codes::SOURCE_STATEMENT_TIMEOUT,
                format!(
                    "no answer came within {} s and the question was given up: the server hangs, or something on the way drops its traffic",
                    longest.as_secs()
                ),
            ),
            RecvTimeoutError::Disconnected => crate::error::coded(
                codes::INTERNAL_RUN_INVARIANT,
                "the thread that asked ended without an answer",
            ),
        })
    })
}

/// [`told`] within [`ANSWER_WAIT`].
fn answer(
    database: &Database,
    question: ServerQuestion,
    schema: Option<&str>,
) -> anyhow::Result<String> {
    let (database, schema) = (database.clone(), schema.map(str::to_string));
    within(ANSWER_WAIT, move || {
        told(&database, question, schema.as_deref())
    })
}

/// What the receiving side of the config says to `question`, as text.
fn receiver(tool: &str, question: ReceiverQuestion, served: &Served) -> anyhow::Result<String> {
    let config = served.config.clone().ok_or_else(|| {
        refused(format!(
            "{tool} reads the `load:` block and the destinations of a rivet config: start rivet-mcp with --config"
        ))
    })?;
    let running = Arc::clone(served.receiving.of(question));
    if Arc::strong_count(&running) > 2 {
        return Err(crate::error::coded(
            codes::SOURCE_STATEMENT_TIMEOUT,
            "the same question was given up before and still runs, so no second one was started; ask again later",
        ));
    }
    let title = format!("{tool} of {config}");
    within(ANSWER_WAIT, move || {
        let told = ask_receiver(question, &config, &crate::targets::targets());
        drop(running);
        let told = told?;
        Ok(format!("{title}\n\n{}", shown(&told)))
    })
}

/// `told` as text.
fn shown(told: &Told) -> String {
    match told {
        Told::Rows(rows) => table(rows),
        Told::CannotTell(why) => format!("Cannot tell: {}.", crate::redact::redact_secrets(why)),
    }
}

/// What the server of `database` says to `question`, as text.
fn told(
    database: &Database,
    question: ServerQuestion,
    schema: Option<&str>,
) -> anyhow::Result<String> {
    let source = SourceLink::alone(database.url.expose(), database.tls.as_ref());
    let mut server = crate::engines::of(database.engine).server_stats(source)?;
    let told = shown(&ask(server.as_mut(), question, schema)?);
    Ok(format!(
        "{} of {}\n\n{told}",
        tool_of(question).name,
        database.name()
    ))
}

// ─── Answers as text ───────────────────────────────────────────────────────

/// The most rows one answer carries.
const SHOWN_ROWS: usize = 50;

/// The first [`SHOWN_ROWS`] rows of `found` as a table, "(no rows)" without one, then what they do not show.
fn table(found: &ServerRows) -> String {
    let shown: Vec<Vec<String>> = found
        .rows
        .iter()
        .take(SHOWN_ROWS)
        .map(|row| row.iter().map(|cell| one_line(cell)).collect())
        .collect();
    let mut out = if shown.is_empty() {
        "(no rows)".into()
    } else {
        ascii_table(&found.headers, &shown)
    };
    if found.rows.len() > shown.len() {
        out.push_str(&format!(
            "\n\nNote: the first {} rows are shown; there are more.",
            shown.len()
        ));
    }
    if let Some(note) = &found.note {
        let note = crate::redact::redact_secrets(note);
        out.push_str(&format!("\n\nNote: {note}."));
    }
    out
}

/// `cell` with its credentials masked and each run of white space as one space, so neither a mask nor a statement leaves its row.
fn one_line(cell: &str) -> String {
    crate::redact::redact_secrets(cell)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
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
    within(ANSWER_WAIT, move || Ok(table(&ask(&admin_url)?)))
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
    use crate::mcp::{ascii_table, table};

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

    /// A password is masked in its own cell, so an open quote takes no row after it along.
    #[test]
    fn a_password_cut_short_takes_no_other_row_with_it() {
        use crate::source::ServerRows;
        let rows = ["SELECT password = 'hunter2 and a tail", "SELECT 'later'"];
        let out = table(&ServerRows {
            headers: vec!["q".into()],
            rows: rows.map(|q| vec![q.to_string()]).to_vec(),
            note: None,
        });
        assert!(out.contains("SELECT 'later'"), "{out}");
        assert!(!out.contains("hunter"), "{out}");
    }

    /// A statement of several lines stays on its row.
    #[test]
    fn a_cell_stays_on_its_row_and_a_long_answer_says_what_it_leaves_out() {
        use crate::source::ServerRows;
        let found = ServerRows {
            headers: vec!["q".into()],
            rows: vec![vec!["a\n  b".into()]; 51],
            note: Some("more is hidden".into()),
        };
        let out = table(&found);
        assert!(out.starts_with("q  \n---\na b\n"), "{out}");
        assert_eq!(out.matches("a b").count(), 50);
        assert!(
            out.ends_with(
                "Note: the first 50 rows are shown; there are more.\n\nNote: more is hidden."
            ),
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
}

#[cfg(test)]
mod call_tests {
    use crate::config::SourceType;
    use crate::load::status::ReceiverQuestion;
    use crate::mcp::{
        Asks, Database, FORMER_TOOLS, Running, Served, Tool, arguments, call_tool, dispatch,
        picked, receiver_tool, serve, shown, tool_of, tools, tools_list,
    };
    use crate::secret::Secret;
    use crate::source::server_stats::ServerQuestion;
    use serde_json::{Value, json};
    use std::sync::Arc;

    /// One unreachable database per engine.
    fn databases() -> Vec<Database> {
        let schemes = ["postgresql", "mysql", "sqlserver", "oracle", "mongodb"];
        let all: Vec<Database> = schemes
            .iter()
            .map(|scheme| {
                let url = format!("{scheme}://rivet:s3cret@127.0.0.1:1/orders");
                Database::at(&Secret::new(url)).expect("a database")
            })
            .collect();
        let engines: Vec<SourceType> = all.iter().map(|d| d.engine).collect();
        assert_eq!(engines, SourceType::ALL);
        all
    }

    /// A server started with connection URLs only.
    fn without_config() -> Served {
        Served {
            databases: databases(),
            config: None,
            receiving: Running::default(),
        }
    }

    /// A server started with a config and one database of every engine.
    fn served() -> Served {
        Served {
            databases: databases(),
            config: Some("/nowhere/rivet.yaml".into()),
            receiving: Running::default(),
        }
    }

    fn invalid(result: anyhow::Result<impl Sized>) -> String {
        let err = result.err().expect("a refusal");
        crate::error::assert_coded(&err, "RIVET_MCP_REQUEST_INVALID", 1);
        err.to_string()
    }

    /// Each request is answered under its own id, also one that is no JSON; a notification is not.
    #[test]
    fn every_request_line_is_answered_with_what_it_asked() {
        let lines = [
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            "not json",
            "[]",
            "",
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/list"}"#,
            r#"{"jsonrpc":"2.0","id":8,"method":"nope"}"#,
        ];
        let mut out = Vec::new();
        serve(lines.join("\n").as_bytes(), &mut out, &served()).unwrap();
        let text = String::from_utf8(out).unwrap();
        let said: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let codes: Vec<&Value> = said.iter().map(|a| &a["error"]["code"]).collect();
        let none = &Value::Null;
        assert_eq!(
            codes,
            [&json!(-32_700), &json!(-32_600), none, &json!(-32_000)]
        );
        assert_eq!((&said[2]["id"], &said[3]["id"]), (&json!(7), &json!(8)));
        assert_eq!(said[2]["result"]["tools"], tools_list(&served()));
    }

    /// Rows are shown as a table, and a reason without the password it holds.
    #[test]
    fn an_answer_is_its_rows_or_why_there_are_none() {
        use crate::source::ServerRows;
        use crate::source::server_stats::Told;
        let rows = Told::Rows(ServerRows {
            headers: vec!["q".into()],
            rows: vec![vec!["a".into()]],
            note: None,
        });
        assert!(shown(&rows).contains("q\n-\na"), "{}", shown(&rows));
        let why = shown(&Told::CannotTell("no answer of pg://u:hunter2@h/x".into()));
        assert!(
            why.starts_with("Cannot tell: no answer of ") && !why.contains("hunter2"),
            "{why}"
        );
    }

    #[test]
    fn an_unknown_method_or_tool_is_refused_by_code() {
        invalid(dispatch("nope", &json!({}), &Served::default()));
        invalid(dispatch("tools/call", &json!({}), &Served::default()));
        invalid(call_tool("nope", &Value::Null, &Served::default()));
        assert!(dispatch("ping", &json!({}), &Served::default()).is_ok());
    }

    /// An argument a tool does not take, or of another type, is refused by every tool that takes one before it dials; the others ignore a client's placeholder.
    #[test]
    fn every_tool_refuses_an_argument_it_would_ignore() {
        let asks_a_server = |t: &Tool| matches!(t.asks, Asks::Server(_));
        let former = ["pg_table_stats", "mysql_table_stats"];
        for name in tools().filter(asks_a_server).map(|t| t.name).chain(former) {
            for args in [json!({"table": "x"}), json!({"schema": 7}), json!([1])] {
                invalid(call_tool(name, &args, &served()));
            }
        }
    }

    /// Every question is one tool; the schema belongs to the one that lists tables.
    #[test]
    fn every_question_is_a_listed_tool_and_no_former_name_is() {
        let listed = tools_list(&served());
        let names: Vec<&str> = listed
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        for question in ServerQuestion::ALL {
            assert!(names.contains(&tool_of(question).name));
        }
        for question in ReceiverQuestion::ALL {
            assert!(names.contains(&receiver_tool(question).name));
        }
        let receivers = ReceiverQuestion::ALL.len();
        assert_eq!(names.len(), ServerQuestion::ALL.len() + receivers + 2);
        let without = tools_list(&without_config());
        assert_eq!(without.as_array().unwrap().len() + receivers, names.len());
        let refused = invalid(call_tool("load_status", &Value::Null, &without_config()));
        assert!(refused.contains("--config"), "{refused}");
        assert!(FORMER_TOOLS.iter().all(|(name, ..)| !names.contains(name)));
        let tables = tool_of(ServerQuestion::TableSizes);
        let given = json!({"schema": "s", "database": "mysql"});
        let read = arguments(tables.name, &tables, &given, true).unwrap();
        assert_eq!((read.schema, read.database), (Some("s"), Some("mysql")));
        let absent = json!({"schema": null, "database": null});
        let read = arguments(tables.name, &tables, &absent, true).unwrap();
        assert_eq!((read.schema, read.database), (None, None));
    }

    /// The caller must name one database of several, and is told the names.
    #[test]
    fn a_database_is_picked_by_name_or_because_it_is_the_only_one() {
        let all = databases();
        for database in &all {
            let found = picked("t", Some(database.name()), &all).unwrap();
            assert_eq!(found.name(), database.name());
            let alone = std::slice::from_ref(database);
            assert_eq!(picked("t", None, alone).unwrap().name(), database.name());
        }
        assert!(invalid(picked("t", None, &all)).contains(all[0].name()));
        assert!(invalid(picked("t", Some("nope"), &all)).contains("no database `nope`"));
        let listed = tools_list(&served());
        assert_eq!(listed[0]["inputSchema"]["required"], json!(["database"]));
        let one = tools_list(&Served {
            databases: all[..1].to_vec(),
            config: None,
            receiving: Running::default(),
        });
        assert_eq!(one[0]["inputSchema"]["required"], json!([]));
        let err = picked("t", None, &[]).err().unwrap();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
        let err = call_tool("pg_locks", &Value::Null, &Served::default()).unwrap_err();
        assert!(err.to_string().contains("--config"), "{err}");
    }

    /// The reference page names every tool, and each former name beside the one that replaces it.
    #[test]
    fn the_reference_page_lists_every_tool() {
        let page = include_str!("../docs/reference/mcp.md");
        for name in tools().map(|t| t.name) {
            assert!(page.contains(&format!("| `{name}` |")), "{name}");
        }
        for (former, _, question) in FORMER_TOOLS {
            let now = tool_of(question).name;
            let row = page.lines().find(|l| l.contains(&format!("`{former}`")));
            assert!(row.is_some_and(|l| l.contains(now)), "{former}: {now}");
        }
    }

    /// A server that falls silent, or a thread that dies, is an error and not an endless wait.
    #[test]
    fn a_silent_server_does_not_hold_the_client() {
        use crate::mcp::within;
        use std::time::Duration;
        let moment = Duration::from_millis(20);
        let silent = || {
            std::thread::sleep(Duration::from_secs(5));
            Ok(String::new())
        };
        let err = within(moment, silent).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_STATEMENT_TIMEOUT", 1);
        let answer = within(Duration::from_secs(5), || Ok("rows".into()));
        assert_eq!(answer.unwrap(), "rows");
    }

    /// While a question to the receiving side still runs, the same one is refused and another is asked; after it the same is asked again.
    #[test]
    fn a_question_given_up_is_not_asked_twice_at_once() {
        let call = json!({"params": {"name": "load_status"}});
        let served = served();
        let running = Arc::clone(served.receiving.of(ReceiverQuestion::Loads));
        let busy = dispatch("tools/call", &call, &served).unwrap().to_string();
        assert!(busy.contains("ask again later"), "{busy}");
        let other = json!({"params": {"name": "store_status"}});
        let other = dispatch("tools/call", &other, &served).unwrap().to_string();
        assert!(!other.contains("ask again later"), "{other}");
        drop(running);
        for _ in 0..2 {
            let asked = dispatch("tools/call", &call, &served).unwrap().to_string();
            assert!(asked.contains("/nowhere/rivet.yaml"), "{asked}");
        }
    }

    /// A failure of every engine reaches the client as a failure, with no password in it.
    #[test]
    fn a_failed_tool_sets_is_error_and_masks_the_password() {
        for database in databases() {
            let call = json!({"params": {"name": "server_health"}});
            let served = Served {
                databases: vec![database],
                config: None,
                receiving: Running::default(),
            };
            let answer = dispatch("tools/call", &call, &served).unwrap();
            assert_eq!(answer["isError"], true, "{answer}");
            assert!(!answer.to_string().contains("s3cret"), "{answer}");
        }
    }
}
