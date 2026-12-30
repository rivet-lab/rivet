//! ClickHouse validator helpers (ADR-0014 §4).
//!
//! Tests reach the long-running `rivet-clickhouse` container via the HTTP
//! interface on :8123 (see `docker-compose.yaml`). The native protocol on
//! :9002 is published too but no Rust ClickHouse client is used here — an
//! HTTP request with `FORMAT JSON` is enough for read-back validation and
//! avoids pulling a new dep.
//!
//! Path / workdir helpers (`live_container_path`, `live_shared_workdir`)
//! live in [`super::env`] because they are shared with the DuckDB validator
//! — both containers see the same bind mount under `/work`.
//!
//! Parquet files are read with `file('<rel>', 'Parquet')` (ClickHouse's
//! `file()` table function); `user_files_path` is set to `/work` via the
//! config patch in `dev/clickhouse/user_files.xml` so the `<rel>` path is
//! relative to the shared mount.

#![allow(dead_code)]

use std::collections::HashMap;

use crate::common::env;
use crate::common::env::{
    CLICKHOUSE_DB, CLICKHOUSE_HTTP_URL, CLICKHOUSE_PASSWORD, CLICKHOUSE_USER,
};

/// Re-exported under the historical `clickhouse_*` names so existing call
/// sites keep working. Implementations live in [`super::env`].
pub use crate::common::env::live_container_path as clickhouse_container_path;
pub use crate::common::env::live_shared_workdir as clickhouse_shared_workdir;

/// Run a ClickHouse query via HTTP and return its JSON body. Its default
/// format is `JSONEachRow`, so each result row is a self-contained object; this
/// keeps types stable across query shapes.
pub fn clickhouse_run_sql_json(sql: &str) -> Vec<serde_json::Value> {
    clickhouse_run_sql_json_at(CLICKHOUSE_HTTP_URL.get(), sql)
}

/// [`clickhouse_run_sql_json`] on the server at `url`.
pub fn clickhouse_run_sql_json_at(url: &str, sql: &str) -> Vec<serde_json::Value> {
    // rivet writes Parquet as 0600/owner-only; ClickHouse reads as uid 101 and
    // would hit EACCES on Linux. Relax the test-owned files first (no-op on
    // macOS where Docker Desktop virtualises ownership).
    env::make_shared_world_readable();

    let resp = reqwest::blocking::Client::new()
        .post(format!(
            "{url}/?database={CLICKHOUSE_DB}&output_format_json_quote_64bit_integers=1&default_format=JSONEachRow"
        ))
        .basic_auth(CLICKHOUSE_USER.get(), Some(CLICKHOUSE_PASSWORD.get()))
        .body(sql.to_string())
        .send()
        .expect("post to clickhouse");

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().unwrap_or_default();
        panic!("clickhouse HTTP {status}: {body}\nSQL: {sql}");
    }
    let text = resp.text().expect("read body");
    text.lines()
        .filter(|l| !l.is_empty())
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("parse JSONEachRow line {l:?}: {e}"))
        })
        .collect()
}

/// Create the ClickHouse table `table` with the columns, engine and order `rest` states.
pub fn clickhouse_create_table(table: &str, rest: &str) {
    clickhouse_run_sql_json(&format!("CREATE TABLE {table} {rest}"));
}

/// Make the database `db` of the server at `to` hold every table and view of the one at `from`, with its rows.
pub fn clickhouse_copy_database(from: &str, to: &str, db: &str) {
    let tables = |url: &str| {
        clickhouse_run_sql_json_at(
            url,
            &format!(
                "SELECT name, engine, create_table_query AS ddl FROM system.tables \
                 WHERE database = '{db}' ORDER BY engine = 'View'"
            ),
        )
    };
    let text =
        |table: &serde_json::Value, key: &str| table[key].as_str().expect("text").to_string();
    for held in tables(to) {
        let name = text(&held, "name");
        clickhouse_drop_at(to, &format!("{db}.{name}"));
    }
    for table in tables(from) {
        clickhouse_run_sql_json_at(to, &text(&table, "ddl"));
        if text(&table, "engine") != "View" {
            copy_rows(from, to, &format!("{db}.{}", text(&table, "name")));
        }
    }
}

/// Copy the rows of `table` from the server at `from` to the one at `to` in ClickHouse's own format.
fn copy_rows(from: &str, to: &str, table: &str) {
    let post = |url: &str, sql: String, body: Vec<u8>| {
        let sent = reqwest::blocking::Client::new()
            .post(url)
            .query(&[("query", sql.as_str())])
            .basic_auth(CLICKHOUSE_USER.get(), Some(CLICKHOUSE_PASSWORD.get()))
            .body(body)
            .send()
            .expect("post to clickhouse");
        let (status, answer) = (sent.status(), sent.bytes().expect("an answer"));
        let said = String::from_utf8_lossy(&answer);
        assert!(status.is_success(), "copy {table} ({status}): {said}");
        answer.to_vec()
    };
    let rows = post(
        from,
        format!("SELECT * FROM {table} FORMAT Native"),
        Vec::new(),
    );
    if !rows.is_empty() {
        post(to, format!("INSERT INTO {table} FORMAT Native"), rows);
    }
}

/// Drop each ClickHouse table or view of the comma-separated `names` that exists, and wait until it is gone.
pub fn clickhouse_drop(names: &str) {
    clickhouse_drop_at(CLICKHOUSE_HTTP_URL.get(), names);
}

/// [`clickhouse_drop`] on the server at `url`.
fn clickhouse_drop_at(url: &str, names: &str) {
    clickhouse_run_sql_json_at(url, &format!("DROP TABLE IF EXISTS {names} SYNC"));
}

/// Turn a ClickHouse `DESCRIBE TABLE …` result (as returned by
/// [`clickhouse_run_sql_json`]) into a `column_name → column_type` map.
/// JSONEachRow yields objects with `name` / `type` fields, so the parse is
/// trivial — the helper exists so the call sites can stay one-liners.
pub fn clickhouse_parse_describe(described: Vec<serde_json::Value>) -> HashMap<String, String> {
    described
        .into_iter()
        .map(|r| {
            (
                r["name"]
                    .as_str()
                    .expect("DESCRIBE row has `name`")
                    .to_string(),
                r["type"]
                    .as_str()
                    .expect("DESCRIBE row has `type`")
                    .to_string(),
            )
        })
        .collect()
}

/// A Parquet column whose plain-read ClickHouse type depends on the server version.
#[derive(Clone, Copy, Debug)]
pub enum Autoload {
    NaiveTimestamp(u8),
    TimeOfDay(u8),
    Uuid,
    Json,
}

/// First `(major, minor)` that reads a naive Parquet timestamp as `DateTime64(p, 'UTC')` (measured 24.8, 25.8, 26.3, 26.8, 26.10 on 2026-12-01).
const NAIVE_TIMESTAMP_UTC_FROM: (u32, u32) = (26, 3);
/// First `(major, minor)` that reads a Parquet time of day as `Time64(p)`, not as a naive timestamp on 1970-01-01.
const TIME_NATIVE_FROM: (u32, u32) = (26, 10);
/// First `(major, minor)` that reads a Parquet UUID as `UUID`, not `FixedString(16)`.
const UUID_NATIVE_FROM: (u32, u32) = (26, 8);
/// First `(major, minor)` that reads a JSON-annotated Parquet column as `JSON`, not `String`.
const JSON_NATIVE_FROM: (u32, u32) = (25, 8);

/// The `DESCRIBE` type of `a` on a server of `version`.
pub fn autoload_type(a: Autoload, version: (u32, u32)) -> String {
    match a {
        Autoload::NaiveTimestamp(p) if version >= NAIVE_TIMESTAMP_UTC_FROM => {
            format!("Nullable(DateTime64({p}, 'UTC'))")
        }
        Autoload::NaiveTimestamp(p) => format!("Nullable(DateTime64({p}))"),
        Autoload::TimeOfDay(p) if version >= TIME_NATIVE_FROM => format!("Nullable(Time64({p}))"),
        Autoload::TimeOfDay(p) => autoload_type(Autoload::NaiveTimestamp(p), version),
        Autoload::Uuid if version >= UUID_NATIVE_FROM => "Nullable(UUID)".into(),
        Autoload::Uuid => "Nullable(FixedString(16))".into(),
        Autoload::Json if version >= JSON_NATIVE_FROM => "Nullable(JSON)".into(),
        Autoload::Json => "Nullable(String)".into(),
    }
}

/// `(major, minor)` of a `SELECT version()` answer such as `26.8.43.13`; any other shape panics.
pub fn parse_server_version(text: &str) -> (u32, u32) {
    let mut parts = text.trim().split('.');
    let mut next = || parts.next().and_then(|p| p.parse::<u32>().ok());
    match (next(), next()) {
        (Some(major), Some(minor)) => (major, minor),
        _ => panic!("clickhouse answered `{text}` to SELECT version(): not major.minor.*"),
    }
}

/// The connected server's `(major, minor)`, asked once.
pub fn clickhouse_server_version() -> (u32, u32) {
    static VERSION: std::sync::OnceLock<(u32, u32)> = std::sync::OnceLock::new();
    *VERSION.get_or_init(|| {
        let rows = clickhouse_run_sql_json("SELECT version() AS v");
        parse_server_version(rows[0]["v"].as_str().expect("version() is text"))
    })
}

/// The `SETTINGS` clause that makes a plain Parquet read hand a JSON-annotated column back as its text, empty where the server never types one natively.
pub fn clickhouse_json_as_text_settings() -> &'static str {
    if clickhouse_server_version() >= JSON_NATIVE_FROM {
        " SETTINGS input_format_parquet_enable_json_parsing = 0"
    } else {
        ""
    }
}

/// SQL text of the UUID column `col` as its dashed lowercase form; `hex` gives the same digits for `FixedString(16)` and `UUID`.
pub fn clickhouse_uuid_text_sql(col: &str) -> String {
    let h = format!("lower(hex({col}))");
    format!(
        "concat(substring({h}, 1, 8), '-', substring({h}, 9, 4), '-', substring({h}, 13, 4), '-', substring({h}, 17, 4), '-', substring({h}, 21, 12))"
    )
}

/// Panic once, naming the server version and every column of `fixed` or `versioned` whose autoloaded type differs from the expectation.
pub fn assert_autoload_types(
    actual: &HashMap<String, String>,
    fixed: &[(&str, &str)],
    versioned: &[(&str, Autoload)],
) {
    assert_autoload_types_at(clickhouse_server_version(), actual, fixed, versioned);
}

/// [`assert_autoload_types`] for a given server `version`.
pub fn assert_autoload_types_at(
    version: (u32, u32),
    actual: &HashMap<String, String>,
    fixed: &[(&str, &str)],
    versioned: &[(&str, Autoload)],
) {
    let wanted = fixed.iter().map(|(c, t)| (*c, t.to_string())).chain(
        versioned
            .iter()
            .map(|(c, a)| (*c, autoload_type(*a, version))),
    );
    let bad: Vec<String> = wanted
        .filter_map(|(col, want)| match actual.get(col) {
            None => Some(format!("`{col}`: missing from DESCRIBE")),
            Some(got) if *got != want => Some(format!("`{col}`: expected {want}, got {got}")),
            Some(_) => None,
        })
        .collect();
    assert!(
        bad.is_empty(),
        "clickhouse {}.{} autoload types differ:\n{}\nactual: {actual:?}",
        version.0,
        version.1,
        bad.join("\n")
    );
}
