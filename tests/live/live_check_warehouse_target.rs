//! `rivet check` asks the warehouse a `load:` block names (BigQuery, ClickHouse, Snowflake) whether the place it loads into exists.
//!
//!     docker compose up -d postgres fake-gcs
//!     cargo test --test live_suite check_warehouse_target -- --ignored

use crate::common::need::{ClickHouse, FakeGcs, Mssql, Postgres, needs};
use crate::common::*;
use rivet::config::SourceType;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

const GCS_BUCKET: &str = "rivet-qa-check-warehouse-target";
const LOAD: &str = "load: { target: bigquery, project: p, dataset: d, pk: [id] }";

struct Warehouse {
    port: u16,
    paths: Arc<Mutex<Vec<String>>>,
}

impl Warehouse {
    /// A loopback BigQuery API that answers every `datasets.get` with `status`.
    fn start(status: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the warehouse");
        let port = listener
            .local_addr()
            .expect("the warehouse's address")
            .port();
        let paths = Arc::new(Mutex::new(Vec::new()));
        let log = paths.clone();
        std::thread::spawn(move || {
            for mut conn in listener.incoming().flatten() {
                let mut reader = BufReader::new(conn.try_clone().expect("clone the connection"));
                let mut line = String::new();
                let _ = reader.read_line(&mut line);
                log.lock()
                    .unwrap()
                    .push(line.split_whitespace().nth(1).unwrap_or("").to_string());
                let body = r#"{"location":"US","error":{"message":"stand"}}"#;
                let _ = write!(
                    conn,
                    "HTTP/1.1 {status} stand\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        Warehouse { port, paths }
    }

    /// The address of this stand's API.
    fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn asked(&self) -> Vec<String> {
        self.paths.lock().unwrap().clone()
    }

    /// `rivet check` of a PostgreSQL export to fake-gcs, then the run it vouches for with the BigQuery API at this stand.
    fn check(&self, load: Option<&str>) -> std::process::Output {
        let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
        ensure_gcs_bucket(GCS_BUCKET);
        let table = seed_pg_numeric_table(5);
        let mut rig =
            Rig::pg_batch(table.name()).dest_gcs(GCS_BUCKET, &unique_name("check_wt"), &gcs.url());
        if let Some(line) = load {
            rig = rig.top_line(line);
        }
        let base = self.base();
        let envs = [
            ("RIVET_BQ_API_ENDPOINT", base.as_str()),
            ("RIVET_BQ_ACCESS_TOKEN", "tok"),
        ];
        rig.run_after_env(&["check"], &[], &envs, Pairing::GreenOnly)
            .preflight
    }
}

fn stderr_of(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A dataset the project does not hold stops `check` with the code `load` gives.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_bigquery_dataset_the_project_does_not_hold() {
    let wh = Warehouse::start(404);
    let out = wh.check(Some(LOAD));
    let err = stderr_of(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(
        err.contains("RIVET_LOAD_WAREHOUSE_REJECTED") && err.contains("`p:d` does not exist"),
        "{err}"
    );
    assert_eq!(wh.asked(), vec!["/bigquery/v2/projects/p/datasets/d"]);
}

/// A dataset that exists passes `check` after one `datasets.get`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_passes_a_bigquery_dataset_the_project_holds() {
    let wh = Warehouse::start(200);
    let out = wh.check(Some(LOAD));
    assert!(out.status.success(), "{}", stderr_of(&out));
    assert_eq!(wh.asked(), vec!["/bigquery/v2/projects/p/datasets/d"]);
}

/// An answer that cannot say (403) is a warning: `check` exits 0, as it did before the probe.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_warns_when_the_warehouse_will_not_say_whether_the_dataset_exists() {
    let wh = Warehouse::start(403);
    let out = wh.check(Some(LOAD));
    let err = stderr_of(&out);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("could not confirm BigQuery dataset `p:d`"),
        "{err}"
    );
}

/// A config with no `load:` block never contacts the warehouse.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_without_a_load_block_never_asks_the_warehouse() {
    let wh = Warehouse::start(404);
    let out = wh.check(None);
    assert!(out.status.success(), "{}", stderr_of(&out));
    assert_eq!(wh.asked(), Vec::<String>::new());
}

const CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

fn clickhouse_load(database: &str) -> String {
    clickhouse_load_as(database, CLICKHOUSE_USER.get())
}

fn clickhouse_load_as(database: &str, user: &str) -> String {
    format!(
        "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: {database}, \
         user: {user}, password_env: {CH_PASSWORD_ENV}, pk: [id] }}"
    )
}

/// One ClickHouse statement on the stand; a panic naming the SQL when it fails.
fn ch(sql: &str) {
    let resp = reqwest::blocking::Client::new()
        .post(CLICKHOUSE_HTTP_URL.get())
        .basic_auth(CLICKHOUSE_USER.get(), Some(CLICKHOUSE_PASSWORD.get()))
        .body(sql.to_string())
        .send()
        .expect("post to clickhouse");
    let status = resp.status();
    assert!(status.is_success(), "clickhouse {status}: {sql}");
}

/// A scratch ClickHouse database that is dropped when the cell ends.
struct ChDb(String);

impl ChDb {
    fn created(prefix: &str) -> Self {
        let name = unique_name(prefix);
        ch(&format!("CREATE DATABASE {name}"));
        ChDb(name)
    }
}

impl Drop for ChDb {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| ch(&format!("DROP DATABASE IF EXISTS {}", self.0)));
    }
}

/// A ClickHouse user holding no grant, dropped when the cell ends.
struct ChUser(String);

impl ChUser {
    fn created(prefix: &str) -> Self {
        let name = unique_name(prefix);
        ch(&format!(
            "CREATE USER {name} IDENTIFIED BY '{NO_GRANT_PASSWORD}'"
        ));
        ChUser(name)
    }
}

impl Drop for ChUser {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| ch(&format!("DROP USER IF EXISTS {}", self.0)));
    }
}

const NO_GRANT_PASSWORD: &str = "nogrant";

/// A PostgreSQL export to fake-gcs loading as `load` says, and the table it reads, dropped with the guard.
fn staged_rig(load: &str) -> (Rig, PgTable) {
    let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
    ensure_gcs_bucket(GCS_BUCKET);
    let table = seed_pg_numeric_table(5);
    let rig = Rig::pg_batch(table.name())
        .dest_gcs(GCS_BUCKET, &unique_name("check_wt"), &gcs.url())
        .top_line(load);
    (rig, table)
}

/// The code in the `Error: [RIVET_...]` line a refusal printed.
fn code_of(stderr: &str) -> String {
    let at = stderr.find("Error: [").expect("a coded refusal") + "Error: [".len();
    stderr[at..]
        .chars()
        .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
        .collect()
}

/// A ClickHouse database the server does not show stops `check` with the code a load statement answered `UNKNOWN_DATABASE` gets.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_clickhouse_database_the_server_does_not_hold() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let missing = unique_name("rivet_chcheck_missing");
    let (rig, _table) = staged_rig(&clickhouse_load(&missing));
    let envs = [(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    let check = rig.cli_env(&["check"], &envs);
    let check_err = stderr_of(&check);
    assert_eq!(check.status.code(), Some(1), "{check_err}");
    assert!(
        check_err.contains(&format!(
            "ClickHouse database `{missing}` does not exist, so `rivet load` would fail its first \
             statement with `UNKNOWN_DATABASE`"
        )),
        "{check_err}"
    );
    assert_eq!(
        code_of(&check_err),
        "RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND",
        "{check_err}"
    );
    rig.run_ok();
}

/// The HTTP status and the typed `X-ClickHouse-Exception-Code` the server answers `sql` with for `user`.
fn ch_answer_as(user: &str, password: &str, sql: &str) -> (u16, Option<u32>) {
    let resp = reqwest::blocking::Client::new()
        .post(CLICKHOUSE_HTTP_URL.get())
        .basic_auth(user, Some(password))
        .body(sql.to_string())
        .send()
        .expect("post to clickhouse");
    let code = resp
        .headers()
        .get("X-ClickHouse-Exception-Code")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());
    (resp.status().as_u16(), code)
}

/// ClickHouse's `ACCESS_DENIED` exception code, which 24.8 answers with HTTP 500 and 26.8 with HTTP 403.
const CH_ACCESS_DENIED: u32 = 497;

/// The code `rivet load` stops with for a warehouse answer of HTTP `status`: 403 is `ACCESS_DENIED`, any other refusal `REJECTED`.
fn load_code_for(status: u16) -> &'static str {
    match status {
        403 => "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED",
        _ => "RIVET_LOAD_WAREHOUSE_REJECTED",
    }
}

/// A ClickHouse database that exists and on which the user holds no grant stops `check` with the code the server's own answer to a load statement gets, and its remedy is a grant, never `CREATE DATABASE`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_clickhouse_database_the_user_holds_no_grant_on_as_the_load_does() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let db = ChDb::created("rivet_chcheck_nogrant");
    let user = ChUser::created("rivet_chcheck_user");
    let (rig, table) = staged_rig(&clickhouse_load_as(&db.0, &user.0));
    let create = format!("CREATE TABLE {}.t (x Int8) ENGINE = Memory", db.0);
    let (status, exception) = ch_answer_as(&user.0, NO_GRANT_PASSWORD, &create);
    assert_eq!(exception, Some(CH_ACCESS_DENIED), "the load's statement");
    let envs = [(CH_PASSWORD_ENV, NO_GRANT_PASSWORD)];
    let check = rig.cli_env(&["check"], &envs);
    let check_err = stderr_of(&check);
    assert_eq!(check.status.code(), Some(1), "{check_err}");
    assert_eq!(code_of(&check_err), load_code_for(status), "{check_err}");
    assert!(
        check_err.contains(&format!(
            "ClickHouse database `{}` exists but user `{}` holds no grant on it",
            db.0, user.0
        )),
        "{check_err}"
    );
    assert!(!check_err.contains("Create it"), "{check_err}");
    rig.run_ok();
    let grant = printed_grant(&check_err);
    ch(&grant);
    let again = rig.cli_env(&["check"], &envs);
    assert_eq!(again.status.code(), Some(0), "{}", stderr_of(&again));
    rig.load_ok(&[], &envs);
    let held = ch_read(&format!(
        "SELECT count(), toFloat64(sum(amount)) FROM {}.{} FORMAT TSV",
        db.0,
        table.name()
    ));
    assert_eq!(held, "5\t15", "the delivery the printed grant unlocked");
}

/// The statement a ClickHouse refusal prints between backticks and starts with `GRANT`.
fn printed_grant(stderr: &str) -> String {
    let at = stderr.find("`GRANT ").expect("a printed GRANT") + 1;
    let end = stderr[at..]
        .find('`')
        .expect("the GRANT's closing backtick");
    stderr[at..at + end].to_string()
}

/// What the stand's administrator reads back for `sql`.
fn ch_read(sql: &str) -> String {
    let resp = reqwest::blocking::Client::new()
        .post(CLICKHOUSE_HTTP_URL.get())
        .basic_auth(CLICKHOUSE_USER.get(), Some(CLICKHOUSE_PASSWORD.get()))
        .body(sql.to_string())
        .send()
        .expect("post to clickhouse");
    let status = resp.status();
    let body = resp.text().unwrap_or_default();
    assert!(
        status.is_success(),
        "clickhouse {status}: {body}\nSQL: {sql}"
    );
    body.trim().to_string()
}

/// A ClickHouse database the server shows passes `check`.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_passes_a_clickhouse_database_the_server_holds() {
    let (_clickhouse, _gcs, _pg) = needs::<(ClickHouse, FakeGcs, Postgres)>();
    let db = ChDb::created("rivet_chcheck_held");
    let (rig, _table) = staged_rig(&clickhouse_load(&db.0));
    let out = rig.cli_env(&["check"], &[(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())]);
    let err = stderr_of(&out);
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(!err.contains("could not confirm"), "{err}");
    rig.run_ok();
}

/// A ClickHouse that cannot be reached is a warning, as it was before the probe.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_warns_when_clickhouse_cannot_be_reached() {
    let load = format!(
        "load: {{ target: clickhouse, url: \"http://127.0.0.1:1\", database: d, \
         user: u, password_env: {CH_PASSWORD_ENV}, pk: [id] }}"
    );
    let (rig, _table) = staged_rig(&load);
    let out = rig.cli_env(&["check"], &[(CH_PASSWORD_ENV, "x")]);
    let err = stderr_of(&out);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("could not confirm ClickHouse database `d` exists"),
        "{err}"
    );
    rig.run_ok();
}

/// A Snowflake database or schema the login cannot see stops `check` with the code a load statement error gets; the stand's own passes.
#[test]
#[ignore = "live: requires postgres + the Snowflake stand"]
fn check_refuses_a_snowflake_place_the_login_cannot_see_and_passes_the_stand() {
    let Some(sf) = SfLive::from_env("sf_check_place") else {
        return;
    };
    let _cleanup = sf.cleanup(&[]);
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(5);
    let rig_for = |line: &str| {
        Rig::pg_batch(table.name())
            .dest_gcs_live(&sf.bucket, &sf.prefix)
            .top_line(line)
    };
    let (database, schema) = sf.place();
    let held = rig_for(&sf.load_line(""));
    let ok = held.cli(&["check"]);
    assert!(ok.status.success(), "{}", stderr_of(&ok));
    held.run_ok();
    let no_database = unique_name("RIVET_NO_DB").to_uppercase();
    let no_schema = unique_name("RIVET_NO_SCHEMA").to_uppercase();
    for (db, sc, named) in [
        (
            no_database.as_str(),
            schema,
            format!("database `{no_database}`"),
        ),
        (
            database,
            no_schema.as_str(),
            format!("schema `{database}.{no_schema}`"),
        ),
    ] {
        let rig = rig_for(&sf.load_line_in(db, sc, ""));
        let check = rig.cli(&["check"]);
        let check_err = stderr_of(&check);
        assert_eq!(check.status.code(), Some(1), "{check_err}");
        assert!(
            check_err.contains(&format!("Snowflake {named} is not visible to this login")),
            "{check_err}"
        );
        assert_eq!(
            code_of(&check_err),
            "RIVET_LOAD_WAREHOUSE_REJECTED",
            "{check_err}"
        );
        rig.run_ok();
    }
}

/// The operator-contract row `check_refuses_what_the_load_plan_refuses` on the source `kind`: `rivet check` before any run and `rivet load` after one refuse the same `load:` shapes of `kind` by one code and one reason, in a full export and in a stream, and both take the shape the warehouse takes.
fn check_refuses_the_load_shapes_the_load_refuses(kind: SourceType) {
    WarehouseKind::ClickHouse.needs_stream::<()>(kind);
    let plain = match LiveSource::of(kind) {
        LiveSource::Sql(engine) if engine.folds_upper() => "V",
        LiveSource::Sql(_) => "v",
        LiveSource::Mongo => "document",
    };
    let by = |column: &str| format!("partition: {{ column: {column}, granularity: day }}");
    let refused = [
        (by(plain), "RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED"),
        (by("nowhere"), "RIVET_LOAD_KEY_COLUMN_INVALID"),
        (
            "partition: { ingestion: day }".to_string(),
            "RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED",
        ),
        (
            "cluster_by: [nowhere]".to_string(),
            "RIVET_LOAD_KEY_COLUMN_INVALID",
        ),
    ];
    for mode in ["full", "cdc"] {
        let w = crate::common::Warehouse::of(WarehouseKind::ClickHouse, "chkshape")
            .expect("the stand's");
        let mut scn = CdcScenario::seeded(kind, "chkshape", 2, &|rig, pk| {
            let rig = w
                .shape(rig, pk)
                .export_line("meta_columns: { exported_at: true }")
                .export_line("load: {}");
            match mode {
                "full" => rig.into_full_batch(),
                _ => rig.cdc("initial: snapshot"),
            }
        });
        let line = |shape: &str| format!("load: {{ {shape} }}");
        let envs = w.load_envs();
        let mut said = Vec::new();
        for (shape, code) in &refused {
            scn.rig.replace_export_line("load:", &line(shape));
            let out = scn.rig.cli_env(&["check"], &envs);
            let err = stderr_of(&out);
            assert_eq!(out.status.code(), Some(1), "{mode}, {shape}: {err}");
            assert_eq!(code_of(&err), *code, "{mode}, {shape}: {err}");
            said.push(reason_of(&err));
        }
        let taken = by("_rivet_exported_at");
        scn.rig.replace_export_line("load:", &line(&taken));
        let out = scn.rig.cli_env(&["check"], &envs);
        assert!(out.status.success(), "{mode}: {}", stderr_of(&out));
        scn.rig.run_ok();
        for ((shape, code), checked) in refused.iter().zip(&said) {
            scn.rig.replace_export_line("load:", &line(shape));
            let out = scn.rig.load_args_env(&[], &envs);
            let err = stderr_of(&out);
            assert_eq!(out.status.code(), Some(1), "{mode}, {shape}: {err}");
            assert_eq!(code_of(&err), *code, "{mode}, {shape}: {err}");
            assert!(
                err.contains(checked.as_str()),
                "{mode}, {shape}: check said {checked}, load said {err}"
            );
        }
        scn.rig.replace_export_line("load:", &line(&taken));
        w.load(&scn.rig);
    }
}

/// The reason the `Error: [code] reason` line of a refusal printed.
fn reason_of(stderr: &str) -> String {
    let (_, coded) = stderr.split_once("Error: [").expect("a coded refusal");
    let (_, reason) = coded.split_once("] ").expect("a reason after the code");
    reason.lines().next().expect("the reason").to_string()
}

/// `check` refuses a table whose name the load refuses, before anything is exported. Fix cell of #2110.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_table_name_the_load_refuses() {
    let _ch = needs::<ClickHouse>();
    let (rig, _table) = staged_rig(&clickhouse_load("default"));
    let rig = rig
        .export_named(&unique_name("order items"))
        .query("SELECT 1 AS id");
    let envs = [(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    let checked = rig.cli_env(&["check"], &envs);
    rig.run_ok();
    for out in [checked, rig.load_args_env(&[], &envs)] {
        let err = stderr_of(&out);
        assert_eq!(out.status.code(), Some(1), "{err}");
        assert_eq!(code_of(&err), "RIVET_LOAD_IDENTIFIER_UNSAFE", "{err}");
    }
}

/// `check` and `load` refuse a file with two columns of one name, which a table cannot hold: read by name, one value stood for both.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_two_columns_of_one_name_as_the_load_does() {
    let _ch = needs::<ClickHouse>();
    let envs = [(CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD.get())];
    for (place, load) in [
        ("clickhouse", clickhouse_load("default")),
        ("iceberg", "load: { target: iceberg, pk: [id] }".to_string()),
    ] {
        let (rig, _table) = staged_rig(&load);
        let rig = rig
            .export_named(&unique_name("twice"))
            .query("SELECT 1 AS id, 'left' AS v, 'right' AS v");
        let checked = rig.cli_env(&["check"], &envs);
        rig.run_ok();
        for out in [checked, rig.load_args_env(&[], &envs)] {
            let err = stderr_of(&out);
            assert_eq!(out.status.code(), Some(1), "{place}: {err}");
            assert_eq!(
                code_of(&err),
                "RIVET_LOAD_IDENTIFIER_UNSAFE",
                "{place}: {err}"
            );
            assert!(
                err.contains("more than one column named `v`"),
                "{place}: {err}"
            );
        }
    }
}

/// An Iceberg table holds two columns that differ only by letter case, and `check` names the readers that mix them up; the load goes on.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_warns_of_two_iceberg_columns_that_differ_by_case() {
    let (rig, _table) = staged_rig("load: { target: iceberg, pk: [id] }");
    let rig = rig
        .export_named(&unique_name("casetwins"))
        .query("SELECT 1 AS id, 'left' AS v, 'right' AS \"V\"");
    let checked = rig.cli(&["check"]);
    let said = stderr_of(&checked);
    assert_eq!(checked.status.code(), Some(0), "{said}");
    assert!(
        said.contains("columns `v` and `V` differ only by letter case")
            && said.contains("DuckDB")
            && said.contains("Rename one of them in the source"),
        "{said}"
    );
    rig.run_ok();
}

/// Two exports whose tables differ only by letter case are one table in Snowflake, and `check` refuses them. Fix cell of #2108.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_two_tables_that_snowflake_files_under_one_name() {
    let load = "load: { target: snowflake, account: stand, user: u, private_key_path: /nonexistent/key.p8, \
                warehouse: w, database: d, schema: s, storage_integration: i }";
    let (rig, table) = staged_rig(load);
    let lower = unique_name("case_orders");
    let rig = rig
        .export_named(&lower)
        .query(&format!("SELECT * FROM {}", table.name()))
        .also_export(
            &lower.to_uppercase(),
            &format!("SELECT * FROM {}", table.name()),
        );
    let checked = rig.cli(&["check"]);
    rig.run_ok();
    for out in [checked, rig.load_args_env(&[], &[])] {
        let err = stderr_of(&out);
        assert_eq!(out.status.code(), Some(1), "{err}");
        assert_eq!(code_of(&err), "RIVET_LOAD_TARGET_COLLISION", "{err}");
    }
}

/// A PostgreSQL table under a name that holds a quote, until it is dropped.
struct NamedWithQuote(String);

impl NamedWithQuote {
    /// `table` renamed to itself and a quote.
    fn of(table: &str) -> Self {
        SqlEngine::Pg.exec(&format!("ALTER TABLE {table} RENAME TO \"{table}\"\"s\""));
        Self(table.to_string())
    }
}

impl Drop for NamedWithQuote {
    fn drop(&mut self) {
        let Self(table) = self;
        SqlEngine::Pg.exec(&format!("ALTER TABLE \"{table}\"\"s\" RENAME TO {table}"));
    }
}

/// What `rivet load` into the stand BigQuery says of the config at `config`.
fn said_by_a_load(config: &std::path::Path) -> String {
    let wh = Warehouse::start(403);
    let base = wh.base();
    let envs = [
        ("RIVET_BQ_API_ENDPOINT", base.as_str()),
        ("RIVET_BQ_ACCESS_TOKEN", "tok"),
    ];
    stderr_of(&run_rivet_env(
        &["load", "-c", config.to_str().unwrap()],
        &envs,
    ))
}

/// The statement of `said` that renames a column on the source, when it prints one.
fn printed_rename(said: &str) -> Option<&str> {
    let at = said.find("ALTER TABLE").or(said.find("EXEC sp_rename"))?;
    said[at..].split_once(';').map(|(statement, _)| statement)
}

/// The rename a BigQuery load prints for a column with Cyrillic look-alike letters runs on the source as printed.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_printed_rename_of_a_lookalike_column_runs_on_the_source() {
    let (_pg, _mssql, gcs) = needs::<(Postgres, Mssql, FakeGcs)>();
    ensure_gcs_bucket(GCS_BUCKET);
    for engine in [SqlEngine::Pg, SqlEngine::Mssql] {
        let column = engine.quoted("\u{441}omment");
        let (table, _guard) =
            engine.create("lookalike", &format!("id INT PRIMARY KEY, {column} INT"));
        engine.insert_rows(&table, "id", 1..=1, |i| format!("({i})"));
        let rig = engine
            .rig(&table)
            .dest_gcs(GCS_BUCKET, &unique_name("check_wt"), &gcs.url())
            .top_line(LOAD);
        rig.run_ok();
        let said = said_by_a_load(&rig.config_path());
        let statement = printed_rename(&said).unwrap_or_else(|| panic!("no rename: {said}"));
        engine.exec(statement);
        engine.exec(&format!("UPDATE {table} SET comment = 1"));
    }
}

/// With a `table:` that holds a quote, `rivet load` prints no rename the source refuses to run: it prints one that runs, or refuses the name first. Fix cell of #2128.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_prints_no_rename_the_source_cannot_run() {
    let (_pg, gcs) = needs::<(Postgres, FakeGcs)>();
    ensure_gcs_bucket(GCS_BUCKET);
    let pg = SqlEngine::Pg;
    let (table, _guard) = pg.create("lookalike", "id INT PRIMARY KEY, \"\u{441}omment\" INT");
    pg.insert_rows(&table, "id", 1..=1, |i| format!("({i})"));
    let _named = NamedWithQuote::of(&table);
    let rig = Rig::pg_batch(&table)
        .query(&format!("SELECT * FROM \"{table}\"\"s\""))
        .dest_gcs(GCS_BUCKET, &unique_name("check_wt"), &gcs.url())
        .top_line(LOAD);
    rig.run_ok();
    let config = rig.config_path();
    let by_table: Vec<String> = std::fs::read_to_string(&config)
        .expect("read the config")
        .lines()
        .map(|line| match line.split_once("query:") {
            Some((lead, _)) => format!("{lead}table: '{table}\"s'"),
            None => line.to_string(),
        })
        .collect();
    std::fs::write(&config, by_table.join("\n")).expect("write the config");
    let said = said_by_a_load(&config);
    match printed_rename(&said) {
        Some(statement) => pg.exec(statement),
        None => assert_eq!(code_of(&said), "RIVET_LOAD_IDENTIFIER_UNSAFE", "{said}"),
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_the_load_shapes_the_load_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    check_refuses_the_load_shapes_the_load_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_the_load_shapes_the_load_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    check_refuses_the_load_shapes_the_load_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_the_load_shapes_the_load_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    check_refuses_the_load_shapes_the_load_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_the_load_shapes_the_load_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    check_refuses_the_load_shapes_the_load_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_the_load_shapes_the_load_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    check_refuses_the_load_shapes_the_load_refuses(SourceType::Mongo)
}

// @generated end
