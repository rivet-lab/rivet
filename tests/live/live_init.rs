//! Live E2E tests for `rivet init` against real databases.
//!
//! ## Test coverage
//!
//! | ID | Scenario | Key invariant |
//! |---|---|---|
//! | I1 | Schema-wide Postgres init | Seeded table name appears in YAML; `source.type = postgres` |
//! | I2 | Single-table Postgres init + `rivet check` round-trip | One export; `rivet check` exits 0 with emitted YAML |
//! | I3 | `--out` flag writes file, not stdout | File written; stderr says "Config written to"; stdout empty |
//! | I4 | Schema-wide MySQL init | Seeded table name appears in YAML; `source.type = mysql` |
//! | I5 | Unreachable DB URL | Non-zero exit; stderr contains actionable message |

use crate::common::need::*;
use crate::common::*;
use crate::live_init_delta::rivet_ok_in;

/// The schema-wide scaffold of `url`: `check` and `run` over its `table` export agree, and the run delivers.
fn scaffold_that_runs(url: &str, table: &str) -> InitConfig {
    let cfg = InitConfig::generate(url, &[]);
    assert!(
        cfg.init.status.success(),
        "schema-wide rivet init must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&cfg.init.stderr)
    );
    let c = cfg.run_export_after_check(table);
    assert!(
        c.green && c.run.status.success(),
        "the scaffold's `{table}` export must check and run; check:\n{}\nrun:\n{}",
        String::from_utf8_lossy(&c.preflight.stderr),
        String::from_utf8_lossy(&c.run.stderr)
    );
    cfg
}

// ─── I1: schema-wide Postgres → seeded table name appears in YAML ─────────────

/// The schema-wide scaffold of a database of the cell's own, where no other cell's DDL deadlocks the scan, declares `source_type` and holds the table just seeded.
fn a_schema_wide_scaffold_finds(engine: SqlEngine, source_type: &str) {
    let db = engine.second_database("rivet_init_scan");
    let table = unique_name("rivet_init_user");
    db.table_with(&table, 1..=10);
    let yaml = scaffold_that_runs(&db.url(), &table).yaml();
    assert!(
        yaml.contains(source_type),
        "emitted YAML must contain '{source_type}'; got:\n{yaml}"
    );
    assert!(
        yaml.contains(&table),
        "seeded table '{table}' must be discovered by the schema-wide scan; got:\n{yaml}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_pg_schema_wide_discovers_seeded_table() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(10);

    let yaml = scaffold_that_runs(pg_url.as_str(), table.name()).yaml();
    assert!(
        yaml.contains("type: postgres"),
        "emitted YAML must contain 'type: postgres'; got:\n{yaml}"
    );
    assert!(
        yaml.contains("exports:"),
        "emitted YAML must contain 'exports:' section"
    );
    assert!(
        yaml.contains(table.name()),
        "seeded table '{}' must appear in emitted YAML; got:\n{yaml}",
        table.name()
    );
    // Stronger than a bare substring check: every export block starts with
    // `  - name: <export_name>` and `rivet init` defaults the export name to
    // the table name. If the line is present the seeded table was discovered
    // *and* turned into its own export — not just mentioned in passing.
    let expected_export_header = format!("  - name: {}", table.name());
    assert!(
        yaml.contains(&expected_export_header),
        "seeded table '{}' must own a dedicated export block; expected line `{expected_export_header}`; got:\n{yaml}",
        table.name()
    );
    // 10 rows → `full` is the only mode the planner can pick for a table this
    // small. Since 0.6.0 (`feat(config): table: shortcut`) full-mode PG
    // exports on simple identifiers use the `table:` shortcut instead of an
    // explicit `SELECT col1, col2, ... FROM <table>` block, so we no longer
    // assert on `id` / `name` column substrings — see CHANGELOG § 0.6.0.
    assert!(
        yaml.contains("mode: full"),
        "schema-wide init must emit `mode: full` for the tiny seeded table; got:\n{yaml}"
    );
    // Scaffolded YAML must be structurally complete — every export gets a
    // `format:` and a `destination:` block. If either is missing the
    // emitted YAML wouldn't survive `rivet check`.
    assert!(
        yaml.contains("    format: parquet") && yaml.contains("    destination:"),
        "scaffolded YAML must include `format:` + `destination:` for each export; got:\n{yaml}"
    );
}

// ─── I2: single-table Postgres init + rivet check round-trip ──────────────────

// ─── I3: --out flag writes to file, not stdout ────────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_pg_out_flag_writes_file_and_nothing_to_stdout() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();

    let table = seed_pg_numeric_table(5);
    let out_dir = tempfile::tempdir().unwrap();
    let yaml_path = out_dir.path().join("scaffold.yaml");

    let out = run_rivet(&[
        "init",
        "--source",
        pg_url.as_str(),
        "--table",
        table.name(),
        "--output",
        yaml_path.to_str().unwrap(),
    ]);

    assert!(
        out.status.success(),
        "rivet init --out must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // stdout must be empty when writing to a file.
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.is_empty(),
        "stdout must be empty when --out is used; got:\n{stdout}"
    );

    // stderr must mention the output path.
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Config written to"),
        "stderr must say 'Config written to'; got:\n{stderr}"
    );

    // File must exist and contain valid YAML.
    assert!(
        yaml_path.exists(),
        "output file '{}' must exist after --out",
        yaml_path.display()
    );
    let content = std::fs::read_to_string(&yaml_path).expect("read yaml file");
    assert!(
        content.contains(table.name()),
        "written YAML must contain seeded table name '{}'; got:\n{content}",
        table.name()
    );
}

/// A table whose name is no path segment gets an export name rivet accepts, and its neighbours in the scaffold run too. Fix cell of #2170.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_names_a_table_with_a_slash_so_that_the_scaffold_runs() {
    let _pg = needs::<Postgres>();
    let db = SqlEngine::Pg.scratch_database("rivet_init_names");
    let table = unique_name("rivet_init_user");
    db.table_with(&table, 1..=10);
    db.table_with("\"a/b\"", 1..=1);
    let cfg = scaffold_that_runs(&db.url(), &table);
    let c = cfg.run_export_after_check("a_b_75860604");
    let said = String::from_utf8_lossy(&c.run.stderr);
    let delivered = total_parquet_rows(&cfg.dir().join("output/a_b_75860604"));
    assert_eq!(delivered, 1, "{said}\n{}", cfg.yaml());
}

/// A `--param` value with a line break in it stays one value and adds no setting to the export. Fix cell of #2170.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_param_value_adds_no_setting_to_the_config() {
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(3);
    let dir = tempfile::tempdir().expect("config dir");
    let cfg = dir.path().join("rivet.yaml");
    let text = format!(
        "source: {{ type: postgres, url: '{POSTGRES_URL}' }}\nexports:\n  - name: e\n    table: ${{T}}\n    \
         format: parquet\n    destination: {{ type: local, path: '{}' }}\n",
        dir.path().join("out").display()
    );
    std::fs::write(&cfg, text).expect("write the config");
    for (added, exit) in [("", 0), ("\n    mode: full", 1)] {
        let param = format!("T={}{added}", table.name());
        let out = run_rivet(&["run", "-c", cfg.to_str().unwrap(), "--param", &param]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(exit), "{added:?}: {said}");
    }
}

// ─── I4: schema-wide MySQL init → seeded table appears in YAML ────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mysql_schema_wide_discovers_seeded_table() {
    let _mysql = needs::<Mysql>();
    a_schema_wide_scaffold_finds(SqlEngine::Mysql, "type: mysql");
}

// ─── I5: unreachable DB URL → non-zero exit with actionable message ───────────

#[test]
#[ignore = "live: requires docker compose (any)"]
fn init_unreachable_url_exits_nonzero_with_actionable_message() {
    // We only need *any* live service to be up so the test runner has confirmed
    // the docker-compose stack is alive — the bad URL deliberately points
    // nowhere to test the error path.
    let _pg = needs::<Postgres>();

    let out = run_rivet(&[
        "init",
        "--source",
        "postgresql://bad:bad@127.0.0.1:19999/bad",
    ]);

    assert!(
        !out.status.success(),
        "rivet init with unreachable URL must exit non-zero; stdout:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );

    let stderr = String::from_utf8_lossy(&out.stderr);
    // Must emit an error message, not silently fail.
    assert!(
        !stderr.is_empty(),
        "stderr must not be empty on connection failure"
    );
    // The error must be actionable: either mentions the URL, connection refused,
    // or a rivet-level "Error:" prefix.
    let has_actionable = stderr.contains("Error")
        || stderr.contains("error")
        || stderr.contains("connect")
        || stderr.contains("refused")
        || stderr.contains("19999");
    assert!(
        has_actionable,
        "stderr must contain an actionable message; got:\n{stderr}"
    );
}

// ─── I8: a broken view must not abort the whole schema-wide MySQL init ────────

/// The MySQL arm of the schema scan was the ONE of three that aborted on a
/// table it could list but not introspect — PG and MSSQL already skipped those
/// ("dropped between list and introspect"). Two real inputs hit the MySQL gap:
/// the suite's own parallelism (a sibling's RAII drop mid-scan — how
/// `init_mysql_schema_wide_discovers_seeded_table` flaked on 2026-08-18), and
/// this test's deterministic shape: `list_tables` includes VIEWs, and a view
/// whose base table is gone stays listed in `information_schema.tables` with
/// ZERO columns. One stale view therefore failed every schema-wide `rivet init`
/// against that database — no race required.
///
/// RED against the pre-fix arm: exit non-zero with "not found or has no
/// columns" before the seeded table is ever reached.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mysql_schema_wide_survives_a_broken_view() {
    let mysql = needs::<Mysql>();

    let table = seed_mysql_numeric_table(10);
    // A view over a base table that then disappears — listed, zero columns.
    let base = unique_name("rivet_qa_vbase");
    let view = unique_name("rivet_qa_vbroken");
    {
        use mysql::prelude::Queryable as _;
        let mut c = mysql_connect();
        for stmt in [
            format!("DROP VIEW IF EXISTS {view}"),
            format!("DROP TABLE IF EXISTS {base}"),
            format!("CREATE TABLE {base} (id INT)"),
            format!("CREATE VIEW {view} AS SELECT * FROM {base}"),
            format!("DROP TABLE {base}"),
        ] {
            c.query_drop(stmt).expect("seed broken view");
        }
    }
    let _cleanup = MysqlViewGuard(view.clone());

    let yaml = scaffold_that_runs(&mysql.url(), table.name()).yaml();
    assert!(
        yaml.contains(table.name()),
        "the seeded table must still be discovered around the broken view; got:\n{yaml}"
    );
    assert!(
        !yaml.contains(&view),
        "the zero-column view must be skipped, not scaffolded as an export; got:\n{yaml}"
    );
}

/// RAII for the broken view — a bare trailing DROP is skipped by every panic
/// path, and a stale broken view then fails EVERY later schema-wide init test
/// on the shared server (exactly the failure this test exists to prevent).
struct MysqlViewGuard(String);
impl Drop for MysqlViewGuard {
    fn drop(&mut self) {
        use mysql::prelude::Queryable as _;
        if let Ok(mut c) = std::panic::catch_unwind(mysql_connect) {
            let _ = c.query_drop(format!("DROP VIEW IF EXISTS {}", self.0));
        }
    }
}

// ─── I9: schema-wide MSSQL init — the arm no test entered ─────────────────────

/// Schema-wide `rivet init` against SQL Server had NO test at any level: the
/// only MSSQL init test is single-table (`--table dbo.…`, audit_init_deferred),
/// which never enters `introspect_all`'s engine dispatch. Found by the mutation
/// gate on PR #245 and then PROVEN empirically — with the whole `"mssql"` match
/// arm DELETED, all 15 init live tests stayed green. Its PG twin
/// (`init_schema_flag_filters_to_schema`) goes RED on the same mutation of its
/// own arm, which is the difference between a live-guarded arm and an unguarded
/// one.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mssql_schema_wide_discovers_seeded_table() {
    let _mssql = needs::<Mssql>();
    a_schema_wide_scaffold_finds(SqlEngine::Mssql, "type: mssql");
}

// ─── MongoDB: a whole-database init lists its collections in rivet's order ──

/// `listCollections` has no order, so a whole-database MongoDB init scaffolds its collections
/// through rivet's one catalog ordering (byte order of the name), the same on every run.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mongo_schema_wide_lists_collections_in_rivets_order() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("minit_order");
    let _guard = MongoDbGuard {
        port: 27017,
        db: db.clone(),
    };
    let m = MongoTest::connect(27017, &db);
    // Eight names: a catalog-ordered listing matches byte order about once in 8! runs.
    for c in [
        "zeta", "alpha", "Mid", "beta", "Omega", "gamma", "Delta", "epsilon",
    ] {
        m.seed_int_id(c, 2);
    }
    let url = MongoTest::url(27017, &db);
    let names = || {
        let out = run_rivet(&["init", "--source", &url]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| l.trim().strip_prefix("- name: "))
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let first = names();
    assert_eq!(
        first,
        [
            "Delta", "Mid", "Omega", "alpha", "beta", "epsilon", "gamma", "zeta"
        ],
        "byte order of the names"
    );
    assert_eq!(names(), first, "the same order on every init");
}

// ─── MongoDB: a database whose every collection fails the `table:` gate is refused ──

/// A batch init whose every collection name fails the `table:` gate, one collection or the database,
/// is refused by code writing no file and naming the collection with its reason; beside a gated name it scaffolds and runs.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mongo_of_only_ungated_collections_is_refused_writing_nothing() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("minit_gate");
    let _guard = MongoDbGuard {
        port: 27017,
        db: db.clone(),
    };
    MongoTest::connect(27017, &db).seed_int_id("my-coll", 2);
    let url = MongoTest::url(27017, &db);
    for extra in [
        &[][..],
        &["--table", "my-coll"][..],
        &["--table", "my-coll", "--mode", "full"][..],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut args = vec!["init", "--source", &url, "--output", "rivet.yaml"];
        args.extend(extra);
        let out = run_rivet_in_dir(dir.path(), &args, &[]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(5), "{extra:?}: {said}");
        assert!(
            said.contains("[RIVET_INIT_NOTHING_EXPORTABLE]"),
            "{extra:?}: {said}"
        );
        assert!(
            said.contains("my-coll") && said.contains("`table:` identifier gate"),
            "{extra:?}: {said}"
        );
        assert!(!dir.path().join("rivet.yaml").exists(), "{extra:?}: {said}");
    }
    MongoTest::connect(27017, &db).seed_int_id("good_coll", 2);
    let dir = tempfile::tempdir().unwrap();
    let out = run_rivet_in_dir(
        dir.path(),
        &["init", "--source", &url, "--output", "rivet.yaml"],
        &[],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let config = std::fs::read_to_string(dir.path().join("rivet.yaml")).unwrap();
    assert!(
        config.contains("good_coll") && config.contains("# SKIPPED collection my-coll"),
        "{config}"
    );
    let out = run_rivet_in_dir(
        dir.path(),
        &["run", "-c", "rivet.yaml"],
        &[("DATABASE_URL", url.as_str())],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// ─── MongoDB: a CDC init of only gate-refused collections is refused too ──

/// A `--mode cdc` init whose every collection fails the `table:` gate, one collection or the database,
/// is refused by code writing no file; beside a gated name it leaves that name out and the config runs.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mongo_cdc_of_only_ungated_collections_is_refused_writing_nothing() {
    let _mongo_rs = needs::<MongoRs>();
    let port = mongo_rs_port();
    let db = unique_name("minit_cdcgate");
    let _guard = MongoDbGuard {
        port,
        db: db.clone(),
    };
    MongoTest::connect(port, &db).seed_int_id("my-coll", 2);
    let url = MongoTest::url(port, &db);
    for extra in [&[][..], &["--table", "my-coll"][..]] {
        let dir = tempfile::tempdir().unwrap();
        let mut args = vec![
            "init",
            "--source",
            &url,
            "--mode",
            "cdc",
            "--output",
            "rivet.yaml",
        ];
        args.extend(extra);
        let out = run_rivet_in_dir(dir.path(), &args, &[]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(5), "{extra:?}: {said}");
        assert!(
            said.contains("[RIVET_INIT_NOTHING_EXPORTABLE]"),
            "{extra:?}: {said}"
        );
        assert!(
            said.contains("my-coll") && said.contains("`table:` identifier gate"),
            "{extra:?}: {said}"
        );
        assert!(!dir.path().join("rivet.yaml").exists(), "{extra:?}: {said}");
    }
    MongoTest::connect(port, &db).seed_int_id("good_coll", 2);
    let dir = tempfile::tempdir().unwrap();
    let out = run_rivet_in_dir(
        dir.path(),
        &[
            "init",
            "--source",
            &url,
            "--mode",
            "cdc",
            "--output",
            "rivet.yaml",
        ],
        &[],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let config = std::fs::read_to_string(dir.path().join("rivet.yaml")).unwrap();
    assert!(
        config.contains("good_coll") && config.contains("# SKIPPED collection my-coll"),
        "{config}"
    );
    let out = run_rivet_in_dir(
        dir.path(),
        &["run", "-c", "rivet.yaml"],
        &[("DATABASE_URL", url.as_str())],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// ─── MongoDB: a forced mode the source cannot run is refused, never rewritten ──

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mongo_refuses_a_forced_mode_mongo_cannot_run() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("minit");
    let _guard = MongoDbGuard {
        port: 27017,
        db: db.clone(),
    };
    MongoTest::connect(27017, &db).seed_int_id("c", 3);
    let url = MongoTest::url(27017, &db);
    let dir = tempfile::tempdir().unwrap();
    for mode in ["incremental", "chunked", "time_window"] {
        let path = dir.path().join(format!("{mode}.yaml"));
        let out = run_rivet(&[
            "init",
            "--source",
            &url,
            "--table",
            "c",
            "--mode",
            mode,
            "-o",
            path.to_str().unwrap(),
        ]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "--mode {mode} must be refused; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(&format!(
                "init: --mode {mode}: source type 'Mongo' supports `mode: full` (batch) and"
            )) && stderr.contains(&format!("(got `mode: {mode}`). MongoDB has no SQL")),
            "{stderr}"
        );
        assert!(
            !path.exists(),
            "--mode {mode} wrote a config rivet cannot load"
        );
    }
    let path = dir.path().join("full.yaml");
    let out = run_rivet(&[
        "init",
        "--source",
        &url,
        "--table",
        "c",
        "--mode",
        "full",
        "-o",
        path.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let yaml = std::fs::read_to_string(&path).unwrap();
    assert!(yaml.contains("    mode: full\n"), "{yaml}");
}

// ─── I10: SQL Server init leaves the system tables out; a reader without server grants runs quietly ──

/// A schema-wide init of a CDC database of the cell's own, where no other cell's DDL deadlocks the scan, leaves out the shipped `dbo.systranschemas` (0.32.0 and earlier scaffolded it); the database is case-sensitive, where the catalog's own names are read in their own case.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_mssql_schema_wide_leaves_out_the_tables_sql_server_ships() {
    let _mssql = needs::<Mssql>();
    let db = SqlEngine::Mssql.second_database("rivet_init_shipped");
    SqlEngine::Mssql.exec(&format!(
        "ALTER DATABASE {} COLLATE Latin1_General_CS_AS",
        db.name
    ));
    SqlEngine::Mssql.exec(&format!("EXEC {}.sys.sp_cdc_enable_db", db.name));
    assert_eq!(
        mssql_query_i64(&format!(
            "SELECT COUNT(*) FROM {}.sys.tables WHERE name = 'systranschemas' AND is_ms_shipped = 1",
            db.name
        )),
        1,
        "fixture: the CDC database holds the shipped dbo.systranschemas"
    );
    let table = unique_name("rivet_init_user");
    db.table_with(&table, 1..=3);
    let yaml = scaffold_that_runs(&db.url(), &table).yaml();
    assert!(
        yaml.contains(&format!("  - name: {table}")),
        "the user table is scaffolded:\n{yaml}"
    );
    assert!(
        !yaml.contains("systranschemas"),
        "a shipped system table became an export:\n{yaml}"
    );
}

/// A login without `VIEW SERVER PERFORMANCE STATE` / `VIEW SERVER STATE` reads its table; the run
/// skips the server counters without sending the query the server denies, so the driver logs no
/// `permission was denied` ERROR line per sample (0.32.0 and earlier logged two per run).
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sql_server_reader_without_server_grants_runs_without_permission_errors() {
    let _mssql = needs::<Mssql>();
    let login = crate::live_mssql_harm_permission::LowPermLogin::create();
    let table = seed_mssql_numeric_table(3);
    let rig = Rig::mssql_batch(table.name()).source_url(&login.url());
    let out = rig.run_args(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        !stderr.contains("permission was denied"),
        "a denied server counter was queried: {stderr}"
    );
}

/// `init`'s own config delivers the exact values of numbers declared with a scale past their precision or below zero, `as_text` among them when the engine has one no decimal of 38 digits holds.
fn numbers_of_an_unusual_scale_survive_init(
    e: SqlEngine,
    as_text: Option<(&'static str, &'static str, &'static str)>,
) {
    e.alive();
    let (table, _guard) = e.table("init_scale");
    e.insert(&table, 1..=1, 180, None);
    let mut numbers = vec![
        ("past", "5,7", "-0.0012345"),
        ("below", "5,-2", "1234500"),
        ("tiny", "2,38", "0.00000000000000000000000000000000000099"),
        ("huge", "36,-2", "15000000000000000000000000000000000000"),
        ("plain", "7,7", "0.1234567"),
    ];
    numbers.extend(as_text);
    let number = e.decimal(1, 0).replace("(1, 0)", "");
    for &(column, scale, value) in &numbers {
        e.exec(&format!(
            "ALTER TABLE {table} ADD {column} {number}({scale})"
        ));
        e.exec(&format!("UPDATE {table} SET {column} = {value}"));
    }
    let dir = tempfile::tempdir().expect("config dir");
    let rivet = |args: &[&str]| rivet_ok_in(dir.path(), args, &[("DATABASE_URL", e.url())]);
    let init = ["init", "--source-env", "DATABASE_URL", "--table", &table];
    rivet(&[&init[..], &["-o", "rivet.yaml"]].concat());
    rivet(&["check", "-c", "rivet.yaml"]);
    rivet(&["run", "-c", "rivet.yaml"]);
    let parts = read_all_parts(&dir.path().join("output").join(&table));
    let delivered = |column: &str| {
        let schema = parts[0].schema();
        let mut fields = schema.fields().iter();
        let at = fields.position(|f| f.name().eq_ignore_ascii_case(column));
        let cells = parts[0].column(at.expect("the column is delivered"));
        arrow::util::display::array_value_to_string(cells, 0).expect("a cell as text")
    };
    for (column, _, value) in numbers {
        assert_eq!(delivered(column), value, "{column}");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn init_pg_writes_decimals_its_run_accepts() {
    numbers_of_an_unusual_scale_survive_init(SqlEngine::Pg, None);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_oracle_writes_decimals_its_run_accepts() {
    numbers_of_an_unusual_scale_survive_init(
        SqlEngine::Oracle,
        Some((
            "finer",
            "38,40",
            "0.0000000000000000000000000000000000000001",
        )),
    );
}

/// `init` records the key of the table it was given and its config, under a plain export name, delivers that table, though the name holds a backslash and the table of the name without it has another key. Fix cell of #2123.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_records_the_key_of_a_table_with_a_backslash_in_its_name() {
    let e = SqlEngine::Mysql;
    e.alive();
    let (plain, _plain) = e.create("key_slash", "a INT PRIMARY KEY, b INT NOT NULL");
    let (table, _table) = e.create("key_slash", "a INT NOT NULL, b INT PRIMARY KEY");
    e.insert_rows(&table, "a, b", 1..=3, |i| format!("(1, {i})"));
    let slashed = plain.replacen("key", "k\\ey", 1);
    e.rename(&table, &slashed);
    let _slashed = MysqlTable::adopt(e.quoted(&slashed));
    let dir = tempfile::tempdir().expect("config dir");
    let rivet = |args: &[&str]| rivet_ok_in(dir.path(), args, &[("DATABASE_URL", e.url())]);
    let init = ["init", "--source-env", "DATABASE_URL", "--table", &slashed];
    rivet(&[&init[..], &["-o", "rivet.yaml"]].concat());
    let cfg = dir.path().join("rivet.yaml");
    let mut written: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(&std::fs::read_to_string(&cfg).expect("the config")).expect("yaml");
    let export = written["exports"][0]["name"].as_str().expect("a name");
    assert_eq!(
        recorded_primary_key(&cfg, export).expect("a recorded key"),
        ["b"]
    );
    written["exports"][0]["name"] = plain.as_str().into();
    written["exports"][0]["destination"]["path"] = "out".into();
    std::fs::write(&cfg, serde_yaml_ng::to_string(&written).expect("yaml")).expect("the config");
    rivet(&["run", "-c", "rivet.yaml"]);
    let parts = read_all_parts(&dir.path().join("out"));
    assert_eq!(parts.iter().map(|p| p.num_rows()).sum::<usize>(), 3);
}
