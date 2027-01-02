//! Schema drift across rivet runs.
//!
//! QA backlog Task 7.1 + 7.2.  Run the same export against a Postgres table,
//! then mutate the source schema (add column / remove column / type change),
//! run again, and assert:
//!
//!   * the second run still succeeds (does not panic on schema delta),
//!   * rivet records the change in its schema-history store,
//!   * `schema_changed` surfaces as `Some(true)` in the run metric.
//!
//! Coupled unit coverage for the schema-diff algorithm itself lives in
//! `crates/rivet-state/tests/schema_evolution.rs` (offline); this file proves the pipeline
//! calls it correctly under real source conditions.

use crate::common::need::{DuckDb, Mssql, Postgres, needs};
use crate::common::*;
use postgres::NoTls;
use rivet::config::SourceType;

struct PgCleanup(String);
impl Drop for PgCleanup {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, NoTls) {
            let _ = c.execute(&format!("DROP TABLE IF EXISTS {}", self.0), &[]);
        }
    }
}

/// Read the `schema_changed` column for the most recent metric row of
/// `export_name`.  `None` = row not present; `Some(Some(true))` means rivet
/// detected drift on the latest run.
fn latest_schema_changed(state_db: &std::path::Path, export_name: &str) -> Option<Option<bool>> {
    let conn = rusqlite::Connection::open(state_db).ok()?;
    conn.query_row(
        "SELECT schema_changed FROM export_metrics \
         WHERE export_name = ?1 \
         ORDER BY id DESC LIMIT 1",
        [export_name],
        |row| {
            let v: Option<i64> = row.get(0)?;
            Ok(v.map(|n| n != 0))
        },
    )
    .ok()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn schema_drift_added_column_is_detected_and_second_run_succeeds() {
    let _pg = needs::<Postgres>();

    let table_name = unique_name("qa71_add");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL
        );
        INSERT INTO {table_name} (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c');"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("qa71_add_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!("SELECT * FROM {table_name}"))
        .mode("full")
        .dest_path(out.path().to_path_buf());
    let cfg = rig.config_path();

    // Run #1 — baseline schema (id, name).
    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1"
    );

    // Mutate source: add a column.
    c.batch_execute(&format!(
        "ALTER TABLE {table_name} ADD COLUMN extra_col INT DEFAULT 42;"
    ))
    .unwrap();

    // No sleep: parts and run_ids are millisecond-stamped (`%3f`), so
    // back-to-back sub-second runs must not collide — sleeping here would
    // mask exactly that regression (matrix audit: sleep-masked class).

    // Run #2 — schema has drifted.  Must complete successfully.
    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        r2.status.success(),
        "second run must survive an added column; stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );

    // State DB lives next to config: `.rivet_state.db`.
    let state_db = cfg.parent().unwrap().join(".rivet_state.db");
    let changed = latest_schema_changed(&state_db, &export_name);
    assert_eq!(
        changed,
        Some(Some(true)),
        "schema_changed metric flag must be true after column addition"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn schema_drift_removed_column_is_detected() {
    let _pg = needs::<Postgres>();

    let table_name = unique_name("qa71_rm");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL,
            tmp_col INT DEFAULT 0
        );
        INSERT INTO {table_name} (id, name) VALUES (1, 'a'), (2, 'b');"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("qa71_rm_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!("SELECT * FROM {table_name}"))
        .mode("full")
        .dest_path(out.path().to_path_buf());
    let cfg = rig.config_path();

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1"
    );

    c.batch_execute(&format!("ALTER TABLE {table_name} DROP COLUMN tmp_col;"))
        .unwrap();
    // No sleep: parts and run_ids are millisecond-stamped (`%3f`), so
    // back-to-back sub-second runs must not collide — sleeping here would
    // mask exactly that regression (matrix audit: sleep-masked class).

    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        r2.status.success(),
        "second run must survive a removed column; stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );

    let state_db = cfg.parent().unwrap().join(".rivet_state.db");
    assert_eq!(
        latest_schema_changed(&state_db, &export_name),
        Some(Some(true)),
        "schema_changed metric flag must be true after column removal"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_export_enforces_on_schema_drift_fail() {
    // run_keyset owns its own runner (run_single_export early-returns into it), so
    // the on_schema_drift gate single mode applies must be wired here too. Pre-fix
    // a keyset export — rivet's headline large-table path — with
    // `on_schema_drift: fail` returned exit 0 on a drifted schema: the opted-in
    // guardrail was silently absent. RED before the drift check in run_keyset.
    let _pg = needs::<Postgres>();
    let table_name = unique_name("keyset_drift");
    let mut c = pg_connect();
    // TEXT primary key → chunked mode auto-selects KEYSET (range chunking needs a
    // numeric key). `tmp_col` is dropped between runs to force structural drift.
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (k TEXT PRIMARY KEY, name TEXT NOT NULL, tmp_col INT DEFAULT 0);
         INSERT INTO {table_name} (k, name) VALUES ('a','x'), ('b','y'), ('c','z');"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("keyset_drift_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&table_name)
        .export_named(&export_name)
        .mode("chunked")
        .export_line("chunk_by_key: k")
        .export_line("chunk_size: 2")
        .export_line("on_schema_drift: fail")
        .dest_path(out.path().to_path_buf());

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1 (records the schema) must succeed"
    );

    c.batch_execute(&format!("ALTER TABLE {table_name} DROP COLUMN tmp_col;"))
        .unwrap();

    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        !r2.status.success(),
        "a keyset export with `on_schema_drift: fail` must FAIL (exit 4) on a dropped \
         column — got success, so the drift gate is not enforced in the keyset runner.\n\
         stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );
}

/// Sibling of the keyset case for the PARALLEL keyset runner (feat/parallel-keyset):
/// `parallel: N` returns through `run_keyset_parallel`, a SEPARATE runner that never
/// reached the sequential path's post-run drift gate. Pre-fix an opted-in
/// `on_schema_drift: fail` returned exit 0 on a drifted schema on the parallel path —
/// the runner-bypass class (a per-export gate wired into only some runners). RED
/// before the `check_from_sink_schema` call in `run_keyset_parallel`.
/// (runner-coverage-matrix schema_drift_gate: keyset-parallel cell.)
#[test]
#[ignore = "live: requires docker compose stand"]
fn keyset_parallel_export_enforces_on_schema_drift_fail() {
    let _pg = needs::<Postgres>();
    let table_name = unique_name("keyset_par_drift");
    let mut c = pg_connect();
    // TEXT PK → keyset; 20 rows so `parallel: 4` fans real ranges (each worker
    // non-empty). tmp_col dropped between runs to force structural drift.
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (k TEXT PRIMARY KEY, name TEXT NOT NULL, tmp_col INT DEFAULT 0);
         INSERT INTO {table_name} (k, name) \
         SELECT 'k' || lpad(g::text, 4, '0'), 'n' || g FROM generate_series(1, 20) g;"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("keyset_par_drift_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&table_name)
        .export_named(&export_name)
        .mode("chunked")
        .export_line("chunk_by_key: k")
        .export_line("parallel: 4")
        .export_line("chunk_size: 3")
        .export_line("on_schema_drift: fail")
        .dest_path(out.path().to_path_buf());

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1 (records the schema) must succeed"
    );

    c.batch_execute(&format!("ALTER TABLE {table_name} DROP COLUMN tmp_col;"))
        .unwrap();

    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        !r2.status.success(),
        "a PARALLEL keyset export with `on_schema_drift: fail` must FAIL (exit 4) on a dropped \
         column — got success, so the drift gate is not enforced in the parallel keyset runner.\n\
         stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );
}

/// Sibling of the keyset case for the CHUNKED (range) runner: an INTEGER
/// chunk_column routes to range chunking (chunked/exec.rs), a different runner.
/// `on_schema_drift: fail` must trip (exit 4) on a dropped column there too.
/// (runner-coverage-matrix schema_drift_gate: chunked-range cell.)
#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_range_export_enforces_on_schema_drift_fail() {
    let _pg = needs::<Postgres>();
    let table_name = unique_name("chunked_drift");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, name TEXT NOT NULL, tmp_col INT DEFAULT 0);
         INSERT INTO {table_name} (id, name) VALUES (1,'x'), (2,'y'), (3,'z'), (4,'w');"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("chunked_drift_exp");
    let out = tempfile::tempdir().unwrap();
    // Integer chunk_column → RANGE chunking (the chunked runner, not keyset).
    let rig = Rig::pg_batch(&table_name)
        .export_named(&export_name)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 2")
        .export_line("on_schema_drift: fail")
        .dest_path(out.path().to_path_buf());

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1 (records the schema) must succeed"
    );
    c.batch_execute(&format!("ALTER TABLE {table_name} DROP COLUMN tmp_col;"))
        .unwrap();
    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        !r2.status.success(),
        "a chunked (range) export with `on_schema_drift: fail` must FAIL on a dropped column; \
         stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );
}

/// A range-chunked export with `on_schema_drift: fail` is refused when a column is dropped between runs.
fn chunked_export_enforces_on_schema_drift_fail(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.range_table("chunk_drift");
    e.insert(&table, 1..=4, 10, Some(1));
    let rig = e.staged(
        e.rig(&table),
        "chunked",
        &["chunk_column: id", "chunk_size: 2", "on_schema_drift: fail"],
    );
    rig.run_ok();
    e.exec(&format!("ALTER TABLE {table} DROP COLUMN time_spent"));
    let refused = rig.run_expect_fail();
    assert!(
        refused.to_lowercase().contains("drift"),
        "the run must be refused by the drift gate, got:\n{refused}"
    );
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn chunked_export_enforces_on_schema_drift_fail_mysql() {
    chunked_export_enforces_on_schema_drift_fail(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn chunked_export_enforces_on_schema_drift_fail_mssql() {
    chunked_export_enforces_on_schema_drift_fail(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn chunked_export_enforces_on_schema_drift_fail_oracle() {
    chunked_export_enforces_on_schema_drift_fail(SqlEngine::Oracle);
}

/// A SQL Server join whose decimals and 100 ns times are known from the statement alone reads no drift under `on_schema_drift: fail`, from its first run on and over the baseline an earlier rivet guessed; an all-NULL first batch keeps the scale, and a real retype is still refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_join_of_decimals_and_fine_times_reads_no_drift_mssql() {
    let _stand = needs::<(Mssql, DuckDb)>();
    let e = SqlEngine::Mssql;
    let cols = "id BIGINT PRIMARY KEY, amount DECIMAL(10,2), at DATETIME2(7)";
    let (table, _guard) = e.create("expr_drift", cols);
    e.exec(&format!(
        "WITH n AS (SELECT TOP 601 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects) \
         INSERT {table} SELECT i, CASE WHEN i = 601 THEN 123.45 END, \
         CASE WHEN i = 601 THEN CAST('2026-01-01 00:00:00.1234567' AS DATETIME2(7)) END FROM n"
    ));
    let query = format!(
        "SELECT a.id, b.amount, b.amount * 1.5 AS more, b.at, CAST(NULL AS DECIMAL(9,3)) AS none \
         FROM {table} a JOIN {table} b ON b.id = a.id"
    );
    let modes: [(&str, &[&str]); 3] = [
        ("full", &[]),
        ("incremental", &["cursor_column: id"]),
        ("chunked", &["chunk_column: id", "chunk_size: 1000"]),
    ];
    for (mode, lines) in modes {
        let mut lines = lines.to_vec();
        lines.push("on_schema_drift: fail");
        let rig = e.rig(&table).query(&query).restage(mode, &lines);
        rig.run_ok();
        for part in read_all_parts(&rig.out_dir()) {
            let schema = part.schema();
            let scale = |name: &str| {
                let read = schema.field_with_name(name).unwrap().data_type();
                let arrow::datatypes::DataType::Decimal128(_, scale) = read else {
                    panic!("{mode}: {name} is {read}");
                };
                *scale
            };
            assert_eq!(
                (scale("amount"), scale("none")),
                (2, 3),
                "{mode}: the scale outlives an all-NULL first batch"
            );
        }
        assert!(rig.cli(&["check"]).status.success(), "{mode}");
        if mode == "chunked" {
            let guessed = "UPDATE export_schema SET columns_json = REPLACE(REPLACE(REPLACE(columns_json, \
                 'Decimal128(38, 2)', 'Decimal128(38, 0)'), 'Decimal128(38, 3)', 'Decimal128(38, 0)'), \
                 'Decimal128(38, 4)', 'Decimal128(38, 0)') \
                 WHERE export_name LIKE '{export}#at %' AND columns_json LIKE '%Decimal128(38, 3)%'";
            rig.edit_state(guessed, 1);
            assert!(rig.cli(&["check"]).status.success(), "the guessed baseline");
        }
        rig.run_ok();
        e.exec(&format!(
            "ALTER TABLE {table} ALTER COLUMN amount DECIMAL(12,4)"
        ));
        for command in ["check", "run"] {
            let out = rig.cli(&[command]);
            assert_refused(&out, Refused::by_code("RIVET_RUN_SCHEMA_DRIFT", 4));
        }
        e.exec(&format!(
            "ALTER TABLE {table} ALTER COLUMN amount DECIMAL(10,2)"
        ));
    }
}

/// An `(id, amount, d)` table of six rows over two days and no day, `amount` a decimal(10,2), and its drop guard.
fn decimal_table(e: SqlEngine, tag: &str) -> (String, Box<dyn std::any::Any>) {
    let (key, date) = if e.folds_upper() {
        ("NUMBER(18)", "DATE ")
    } else {
        (e.int64(), "")
    };
    let cols = format!("id {key} PRIMARY KEY, amount {}, d DATE", e.decimal(10, 2));
    let (table, guard) = e.create(tag, &cols);
    e.insert_rows(&table, "id, amount, d", 1..=6, |i| match i % 3 {
        0 => format!("({i}, {i}.25, NULL)"),
        day => format!("({i}, {i}.25, {date}'2026-01-0{day}')"),
    });
    (table, guard)
}

/// The type an earlier rivet stored for a decimal(10,2) read through a window, where it was not the column's own.
fn windowed_guess(e: SqlEngine) -> Option<&'static str> {
    match e {
        SqlEngine::Pg => Some("Utf8"),
        SqlEngine::Mssql => Some("Decimal128(38, 2)"),
        SqlEngine::Mysql => None,
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => None,
    }
}

/// Every command passes `rig` under `on_schema_drift: fail`, from its first run on and over the baseline an earlier rivet left for its `units` windows.
fn an_unchanged_decimal_is_no_drift(
    e: SqlEngine,
    rig: &Rig,
    units: u64,
    run: &dyn Fn() -> std::process::Output,
) {
    let passes = |what: &str, out: std::process::Output| {
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{what}:\n{said}");
        assert!(!said.contains("type changed"), "{what}:\n{said}");
    };
    passes("the first run", run());
    if let Some(guess) = windowed_guess(e) {
        let windows =
            "export_name LIKE '{export}!_!_%' ESCAPE '!' OR export_name GLOB '{export}#[0-9]*'";
        rig.edit_state(
            &format!(
                "UPDATE export_schema SET columns_json = REPLACE(columns_json, 'Decimal128(10, 2)', '{guess}') \
                 WHERE columns_json LIKE '%Decimal128(10, 2)%' AND ({windows})"
            ),
            units,
        );
        rig.edit_state(
            &format!("UPDATE export_metrics SET status = 'failed' WHERE {windows}"),
            units,
        );
    }
    for command in ["check", "plan"] {
        passes(command, rig.cli(&[command]));
    }
    passes("a run over the stored baseline", run());
    passes("a later run", run());
}

/// Two configs with an export of one name on one state read no drift in each other's table, and the one whose table changed is refused alone.
fn another_config_of_the_same_name_reads_no_drift(e: SqlEngine) {
    let (table, _guard) = decimal_table(e, "same_name");
    let (other, _other_guard) = e.range_table("same_name_other");
    e.insert(&other, 1..=4, 10, Some(1));
    let state_dir = tempfile::tempdir().unwrap();
    let state = format!("sqlite:{}", state_dir.path().join("one.db").display());
    let name = unique_name("same_name");
    let [one, two] = [&table, &other].map(|t| {
        e.staged(e.rig(t), "full", &["on_schema_drift: fail"])
            .export_named(&name)
            .on_state(state.clone())
    });
    for _ in 0..2 {
        one.run_ok();
        two.run_ok();
    }
    e.retype(&table, "amount", &e.decimal(12, 4));
    two.run_ok();
    for command in ["check", "plan", "run"] {
        let refused = one.cli(&[command]);
        assert_refused(&refused, Refused::by_code("RIVET_RUN_SCHEMA_DRIFT", 4));
    }
}

/// A `partition_by` export of an unchanged table reads no drift in any mode, on any command, and the decimal retyped at the source, by its precision alone as an earlier guess would hide it, is refused. Fix cell of #2115.
fn a_partitioned_export_of_an_unchanged_table_reads_no_drift(kind: SourceType) {
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        unreachable!("the capability seam refuses chunked mode on {kind:?}")
    };
    e.alive();
    let modes: [(&str, &[&str]); 3] = [
        ("full", &[]),
        ("incremental", &["cursor_column: id"]),
        ("chunked", &["chunk_column: id", "chunk_size: 2"]),
    ];
    for (mode, lines) in modes {
        let (table, _guard) = decimal_table(e, "part_drift");
        let by = format!("partition_by: {}", if e.folds_upper() { "D" } else { "d" });
        let lines = [lines, &[by.as_str(), "on_schema_drift: fail"]].concat();
        let out = tempfile::tempdir().unwrap();
        let rig = e
            .staged(e.rig(&table), mode, &lines)
            .dest_path(out.path().join("{partition}"));
        an_unchanged_decimal_is_no_drift(e, &rig, 3, &|| rig.cli(&["run"]));
        e.retype(&table, "amount", &e.decimal(12, 2));
        for command in ["check", "plan", "run"] {
            let refused = rig.cli(&[command]);
            assert_refused(&refused, Refused::by_code("RIVET_RUN_SCHEMA_DRIFT", 4));
        }
    }
    another_config_of_the_same_name_reads_no_drift(e);
}

/// The units of `apply --pool --split` over an unchanged table read no drift, keyset or range; before each split the large export is recorded as sixty times the small one, so it divides however slow the stand is.
fn a_split_export_of_an_unchanged_table_reads_no_drift(kind: SourceType) {
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        unreachable!("the capability seam refuses chunked mode on {kind:?}")
    };
    e.alive();
    for key in ["chunk_by_key: id", "chunk_column: id"] {
        let (table, _guard) = decimal_table(e, "split_drift");
        let small = unique_name("split_drift_small");
        let lines = [
            key,
            "chunk_size: 1",
            "parallel_safe: true",
            "on_schema_drift: fail",
        ];
        let rig = e
            .staged(e.rig(&table), "chunked", &lines)
            .also_export(&small, &format!("SELECT id FROM {table} WHERE id = 1"))
            .also_export_line("parallel_safe: true");
        let config = rig.config_path();
        let pool = |more: &[&str]| rig.apply_env(&config, &[&["--pool", "2"], more].concat(), &[]);
        assert!(pool(&[]).status.success(), "fixture: no unsplit run");
        let db = StateDb::next_to_config(&config);
        an_unchanged_decimal_is_no_drift(e, &rig, 2, &|| {
            for (name, ms) in [(rig.export_name(), 60_000), (small.as_str(), 1_000)] {
                let sql =
                    format!("UPDATE export_metrics SET duration_ms = {ms} WHERE export_name = $1");
                assert!(db.execute(&sql, &[name]) > 0, "fixture: no run of {name}");
            }
            let out = pool(&["--split"]);
            let said = String::from_utf8_lossy(&out.stderr);
            let unit = format!("{}#1", rig.export_name());
            assert!(said.contains(&unit), "fixture: no split:\n{said}");
            out
        });
    }
}

/// The stored baseline of the rig's export, as the columns it names, read from the state the run used.
fn stored_baseline_has(rig: &Rig, column: &str) -> bool {
    rig.state_count(&format!(
        "SELECT COUNT(*) FROM export_schema WHERE export_name LIKE '{{export}}#at %' \
         AND columns_json LIKE '%\"{column}\"%'"
    )) > 0
}

/// A run that drifted under `warn` and is then refused by the quality gate leaves the stored baseline as it found it, and the retry that passes the gate moves it.
fn a_refused_run_leaves_the_stored_baseline_as_it_found_it(
    e: SqlEngine,
    mode: &str,
    lines: &[&str],
) {
    e.alive();
    let (table, _guard) = e.range_table("base_keep");
    e.insert(&table, 1..=4, 10, Some(1));
    let mut rig = e.staged(e.rig(&table), mode, lines).a_failed_run_may_leave(
        &[Leftover::OrphanPart, Leftover::FileLog],
        "the quality gate judges the parts after they are written",
    );
    rig.run_ok();
    let added = e.col("added_col");
    e.exec(&format!(
        "ALTER TABLE {table} ADD {added} {} NULL",
        e.int64()
    ));
    assert!(!stored_baseline_has(&rig, "added_col"));
    rig.amend_export_lines(&["quality:", "  row_count_min: 1000"]);
    let refused = rig.run_expect_fail();
    assert!(
        refused.contains("below minimum"),
        "the run must be refused by the quality gate, got:\n{refused}"
    );
    assert!(
        !stored_baseline_has(&rig, "added_col"),
        "a run the quality gate refused must not store the schema it observed"
    );
    rig.replace_export_line("  row_count_min", "  row_count_min: 1");
    rig.run_ok();
    assert!(
        stored_baseline_has(&rig, "added_col"),
        "the run that ended clean stores the schema it observed"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_refused_single_run_leaves_the_stored_baseline_as_it_found_it_pg() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(SqlEngine::Pg, "full", &[]);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_refused_chunked_run_leaves_the_stored_baseline_as_it_found_it_pg() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(
        SqlEngine::Pg,
        "chunked",
        &["chunk_column: id", "chunk_size: 2"],
    );
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_refused_single_run_leaves_the_stored_baseline_as_it_found_it_mysql() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(SqlEngine::Mysql, "full", &[]);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_refused_chunked_run_leaves_the_stored_baseline_as_it_found_it_mysql() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(
        SqlEngine::Mysql,
        "chunked",
        &["chunk_column: id", "chunk_size: 2"],
    );
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_refused_single_run_leaves_the_stored_baseline_as_it_found_it_mssql() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(SqlEngine::Mssql, "full", &[]);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_refused_chunked_run_leaves_the_stored_baseline_as_it_found_it_mssql() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(
        SqlEngine::Mssql,
        "chunked",
        &["chunk_column: id", "chunk_size: 2"],
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_refused_single_run_leaves_the_stored_baseline_as_it_found_it_oracle() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(SqlEngine::Oracle, "full", &[]);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_refused_chunked_run_leaves_the_stored_baseline_as_it_found_it_oracle() {
    a_refused_run_leaves_the_stored_baseline_as_it_found_it(
        SqlEngine::Oracle,
        "chunked",
        &["chunk_column: id", "chunk_size: 2"],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stable_schema_across_runs_reports_no_drift() {
    // Negative control: no schema change between runs → `schema_changed`
    // must be Some(false) (drift explicitly not detected), NOT None.
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(5);
    let export_name = unique_name("qa71_stable");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!("SELECT id, name, amount FROM {}", table.name()))
        .mode("full")
        .export_line("columns:")
        .export_line("  amount: \"decimal(12,2)\"")
        .dest_path(out.path().to_path_buf());
    let cfg = rig.config_path();

    assert!(rig.run_args(&["--export", &export_name]).status.success());
    // No sleep: parts and run_ids are millisecond-stamped (`%3f`), so
    // back-to-back sub-second runs must not collide — sleeping here would
    // mask exactly that regression (matrix audit: sleep-masked class).
    assert!(rig.run_args(&["--export", &export_name]).status.success());

    let state_db = cfg.parent().unwrap().join(".rivet_state.db");
    assert_eq!(
        latest_schema_changed(&state_db, &export_name),
        Some(Some(false)),
        "stable schema across runs must record schema_changed = Some(false), not None"
    );
}

/// ADR-0028 bughunt (2026-08-21, MED): a run that FAILS must still RECORD what it
/// observed — the seam's records half (fingerprint pin + Form-B harvest) applies
/// on the failure path too; only the gates (drift policy, shape warn) are
/// success-only. Pre-fix the seam ran only on runner Ok, so a drift-FAIL keyset
/// run wrote a Failed manifest whose fingerprint fell back to the STALE open
/// baseline (actively wrong: the durable parquet carries the new schema) and
/// whose Form-B checksums — which mongo/keyset recorded pre-bail before the
/// seam — were silently dropped. "Recording first is the truthful thing": the
/// Failed manifest lists the durable debris, so it must describe it honestly.
///
/// Oracle is INDEPENDENT of the code under test: run 2's Failed manifest is
/// compared against run 1's Success manifest (two artifacts on disk) — the
/// fingerprint must DIFFER (run 2 observed the post-DROP schema) and the
/// Form-B checksums must be present (the data phase completed; only the gate
/// failed). RED pre-fix on both assertions.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_drifted_keyset_run_refused_after_its_data_records_the_observed_fingerprint_and_form_b() {
    let _pg = needs::<Postgres>();
    let table_name = unique_name("keyset_drift_rec");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (k TEXT PRIMARY KEY, name TEXT NOT NULL, tmp_col INT DEFAULT 0);
         INSERT INTO {table_name} (k, name) VALUES ('a','x'), ('b','y'), ('c','z');"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name("keyset_drift_rec_exp");
    let out = tempfile::tempdir().unwrap();
    let mut rig = Rig::pg_batch(&table_name)
        .a_failed_run_may_leave(
            &[Leftover::OrphanPart, Leftover::FileLog],
            "the quality gate fails the run after its parts are written",
        )
        .export_named(&export_name)
        .mode("chunked")
        .export_line("chunk_by_key: k")
        .export_line("chunk_size: 2")
        .dest_path(out.path().to_path_buf());

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1 (records the schema baseline) must succeed"
    );
    let m1: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(out.path().join("manifest.json")).expect("run-1 manifest"),
    )
    .unwrap();
    let fp1 = m1["schema_fingerprint"]
        .as_str()
        .expect("run-1 fingerprint")
        .to_string();

    c.batch_execute(&format!("ALTER TABLE {table_name} DROP COLUMN tmp_col;"))
        .unwrap();

    rig.amend_export_lines(&["quality:", "  row_count_min: 1000"]);
    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        !r2.status.success(),
        "run 2 must FAIL on the quality gate (the fixture's premise)"
    );

    let m2: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(out.path().join("manifest.json")).expect("run-2 manifest"),
    )
    .unwrap();
    assert_eq!(
        m2["status"].as_str(),
        Some("failed"),
        "run 2 writes a Failed manifest"
    );

    // (a) the OBSERVED fingerprint, not the stale baseline: run 2 read the
    // post-DROP schema, so its manifest fingerprint must differ from run 1's.
    let fp2 = m2["schema_fingerprint"]
        .as_str()
        .expect("run-2 fingerprint");
    assert_ne!(
        fp2, fp1,
        "a drifted, FAILED run's manifest must record the fingerprint it OBSERVED \
         (post-DROP), not fall back to the stale baseline run 1 stored — the \
         durable parts carry the new schema and the manifest must describe them"
    );

    // (b) Form-B survives the gate: the data phase completed before the gate
    // fired, so the Failed manifest must carry the run-wide column checksums.
    let checks = m2["column_checksums"].as_array();
    assert!(
        checks.is_some_and(|c| !c.is_empty()),
        "a drifted, FAILED keyset run must still record Form-B checksums for its \
         durable parts (it did before ADR-0028 unified the tail); got: {:?}",
        m2["column_checksums"]
    );
}

/// Incremental run → drop a column → `on_schema_drift: fail` run → `warn` run; every
/// source row must sit under a SUCCESS manifest (DuckDB over the declared parts).
fn drift_failed_run_holds_the_cursor(label: &str, mode: &str, strategy: &[&str]) {
    let _stand = needs::<(Postgres, DuckDb)>();
    let table_name = unique_name(label);
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, name TEXT NOT NULL, tmp_col INT DEFAULT 0);
         INSERT INTO {table_name} (id, name) SELECT g, 'r' || g FROM generate_series(1, 30) g;"
    ))
    .unwrap();
    let _guard = PgCleanup(table_name.clone());

    let export_name = unique_name(&format!("{label}_exp"));
    let mut rig = Rig::pg_batch(&table_name)
        .export_named(&export_name)
        .mode(mode);
    for line in strategy {
        rig = rig.export_line(line);
    }
    let mut rig = rig.export_line("on_schema_drift: fail").duckdb_oracle();

    assert!(
        rig.run_args(&["--export", &export_name]).status.success(),
        "run 1 (baseline, records the schema) must succeed"
    );
    c.batch_execute(&format!(
        "ALTER TABLE {table_name} DROP COLUMN tmp_col;
         INSERT INTO {table_name} (id, name) SELECT g, 'r' || g FROM generate_series(31, 37) g;"
    ))
    .unwrap();
    let r2 = rig.run_args(&["--export", &export_name]);
    assert!(
        !r2.status.success(),
        "fixture inert: the drift gate did not fail run 2; stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );

    rig.replace_export_line("on_schema_drift:", "on_schema_drift: warn");
    let r3 = rig.run_args(&["--export", &export_name]);
    assert!(
        r3.status.success(),
        "run 3 (warn) must succeed; stderr:\n{}",
        String::from_utf8_lossy(&r3.stderr)
    );

    let source: i64 = c
        .query_one(&format!("SELECT count(*) FROM {table_name}"), &[])
        .unwrap()
        .get(0);
    assert_eq!(source, 37, "source count");
    duckdb_declared_assert_complete(
        rig.duckdb_dir(),
        "id",
        source,
        "rows written only by the drift-FAILED run must be re-exported under a SUCCESS \
         manifest — a failed run that advanced the cursor strands ids 31..37",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn drift_failed_incremental_run_holds_the_cursor_single() {
    drift_failed_run_holds_the_cursor("r2_0_inc", "incremental", &["cursor_column: id"]);
}

/// Belt-and-suspenders, not a RED proof: `keyset_incremental` implies a checkpoint, so the
/// failed run keeps its resume anchor and run 3 adopts its parts even with the cursor advanced.
#[test]
#[ignore = "live: requires docker compose stand"]
fn drift_failed_incremental_run_holds_the_cursor_keyset() {
    drift_failed_run_holds_the_cursor(
        "r2_0_ks",
        "chunked",
        &[
            "chunk_by_key: id",
            "chunk_size: 10",
            "chunk_checkpoint: true",
            "keyset_incremental: true",
        ],
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partitioned_export_of_an_unchanged_table_reads_no_drift_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_partitioned_export_of_an_unchanged_table_reads_no_drift(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partitioned_export_of_an_unchanged_table_reads_no_drift_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_partitioned_export_of_an_unchanged_table_reads_no_drift(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partitioned_export_of_an_unchanged_table_reads_no_drift_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_partitioned_export_of_an_unchanged_table_reads_no_drift(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_partitioned_export_of_an_unchanged_table_reads_no_drift_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_partitioned_export_of_an_unchanged_table_reads_no_drift(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_of_an_unchanged_table_reads_no_drift_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_export_of_an_unchanged_table_reads_no_drift(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_of_an_unchanged_table_reads_no_drift_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_export_of_an_unchanged_table_reads_no_drift(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_of_an_unchanged_table_reads_no_drift_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_export_of_an_unchanged_table_reads_no_drift(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_export_of_an_unchanged_table_reads_no_drift_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_export_of_an_unchanged_table_reads_no_drift(SourceType::Oracle)
}

// @generated end
