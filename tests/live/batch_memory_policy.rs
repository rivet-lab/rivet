//! `batch_size_memory_mb`: a run over more rows than the probe logs the one `memory cap:` line of its engine, measured over the probe's rows (ADR-0042 D6).

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

const PROBE_ROWS: usize = 500;

/// Run `rig` with `batch_size_memory_mb: 1` at info level and return the `memory cap:` line of the run.
fn memory_cap_line(rig: Rig, export: &str) -> String {
    let rig = rig
        .mode("full")
        .export_line("tuning:")
        .export_line("  batch_size_memory_mb: 1");
    let out = rig.run_args_env(&["--export", export], &[("RUST_LOG", "info")]);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "a run under batch_size_memory_mb must succeed; stderr:\n{stderr}"
    );
    let lines: Vec<&str> = stderr
        .lines()
        .filter(|l| l.contains("memory cap: "))
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "the cap rule runs once per export and logs one line; stderr:\n{stderr}"
    );
    lines[0].to_string()
}

fn assert_cap_line(line: &str, engine: &str, probe_rows: Option<usize>) {
    let head = format!("memory cap: {engine}: first batch ");
    assert!(line.contains(&head), "line must name {engine}: {line}");
    if let Some(rows) = probe_rows {
        let over = format!(" over {rows} row(s) = ");
        assert!(
            line.contains(&over),
            "the first batch holds the probe's {rows} rows: {line}"
        );
    }
    assert!(
        line.contains("budget 1 MB") && line.contains("batch_size → "),
        "line must carry the operator's budget and the batch size it gave: {line}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_postgres() {
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(1200);
    let export = unique_name("bmp_cap_pg");
    let rig = Rig::pg_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "postgres", Some(PROBE_ROWS));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_mysql() {
    let _mysql = needs::<Mysql>();
    let table = seed_mysql_numeric_table(1200);
    let export = unique_name("bmp_cap_my");
    let rig = Rig::mysql_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "mysql", Some(PROBE_ROWS));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_mssql() {
    let _mssql = needs::<Mssql>();
    let table = seed_mssql_numeric_table(1200);
    let export = unique_name("bmp_cap_ms");
    let rig = Rig::mssql_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "mssql", Some(PROBE_ROWS));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_oracle() {
    let _oracle = needs::<Oracle>();
    let table = seed_oracle_numeric_table(1200);
    let export = unique_name("bmp_cap_or");
    let rig = Rig::oracle_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "oracle", None);
}

/// Rows after which the wide ones follow.
const NARROW: i64 = 600;

/// An export of `NARROW` short rows and then 32,000 rows of 4,000 bytes, with the guard of its source.
fn wide_rows_after_narrow_ones(kind: SourceType, export: &str) -> (Rig, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            let columns = format!("id {} PRIMARY KEY, pad VARCHAR(4000) NOT NULL", e.int64());
            let (table, guard) = e.create("wide_after", &columns);
            e.insert_rows(&table, "id, pad", 1..=NARROW, |i| format!("({i}, 'n')"));
            let pad = "w".repeat(4_000);
            let first = NARROW + 1..=NARROW + 500;
            e.insert_rows(&table, "id, pad", first, |i| format!("({i}, '{pad}')"));
            for wide in [500, 1_000, 2_000, 4_000, 8_000, 16_000] {
                let again = format!("SELECT id + {wide}, pad FROM {table} WHERE id > {NARROW}");
                e.insert_select(&table, "id, pad", &again);
            }
            (e.rig(&table).export_named(export), guard)
        }
        LiveSource::Mongo => {
            let db = unique_name("wide_after");
            let url = mongo_url(kind, &db);
            let source = MongoTest::connect_url(&url, &db);
            source.append_padded("t", 1..=600, 1);
            source.append_padded("t", 601..=32_600, 4_000);
            let rig = Rig::mongo_batch("t").source_url(&url).export_named(export);
            (rig, Box::new(source))
        }
    }
}

/// Wide rows after a table's narrow ones do not pile up: every row arrives, and the run stays under 140 MB.
fn wide_rows_after_narrow_ones_do_not_pile_up(kind: SourceType) {
    let _duckdb = needs_source::<DuckDb>(kind);
    let export = unique_name("wide_after");
    let (rig, _source) = wide_rows_after_narrow_ones(kind, &export);
    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let state = StateDb::next_to_config(&rig.config_path());
    let peak = state.metrics_row(&state.latest_run_id(&export)).peak_rss_mb;
    assert!(peak.is_some_and(|mb| mb < 140), "peak RSS {peak:?} MB");
}

/// An export of 3,000 rows of 4,000 bytes, no two alike, with the guard of its source.
fn distinct_wide_rows(kind: SourceType) -> (Rig, Box<dyn std::any::Any>) {
    let pad = |id: i64| format!("{id:08}").repeat(500);
    match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            let columns = format!("id {} PRIMARY KEY, pad VARCHAR(4000) NOT NULL", e.int64());
            let (table, guard) = e.create("group_mem", &columns);
            e.insert_rows(&table, "id, pad", 1..=DISTINCT, |i| {
                format!("({i}, '{}')", pad(i))
            });
            (e.rig(&table), guard)
        }
        LiveSource::Mongo => {
            let db = unique_name("group_mem");
            let url = mongo_url(kind, &db);
            let source = MongoTest::connect_url(&url, &db);
            source.append_padded("t", 1..=usize::try_from(DISTINCT).unwrap(), 4_000);
            (Rig::mongo_batch("t").source_url(&url), Box::new(source))
        }
    }
}

/// Rows of [`distinct_wide_rows`].
const DISTINCT: i64 = 3_000;

/// A row group ends at the memory its writer holds, whatever the row estimate says, and every row arrives.
fn a_row_group_ends_at_the_writer_memory(kind: SourceType) {
    let _duckdb = needs_source::<DuckDb>(kind);
    let (rig, _source) = distinct_wide_rows(kind);
    let rig = rig
        .export_line("compression: none")
        .export_line("parquet: { target_row_group_mb: 1 }");
    rig.run_ok();
    let groups = parquet_row_group_bytes(&rig.out_dir());
    assert!(
        groups.iter().all(|bytes| *bytes < 3 << 20),
        "a row group past the writer memory: {groups:?}"
    );
}

/// A poll lets each driver row go as its change is made and sends the changes past the first portion to disk: one transaction of 30,000 rows of 4,000 bytes is delivered in under 140 MB.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_cdc_a_poll_holds_no_row_it_converted() {
    let (_mssql_cdc, _duckdb) = needs::<(InTurn<MssqlCdc>, DuckDb)>();
    const ROWS: usize = 30_000;
    let columns = "id INT PRIMARY KEY, v INT, pad TEXT";
    let s = CdcScenario::mssql_with("cdc_poll_ms", columns, |rig, _| rig);
    mssql_seed_one_transaction_wide(&s.table, 1..=ROWS, 4_000);
    wait_for_capture(&format!("dbo_{}", s.table), i64::try_from(ROWS).unwrap());

    s.rig.run_ok();

    let state = StateDb::next_to_config(&s.rig.config_path());
    let run = state.metrics_row(&state.latest_run_id(s.rig.export_name()));
    assert_eq!(run.total_rows, i64::try_from(ROWS).ok());
    let peak = run.peak_rss_mb;
    assert!(peak.is_some_and(|mb| mb < 140), "peak RSS {peak:?} MB");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn wide_rows_after_narrow_ones_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    wide_rows_after_narrow_ones_do_not_pile_up(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn wide_rows_after_narrow_ones_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    wide_rows_after_narrow_ones_do_not_pile_up(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn wide_rows_after_narrow_ones_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    wide_rows_after_narrow_ones_do_not_pile_up(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn wide_rows_after_narrow_ones_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    wide_rows_after_narrow_ones_do_not_pile_up(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn wide_rows_after_narrow_ones_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    wide_rows_after_narrow_ones_do_not_pile_up(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn row_group_ends_at_the_writer_memory_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_row_group_ends_at_the_writer_memory(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn row_group_ends_at_the_writer_memory_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_row_group_ends_at_the_writer_memory(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn row_group_ends_at_the_writer_memory_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_row_group_ends_at_the_writer_memory(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn row_group_ends_at_the_writer_memory_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_row_group_ends_at_the_writer_memory(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn row_group_ends_at_the_writer_memory_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_row_group_ends_at_the_writer_memory(SourceType::Mongo)
}

// @generated end
