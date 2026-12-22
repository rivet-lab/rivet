//! Live regression: MySQL chunked mode with `table:` shortcut auto-resolves
//! `chunk_column` from PK and supports `chunk_size_memory_mb` — parity with
//! the same path on Postgres.

use crate::common::need::{Mysql, needs};
use crate::common::*;

/// The `columns:` lines of the numeric fixture's `amount`.
pub(crate) const AMOUNT_COLUMNS: &[&str] = &["columns:", "  amount: \"decimal(12,2)\""];

/// Run a `table:` chunked export of `table` sized by `size_line` and count its parquet files.
fn chunked_parquet_files(
    engine: SqlEngine,
    table: &str,
    export: &str,
    size_line: &str,
    columns: &[&str],
) -> usize {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let mut rig = engine
        .rig(table)
        .export_named(export)
        .mode("chunked")
        .export_line(size_line)
        .export_line("compression: snappy");
    for line in columns {
        rig = rig.export_line(line);
    }
    let rig = rig.dest_path(out_dir.clone());

    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "{engine:?} chunked + table: run with `{size_line}` must succeed:\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    std::fs::read_dir(&out_dir)
        .expect("read out_dir")
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
        .count()
}

/// A chunked export of 2,000 rows with no `chunk_column` takes the primary key: chunk_size 500 writes 4 files.
pub(crate) fn chunking_resolves_the_primary_key(engine: SqlEngine, table: &str, columns: &[&str]) {
    let files = chunked_parquet_files(engine, table, "chunked_auto_pk", "chunk_size: 500", columns);
    assert_eq!(
        files, 4,
        "expected 4 chunk files for 2k rows / 500 chunk_size, got {files}"
    );
}

/// A memory budget shrinks the chunk below the default, so 20,000 rows take two or more files.
pub(crate) fn a_memory_budget_shrinks_the_chunk(
    engine: SqlEngine,
    table: &str,
    export: &str,
    budget_line: &str,
    columns: &[&str],
) {
    let files = chunked_parquet_files(engine, table, export, budget_line, columns);
    assert!(
        files >= 2,
        "memory budget should have produced ≥2 chunk files; got {files}"
    );
}

/// The numeric fixture at 20,000 rows, its statistics refreshed by `refresh`, is cut into several chunks by a 1 MB budget.
pub(crate) fn a_memory_budget_shrinks_a_numeric_export(engine: SqlEngine, refresh: impl Fn(&str)) {
    let (table, _drop) = engine.numeric_table(20_000);
    refresh(&table);
    a_memory_budget_shrinks_the_chunk(
        engine,
        &table,
        "mem_budget",
        "chunk_size_memory_mb: 1",
        AMOUNT_COLUMNS,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_chunked_auto_resolves_chunk_column_from_pk() {
    let _mysql = needs::<Mysql>();
    let (table, _drop) = SqlEngine::Mysql.numeric_table(2_000);
    chunking_resolves_the_primary_key(SqlEngine::Mysql, &table, AMOUNT_COLUMNS);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_chunk_size_memory_mb_derives_chunk_size() {
    let _mysql = needs::<Mysql>();
    let refresh = |table: &str| SqlEngine::Mysql.refresh_row_estimate(table);
    a_memory_budget_shrinks_a_numeric_export(SqlEngine::Mysql, refresh);
}
