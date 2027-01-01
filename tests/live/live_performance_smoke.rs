//! Performance-safety smoke tests.
//!
//! QA backlog:
//!   * Task 9.1 — exercise multi-batch / multi-file paths under a non-trivial
//!     but CI-friendly dataset.
//!   * Task 9.2 — concurrency smoke for chunked export.
//!
//! These are *regression guards*, not benchmarks.  The wall-time budget is
//! generous (30s per test) so only egregious regressions (10x+ slowdown)
//! fail the suite.  Fine-grained performance work belongs in a separate
//! `criterion` harness.

use std::time::{Duration, Instant};

use crate::common::need::{Postgres, needs};
use crate::common::*;

/// Wall-time budget below which the test is considered healthy.  Above this,
/// the test *fails* — forcing an investigation instead of silently slowing
/// down CI over time.
const BUDGET: Duration = Duration::from_secs(30);

/// The stand's performance table (`dev/release_oracle/perf_table.py`); a test reads its first ids.
const TABLE: &str = "rivet_perf";

#[test]
#[ignore = "live: requires docker compose stand"]
fn task_9_1_moderate_dataset_exports_within_time_budget() {
    let _pg = needs::<Postgres>();

    // 5_000 rows × 512B of text ≈ 2.5 MiB of source data.  Large enough to
    // exercise multiple internal batches but small enough to stay under
    // the 30s CI budget with a wide safety margin.
    const ROWS: i64 = 5_000;

    let export_name = unique_name("qa91_moderate");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            "SELECT id, c_text_short, c_decimal, c_tstz, c_text_long FROM {TABLE} WHERE id <= {ROWS}"
        ))
        .export_line("compression: zstd")
        .export_line("columns:")
        .export_line("  c_decimal: \"decimal(18,4)\"")
        .export_line("tuning: {batch_size: 500}")
        .dest_path(out.path().to_path_buf());

    let t0 = Instant::now();
    let out_run = rig.run_args(&["--export", &export_name]);
    let elapsed = t0.elapsed();

    assert!(
        out_run.status.success(),
        "moderate dataset export failed; stderr:\n{}",
        String::from_utf8_lossy(&out_run.stderr)
    );
    assert_wall_clock(
        elapsed,
        BUDGET,
        &format!("a moderate dataset ({ROWS} rows, batch_size=500)"),
    );

    // Sanity: exactly one parquet was produced and its row count matches.
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let files = files_with_extension(out.path(), "parquet");
    assert_eq!(files.len(), 1);
    let bytes = std::fs::read(&files[0]).unwrap();
    let total: usize = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum();
    assert_eq!(total, usize::try_from(ROWS).unwrap());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn task_9_1_split_by_size_produces_multiple_files_and_no_row_loss() {
    // Forcing a small max_file_size splits the single dataset into several
    // parquet files.  Every chunk must go somewhere; the total row count
    // across all parts must equal the source.
    let _pg = needs::<Postgres>();

    const ROWS: i64 = 3_000;

    let export_name = unique_name("qa91_split");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            "SELECT id, c_text_short, c_decimal, c_text_long FROM {TABLE} WHERE id <= {ROWS}"
        ))
        .export_line("compression: none # deterministic size -> deterministic split count")
        .export_line("max_file_size: 64KB")
        .export_line("columns:")
        .export_line("  c_decimal: \"decimal(18,4)\"")
        // Small row groups so Parquet flushes to disk during the run:
        // bytes_written() only counts completed row groups, not the in-progress one.
        .export_line("parquet:")
        .export_line("  row_group_strategy: fixed_rows")
        .export_line("  row_group_rows: 100")
        .export_line("tuning: {batch_size: 250}")
        .dest_path(out.path().to_path_buf());

    assert!(rig.run_args(&["--export", &export_name]).status.success());

    let files = files_with_extension(out.path(), "parquet");
    assert!(
        files.len() >= 2,
        "64KB file cap + {ROWS} rows must split into multiple files; got {files:?}"
    );
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let total: usize = files
        .iter()
        .map(|p| {
            let bytes = std::fs::read(p).unwrap();
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum::<usize>()
        })
        .sum();
    assert_eq!(
        total,
        usize::try_from(ROWS).unwrap(),
        "split-by-size must never lose or duplicate rows"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn task_9_2_chunked_parallelism_exports_all_rows_without_duplicates() {
    // Parallel chunked export with 4 workers against an auto-split plan.
    // Assertions: total row count equals source; every source id appears
    // exactly once in the concatenation of output parquets.
    let _pg = needs::<Postgres>();

    const ROWS: i64 = 200;

    let export_name = unique_name("qa92_par");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            "SELECT id, c_text_short FROM {TABLE} WHERE id <= {ROWS}"
        ))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 30")
        .export_line("parallel: 4")
        .export_line("compression: none")
        .dest_path(out.path().to_path_buf());

    let t0 = Instant::now();
    let out_run = rig.run_args(&["--export", &export_name]);
    let elapsed = t0.elapsed();

    assert!(
        out_run.status.success(),
        "parallel chunked export failed; stderr:\n{}",
        String::from_utf8_lossy(&out_run.stderr)
    );
    assert_wall_clock(elapsed, BUDGET, "a parallel chunked export");

    let mut ids = dir_parquet_ids(out.path());
    ids.sort_unstable();
    let expected: Vec<i64> = pg_connect()
        .query(
            &format!("SELECT id FROM {TABLE} WHERE id <= {ROWS} ORDER BY id"),
            &[],
        )
        .expect("the source's own ids")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        i64::try_from(expected.len()),
        Ok(ROWS),
        "the source holds the ids read"
    );
    assert_eq!(
        ids, expected,
        "parallel chunked must export each id exactly once"
    );
}
