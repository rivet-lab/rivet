//! Crash-point recovery tests for the chunked export pipeline — SQL Server
//! (MSSQL) twin of `tests/live_mysql_chunked_recovery.rs`.
//!
//! The chunked checkpoint state machine lives in `crates/rivet-pipeline/src/pipeline/chunked/mod.rs`
//! and the fault-injection hooks (`after_chunk_file:N`, `after_chunk_complete:N`)
//! are driver-agnostic. This file pairs each MySQL chunked-recovery test with a
//! SQL Server twin so any regression of the chunked recovery semantics on the
//! MSSQL driver is caught with the same coverage as on MySQL/PG.
//!
//! ## Test symmetry with `live_mysql_chunked_recovery.rs`
//!
//! | MySQL twin | MSSQL twin (this file) |
//! |---|---|
//! | `mysql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk` (C4)    | `mssql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk`    |
//!
//! Test bodies are intentionally near-identical to the MySQL/PG suite so any
//! deviation is easy to spot in review. The only differences are the source
//! driver, fixture seeding (MSSQL `seed_mssql_numeric_table`), and the
//! YAML's `source` block (MSSQL forces TLS with a self-signed dev cert).

use crate::common::need::{DuckDb, Mssql};
use crate::common::*;

// ─── C4: parallel — stuck-running recovery via at-least-once ─────────────────

fn mssql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk(
    state: &StateCell,
) {
    let _stand = state.needs::<(Mssql, DuckDb)>();

    const ROW_COUNT: i64 = 150;
    const CHUNK_SIZE: i64 = 50;
    const EXPECTED_CHUNKS: i64 = ROW_COUNT / CHUNK_SIZE;

    let table = seed_mssql_numeric_table(ROW_COUNT);
    let export = unique_name("ms_c4_parallel_stuck_running");
    let mut rig = state
        .rig(Rig::mssql_batch(&export))
        .query(&format!("SELECT id, name FROM {}", table.name()))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line(&format!("chunk_size: {CHUNK_SIZE}"))
        .export_line("chunk_checkpoint: true")
        .export_line("parallel: 1")
        .duckdb_oracle();
    let cfg = rig.config_path();

    let crash = rig.run_args_env(
        &["--export", &export],
        &[("RIVET_TEST_PANIC_AT", "after_chunk_file:0")],
    );
    assert!(
        !crash.status.success(),
        "crash run must exit non-zero; stderr:\n{}",
        String::from_utf8_lossy(&crash.stderr)
    );

    let run_id = state
        .db(&cfg)
        .chunk_run_id(&export)
        .expect("chunk_run must exist after crash");
    assert_eq!(
        state.db(&cfg).chunk_task_status(&run_id, 0).as_deref(),
        Some("running"),
        "chunk 0 must be 'running' after crash at after_chunk_file:0 (complete_chunk_task never called)"
    );
    assert_eq!(
        state.db(&cfg).manifest_count(&export),
        1,
        "exactly 1 manifest entry must exist after crash (chunk 0 file was recorded before panic)"
    );

    // No sleep: parts and run_ids are millisecond-stamped (`%3f`), so
    // back-to-back sub-second runs must not collide — sleeping here would
    // mask exactly that regression (matrix audit: sleep-masked class).

    // Resume with parallel: 2 — proves reset works regardless of worker
    // count change between crash and resume.
    // Mutate the RIG, not the file: every rig run re-renders the config, so a
    // hand-written patch would be silently clobbered by the next run_args and
    // the resume would run with the ORIGINAL worker count while looking
    // patched (bughunt find; config_path now refuses hand-edits loudly).
    rig.replace_export_line("parallel:", "parallel: 2");

    let resume = rig.run_args(&["--export", &export, "--resume"]);
    assert!(
        resume.status.success(),
        "--resume must succeed; stderr:\n{}",
        String::from_utf8_lossy(&resume.stderr)
    );

    assert_eq!(
        state.db(&cfg).chunk_run_status(&export).as_deref(),
        Some("completed"),
        "chunk_run must be 'completed' after resume"
    );

    let (completed_post, running_post, pending_post, failed_post) =
        state.db(&cfg).chunk_task_status_counts(&run_id);
    assert_eq!(
        completed_post, EXPECTED_CHUNKS,
        "all {EXPECTED_CHUNKS} chunk_tasks must be 'completed' (got completed={completed_post}, running={running_post}, pending={pending_post}, failed={failed_post})"
    );
    assert_eq!(running_post, 0);
    assert_eq!(pending_post, 0);
    assert_eq!(failed_post, 0);

    assert_eq!(
        state.db(&cfg).manifest_count(&export),
        EXPECTED_CHUNKS + 1,
        "{} entries expected (chunk 0 recorded twice due to at-least-once)",
        EXPECTED_CHUNKS + 1
    );
    assert_eq!(
        state.db(&cfg).manifest_total_rows(&export),
        ROW_COUNT + CHUNK_SIZE,
        "total manifest rows must equal seeded + one chunk (chunk 0 counted twice)"
    );

    // Destination re-read: every source id survives the stuck-running reset +
    // at-least-once re-run (no loss); physical rows >= source (dup is surplus).
    assert_eq!(
        i64::try_from(duckdb_dir_parquet_id_set(&rig.out_dir()).len()).unwrap(),
        ROW_COUNT,
        "every seeded id must land after stuck-running reset + at-least-once re-run"
    );
    assert!(
        i64::try_from(duckdb_total_parquet_rows(&rig.out_dir())).unwrap() >= ROW_COUNT,
        "at-least-once: physical destination rows must be >= ROW_COUNT"
    );

    let parquet_files = files_with_extension(&rig.out_dir(), "parquet");
    assert!(
        parquet_files.len() >= usize::try_from(EXPECTED_CHUNKS).unwrap(),
        "at least {EXPECTED_CHUNKS} parquet files must exist; found {}: {parquet_files:?}",
        parquet_files.len()
    );
}
state_cells!(fn mssql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk);
