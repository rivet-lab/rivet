//! Batch crash-recovery for the MongoDB keyset export, on the canonical [`Rig`]
//! — the Mongo twin of `live_mysql_crash_recovery.rs`. Requires the `mongo`
//! service.
//!
//! The crash windows are the engine-agnostic sink hooks in `pipeline::commit`
//! (`after_file_write`, `after_manifest_update`) — verified empirically to fire
//! on the Mongo keyset path. Contract on recovery: **no data loss** — every source
//! `_id` is present after the re-run — at **at-least-once** (a keyset full export
//! keeps no mid-run checkpoint, so the re-run rescans and the orphaned crash
//! page's rows survive as duplicates, deduped downstream by `_id`).

use crate::common::*;

const PORT: u16 = 27017;

#[test]
#[ignore = "live: requires docker compose up -d mongo"]
fn mongo_batch_two_rapid_runs_into_same_prefix_do_not_clobber() {
    // Run-uniqueness for the Mongo batch path (mongo_parallel.rs millisecond part
    // stamp). Two rapid full runs into one prefix — no sleep — must EACH
    // materialise their files; the later must not silently overwrite the earlier
    // (LocalDestination idempotent_overwrite). The batch-mode twin of the SQL
    // full_mode_repeated_run tests and the CDC roast_second_run clobber test.
    require_alive(LiveService::Mongo);
    require_alive(LiveService::DuckDb);
    let db = unique_name("mongo_clobber");
    MongoTest::connect(PORT, &db).seed_int_id("t", 100);
    let rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(PORT, &db))
        .mongo("page_size: 50")
        .duckdb_oracle();

    rig.run_ok();
    rig.run_ok(); // rapid second run into the SAME prefix, no sleep

    // Two full snapshots of 100 rows → 200 physical rows if neither run clobbered
    // the other, and every source _id is still present.
    // DuckDB, not the parquet crate rivet writes with. Both numbers stated:
    // 200 rows over 100 distinct is CORRECT here — two full
    // snapshots into one prefix — so neither "complete" nor "at least once" fits.
    duckdb_assert_rows_and_distinct(
        rig.oracle_dir(),
        "_id",
        200,
        100,
        "two rapid full runs must each materialise all 100 rows — no clobber",
    );
    // The parquet re-read above is a proxy; assert the dest manifest COPIES
    // (`manifest-<run>.json`, what reconcile / a warehouse autoloader read) also
    // span both runs. Summed row_count (not a file count) is robust to
    // parts-per-run (page_size), and RED pre-fix (one clobbered manifest.json).
    assert_eq!(
        dir_manifest_copy_total_rows(&rig.out_dir()),
        200,
        "run-unique manifest copies must sum both rapid runs' rows; a clobbered manifest is silent to the parquet re-read"
    );
}

/// Run-uniqueness for the PARALLEL Mongo runner (mongo_parallel.rs worker stamp:
/// `%3f` + `w{worker}` + page). Two rapid `parallel: 4` runs into ONE prefix must
/// each materialise their files — the later must not overwrite the earlier. The
/// parallel twin of the test above (which runs the single keyset path, so it does
/// not exercise the per-worker naming). (runner-coverage-matrix
/// run_unique_part_naming: mongo_parallel cell.)
#[test]
#[ignore = "live: requires docker compose up -d mongo"]
fn mongo_parallel_two_rapid_runs_into_same_prefix_do_not_clobber() {
    require_alive(LiveService::Mongo);
    require_alive(LiveService::DuckDb);
    let db = unique_name("mongo_par_clobber");
    MongoTest::connect(PORT, &db).seed_int_id("t", 100);
    let rig = Rig::mongo_batch("t")
        .source_url(&MongoTest::url(PORT, &db))
        .mongo("page_size: 30")
        .export_line("parallel: 4")
        .duckdb_oracle();

    rig.run_ok();
    rig.run_ok(); // rapid second parallel run into the SAME prefix, no sleep

    // DuckDB, not the parquet crate rivet writes with. Both numbers stated:
    // 200 rows over 100 distinct is CORRECT here — two full
    // snapshots into one prefix — so neither "complete" nor "at least once" fits.
    duckdb_assert_rows_and_distinct(
        rig.oracle_dir(),
        "_id",
        200,
        100,
        "two rapid parallel:4 runs must each materialise all 100 rows — no worker-part clobber",
    );
    assert_eq!(
        dir_manifest_copy_total_rows(&rig.out_dir()),
        200,
        "run-unique manifest copies must sum both parallel runs' rows"
    );
}

/// A `resume` crash after page 0's cursor commit, then a re-run, declares every document once.
#[test]
#[ignore = "live: requires docker compose up -d mongo"]
fn mongo_resume_crash_after_keyset_page_recovers_manifest_driven() {
    let rig = resume_rig("crash_res", 5000, "page_size: 1000, resume: true", &[]);

    let crashed = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_keyset_page:0");
    assert!(
        !crashed.status.success(),
        "the page-0 crash must fail the run"
    );
    rig.run_ok();
    assert_eq!(
        dir_manifest_copy_total_rows(&rig.out_dir()),
        5000,
        "the manifests must declare every document once, page 0 included"
    );
}

/// Every `_id` the manifests of a `parallel: 4` `resume` run declare, counted and distinct.
fn declared_ids(rig: &Rig) -> (usize, std::collections::BTreeSet<String>) {
    use arrow::array::{Array, StringArray};
    let mut count = 0usize;
    let mut ids = std::collections::BTreeSet::new();
    for batch in rig.read_declared_parts() {
        let col = batch
            .column_by_name("_id")
            .expect("_id column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("_id is a string column");
        for i in 0..col.len() {
            count += 1;
            ids.insert(col.value(i).to_string());
        }
    }
    (count, ids)
}

/// A Mongo export of `n` integer `_id`s with the `mongo` options and the extra export lines.
fn resume_rig(tag: &str, n: i64, mongo: &str, lines: &[&str]) -> Rig {
    require_alive(LiveService::Mongo);
    let db = unique_name(tag);
    MongoTest::connect(PORT, &db).seed_int_id("t", n);
    lines.iter().fold(
        Rig::mongo_batch("t")
            .source_url(&MongoTest::url(PORT, &db))
            .mongo(mongo),
        |rig, line| rig.export_line(line),
    )
}

/// A `parallel: 4` Mongo export with `resume: true` over `n` integer `_id`s.
fn parallel_resume_rig(tag: &str, n: i64) -> Rig {
    resume_rig(tag, n, "page_size: 200, resume: true", &["parallel: 4"])
}

/// Crash the run under `env`=`point`, re-run it, and require every `_id` declared exactly once.
fn parallel_resume_recovers(rig: &Rig, env: &str, point: &str, n: usize) {
    let crashed = rig.run_with_env(env, point);
    assert!(
        !crashed.status.success(),
        "the crash at {point} must fail the run; stderr:\n{}",
        String::from_utf8_lossy(&crashed.stderr)
    );
    rig.run_ok();
    let (count, ids) = declared_ids(rig);
    assert_eq!(
        (count, ids.len()),
        (n, n),
        "after the crash at {point} and the resume, the manifests must declare every _id once (no loss, no duplicate)"
    );
}

/// A `parallel: 4` `resume` run hard-exited after range 0's checkpoint commit resumes from the keyset checkpoint.
#[test]
#[ignore = "live: needs the stand"]
fn parallel_keyset_crash_recovery_mongo() {
    let rig = parallel_resume_rig("pk_crash_mg", 2000);
    parallel_resume_recovers(
        &rig,
        "RIVET_TEST_PANIC_AT",
        "keyset_parallel_range_committed:0",
        2000,
    );
}

/// One Mongo parallel `resume` crash cell per `UnitPhase`: a crash at the phase's hook, then a resume that declares every `_id` once.
pub mod mongo_parallel_resume_crash {
    use super::*;

    /// The phase hooks the cells below are named after, in `UnitPhase::ALL` order.
    const CELLS: [&str; 4] = [
        "after_source_read",
        "after_file_write",
        "after_manifest_update",
        "after_cursor_commit",
    ];

    /// Crash a fresh `parallel: 4` `resume` export at `hook`, resume it, and require every `_id` once.
    fn cell(hook: &str) {
        let rig = parallel_resume_rig("pk_phase_mg", 2000);
        parallel_resume_recovers(&rig, "RIVET_TEST_PANIC_AT", hook, 2000);
    }

    /// The source stream is drained and the writer is not finished.
    #[test]
    #[ignore = "live: needs the stand"]
    fn after_source_read() {
        cell("after_source_read");
    }

    /// A part is durable at the destination and not yet in the manifest.
    #[test]
    #[ignore = "live: needs the stand"]
    fn after_file_write() {
        cell("after_file_write");
    }

    /// The part is in the manifest and the cursor is not advanced.
    #[test]
    #[ignore = "live: needs the stand"]
    fn after_manifest_update() {
        cell("after_manifest_update");
    }

    /// The cursor is advanced and the run's last metric is not written.
    #[test]
    #[ignore = "live: needs the stand"]
    fn after_cursor_commit() {
        cell("after_cursor_commit");
    }

    /// The cells are exactly `UnitPhase::ALL`: a phase added to the product without a cell here goes RED.
    #[test]
    fn one_cell_per_unit_phase() {
        let phases: Vec<&str> = rivet::pipeline::UnitPhase::ALL
            .iter()
            .map(|p| p.hook())
            .collect();
        assert_eq!(CELLS.to_vec(), phases);
    }
}
