//! Live regression: a chunked run writes no temp files on PostgreSQL, neither for min/max/COUNT nor for a FETCH.
//!
//! Lives in its own test binary so other live-test files in the suite don't
//! pollute `pg_stat_database.temp_bytes` during the measurement window — cargo
//! runs each `tests/*.rs` file in its own process, but tests *within* a file
//! run in parallel by default and other wide-table fixtures we seed would
//! double-count temp spill into our delta.
//!
//! Requires `docker compose up -d` (Postgres).

use crate::common::need::{Postgres, needs};
use crate::common::*;

/// 1000-character rows sit just past a power of two, the width whose FETCH outgrew `work_mem`; the budget is a tenth of the heap.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunked_run_writes_no_temp_files_on_the_source() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_wide_table(30_000, 1_000);
    let mut c = pg_connect();
    c.batch_execute(&format!("ANALYZE {}", tbl.name()))
        .expect("analyze");

    let heap_bytes: i64 = c
        .query_one(
            &format!("SELECT pg_relation_size('{}')::bigint", tbl.name()),
            &[],
        )
        .expect("relation size")
        .get(0);

    let temp_bytes_before: i64 = c
        .query_one(
            "SELECT temp_bytes::bigint FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .expect("temp_bytes pre")
        .get(0);

    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::pg_batch(&format!("public.{}", tbl.name()))
        .export_named("no_wrap_spill")
        .mode("chunked")
        .export_line("chunk_size: 5000")
        .export_line("compression: snappy")
        .dest_path(out_dir.clone());

    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "chunked run must succeed:\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    let temp_bytes_after: i64 = c
        .query_one(
            "SELECT temp_bytes::bigint FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .expect("temp_bytes post")
        .get(0);
    let delta = temp_bytes_after.saturating_sub(temp_bytes_before);
    let budget = heap_bytes / 10;
    assert!(
        delta < budget,
        "the run wrote {delta} B of temp files on the source, budget {budget} (heap {heap_bytes} B): \
         either a FETCH outgrew `work_mem`, or `crate::sql::strip_select_star_from` no longer gates the wrap"
    );
}
