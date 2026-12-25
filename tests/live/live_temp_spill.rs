//! Live regression: a chunked run writes no temp files on PostgreSQL, neither for min/max/COUNT nor for the read, and an ordered read walks its index.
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

/// The bytes `sql` counts on the server.
fn server_bytes(c: &mut postgres::Client, sql: &str) -> i64 {
    c.query_one(sql, &[]).expect("the server's count").get(0)
}

/// The bytes of temp files `rig`'s run wrote on the server, and the heap bytes of `table`.
fn temp_bytes_of_a_run(rig: &Rig, table: &str) -> (i64, i64) {
    const TEMP: &str =
        "SELECT temp_bytes::bigint FROM pg_stat_database WHERE datname = current_database()";
    let mut c = pg_connect();
    c.batch_execute(&format!("ANALYZE {table}"))
        .expect("analyze");
    let heap = server_bytes(
        &mut c,
        &format!("SELECT pg_relation_size('{table}')::bigint"),
    );
    let before = server_bytes(&mut c, TEMP);
    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "the run must succeed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    (server_bytes(&mut c, TEMP).saturating_sub(before), heap)
}

/// 1000-character rows sit just past a power of two, the width whose `FETCH` once outgrew `work_mem`; the budget is a tenth of the heap.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_chunked_run_writes_no_temp_files_on_the_source() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_wide_table(30_000, 1_000);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let rig = Rig::pg_batch(&format!("public.{}", tbl.name()))
        .export_named("no_wrap_spill")
        .mode("chunked")
        .export_line("chunk_size: 5000")
        .export_line("compression: snappy")
        .dest_path(tmp.path().join("out"));
    let (delta, heap_bytes) = temp_bytes_of_a_run(&rig, tbl.name());
    let budget = heap_bytes / 10;
    assert!(
        delta < budget,
        "the run wrote {delta} B of temp files on the source, budget {budget} (heap {heap_bytes} B): \
         either the read holds its rows in `work_mem`, or `crate::sql::strip_select_star_from` no longer gates the wrap"
    );
}

/// Rows of 1000 characters whose index order is not their heap order: planned for every row, PostgreSQL sorts them through temp files.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_read_walks_the_index_of_its_cursor_column() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_wide_table(30_000, 1_000);
    let name = tbl.name();
    pg_connect()
        .batch_execute(&format!(
            "ALTER TABLE {name} ADD pos BIGINT; UPDATE {name} SET pos = (id * 7919) % 30000; \
             ALTER TABLE {name} ALTER pos SET NOT NULL; CREATE INDEX ON {name} (pos)"
        ))
        .expect("the cursor column and its index");
    let tmp = tempfile::tempdir().expect("tmpdir");
    let rig = Rig::pg_batch(&format!("public.{name}"))
        .export_named("ordered_read")
        .mode("incremental")
        .export_line("cursor_column: pos")
        .dest_path(tmp.path().join("out"));
    let (delta, heap) = temp_bytes_of_a_run(&rig, name);
    assert!(
        delta < heap / 10,
        "the ordered read wrote {delta} B of temp files on the source (heap {heap} B): it sorted the table"
    );
}
