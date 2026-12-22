//! Crash-point recovery matrix.
//!
//! QA backlog Task 1.1.  For each of the four observable write-path
//! boundaries, inject a panic via the `RIVET_TEST_PANIC_AT` hook (see
//! `crates/rivet-core/src/test_hook.rs`), observe the post-crash state, then re-run without
//! the injection and assert recovery produces the expected final state.
//!
//! Boundaries exercised:
//!
//! | Point                    | Triggered at                                 | Expected post-crash state         |
//! |--------------------------|----------------------------------------------|-----------------------------------|
//! | `after_source_read`      | source stream drained, writer not finalised  | no file, no manifest, no cursor   |
//! | `after_file_write`       | `dest.write` Ok, no manifest yet             | file on disk, no manifest entry   |
//! | `after_manifest_update`  | manifest row written, cursor not advanced    | file + manifest, no cursor        |
//! | `after_cursor_commit`    | cursor advanced, no final metric             | file + manifest + cursor, no metric |
//!
//! After each crash we run rivet again without the env var and assert the
//! final state matches the no-crash baseline for that export (full row
//! count, single manifest entry per unique file name, cursor at expected
//! value).

use crate::common::need::{DuckDb, Postgres, needs};
use crate::common::*;

/// Distinct `id` values and physical row count across every Parquet part at the
/// destination — re-reads the files, NOT rivet's state DB. Lets a recovery test
/// assert the no-row-loss superset invariant the state-DB assertions cannot see.
fn parquet_ids_and_rows(dir: &std::path::Path) -> (std::collections::BTreeSet<i64>, i64) {
    (
        duckdb_dir_parquet_id_set(dir),
        i64::try_from(duckdb_total_parquet_rows(dir)).unwrap(),
    )
}

/// RAII guard — drops a Postgres table on scope exit.
struct PgCleanup(String);
impl Drop for PgCleanup {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, postgres::NoTls) {
            let _ = c.execute(&format!("DROP TABLE IF EXISTS {}", self.0), &[]);
        }
    }
}

/// Seed a table with an ordered `updated_at` cursor column.
fn seed_cursor_table(rows: i64) -> (String, PgCleanup) {
    let name = unique_name("qa11");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {name} (
            id BIGINT PRIMARY KEY,
            updated_at TIMESTAMPTZ NOT NULL
        );
        INSERT INTO {name} (id, updated_at)
        SELECT g, now() - (interval '1 minute') * ({rows} - g)
        FROM generate_series(1, {rows}) g;"
    ))
    .unwrap();
    (name.clone(), PgCleanup(name))
}

fn write_cfg(
    out_dir: &std::path::Path,
    table_name: &str,
    export_name: &str,
    cfg_dir: &tempfile::TempDir,
) -> std::path::PathBuf {
    Rig::pg_batch(export_name)
        .query(&format!("SELECT id, updated_at FROM {table_name}"))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .dest_path(out_dir.to_path_buf())
        .config_in(cfg_dir.path())
}

// Round-2 audit #12: the incremental cursor advanced BEFORE the destination
// manifest was written, so a crash at after_cursor_commit advanced the cursor past
// parts the manifest never recorded — the next cycle resumes past them, and the
// manifest-authoritative `rivet load` never sees them (silent export→load loss).
// The parquet-glob path masks it (the orphan file is physically durable); a
// MANIFEST-DRIVEN read (only parts a Success manifest declares, as the loader does)
// exposes it, so this goes RED without the cursor-after-manifest fix.
// ─── OPT-6 slice 3: the same write-cycle boundaries through the SUBPROCESS engine ─
//
// `after_source_read` is covered by `parallel_processes_hard_crash_writes_no_partial_file`
// (no partial at the destination). The remaining boundaries are boundary-agnostic
// for the parent — it only sees "child exited non-zero" — so one parametrised test
// proves the parent aggregates a child crash AND a clean subprocess rerun recovers
// the full source id set with no loss, symmetric with the in-process matrix above.
// (The child runs the in-process write path, already covered per-boundary above;
// this adds the parent-aggregation + recovery dimension for `parallel_export_processes`.)
#[test]
#[ignore = "live: requires docker compose stand"]
fn parallel_processes_recovers_from_child_crash_at_each_boundary() {
    let (_pg, _duckdb) = needs::<(Postgres, DuckDb)>();
    for crash_at in [
        "after_file_write",
        "after_manifest_update",
        "after_cursor_commit",
    ] {
        let (table, _guard) = seed_cursor_table(40);
        let cfg_dir = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let export = unique_name("qa11_sub");
        let cfg = write_cfg(out.path(), &table, &export, &cfg_dir);

        // Crash the child mid-write-cycle through the subprocess engine — the env
        // is inherited by the spawned child, which runs the in-process write path.
        let crashed = run_rivet_env(
            &[
                "run",
                "--config",
                cfg.to_str().unwrap(),
                "--parallel-export-processes",
            ],
            &[("RIVET_TEST_PANIC_AT", crash_at)],
        );
        assert!(
            !crashed.status.success(),
            "{crash_at}: the parent must report the child crash (non-zero); stderr:\n{}",
            String::from_utf8_lossy(&crashed.stderr)
        );

        // Recover via a clean subprocess rerun.
        let rec = run_rivet(&[
            "run",
            "--config",
            cfg.to_str().unwrap(),
            "--parallel-export-processes",
        ]);
        assert!(
            rec.status.success(),
            "{crash_at}: subprocess rerun must recover; stderr:\n{}",
            String::from_utf8_lossy(&rec.stderr)
        );

        // No row loss: the destination holds the full source id set (duplicates
        // from an at-least-once rerun are allowed; a *lost* id is not).
        let (ids, _rows) = parquet_ids_and_rows(out.path());
        assert_eq!(
            ids.len(),
            40,
            "{crash_at}: recovery must export all 40 source ids; got {}",
            ids.len()
        );
    }
}
