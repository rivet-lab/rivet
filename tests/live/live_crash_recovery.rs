//! Crash-point recovery matrix.
//!
//! QA backlog Task 1.1.  For each of the four observable write-path
//! boundaries, inject a panic via the `RIVET_TEST_PANIC_AT` hook (see
//! `src/test_hook.rs`), observe the post-crash state, then re-run without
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

use crate::common::*;

/// Distinct `id` values and physical row count across every Parquet part at the
/// destination — re-reads the files, NOT rivet's state DB. Lets a recovery test
/// assert the no-row-loss superset invariant the state-DB assertions cannot see.
fn parquet_ids_and_rows(dir: &std::path::Path) -> (std::collections::BTreeSet<i64>, i64) {
    (
        duckdb_dir_parquet_id_set(dir),
        duckdb_total_parquet_rows(dir) as i64,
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

/// Run rivet with the given panic-point injected, expecting a non-zero exit.
fn run_rivet_crash(
    cfg_path: &std::path::Path,
    export_name: &str,
    crash_at: &str,
) -> std::process::Output {
    let out = run_rivet_env(
        &[
            "run",
            "--config",
            cfg_path.to_str().unwrap(),
            "--export",
            export_name,
        ],
        &[("RIVET_TEST_PANIC_AT", crash_at)],
    );
    assert!(
        !out.status.success(),
        "run with RIVET_TEST_PANIC_AT='{crash_at}' must exit non-zero; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

/// Open the state DB that rivet wrote next to the given config file.
fn open_state_db(cfg: &std::path::Path) -> rusqlite::Connection {
    // This test's ORACLE is the SQLite state file — valid only if rivet wrote
    // SQLite. The harness strips the shell's RIVET_* from every child, so the one
    // way rivet's state goes to Postgres is the gate's backend-under-test knob;
    // assert it is off rather than read an empty .rivet_state.db (r7 bughunt).
    assert!(
        state_url_under_test().is_none(),
        "recovery test reads the SQLite .rivet_state.db, but RIVET_GATE_STATE_URL \
         points at Postgres — rivet wrote its state there, not to this file. \
         Unset RIVET_GATE_STATE_URL for the crash/chunked-recovery suite."
    );
    let db = cfg.parent().unwrap().join(".rivet_state.db");
    rusqlite::Connection::open(db).expect("open state db")
}

fn cursor_value(cfg: &std::path::Path, export: &str) -> Option<String> {
    open_state_db(cfg)
        .query_row(
            "SELECT last_cursor_value FROM export_state WHERE export_name = ?1",
            [export],
            |r| r.get::<_, Option<String>>(0),
        )
        .unwrap_or(None)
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
#[test]
#[ignore = "live: requires docker compose postgres"]
fn crash_after_cursor_commit_is_recoverable_via_a_manifest_driven_read() {
    require_alive(LiveService::Postgres);
    let (table, _guard) = seed_cursor_table(6);
    let cfg_dir = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let export = unique_name("qa11_m12");
    let cfg = write_cfg(out.path(), &table, &export, &cfg_dir);

    // Cycle 1: crash right after the cursor advances. With the fix the manifest is
    // already durable (finalize_manifest ran first); without it, the 6 rows are
    // orphaned from any manifest while the cursor points past them.
    run_rivet_crash(&cfg, &export, "after_cursor_commit");
    assert!(
        cursor_value(&cfg, &export).is_some(),
        "after_cursor_commit must leave the cursor advanced"
    );

    // Add 3 rows PAST the advanced cursor, then a clean next cycle captures them.
    pg_connect()
        .batch_execute(&format!(
            "INSERT INTO {table} (id, updated_at)
             SELECT g, now() + (interval '1 hour') * g FROM generate_series(7, 9) g;"
        ))
        .unwrap();
    let rec = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export,
    ]);
    assert!(
        rec.status.success(),
        "recovery run must succeed: {}",
        String::from_utf8_lossy(&rec.stderr)
    );

    // Manifest-driven read (union of Success manifests' parts) must see ALL 9 rows —
    // the 6 from the crashed cycle plus the 3 new ones.
    let ids = manifest_driven_bigint_ids(out.path());
    assert_eq!(
        ids.len(),
        9,
        "every row must be reachable via a Success manifest (round-2 #12), got {} ids: {:?}",
        ids.len(),
        {
            let mut v: Vec<_> = ids.iter().collect();
            v.sort();
            v
        }
    );
}

/// Distinct BIGINT `id`s reachable the way `rivet load` reads: ONLY parts declared
/// by a `Success` manifest (run-unique `manifest-<run_id>.json` copies included),
/// never an orphan parquet that no manifest references.
fn manifest_driven_bigint_ids(out: &std::path::Path) -> std::collections::HashSet<i64> {
    let mut declared: std::collections::HashSet<String> = std::collections::HashSet::new();
    for e in std::fs::read_dir(out).unwrap() {
        let p = e.unwrap().path();
        let name = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        if !(name.starts_with("manifest") && name.ends_with(".json")) {
            continue;
        }
        let m: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        if m.get("status").and_then(|s| s.as_str()) != Some("success") {
            continue;
        }
        for part in m
            .get("parts")
            .and_then(|x| x.as_array())
            .into_iter()
            .flatten()
        {
            if let Some(path) = part.get("path").and_then(|x| x.as_str()) {
                declared.insert(path.to_string());
            }
        }
    }
    let mut ids = std::collections::HashSet::new();
    for part_name in &declared {
        let p = out.join(part_name);
        if !p.exists() {
            continue;
        }
        let f = std::fs::File::open(&p).unwrap();
        let r = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .build()
            .unwrap();
        for b in r {
            let b = b.unwrap();
            let col = b
                .column(b.schema().index_of("id").unwrap())
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .clone();
            for r in 0..b.num_rows() {
                ids.insert(col.value(r));
            }
        }
    }
    ids
}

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
#[ignore = "live: requires docker compose postgres"]
fn parallel_processes_recovers_from_child_crash_at_each_boundary() {
    require_alive(LiveService::Postgres);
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
