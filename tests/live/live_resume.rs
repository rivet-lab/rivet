//! Idempotent resume across export modes.
//!
//! QA backlog Task 1.2.  Run the same config twice in a row and assert the
//! state layer behaves predictably on the second invocation:
//!
//!   * full mode — both runs succeed; manifest accumulates entries.
//!   * incremental mode — second run sees cursor at the last exported value
//!     and produces zero new rows (no duplicates).
//!   * chunked mode — `--resume` flag picks up an in-progress run (we cannot
//!     interrupt mid-flight from a simple integration test, but we verify
//!     resume-without-prior-run bails with a clear message, and resume
//!     with a completed prior run is either no-op or equivalent error).
//!
//! These tests use a dedicated config dir per test so the state DB lives
//! next to the YAML — no cross-contamination between tests.

use crate::common::need::{DuckDb, Postgres, needs};
use crate::common::*;
use rivet::config::SourceType;

/// Helper: materialize the rig's config into a dedicated dir (so the state DB
/// lives next to it), return the dir + cfg path.
fn cfg_dir_with(rig: &Rig) -> (tempfile::TempDir, std::path::PathBuf) {
    let d = tempfile::tempdir().unwrap();
    let p = rig.config_in(d.path());
    (d, p)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_export_with_unwritable_state_db_fails_loud_not_silent() {
    // A state-store write failure must fail the run LOUDLY — never a silent
    // success that skips persisting the cursor (that would break at-least-once:
    // the operator believes the cursor advanced when it did not). rivet writes
    // rivet_state.db next to the config; a read-only config dir makes the store
    // unwritable. The state store is engine-agnostic (SQLite), so this is pinned
    // once on Postgres.
    let _pg = needs::<Postgres>();
    let table_name = unique_name("state_wf");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, updated_at TIMESTAMPTZ NOT NULL); \
         INSERT INTO {table_name} \
           SELECT g, now() - (interval '1 min') * g FROM generate_series(1,5) g"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table_name.clone());

    let export_name = unique_name("state_wf_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!("SELECT id, updated_at FROM {table_name}"))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .dest_path(out.path().to_path_buf());
    let cfgdir = tempfile::tempdir().unwrap();
    let cfg = rig.config_in(cfgdir.path());

    // Make the state-DB directory unwritable — rivet can neither create nor write
    // rivet_state.db, and must surface that loudly, not swallow it.
    let mut ro = std::fs::metadata(cfgdir.path()).unwrap().permissions();
    ro.set_readonly(true);
    std::fs::set_permissions(cfgdir.path(), ro).unwrap();

    let res = run_rivet_env(
        &[
            "run",
            "--config",
            cfg.to_str().unwrap(),
            "--export",
            &export_name,
        ],
        &[("RIVET_STATE_URL", "")],
    );

    // Restore write perms BEFORE asserting so TempDir cleanup always succeeds.
    use std::os::unix::fs::PermissionsExt;
    let mut rw = std::fs::metadata(cfgdir.path()).unwrap().permissions();
    rw.set_mode(0o755);
    std::fs::set_permissions(cfgdir.path(), rw).unwrap();

    assert!(
        !res.status.success(),
        "an unwritable state store must fail the run loudly, not silently succeed"
    );
    let stderr = String::from_utf8_lossy(&res.stderr).to_lowercase();
    assert!(
        stderr.contains("state")
            || stderr.contains("readonly")
            || stderr.contains("read-only")
            || stderr.contains("permission")
            || stderr.contains("denied"),
        "the error must name the state store / the write failure:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_incremental_cursor_survives_a_non_utc_session_timezone() {
    // the session-state process rule: the PG timestamptz incremental cursor boundary
    // is re-injected as an OFFSET-LESS naive-UTC literal into `WHERE col > '<lit>'`
    // and PostgreSQL parses a naive literal in the SESSION TimeZone. On a non-UTC
    // session (a common production default) the boundary shifts by the zone offset,
    // so the run SKIPS (west of UTC) / duplicates (east) the offset-wide gap window
    // — silent, count-passing loss invisible under the UTC test session CI runs.
    // Pin the session to a WEST-of-UTC zone via the connection `options` (scoped to
    // THIS export's own connection, so no `ALTER DATABASE` that would pollute the
    // shared fixture for parallel tests) and prove the two-run union loses nothing.
    // RED before the `SET LOCAL TimeZone='UTC'` pin in pg_run_export.
    let (pg, _duckdb) = needs::<(Postgres, DuckDb)>();
    let pg_url = pg.url();
    let table_name = unique_name("inc_tz");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, updated_at TIMESTAMPTZ NOT NULL)"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table_name.clone());
    // Run-1 rows up to a 12:00Z boundary.
    c.batch_execute(&format!(
        "INSERT INTO {table_name} VALUES \
         (1, '2026-07-01 10:00:00+00'), (2, '2026-07-01 12:00:00+00')"
    ))
    .unwrap();

    let out = tempfile::tempdir().unwrap();
    let export_name = unique_name("inc_tz_exp");
    // America/New_York is UTC-4 in July: a naive '12:00' literal parsed in that
    // session is 16:00Z — so an un-pinned run 2 compares `> 16:00Z` and skips the
    // (12:00, 16:00] window. `options=-c timezone=…` sets it for this connection only.
    let ny_url = format!("{pg_url}?options=-c%20timezone%3DAmerica/New_York");
    let rig = Rig::pg_batch(&export_name)
        .source_url(&ny_url)
        .query(&format!("SELECT id, updated_at FROM {table_name}"))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    // Run 1 captures ids 1,2; stores cursor = 12:00Z (the max).
    assert!(
        run_rivet_export(&cfg, &export_name).status.success(),
        "first incremental run failed"
    );
    // Insert rows in the exact (12:00, 16:00]Z window a NY-parsed boundary skips.
    c.batch_execute(&format!(
        "INSERT INTO {table_name} VALUES \
         (3, '2026-07-01 13:00:00+00'), (4, '2026-07-01 15:00:00+00')"
    ))
    .unwrap();
    // Run 2 delta must capture 3,4 — pre-fix the NY session parses the '12:00'
    // boundary as 16:00Z and silently drops them.
    assert!(
        run_rivet_export(&cfg, &export_name).status.success(),
        "second incremental run failed"
    );

    assert_eq!(
        duckdb_dir_parquet_id_set(out.path()),
        (1..=4).collect::<std::collections::BTreeSet<i64>>(),
        "a non-UTC session must not skip the offset-window rows (3,4) — the incremental \
         cursor boundary must be parsed as UTC, not the session zone"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_second_run_on_unchanged_source_exports_zero_new_rows() {
    // Contract: rivet persists `last_cursor_value` in SQLite next to the
    // config file.  The second run with the same config must see that
    // cursor and produce zero additional files (since source is unchanged).
    let (_pg, _duckdb) = needs::<(Postgres, DuckDb)>();

    // Seed a table with an `updated_at` column we can use as a cursor.
    let table_name = unique_name("qa12_inc");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (
            id BIGINT PRIMARY KEY,
            updated_at TIMESTAMPTZ NOT NULL
        );
        INSERT INTO {table_name} (id, updated_at)
        SELECT g, now() - (interval '1 minute') * g FROM generate_series(1, 15) g;"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table_name.clone());

    let export_name = unique_name("qa12_inc_exp");
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(r#"SELECT id, updated_at FROM {table_name}"#))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .duckdb_oracle();
    let cfg = rig.config_path();

    // Run #1 — must pick up every row.
    let r1 = run_rivet_export(&cfg, &export_name);
    assert!(
        r1.status.success(),
        "first incremental run failed; stderr:\n{}",
        String::from_utf8_lossy(&r1.stderr)
    );
    let files_after_first = files_with_extension(&rig.out_dir(), "parquet").len();
    assert_eq!(files_after_first, 1, "first run must produce one file");
    // Re-read the destination: the "picks up every row" claim must be backed by
    // the actual rows, not just one file appearing.
    // DuckDB, not the parquet crate rivet writes with — a fault in the shared
    // encode/decode path would otherwise cancel out.
    assert_eq!(
        duckdb_parquet_rows(rig.duckdb_dir()),
        15,
        "first incremental run must export all 15 seeded rows"
    );
    assert_eq!(
        duckdb_distinct_i64_set(rig.duckdb_dir(), "id"),
        (1..=15).collect::<std::collections::BTreeSet<i64>>(),
        "first incremental run must contain ids 1..=15"
    );

    // Run #2 — cursor is now at the most recent updated_at; no new rows, no
    // new file (documented: zero rows → no file).
    let r2 = run_rivet_export(&cfg, &export_name);
    assert!(
        r2.status.success(),
        "second incremental run (no new rows) must still exit 0; stderr:\n{}",
        String::from_utf8_lossy(&r2.stderr)
    );
    let files_after_second = files_with_extension(&rig.out_dir(), "parquet").len();
    assert_eq!(
        files_after_second, files_after_first,
        "incremental second run on unchanged source must not produce duplicates"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_resume_without_prior_run_fails_with_actionable_message() {
    // `--resume` on a chunked export requires an in-progress run in state.
    // Calling it on a fresh config must fail with a message that tells the
    // operator exactly what to do.  Contract check only — no need to
    // actually crash a run mid-flight for this assertion.
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(20);
    let export_name = unique_name("qa12_chunk");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            r#"SELECT id, name FROM {table_name}"#,
            table_name = table.name()
        ))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 5")
        .export_line("chunk_checkpoint: true")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    let out = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export_name,
        "--resume",
    ]);
    assert!(
        !out.status.success(),
        "--resume without prior in-progress run must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("resume") || stderr.contains("in-progress") || stderr.contains("chunk"),
        "stderr must explain the resume requirement; got:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_resume_with_completed_run_gives_actionable_message() {
    // After a chunked export completes normally, calling `--resume` should exit
    // non-zero with an actionable message.  A completed run is NOT the same as
    // an in-progress one — the operator must use `rivet run` (without --resume)
    // to start a fresh run.
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(20);
    let export_name = unique_name("qa12_resume_done");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            r#"SELECT id, name FROM {table_name}"#,
            table_name = table.name()
        ))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 5")
        .export_line("chunk_checkpoint: true")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    // First: run the full export to completion.
    let first_run = run_rivet_export(&cfg, &export_name);
    assert!(
        first_run.status.success(),
        "initial chunked run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&first_run.stderr)
    );

    // Now try to resume the completed export.  This should fail with an actionable
    // message rather than starting a silent fresh run or panicking.
    let resume_run = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export_name,
        "--resume",
    ]);
    assert!(
        !resume_run.status.success(),
        "--resume on a completed export must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&resume_run.stderr);
    assert!(
        stderr.contains("resume")
            || stderr.contains("in-progress")
            || stderr.contains("completed")
            || stderr.contains("chunk"),
        "stderr must tell the operator why resume failed; got:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn full_mode_resume_flag_is_rejected() {
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(10);
    let export_name = unique_name("qa12_full_norsm");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            r#"SELECT id, name FROM {table_name}"#,
            table_name = table.name()
        ))
        .mode("full")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    let result = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export_name,
        "--resume",
    ]);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        stderr.contains("resume-no-checkpoint"),
        "--resume on a full-mode export must emit the resume-no-checkpoint rule, \
         not merely mention the word; stderr:\n{stderr}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_resume_force_overrides_success_gate() {
    // ADR-0013 / ADR-0012 M8: `--resume` against a completed run (`_SUCCESS`
    // present) refuses; `--resume --force` overrides the gate and proceeds. The
    // refuse direction is `chunked_resume_with_completed_run_gives_actionable_message`;
    // this pins the override — the previously-untested direction of `--force`.
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(20);
    let export_name = unique_name("qa12_resume_force");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(
            r#"SELECT id, name FROM {table_name}"#,
            table_name = table.name()
        ))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 5")
        .export_line("chunk_checkpoint: true")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    // Run to completion → `_SUCCESS` written, every chunk completed.
    let first = run_rivet_export(&cfg, &export_name);
    assert!(
        first.status.success(),
        "initial chunked run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&first.stderr)
    );

    // Plain `--resume` is refused by the `_SUCCESS` gate (the prefix already
    // has a `_SUCCESS` marker from the completed run).
    let refused = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export_name,
        "--resume",
    ]);
    assert!(!refused.status.success(), "plain --resume must refuse");
    let refused_err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        refused_err.contains("_SUCCESS"),
        "plain --resume must be refused *by the _SUCCESS gate*; stderr:\n{refused_err}"
    );

    // `--force` goes past that gate, and with no chunk run to continue the run goes on
    // as a plain run does: exit 0, the table exported again beside the complete export.
    let parts = || files_with_extension(out.path(), "parquet").len();
    let before = parts();
    let forced = run_rivet(&[
        "run",
        "--config",
        cfg.to_str().unwrap(),
        "--export",
        &export_name,
        "--resume",
        "--force",
    ]);
    let forced_err = String::from_utf8_lossy(&forced.stderr);
    assert!(
        forced.status.success(),
        "--resume --force over a complete prefix must run; stderr:\n{forced_err}"
    );
    assert_eq!(
        parts(),
        before * 2,
        "the forced run exports the table again beside the complete export"
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.path().join("manifest.json")).unwrap()).unwrap();
    assert_eq!(
        (
            out.path().join("_SUCCESS").is_file(),
            manifest["status"].as_str(),
            manifest["row_count"].as_i64(),
            manifest["part_count"].as_u64(),
        ),
        (
            true,
            Some("success"),
            Some(20),
            Some(u64::try_from(before).unwrap())
        ),
        "manifest.json describes only the new run, as the refusal says"
    );
}

/// The manifest's extraction section must ship the cursor RANGE and prove
/// continuity across runs: run N+1's cursor_low equals run N's cursor_high
/// (a non-contiguous low would be a silently-skipped range). Ported from the
/// pip_db_replicator meta-catalog idea.
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_manifest_ships_contiguous_cursor_range() {
    let _pg = needs::<Postgres>();
    let table_name = unique_name("qa12_curmeta");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO {table_name} SELECT g, g*10 FROM generate_series(1,3) g;"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table_name.clone());
    let export_name = unique_name("qa12_curmeta_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&export_name)
        .query(&format!(r#"SELECT id, v FROM {table_name}"#))
        .mode("incremental")
        .export_line("cursor_column: id")
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);

    let read_ex = || -> serde_json::Value {
        let m: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(out.path().join("manifest.json")).unwrap(),
        )
        .unwrap();
        m["source"]["extraction"].clone()
    };

    assert!(run_rivet_export(&cfg, &export_name).status.success());
    let e1 = read_ex();
    assert_eq!(e1["strategy"], "incremental");
    assert_eq!(e1["cursor_column"], "id");
    assert_eq!(e1["cursor_high"], "3", "run 1 covered up to id 3");

    c.batch_execute(&format!(
        "INSERT INTO {table_name} SELECT g, g*10 FROM generate_series(4,7) g;"
    ))
    .unwrap();
    // No sleep: parts and run_ids are millisecond-stamped (`%3f`), so
    // back-to-back sub-second runs must not collide — sleeping here would
    // mask exactly that regression (matrix audit: sleep-masked class).
    assert!(run_rivet_export(&cfg, &export_name).status.success());
    let e2 = read_ex();
    assert_eq!(
        e2["cursor_low"], e1["cursor_high"],
        "continuity: run 2's low must equal run 1's high (no skipped range)"
    );
    assert_eq!(e2["cursor_high"], "7", "run 2 covered up to id 7");
}

// ─── a NULL cursor cell must not disable incremental ─────────────────────────

/// A nullable cursor column holding NULL rows is refused at plan with its code, twice, and delivers nothing.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_cursor_cell_is_refused_before_it_can_freeze_the_incremental_cursor() {
    let (_pg, _duckdb) = needs::<(Postgres, DuckDb)>();

    let table = unique_name("null_cursor");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table} (id int PRIMARY KEY, updated_at timestamptz, v text);
         INSERT INTO {table} SELECT g, now() - (g||' min')::interval, 'v'||g
           FROM generate_series(1,20) g;
         INSERT INTO {table} SELECT 100 + g, NULL, 'null_'||g
           FROM generate_series(1,25) g;"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table.clone());

    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&format!("public.{table}"))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .export_line("tuning: {batch_size: 10}")
        .dest_path(out.path().to_path_buf());
    let cfg = rig.config_path();

    for _ in 0..2 {
        let o = run_rivet_env(
            &["run", "--config", cfg.to_str().unwrap()],
            &[("RUST_LOG", "warn")],
        );
        let stderr = String::from_utf8_lossy(&o.stderr);
        assert_eq!(
            o.status.code(),
            Some(5),
            "a nullable cursor must be refused before any read; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains("RIVET_PLAN_CURSOR_NULLABLE"),
            "the refusal must carry its code; stderr:\n{stderr}"
        );
        assert_eq!(
            duckdb_total_parquet_rows(out.path()),
            0,
            "a refused run delivered rows"
        );
    }
}

/// An ordinary batch export must record the relation it read in its manifest.
///
/// Round-6 bughunt, and the finding is a coverage gap rather than a bug that had
/// already bitten: `plan.source_table` — the sole input to the manifest's recorded
/// identity — is produced by `build_plan` for EVERY export, and nothing anywhere
/// observed it for an ordinary one. The only finalize test that asserts
/// `source.table` hand-builds `source_table: None` and is answered by the
/// `export_name` fallback, never by the real producer.
///
/// What that blindness costs: with `source_table` left empty, `identity_source`
/// collapses to the bare engine, and `ensure_single_source` deliberately folds a
/// colon-free identity away as "unknown" — so two DIFFERENT sources writing under
/// one export name into one prefix pass the guard whose docstring records the
/// measured loss it exists to prevent. RED-proven against exactly that mutant
/// (`source_table: export.snapshot_label.clone()`, dropping the `.or_else` half),
/// which the CDC snapshot-leg assertions cannot see because a leg always carries a
/// label.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_export_records_the_table_it_read_in_its_manifest() {
    let _pg = needs::<Postgres>();
    let table_name = unique_name("mfid").to_lowercase();
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO {table_name} SELECT g, g*10 FROM generate_series(1,3) g;"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table_name.clone());

    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&table_name).dest_path(out.path().to_path_buf());
    rig.run_ok();

    let m: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.path().join("manifest.json")).unwrap())
            .expect("parse the manifest");
    assert_eq!(
        m["source"]["table"].as_str(),
        Some(table_name.as_str()),
        "the manifest must name the relation this export read. An empty `table` is \
         not a cosmetic gap: `identity_source` then renders the bare engine, and the \
         two-source guard folds that away as unknown — so a prefix holding two \
         different sources under one export name passes it. Got: {}",
        m["source"]
    );
}

/// Two full runs into one prefix: each writes its own files, both hold every key and the manifest copies sum both runs.
fn full_runs_accumulate_in_one_prefix(kind: SourceType) {
    let seeded = seeded_full(kind, 100);
    let (rig, key) = (&seeded.rig, seeded.key);
    rig.run_ok();
    let first = files_with_extension(&rig.out_dir(), "parquet").len();
    rig.run_ok();
    let second = files_with_extension(&rig.out_dir(), "parquet").len();
    if let Some(parts) = seeded.parts {
        assert_eq!(first, parts, "full mode must produce one file per run");
    }
    assert_eq!(
        second,
        2 * first,
        "the second run adds as many files as the first and replaces none"
    );
    duckdb_assert_rows_and_distinct(
        rig.duckdb_dir(),
        key,
        200,
        100,
        "two rapid full runs must each materialise all 100 rows — no clobber",
    );
    assert_eq!(
        duckdb_distinct_set(rig.duckdb_dir(), key),
        (1..=100).map(|i| i.to_string()).collect(),
        "full re-export must hold every source key"
    );
    assert_eq!(
        dir_manifest_copy_total_rows(&rig.out_dir()),
        200,
        "run-unique manifest copies must sum both rapid runs' rows; a clobbered manifest is silent to the parquet re-read"
    );
}

/// The keys every paused cell exports.
const PAUSED_ROWS: i64 = 5000;

/// `rig` paused while its source keeps back the rows past `held_after` bytes and `mid_run` holds, then continued: it ends well and delivers every key once.
fn delivers_each_key_once_over_a_pause(rig: Rig, held_after: usize, mid_run: fn(&Rig) -> bool) {
    use arrow::array::AsArray;
    let (rig, forward) = rig.behind_a_forward();
    forward.hold_answers_after(held_after);
    let (run, ()) = rig
        .beside_a_held_run(
            |r| forward.holds_an_answer() && mid_run(r),
            |_| forward.let_answers_through(),
        )
        .answered_while_alive();
    assert!(
        run.status.success(),
        "the paused run must finish:\n{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let mut keys: Vec<i64> = read_all_parts(&rig.out_dir())
        .iter()
        .flat_map(|part| {
            let ids = arrow::compute::cast(part.column(0), &arrow::datatypes::DataType::Int64);
            let ids = ids.expect("the key column holds integers");
            ids.as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    keys.sort_unstable();
    assert!(
        keys.iter().copied().eq(1..=PAUSED_ROWS),
        "a run paused in the middle of a read must deliver each key of 1..={PAUSED_ROWS} once, it delivered {}: {keys:?}",
        keys.len()
    );
}

/// A full run paused while it waits for rows delivers every key once.
fn a_run_paused_while_it_waits_for_rows_delivers_each_once(kind: SourceType) {
    let seeded = seeded_full(kind, PAUSED_ROWS);
    delivers_each_key_once_over_a_pause(seeded.rig, 48 * 1024, |_| true);
}

/// A run by key paused after it has written a file, where a retry would repeat rows, delivers every key once.
fn a_run_by_key_paused_after_its_first_file_delivers_each_once(kind: SourceType) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let columns = format!("id {} PRIMARY KEY, name VARCHAR(20) NOT NULL", e.int64());
    let (table, _guard) = e.create("paused_key", &columns);
    e.insert_rows(&table, "id, name", 1..=PAUSED_ROWS, |i| {
        format!("({i}, 'n{i}')")
    });
    let rig = e.staged(
        e.rig(&table),
        "chunked",
        &["chunk_by_key: id", "chunk_size: 500"],
    );
    delivers_each_key_once_over_a_pause(rig, 48 * 1024, Rig::has_a_part);
}

/// The third incremental run delivers exactly the rows inserted after the first, and the unchanged second run adds no file.
fn incremental_third_run_delivers_only_the_new_rows(kind: SourceType) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let (table, _guard) = e.table("qa12_inc2");
    e.insert(&table, 1..=5, 10, None);
    let stages = Stages::fresh();
    let rig = e
        .staged(
            e.rig(&table),
            "incremental",
            &["cursor_column: server_time"],
        )
        .dest_path(stages.path().to_path_buf());
    let delta = || {
        rig.run_ok();
        let added = stages.added();
        let mut ids = duckdb_dir_parquet_ids(added.path());
        ids.sort_unstable();
        (files_with_extension(added.path(), "parquet").len(), ids)
    };

    assert_eq!(delta(), (1, (1..=5).collect()), "run 1 exports rows 1..=5");
    assert_eq!(
        delta(),
        (0, Vec::new()),
        "an unchanged source adds no file and no row"
    );
    e.insert(&table, 6..=10, 5, None);
    assert_eq!(
        delta(),
        (1, (6..=10).collect()),
        "incremental must produce one additional file holding exactly the new rows"
    );
    assert_eq!(
        duckdb_dir_parquet_id_set(stages.path()),
        (1..=10).collect::<std::collections::BTreeSet<i64>>(),
        "after the third run the destination must hold ids 1..=10 exactly"
    );
    assert_eq!(
        duckdb_total_parquet_rows(stages.path()),
        10,
        "the runs together must export each of the 10 rows exactly once"
    );
}

/// Six incremental runs back to back into one prefix, one new row before each: every run's part and manifest copy survives.
fn rapid_incremental_runs_keep_every_part(kind: SourceType) {
    const RUNS: i64 = 6;
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let (table, _guard) = e.table("clobber_inc");
    let export = unique_name("clobber_inc_exp");
    let out = tempfile::tempdir().unwrap();
    let rig = e
        .staged(
            e.rig(&table),
            "incremental",
            &["cursor_column: server_time"],
        )
        .export_named(&export)
        .dest_path(out.path().to_path_buf());
    let (_cfgdir, cfg) = cfg_dir_with(&rig);
    for k in 1..=RUNS {
        e.insert(&table, k..=k, RUNS - k, None);
        let run = run_rivet_export(&cfg, &export);
        assert!(
            run.status.success(),
            "incremental run {k} failed:\n{}",
            String::from_utf8_lossy(&run.stderr)
        );
    }
    let mut ids = duckdb_dir_parquet_ids(out.path());
    ids.sort_unstable();
    assert_eq!(
        ids,
        (1..=RUNS).collect::<Vec<i64>>(),
        "every incremental delta must survive; a clobbered part is silent data loss"
    );
    assert_eq!(
        dir_manifest_copy_total_rows(out.path()),
        RUNS,
        "the run-unique manifest copies must sum every run's row"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_full_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    full_runs_accumulate_in_one_prefix(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_full_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    full_runs_accumulate_in_one_prefix(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_full_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    full_runs_accumulate_in_one_prefix(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_full_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    full_runs_accumulate_in_one_prefix(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_full_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    full_runs_accumulate_in_one_prefix(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    incremental_third_run_delivers_only_the_new_rows(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    incremental_third_run_delivers_only_the_new_rows(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    incremental_third_run_delivers_only_the_new_rows(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn incremental_cursor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    incremental_third_run_delivers_only_the_new_rows(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rapid_incremental_runs_keep_every_part_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    rapid_incremental_runs_keep_every_part(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rapid_incremental_runs_keep_every_part_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    rapid_incremental_runs_keep_every_part(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn rapid_incremental_runs_keep_every_part_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    rapid_incremental_runs_keep_every_part(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn rapid_incremental_runs_keep_every_part_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    rapid_incremental_runs_keep_every_part(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_paused_while_it_waits_for_rows_delivers_each_once_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_paused_while_it_waits_for_rows_delivers_each_once(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_paused_while_it_waits_for_rows_delivers_each_once_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_paused_while_it_waits_for_rows_delivers_each_once(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_paused_while_it_waits_for_rows_delivers_each_once_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_paused_while_it_waits_for_rows_delivers_each_once(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_paused_while_it_waits_for_rows_delivers_each_once_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_paused_while_it_waits_for_rows_delivers_each_once(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_paused_while_it_waits_for_rows_delivers_each_once_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_paused_while_it_waits_for_rows_delivers_each_once(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_by_key_paused_after_its_first_file_delivers_each_once_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_by_key_paused_after_its_first_file_delivers_each_once(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_by_key_paused_after_its_first_file_delivers_each_once_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_by_key_paused_after_its_first_file_delivers_each_once(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_by_key_paused_after_its_first_file_delivers_each_once_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_by_key_paused_after_its_first_file_delivers_each_once(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_by_key_paused_after_its_first_file_delivers_each_once_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_by_key_paused_after_its_first_file_delivers_each_once(SourceType::Oracle)
}

// @generated end
