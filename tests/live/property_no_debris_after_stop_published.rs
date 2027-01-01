//! Live cells: a part a published manifest names survives the next run, whatever the state recorded about the run that wrote it.

use crate::audit_plan_apply::{block_manifest, declare_the_manifest_gap};
use crate::common::need::{PostgresState, needs_source};
use crate::common::*;
use crate::property_no_debris_after_stop::{Src, delivered_ids, running_run_id};
use crate::property_no_debris_after_stop_axes as axes;
use rivet::config::SourceType;
use std::path::Path;

const MANY_PARTS: &str = "max_file_size: 200B";

/// The part files under `dir`, by name.
fn part_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("the destination")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    names.sort();
    names
}

/// The part paths `manifest.json` under `dir` names.
fn manifest_names(dir: &Path) -> Vec<String> {
    let bytes = std::fs::read(dir.join("manifest.json")).expect("manifest.json");
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).expect("manifest.json parses");
    manifest["parts"]
        .as_array()
        .expect("manifest parts")
        .iter()
        .map(|p| p["path"].as_str().expect("part path").to_string())
        .collect()
}

/// Every part the manifest names is a file of the destination, and the files hold every source id once.
fn assert_whole(rig: &Rig, src: Src, ids: &[i64], when: &str) {
    let out = rig.out_dir();
    let named = manifest_names(&out);
    let held = part_names(&out);
    let missing: Vec<&String> = named.iter().filter(|n| !held.contains(n)).collect();
    assert!(
        missing.is_empty(),
        "{when}: manifest.json names {missing:?}, absent from {held:?}"
    );
    let mut delivered = delivered_ids(rig, src, ids);
    delivered.sort_unstable();
    let mut expected = ids.to_vec();
    expected.sort_unstable();
    assert_eq!(delivered, expected, "{when}: the ids the destination holds");
}

/// A run that finished and published, whose status row was left `running`, keeps every part when the next run starts and stops.
fn a_finished_run_recorded_running_keeps_its_parts(src: Src) {
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    rig.run_ok();
    let out = rig.out_dir();
    let delivered = part_names(&out);
    assert!(delivered.len() > 1, "fixture: one part only: {delivered:?}");
    assert_whole(&rig, src, &ids, "after the first run");

    let stamped = stamp_runs_running(&rig.config_path(), rig.export_name());
    assert_eq!(stamped, 1, "fixture: one run row");

    let next = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_source_read")]);
    assert!(
        !next.status.success(),
        "the second run must stop at its fault"
    );
    assert_eq!(
        part_names(&out),
        delivered,
        "the second run removed or added a part"
    );
    assert_whole(&rig, src, &ids, "after the second run");
}

/// A run stalled past its lease TTL while another run took the export over refuses to publish, and the manifest left names only parts that exist.
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(src: Src) {
    needs_source::<PostgresState>(src.kind());
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let db = ScratchStateDb::new("run_lease_lost");
    let url = db.url();
    let a_env = [
        ("RIVET_STATE_URL", url.as_str()),
        ("RIVET_STATE_LEASE_TTL_S", "3"),
        ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
        ("RIVET_TEST_BLOCK_MS", "1500"),
    ];
    let mut a = rig.spawn_mid_run(&a_env, |r| r.has_a_part());
    let held = Held::stop(a.id());
    std::thread::sleep(std::time::Duration::from_secs(8));
    let b = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
    assert!(
        b.status.success(),
        "the run that took the export over must succeed:\n{}",
        String::from_utf8_lossy(&b.stderr)
    );
    drop(held);
    let status = std::process::Child::wait(&mut a).expect("reap the stalled run");
    let said = a.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    assert_eq!(
        status.code(),
        Some(2),
        "the stalled run must stop as busy:\n{said}"
    );
    assert!(
        said.contains("RIVET_STATE_RUN_LEASE_LOST"),
        "the stalled run must name its refusal:\n{said}"
    );
    assert_whole(&rig, src, &ids, "after the stalled run resumed");
}

/// Holds `ACCESS EXCLUSIVE` on `table` from a second session until told to let go.
struct SourceLock {
    release: std::sync::mpsc::Sender<()>,
    session: Option<std::thread::JoinHandle<()>>,
}

impl SourceLock {
    /// Takes the lock and returns once the session holds it.
    fn take(table: &str) -> SourceLock {
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let table = table.to_string();
        let session = std::thread::spawn(move || {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
            ))
            .expect("lock the source table");
            locked_tx.send(()).expect("report the lock");
            let _ = release_rx.recv();
            c.batch_execute("COMMIT").expect("release the source table");
        });
        locked_rx
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the source table lock was not granted");
        SourceLock {
            release,
            session: Some(session),
        }
    }

    /// Lets go of the table and waits for the session to end.
    fn release(mut self) {
        self.release.send(()).expect("tell the session to release");
        if let Some(session) = self.session.take() {
            session.join().expect("the lock session ends");
        }
    }
}

/// Waits until a backend counting `table` waits on a lock, so the run is parked in its `--reconcile` count.
fn wait_parked_in_the_count(table: &str) {
    let mut watch = pg_connect();
    let sql = format!(
        "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() \
         AND wait_event_type = 'Lock' AND query ILIKE '%count(%' AND query ILIKE '%{table}%'"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let parked: i64 = watch
            .query_one(&sql, &[])
            .expect("read pg_stat_activity")
            .get(0);
        if parked > 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the run never parked in its source count"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// A run stalled in its `--reconcile` count past the lease TTL, after its first lease check, publishes nothing once another run took the export over.
fn a_lease_lost_while_the_run_counts_its_source_publishes_nothing() {
    let src = Src::Sql(SqlEngine::Pg);
    needs_source::<PostgresState>(src.kind());
    let (rig, table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let db = ScratchStateDb::new("run_lease_lost_late");
    let url = db.url();
    let a_env = [
        ("RIVET_STATE_URL", url.as_str()),
        ("RIVET_STATE_LEASE_TTL_S", "3"),
        ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
        ("RIVET_TEST_BLOCK_MS", "400"),
    ];
    let mut a = rig.spawn_mid_run_args(&["--reconcile"], &a_env, |r| r.has_a_part());
    let lock = SourceLock::take(&table);
    wait_parked_in_the_count(&table);
    let held = Held::stop(a.id());
    lock.release();
    std::thread::sleep(std::time::Duration::from_secs(8));
    let b = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
    assert!(
        b.status.success(),
        "the run that took the export over must succeed:\n{}",
        String::from_utf8_lossy(&b.stderr)
    );
    drop(held);
    let status = std::process::Child::wait(&mut a).expect("reap the stalled run");
    let said = a.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    assert_eq!(
        status.code(),
        Some(2),
        "the run stalled in its count must stop as busy:\n{said}"
    );
    assert!(
        said.contains("RIVET_STATE_RUN_LEASE_LOST"),
        "the run stalled in its count must name its refusal:\n{said}"
    );
    assert_whole(
        &rig,
        src,
        &ids,
        "after the run stalled in its count resumed",
    );
    assert!(
        rig.out_dir().join("_SUCCESS").exists(),
        "the marker of the run that took the export over is gone"
    );
}

/// The parts `manifest.json` names hold the source once: ids where the parts carry the source id column, the row count where they do not (Mongo's `_id` is not an integer).
fn assert_named_hold_the_source(dir: &Path, src: Src, ids: &[i64]) {
    let named = manifest_names(dir);
    match src {
        Src::Sql(_) => {
            let mut got: Vec<i64> = named
                .iter()
                .flat_map(|n| parquet_ids(&dir.join(n)))
                .collect();
            got.sort_unstable();
            let mut want = ids.to_vec();
            want.sort_unstable();
            assert_eq!(got, want, "the ids the manifest names, against the source");
        }
        Src::Mongo => {
            let rows: usize = named.iter().map(|n| parquet_rows(&dir.join(n))).sum();
            assert_eq!(
                rows,
                ids.len(),
                "the rows the manifest names, against the source"
            );
        }
    }
}

/// A killed run recorded by a release that does not stop on a lost lease keeps its parts, and the next run's manifest holds every row once.
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts(src: Src) {
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let dead = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_file_write")]);
    assert!(
        !dead.status.success(),
        "fixture: the first run must stop at its fault"
    );
    let out = rig.out_dir();
    let left = part_names(&out);
    assert!(!left.is_empty(), "fixture: the killed run left no part");
    let stamped = stamp_runs_without_the_lease_stop_mark(&rig.config_path(), rig.export_name());
    assert_eq!(stamped, 1, "fixture: one run row");

    let next = rig.run_args_env(&[], &[]);
    let said = String::from_utf8_lossy(&next.stderr).into_owned();
    assert!(next.status.success(), "the next run must succeed:\n{said}");
    let held = part_names(&out);
    let gone: Vec<&String> = left.iter().filter(|n| !held.contains(n)).collect();
    assert!(
        gone.is_empty(),
        "a run without the lease stop mark lost parts {gone:?}:\n{said}"
    );
    assert!(
        said.contains("does not stop on a lost lease"),
        "the next run must warn that it kept the parts:\n{said}"
    );
    let named = manifest_names(&out);
    assert!(
        named.iter().all(|n| held.contains(n)),
        "manifest.json names {named:?}, absent from {held:?}"
    );
    assert_named_hold_the_source(&out, src, &ids);
}

/// A full run stopped by a fault with parts published, on a fresh table of `src`: its rig, the parts it left, the source ids and the drop guard.
fn a_dead_full_run(src: Src) -> (Rig, Vec<String>, Vec<i64>, Box<dyn std::any::Any>) {
    src.alive();
    let (rig, _table, ids, guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let dead = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_file_write")]);
    assert!(
        !dead.status.success(),
        "fixture: the first run must stop at its fault"
    );
    let left = part_names(&rig.out_dir());
    assert!(!left.is_empty(), "fixture: the killed run left no part");
    (rig, left, ids, guard)
}

/// The next full run of `rig` removes every part of `left` and publishes the source once.
fn the_next_full_run_removes(rig: &Rig, src: Src, left: &[String], ids: &[i64]) {
    let out = rig.out_dir();
    let held = part_names(&out);
    assert!(
        left.iter().all(|n| held.contains(n)),
        "fixture: the parts of the dead run went before the next full run: {held:?}"
    );
    assert!(
        running_run_id(rig, &[]).is_none(),
        "fixture: the dead run is still recorded running"
    );
    let next = rig.run_args_env(&[], &[]);
    let said = String::from_utf8_lossy(&next.stderr).into_owned();
    assert!(next.status.success(), "the next run must succeed:\n{said}");
    let held = part_names(&out);
    let kept: Vec<&String> = left.iter().filter(|n| held.contains(n)).collect();
    assert!(
        kept.is_empty(),
        "the parts {kept:?} of the dead run stand beside the next delivery:\n{said}"
    );
    assert_named_hold_the_source(&out, src, ids);
}

/// The sabotage row `dead_run_closed_by_the_operator` on the source `kind`.
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(kind: SourceType) {
    let src = Src::of(kind);
    let (rig, left, ids, _guard) = a_dead_full_run(src);
    let run = running_run_id(&rig, &[]).expect("fixture: the dead run is recorded running");
    let closed = rig.cli_env(&["state", "finish-run", "--run-id", &run], &[]);
    assert!(
        closed.status.success(),
        "state finish-run: {}",
        String::from_utf8_lossy(&closed.stderr)
    );
    assert_eq!(
        part_names(&rig.out_dir()),
        left,
        "state finish-run closes the row and touches no part"
    );
    the_next_full_run_removes(&rig, src, &left, &ids);
    assert_whole(&rig, src, &ids, "after the next full run");
}

/// The sabotage row `dead_run_closed_while_its_folder_was_away` on the source `kind`.
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
    kind: SourceType,
) {
    let src = Src::of(kind);
    let (rig, left, ids, _guard) = a_dead_full_run(src);
    let out = rig.out_dir();
    let rig = rig.unwritable_dest_path(out.clone());
    let away = out.with_extension("away");
    std::fs::rename(&out, &away).expect("take the folder away");
    std::fs::write(&out, b"").expect("a file where the folder was");
    let failed = rig.run_args_env(&[], &[]);
    let said = String::from_utf8_lossy(&failed.stderr).into_owned();
    assert_ne!(failed.status.code(), Some(0), "no folder to write:\n{said}");
    assert!(said.contains("RIVET_DEST_MANIFEST_NOT_WRITTEN"), "{said}");
    std::fs::remove_file(&out).expect("take the file away");
    std::fs::rename(&away, &out).expect("bring the folder back");
    the_next_full_run_removes(&rig, src, &left, &ids);
    assert_whole(&rig, src, &ids, "after the folder came back");
}

/// The sabotage row `manifest_write_failed_after_the_parts` on the source `kind`.
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(kind: SourceType) {
    let src = Src::of(kind);
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let rig = declare_the_manifest_gap(rig);
    let out = rig.out_dir();
    block_manifest(&out);
    let failed = rig.run_args_env(&[], &[]);
    let said = String::from_utf8_lossy(&failed.stderr).into_owned();
    assert_ne!(failed.status.code(), Some(0), "no manifest landed:\n{said}");
    assert!(said.contains("RIVET_DEST_MANIFEST_NOT_WRITTEN"), "{said}");
    std::fs::remove_dir(out.join("manifest.json")).expect("unblock the manifest");
    let left = part_names(&out);
    assert!(!left.is_empty(), "fixture: the failed run left no part");
    the_next_full_run_removes(&rig, src, &left, &ids);
    assert_whole(&rig, src, &ids, "after the manifest could be written");
}

/// The sabotage row `dead_run_closed_by_a_time_window_run` on the source `kind`.
fn a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run(
    kind: SourceType,
) {
    let engine = sql(kind);
    let src = Src::Sql(engine);
    let (rig, left, ids, _guard) = a_dead_full_run(src);
    let rig = engine.staged(
        rig,
        "time_window",
        &["time_column: server_time", "days_window: 3650"],
    );
    let window = rig.run_args_env(&[], &[]);
    assert!(
        window.status.success(),
        "the time window run must succeed:\n{}",
        String::from_utf8_lossy(&window.stderr)
    );
    let of_window = manifest_names(&rig.out_dir());
    assert!(
        !of_window.is_empty(),
        "fixture: the window delivered nothing"
    );
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    the_next_full_run_removes(&rig, src, &left, &ids);
    let held = part_names(&rig.out_dir());
    assert!(
        of_window.iter().all(|n| held.contains(n)),
        "the delivery of the window lost a part: {of_window:?} against {held:?}"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_finished_run_recorded_running_keeps_its_parts_postgres() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Pg));
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_finished_run_recorded_running_keeps_its_parts_mysql() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Mysql));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_finished_run_recorded_running_keeps_its_parts_mssql() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Mssql));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_finished_run_recorded_running_keeps_its_parts_oracle() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Oracle));
}

#[test]
#[ignore = "live: requires docker compose mongo"]
fn a_finished_run_recorded_running_keeps_its_parts_mongo() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Mongo);
}

#[test]
#[ignore = "live: requires docker compose postgres and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_postgres() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Pg,
    ));
}

#[test]
#[ignore = "live: requires docker compose mysql and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mysql() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Mysql,
    ));
}

#[test]
#[ignore = "live: requires docker compose mssql and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mssql() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Mssql,
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_oracle() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Oracle,
    ));
}

#[test]
#[ignore = "live: requires docker compose mongo and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mongo() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Mongo);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_postgres() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Pg));
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mysql() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Mysql));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mssql() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Mssql));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_oracle() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Oracle));
}

#[test]
#[ignore = "live: requires docker compose mongo"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mongo() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Mongo);
}

#[test]
#[ignore = "live: requires docker compose postgres and postgres-state"]
fn a_lease_lost_while_the_run_counts_its_source_publishes_nothing_postgres() {
    a_lease_lost_while_the_run_counts_its_source_publishes_nothing();
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_dead_run_closed_by_the_operator_leaves_no_part_beside_the_next_full_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_dead_run_closed_while_its_folder_was_away_leaves_no_part_beside_the_next_full_run(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_that_failed_at_its_manifest_leaves_no_part_beside_the_next_full_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_dead_run_closed_by_a_time_window_run_leaves_no_part_beside_the_next_full_run(
        SourceType::Oracle,
    )
}

// @generated end
