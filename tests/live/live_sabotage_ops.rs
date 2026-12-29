//! Stops (docs/sabotage-matrix.yaml, the `sigkill_*`, `graceful_*` and `dead_owner_*` rows): a run
//! stopped by a signal while it is parked at a point the test can see, and the run after it. The
//! one grade is `Rig::stopped_then_run`: the stop is not a success, and the next plain run delivers
//! the source (the default oracle at the rig's seam). A graceful stop (SIGTERM, SIGINT) is held to
//! the SIGKILL of the same point by `graceful_is_worse`. A lease whose owner cannot be seen dead (it
//! names another host, or a pid that is alive again) must expire and let the next run through.

use crate::common::need::*;
use crate::common::*;
use crate::live_sabotage::{mongo_rig, seeded};
use rivet::config::SourceType;

/// An export shape: its mode and export lines.
type Shape = (&'static str, &'static [&'static str]);

const FULL: Shape = ("full", &[]);
const INCREMENTAL: Shape = ("incremental", &["cursor_column: id"]);
const RANGE: Shape = (
    "chunked",
    &[
        "chunk_column: id",
        "chunk_size: 5",
        "chunk_checkpoint: true",
    ],
);
const KEYSET: Shape = (
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
    ],
);

const RANGE_PARALLEL: Shape = (
    "chunked",
    &[
        "chunk_column: id",
        "chunk_size: 5",
        "chunk_checkpoint: true",
        "parallel: 2",
    ],
);
const KEYSET_PARALLEL: Shape = (
    "chunked",
    &[
        "chunk_by_key: id",
        "chunk_size: 4",
        "chunk_checkpoint: true",
        "parallel: 2",
    ],
);

/// A lease no cell outlives: a takeover inside it is the dead owner's, not the clock's.
const LONG_LEASE: [(&str, &str); 1] = [("RIVET_STATE_LEASE_TTL_S", "600")];

/// A fresh seeded table exported as `shape`, and its drop guard.
fn rig_of(engine: SqlEngine, tag: &str, shape: Shape) -> (Rig, Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, tag);
    engine.refresh_row_estimate(&table);
    (engine.staged(engine.rig(&table), shape.0, shape.1), guard)
}

/// Stop `rig`'s run with `how` at `at`; the next run must deliver.
fn stop_and_deliver(rig: &Rig, at: Parked, how: Stop) -> StoppedRun {
    let stopped = rig.stopped_then_run(at, how, &LONG_LEASE);
    if let Survived::Refused(text) = &stopped.next {
        panic!(
            "the run after a {how:?} at {at:?} is refused, and nothing here walks its remedy: {:?}\n{text}",
            stopped.left
        );
    }
    stopped
}

/// A SIGKILLed run is taken over by the next plain run.
fn killed(engine: SqlEngine, shape: Shape, at: Parked) {
    let (rig, _guard) = rig_of(engine, "stop_kill", shape);
    stop_and_deliver(&rig, at, Stop::Kill);
}

/// A rig over a fresh table named after the tag, and its drop guard.
type Fresh<'a> = &'a dyn Fn(&str) -> (Rig, Box<dyn std::any::Any>);

/// SIGTERM and SIGINT each leave no worse a state than the SIGKILL of the same point.
fn graceful_over(rig_of: Fresh<'_>, at: Parked) {
    let (reference, _guard) = rig_of("stop_ref");
    let by_kill = stop_and_deliver(&reference, at, Stop::Kill);
    for how in [Stop::Term, Stop::Int] {
        let (rig, _guard) = rig_of("stop_soft");
        let stopped = stop_and_deliver(&rig, at, how);
        if let Some(why) = graceful_is_worse(&stopped, &by_kill) {
            panic!("{how:?} at {at:?} {why}\n{stopped:?}\n--- SIGKILL:\n{by_kill:?}");
        }
    }
}

/// [`graceful_over`] an export of `shape`.
fn graceful(engine: SqlEngine, shape: Shape, at: Parked) {
    graceful_over(&|tag| rig_of(engine, tag, shape), at);
}

/// [`killed`] for a MongoDB full export.
fn killed_mongo() {
    let (rig, _guard) = mongo_rig("stop_kill");
    stop_and_deliver(&rig, Parked::FirstPartStaged, Stop::Kill);
}

/// [`mongo_rig`] with its guard boxed.
fn mongo_rig_boxed(tag: &str) -> (Rig, Box<dyn std::any::Any>) {
    let (rig, guard) = mongo_rig(tag);
    (rig, Box::new(guard))
}

/// SIGKILL, SIGTERM and SIGINT of a run whose PostgreSQL snapshot is open and nothing read: no stop is a success, none leaves a worse state than the SIGKILL, and the next plain run delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_stopped_with_its_snapshot_open_is_taken_over_by_the_next_run() {
    let _stand = needs::<Postgres>();
    graceful(SqlEngine::Pg, FULL, Parked::SnapshotOpen);
}

/// [`graceful`] for a MongoDB full export.
fn graceful_mongo() {
    graceful_over(&mongo_rig_boxed, Parked::FirstPartStaged);
}

/// A killed checkpointed run whose config directory, with the SQLite state and the destination in it, is copied to another one: the run there delivers the source or refuses by code.
fn copied_elsewhere(rig: Rig, at: Parked) {
    let rig = rig.on_state(String::new());
    let home = rig
        .config_path()
        .parent()
        .expect("a config directory")
        .to_path_buf();
    let out = rig.out_dir();
    let out = out
        .strip_prefix(&home)
        .expect("fixture: the destination is beside the config");
    rig.stopped(at, Stop::Kill, &[], &[]);
    let elsewhere = tempfile::tempdir().expect("another directory");
    for file in files_under(&home) {
        let to = elsewhere.path().join(file.strip_prefix(&home).unwrap());
        std::fs::create_dir_all(to.parent().unwrap()).expect("a copied directory");
        std::fs::copy(&file, &to).expect("copy");
    }
    let moved = rig
        .config_dir(elsewhere.path().to_path_buf())
        .dest_path(elsewhere.path().join(out));
    assert_eq!(
        moved.state_count(
            "SELECT COUNT(*) FROM run_status WHERE export_name = '{export}' AND status = 'running'"
        ),
        1,
        "fixture: the copied state holds the killed run"
    );
    let how = moved.delivers_or_refuses(&["run"], &[]);
    eprintln!("sabotage: the run over the copied state: {how:?}");
}

/// The run lease of a killed range run, rewritten to the holder `holder_sql` yields and kept for a few seconds: the run is refused twice, and waiting it out delivers.
///
/// A lease is a row only on a Postgres state (SQLite holds it by `flock`, which dies with its process), so under an SQLite gate the cell keeps its own Postgres state.
fn a_lease_nobody_can_see_dead(engine: SqlEngine, holder_sql: &str) {
    const KEPT_S: u64 = 20;
    let own_state = state_url_under_test()
        .is_none()
        .then(|| ScratchStateDb::new("stop_owner"));
    let (rig, _guard) = rig_of(engine, "stop_owner", RANGE);
    let mut rig = match &own_state {
        Some(db) => rig.on_state(db.url()),
        None => rig,
    };
    rig.stopped(Parked::APartCommitted, Stop::Kill, &[], &[]);
    rig.edit_state(
        &format!(
            "UPDATE state_lease SET holder = {holder_sql}, expires_at = now() + interval '{KEPT_S} seconds' \
             WHERE lease_key = '{}'",
            rig.lease_key()
        ),
        1,
    );
    let kept = std::time::Instant::now();
    rig.refuses_twice_then(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_RUN_IN_PROGRESS", 2),
        vec![Remedy::new(
            "wait for it to finish",
            Then::DeliversTheSource,
            move |_| {
                assert!(
                    kept.elapsed().as_secs() < KEPT_S,
                    "fixture: the lease expired before the refusal was read twice"
                );
                std::thread::sleep(
                    std::time::Duration::from_secs(KEPT_S + 1)
                        .checked_sub(kept.elapsed())
                        .unwrap(),
                );
            },
        )],
    );
}

/// [`a_lease_nobody_can_see_dead`] with an owner on a host that is gone, then in another container under this host's name, under a pid that is dead here: only the place keeps the lease.
fn owner_on_another_host(engine: SqlEngine) {
    let mut gone = std::process::Command::new("true")
        .spawn()
        .expect("fixture: spawn `true`");
    let pid = gone.id();
    gone.wait().expect("fixture: reap `true`");
    a_lease_nobody_can_see_dead(engine, &format!("'a-host-that-is-gone:{pid}:0'"));
    let beside = format!("split_part(holder, ':', 1) || ':{pid}:0:another-boot/pid:[1]'");
    a_lease_nobody_can_see_dead(engine, &beside);
}

/// [`a_lease_nobody_can_see_dead`] with the dead owner's pid alive again as an unrelated process (this test).
fn owner_pid_reused(engine: SqlEngine) {
    let holder = format!(
        "regexp_replace(holder, '^([^:]*):[^:]*:', '\\1:{}:')",
        std::process::id()
    );
    a_lease_nobody_can_see_dead(engine, &holder);
}

/// The sabotage row `sigkill_full_first_part_staged` on the source `kind`.
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            killed(engine, FULL, Parked::FirstPartStaged);
        }
        LiveSource::Mongo => {
            killed_mongo();
        }
    }
}

/// The sabotage row `sigkill_incremental_first_part_staged` on the source `kind`.
fn a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run(kind: SourceType) {
    let engine = sql(kind);
    killed(engine, INCREMENTAL, Parked::FirstPartStaged);
}

/// The sabotage row `sigkill_range_first_part_staged` on the source `kind`.
fn a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run(kind: SourceType) {
    let engine = sql(kind);
    killed(engine, RANGE, Parked::FirstPartStaged);
}

/// The sabotage row `sigkill_range_a_part_committed` on the source `kind`.
fn a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run(kind: SourceType) {
    let engine = sql(kind);
    killed(engine, RANGE, Parked::APartCommitted);
}

/// The sabotage row `sigkill_keyset_first_part_staged` on the source `kind`.
fn a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run(kind: SourceType) {
    let engine = sql(kind);
    killed(engine, KEYSET, Parked::FirstPartStaged);
}

/// The sabotage row `sigkill_keyset_a_part_committed` on the source `kind`.
fn a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run(kind: SourceType) {
    let engine = sql(kind);
    killed(engine, KEYSET, Parked::APartCommitted);
}

/// The sabotage row `graceful_full_first_part_staged` on the source `kind`.
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            graceful(engine, FULL, Parked::FirstPartStaged);
        }
        LiveSource::Mongo => {
            graceful_mongo();
        }
    }
}

/// The sabotage row `graceful_incremental_first_part_staged` on the source `kind`.
fn a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill(
    kind: SourceType,
) {
    let engine = sql(kind);
    graceful(engine, INCREMENTAL, Parked::FirstPartStaged);
}

/// The sabotage row `graceful_range_first_part_staged` on the source `kind`.
fn a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill(kind: SourceType) {
    let engine = sql(kind);
    graceful(engine, RANGE, Parked::FirstPartStaged);
}

/// The sabotage row `graceful_range_a_part_committed` on the source `kind`.
fn a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill(kind: SourceType) {
    let engine = sql(kind);
    graceful(engine, RANGE, Parked::APartCommitted);
}

/// The sabotage row `graceful_keyset_first_part_staged` on the source `kind`.
fn a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill(
    kind: SourceType,
) {
    let engine = sql(kind);
    graceful(engine, KEYSET, Parked::FirstPartStaged);
}

/// The sabotage row `graceful_keyset_a_part_committed` on the source `kind`.
fn a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill(kind: SourceType) {
    let engine = sql(kind);
    graceful(engine, KEYSET, Parked::APartCommitted);
}

/// The sabotage row `dead_owner_on_another_host` on the source `kind`. Fix cell of #1954.
fn a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers(kind: SourceType) {
    let _state = needs_source::<PostgresState>(kind);
    let engine = sql(kind);
    owner_on_another_host(engine);
}

/// The sabotage row `dead_owner_pid_reused` on the source `kind`.
fn a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers(kind: SourceType) {
    let _state = needs_source::<PostgresState>(kind);
    let engine = sql(kind);
    owner_pid_reused(engine);
}

/// The sabotage row `stop_parallel_runner` on the source `kind`.
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            graceful(engine, RANGE_PARALLEL, Parked::BothWorkersStaged);
            graceful(engine, KEYSET_PARALLEL, Parked::BothWorkersStaged);
        }
        LiveSource::Mongo => graceful_over(
            &|tag| {
                let (rig, guard) = mongo_rig_boxed(tag);
                let rig = rig.mongo("page_size: 5").export_line("parallel: 2");
                (rig, guard)
            },
            Parked::BothWorkersStaged,
        ),
    }
}

/// The sabotage row `dead_owner_state_copied_elsewhere` on the source `kind`.
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (rig, _guard) = rig_of(engine, "stop_copied", RANGE);
            copied_elsewhere(rig, Parked::APartCommitted);
        }
        LiveSource::Mongo => {
            let (rig, _guard) = mongo_rig_boxed("stop_copied");
            copied_elsewhere(rig, Parked::FirstPartStaged);
        }
    }
}

/// A stop at each named point between a durable part and the end of the run's own bookkeeping (a MongoDB export stores no cursor of its own): no worse than the SIGKILL of the same point, and the next plain run delivers the source.
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(kind: SourceType) {
    for point in [
        "after_file_write",
        "after_manifest_update",
        "manifest_before_success_marker",
    ] {
        match LiveSource::of(kind) {
            LiveSource::Sql(engine) => graceful(engine, INCREMENTAL, Parked::Point(point)),
            LiveSource::Mongo => graceful_over(&mongo_rig_boxed, Parked::Point(point)),
        }
    }
    if let LiveSource::Sql(engine) = LiveSource::of(kind) {
        graceful(engine, INCREMENTAL, Parked::Point("after_cursor_commit"));
    }
}

/// A stop once the last chunk or page is committed and the run is not finished: no worse than the SIGKILL of the same point, and the next plain run delivers the source.
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(kind: SourceType) {
    let pages_done = Parked::Point("keyset_after_data_complete");
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            graceful(engine, RANGE, Parked::Point("after_chunk_complete:7"));
            graceful(engine, KEYSET, pages_done);
        }
        LiveSource::Mongo => graceful_over(
            &|tag| {
                let (rig, guard) = mongo_rig_boxed(tag);
                (rig.mongo("page_size: 5, resume: true"), guard)
            },
            pages_done,
        ),
    }
}

/// The rows of `table` in this rig's state whose export name is like `name`.
fn state_rows(rig: &Rig, table: &str, name: &str) -> i64 {
    rig.state_count(&format!(
        "SELECT COUNT(*) FROM {table} WHERE export_name LIKE '{name}'"
    ))
}

/// Panic unless `out` exited 0.
fn exited_0(what: &str, out: &std::process::Output) {
    assert!(
        out.status.success(),
        "{what}: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `rivet state reset` killed between its two deletes changes nothing, so the next run goes on from the stored cursor; killed after the partitions of a `partition_by` export, it leaves a reset the same command finishes, and the run after it delivers every partition.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_reset_killed_inside_changes_nothing_or_is_finished_by_the_same_command() {
    let _stand = needs::<Postgres>();
    let (rig, _guard) = rig_of(SqlEngine::Pg, "stop_reset", INCREMENTAL);
    rig.run_ok();
    let name = rig.export_name().to_string();
    let reset = ["state", "reset", "--export", name.as_str()];
    let held = || ["export_state", "export_progression"].map(|t| state_rows(&rig, t, &name));
    let before = held();
    assert_eq!(before[0], 1, "fixture: the export holds a cursor");
    rig.killed_at(&reset, "state_reset_between_statements");
    assert_eq!(held(), before, "a killed reset left half of the progress");
    rig.run_ok();
    exited_0("the reset run again", &rig.cli(&reset));
    assert_eq!(held(), [0, 0]);

    let (table, _guard) = SqlEngine::Pg.table("stop_reset_days");
    for day in 0..3 {
        SqlEngine::Pg.insert(&table, 10 * day + 1..=10 * day + 10, 1440 * day, None);
    }
    let root = tempfile::tempdir().expect("a destination");
    let rig = Rig::pg_batch(&table)
        .mode("incremental")
        .export_line("cursor_column: id")
        .export_line("partition_by: server_time")
        .export_line("partition_granularity: day")
        .dest_path(root.path().join("{partition}"));
    rig.run_ok();
    let name = rig.export_name().to_string();
    let reset = ["state", "reset", "--export", name.as_str()];
    let children = format!("{name}__%");
    assert_eq!(state_rows(&rig, "export_state", &children), 3);
    rig.killed_at(&reset, "state_reset_after_partitions");
    assert_eq!(state_rows(&rig, "export_state", &children), 0);
    exited_0("the reset run again", &rig.cli(&reset));
    assert_eq!(state_rows(&rig, "export_state", &format!("{name}%")), 0);
    assert_eq!(
        state_rows(&rig, "export_progression", &format!("{name}%")),
        0
    );
    rig.run_ok();
    assert_eq!(
        state_rows(&rig, "export_state", &children),
        3,
        "the run after the reset stores a cursor per partition again"
    );
    let mut ids: Vec<i64> = files_under(root.path())
        .iter()
        .filter(|f| f.extension().is_some_and(|e| e == "parquet"))
        .flat_map(|part| parquet_ids(part))
        .collect();
    ids.sort_unstable();
    let twice: Vec<i64> = (1..=30).flat_map(|id| [id, id]).collect();
    assert_eq!(ids, twice, "each run delivered every partition whole");
}

/// A reader of the destination while the run is held between `manifest.json` and `_SUCCESS` sees a whole manifest whose every part is there and no marker; the marker comes only after it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sensor_sees_the_whole_manifest_before_the_success_marker() {
    let _stand = needs::<Postgres>();
    let (rig, _guard) = rig_of(SqlEngine::Pg, "stop_sensor", RANGE);
    let (envs, is_held) = rig.held_at("manifest_before_success_marker", 4000);
    let envs = envs.each_ref().map(|(name, value)| (*name, value.as_str()));
    let marker = rig.out_dir().join("_SUCCESS");
    let met = rig.beside_a_live_run(&envs, is_held, |rig| {
        assert!(
            !marker.exists(),
            "`_SUCCESS` is there before the run wrote it"
        );
        let text = std::fs::read(rig.out_dir().join("manifest.json")).expect("manifest.json");
        let manifest: serde_json::Value = serde_json::from_slice(&text).expect("a whole manifest");
        let missing: Vec<_> = rig
            .manifest_parts()
            .into_iter()
            .filter(|p| !p.is_file())
            .collect();
        assert!(
            missing.is_empty(),
            "the manifest names absent parts: {missing:?}"
        );
        assert!(!marker.exists(), "`_SUCCESS` came while the run was held");
        manifest["row_count"].as_i64()
    });
    exited_0("the run the sensor watched", &met.run);
    assert_eq!(met.acted, Some(40), "every row is in the manifest already");
    assert!(marker.is_file(), "the run ended without `_SUCCESS`");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_killed_full_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_incremental_run_with_first_part_staged_is_taken_over_by_the_next_run(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_range_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_range_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_keyset_run_with_first_part_staged_is_taken_over_by_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_keyset_run_with_a_part_committed_is_taken_over_by_the_next_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_graceful_stop_of_a_full_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_incremental_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_range_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_range_run_with_a_part_committed_is_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_keyset_run_with_first_part_staged_is_no_worse_than_a_kill(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_keyset_run_with_a_part_committed_is_no_worse_than_a_kill(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_lease_of_an_owner_on_a_host_that_is_gone_expires_and_the_run_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_lease_of_a_dead_owner_whose_pid_is_alive_again_expires_and_the_run_delivers(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stop_of_a_parallel_run_is_taken_over_and_no_worse_than_a_kill(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stop_after_the_commit_is_taken_over_and_no_worse_than_a_kill(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stop_after_the_last_chunk_is_taken_over_and_no_worse_than_a_kill(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_killed_run_whose_state_is_copied_elsewhere_delivers_there_or_refuses(SourceType::Mongo)
}

// @generated end
