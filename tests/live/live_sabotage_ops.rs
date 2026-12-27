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

/// A lease no cell outlives: a takeover inside it is the dead owner's, not the clock's.
const LONG_LEASE: [(&str, &str); 1] = [("RIVET_STATE_LEASE_TTL_S", "600")];

/// A fresh seeded table exported as `shape`, and its drop guard.
fn rig_of(engine: SqlEngine, tag: &str, shape: Shape) -> (Rig, Box<dyn std::any::Any>) {
    let (table, guard) = seeded(engine, tag);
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

/// SIGTERM and SIGINT each leave no worse a state than the SIGKILL of the same point.
fn graceful(engine: SqlEngine, shape: Shape, at: Parked) {
    let (reference, _guard) = rig_of(engine, "stop_ref", shape);
    let by_kill = stop_and_deliver(&reference, at, Stop::Kill);
    for how in [Stop::Term, Stop::Int] {
        let (rig, _guard) = rig_of(engine, "stop_soft", shape);
        let stopped = stop_and_deliver(&rig, at, how);
        if let Some(why) = graceful_is_worse(&stopped, &by_kill) {
            panic!("{how:?} at {at:?} {why}\n{stopped:?}\n--- SIGKILL:\n{by_kill:?}");
        }
    }
}

/// [`killed`] for a MongoDB full export.
fn killed_mongo() {
    let (rig, _guard) = mongo_rig("stop_kill");
    stop_and_deliver(&rig, Parked::FirstPartStaged, Stop::Kill);
}

/// [`graceful`] for a MongoDB full export.
fn graceful_mongo() {
    let (reference, _guard) = mongo_rig("stop_ref");
    let by_kill = stop_and_deliver(&reference, Parked::FirstPartStaged, Stop::Kill);
    for how in [Stop::Term, Stop::Int] {
        let (rig, _guard) = mongo_rig("stop_soft");
        let stopped = stop_and_deliver(&rig, Parked::FirstPartStaged, how);
        if let Some(why) = graceful_is_worse(&stopped, &by_kill) {
            panic!("{how:?} {why}\n{stopped:?}\n--- SIGKILL:\n{by_kill:?}");
        }
    }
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

/// The sabotage row `dead_owner_on_another_host` on the source `kind`.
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

// @generated end
