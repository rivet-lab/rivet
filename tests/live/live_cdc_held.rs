//! A CDC run held with one part durable and unacknowledged, then stopped, cut off from its source or met by a second run (docs/sabotage-matrix.yaml, the `*_cdc_stream` and `*_cdc` rows).

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_axis::{delivered, stream};
use crate::live_sabotage::stopped_mid_run;
use rivet::config::SourceType;

/// An anchored stream of `kind` shaped by `shape`, a part per change, that owes the rows 1, 2 and 3.
fn owing_three(kind: SourceType, label: &str, shape: &dyn Fn(Rig) -> Rig) -> CdcScenario {
    let mut scn = stream(kind, label, 0, &|rig| shape(rig.cdc("rollover: 1")));
    scn.rig.run_ok();
    scn.insert(1);
    scn.bulk_of_another_table();
    scn.insert(2);
    scn.insert(3);
    scn.settle();
    scn
}

/// The rows the manifests declare: each of the three at least once, and no other.
fn all_three_arrived(kind: SourceType, rig: &Rig) -> Vec<i64> {
    let mut ids = delivered(kind, &rig.out_dir());
    ids.sort_unstable();
    let mut once = ids.clone();
    once.dedup();
    assert_eq!(once, [1, 2, 3], "delivered {ids:?}");
    ids
}

/// The held run stopped by `how`; the next run delivers every row once, the one after it nothing.
fn stopped_by(kind: SourceType, how: Stop) -> StoppedRun {
    let scn = owing_three(kind, "held_stop", &|rig| rig);
    let run = scn
        .rig
        .stopped_then_run(Parked::PartUnacknowledged, how, &[]);
    assert_eq!(run.next, Survived::Delivered, "the run after {how:?}");
    assert_eq!(all_three_arrived(kind, &scn.rig), [1, 2, 3], "{how:?}");
    scn.rig.run_ok();
    assert_eq!(
        all_three_arrived(kind, &scn.rig),
        [1, 2, 3],
        "an idle run adds nothing after {how:?}"
    );
    run
}

/// The sabotage row `sigkill_cdc_stream` on the source `kind`.
fn a_killed_cdc_run_is_taken_over_by_the_next_one(kind: SourceType) {
    needs_stream::<()>(kind);
    stopped_by(kind, Stop::Kill);
}

/// The sabotage row `graceful_cdc_stream` on the source `kind`.
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(kind: SourceType) {
    needs_stream::<()>(kind);
    let killed = stopped_by(kind, Stop::Kill);
    for how in [Stop::Term, Stop::Int] {
        let stopped = stopped_by(kind, how);
        if let Some(why) = graceful_is_worse(&stopped, &killed) {
            panic!("{how:?} {why}\n{stopped:?}\n--- SIGKILL:\n{killed:?}");
        }
    }
}

/// The sabotage row `takeaway_source_session_cdc` on the source `kind`.
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(kind: SourceType) {
    needs_stream::<()>(kind);
    let name = unique_name("held");
    let scn = owing_three(kind, "held_session", &|rig| {
        let rig = stopped_mid_run(rig, &[Leftover::CdcFlush, Leftover::CdcCheckpoint]);
        if kind == SourceType::Postgres {
            rig.source_url(&format!("{}?application_name={name}", postgres_cdc_url()))
        } else {
            rig
        }
    });
    let (envs, ready) = scn.rig.held_with_a_part_unacknowledged(4_000);
    let live = scn
        .rig
        .spawn_mid_run(&envs.each_ref().map(|(k, v)| (*k, v.as_str())), ready);
    let killed = scn.kill_stream_sessions(&name, live.id());
    assert!(killed > 0, "sabotage: the held run has no session to kill");
    let out = live.wait_with_output().expect("reap the run");
    scn.rig
        .delivered_or_failed_loudly("the stream whose session was killed", &out);
    let said = String::from_utf8_lossy(&out.stderr);
    let code = (kind != SourceType::Mongo).then_some("RIVET_SOURCE_QUERY_FAILED");
    assert_eq!(
        (out.status.code(), code.is_none_or(|c| said.contains(c))),
        (Some(if code.is_some() { 2 } else { 0 }), true),
        "a cut stream is retryable by code, and MongoDB resumes it: {said}"
    );
    scn.rig.run_ok();
    all_three_arrived(kind, &scn.rig);
}

/// The sabotage row `beside_run_cdc` on the source `kind`.
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses(kind: SourceType) {
    needs_stream::<()>(kind);
    let scn = owing_three(kind, "held_two", &|rig| rig);
    let (envs, ready) = scn.rig.held_with_a_part_unacknowledged(4_000);
    let met = scn.rig.beside_a_live_run_it_may_refuse(
        &envs.each_ref().map(|(k, v)| (*k, v.as_str())),
        ready,
        Rig::run,
        |second| second.status.success(),
    );
    scn.rig
        .delivered_or_refused("the second run beside a live stream", &met.acted);
    scn.rig
        .delivered_or_refused("the live stream a second run met", &met.run);
    scn.rig.run_ok();
    all_three_arrived(kind, &scn.rig);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_run_whose_source_session_is_killed_delivers_or_fails_loudly(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_cdc_run_beside_a_live_one_delivers_or_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_cdc_run_beside_a_live_one_delivers_or_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_cdc_run_beside_a_live_one_delivers_or_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_cdc_run_beside_a_live_one_delivers_or_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_cdc_run_beside_a_live_one_delivers_or_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_second_cdc_run_beside_a_live_one_delivers_or_refuses(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_cdc_run_is_taken_over_by_the_next_one_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_killed_cdc_run_is_taken_over_by_the_next_one(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_cdc_run_is_taken_over_by_the_next_one_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_killed_cdc_run_is_taken_over_by_the_next_one(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_cdc_run_is_taken_over_by_the_next_one_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_killed_cdc_run_is_taken_over_by_the_next_one(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_cdc_run_is_taken_over_by_the_next_one_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_killed_cdc_run_is_taken_over_by_the_next_one(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_killed_cdc_run_is_taken_over_by_the_next_one_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_killed_cdc_run_is_taken_over_by_the_next_one(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_graceful_stop_of_a_cdc_run_is_no_worse_than_a_kill(SourceType::Mongo)
}

// @generated end
