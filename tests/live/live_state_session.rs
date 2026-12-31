//! Live cells: a run keeps its state when the PostgreSQL state server closes its sessions, and stops when the server falls silent.

use crate::common::need::{PostgresState, needs_source};
use crate::common::*;
use crate::property_no_debris_after_stop::{Src, delivered_ids};
use crate::property_no_debris_after_stop_axes::Shape;
use rivet::config::SourceType;
use std::time::{Duration, Instant};

const MANY_PARTS: &str = "max_file_size: 200B";

/// The environment of a run that keeps its state at `url` and stands still before each part it commits.
fn held_at_each_part(url: &str) -> [(&str, &str); 3] {
    [
        ("RIVET_STATE_URL", url),
        ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
        ("RIVET_TEST_BLOCK_MS", "1500"),
    ]
}

/// The status of every run the state `db` holds, oldest first.
fn run_statuses(db: &ScratchStateDb) -> Vec<String> {
    db.client()
        .query("SELECT status FROM run_status ORDER BY started_at", &[])
        .expect("run_status")
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// The first run of the export, its state sessions ended once by the server while it holds a part, delivers the source, records its end, and the next run goes on from it. Fix cell of #2114.
fn a_run_whose_state_sessions_are_ended_records_its_end(kind: SourceType) {
    needs_source::<PostgresState>(kind);
    let src = Src::of(kind);
    let shapes: &[Shape] = match src {
        Src::Sql(_) => &[Shape::Full, Shape::Incremental],
        Src::Mongo => &[Shape::MongoFull],
    };
    for &shape in shapes {
        let (rig, _table, ids, _guard) = src.seed();
        let rig = src.staged(rig, shape, &[MANY_PARTS]);
        let db = ScratchStateDb::new("state_session");
        let url = db.url();
        let mut live = rig.spawn_mid_run(&held_at_each_part(&url), |r| r.has_a_part());
        db.cut_off();
        db.let_in();
        let status = std::process::Child::wait(&mut live).expect("reap the run");
        let said = live.reaped_beside_a_delivery(status);
        assert!(
            status.success(),
            "{shape:?}: {}",
            String::from_utf8_lossy(&said.stderr)
        );
        assert_eq!(run_statuses(&db), ["success"], "{shape:?}: the run's end");
        let mut delivered = delivered_ids(&rig, src, &ids);
        delivered.sort_unstable();
        let mut expected = ids.clone();
        expected.sort_unstable();
        assert_eq!(delivered, expected, "{shape:?}: the ids delivered");

        let next = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
        assert!(
            next.status.success(),
            "{shape:?}: the next run\n{}",
            String::from_utf8_lossy(&next.stderr)
        );
    }
}

/// A run whose state server keeps its connections and answers nothing stops as retryable, publishes nothing, and delivers once the server answers again. Fix cell of #2114.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_server_falls_silent_stops_and_runs_again() {
    needs_source::<PostgresState>(SourceType::Postgres);
    let src = Src::of(SourceType::Postgres);
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, Shape::Incremental, &[MANY_PARTS]);
    let db = ScratchStateDb::new("state_silent");
    let front = TcpForward::start(([127, 0, 0, 1], 5433).into());
    let url = front.respell(&db.url());
    let mut live = rig.spawn_mid_run(&held_at_each_part(&url), |r| r.has_a_part());
    front.hold_answers_after(0);
    let silent = Instant::now();
    let status = std::process::Child::wait(&mut live).expect("reap the run");
    let took = silent.elapsed();
    let said = live.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    front.let_answers_through();
    assert_eq!(
        status.code(),
        Some(2),
        "a silent state is retryable:\n{said}"
    );
    assert!(
        took < Duration::from_secs(400),
        "the run waited {took:?} for a silent state"
    );
    assert!(
        !rig.out_dir().join("manifest.json").exists(),
        "a run without its state published a manifest"
    );
    std::thread::sleep(Duration::from_secs(31));
    let next = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
    assert!(
        next.status.success(),
        "the run after the silence:\n{}",
        String::from_utf8_lossy(&next.stderr)
    );
    let mut delivered = delivered_ids(&rig, src, &ids);
    delivered.sort_unstable();
    let mut expected = ids.clone();
    expected.sort_unstable();
    assert_eq!(delivered, expected, "the ids delivered");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_sessions_are_ended_records_its_end_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_state_sessions_are_ended_records_its_end(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_sessions_are_ended_records_its_end_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_state_sessions_are_ended_records_its_end(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_sessions_are_ended_records_its_end_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_state_sessions_are_ended_records_its_end(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_sessions_are_ended_records_its_end_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_state_sessions_are_ended_records_its_end(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_state_sessions_are_ended_records_its_end_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_whose_state_sessions_are_ended_records_its_end(SourceType::Mongo)
}

// @generated end
