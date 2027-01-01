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

/// The first run of the export, its state sessions ended once by the server while it holds a part, delivers the source, records its end, and the next run goes on from it. Fix cell of #2119.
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
        let held = rig.held_still(live.id(), &url);
        db.cut_off();
        db.let_in();
        drop(held);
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

/// A run whose state server keeps its connections and answers nothing stops as retryable, publishes nothing, and delivers once the server answers again. Fix cell of #2119.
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
    let status = loop {
        if let Some(status) = std::process::Child::try_wait(&mut live).expect("try_wait") {
            break status;
        }
        if silent.elapsed() > Duration::from_secs(400) {
            live.kill().expect("end the run");
            panic!("the run still waits for a silent state after 400 s");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let said = live.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    front.let_answers_through();
    assert_eq!(
        status.code(),
        Some(2),
        "a silent state is retryable:\n{said}"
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

/// A chunk claim that is open holds the row of its chunk alone: with the row of the run held beside it, the workers of a parallel run still claim every chunk. Fix cell of #2146.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_workers_of_a_parallel_run_claim_past_a_held_run_row() {
    needs_source::<PostgresState>(SourceType::Postgres);
    let (table, _guard) = SqlEngine::Pg.create("claim_held", "id BIGINT PRIMARY KEY, v INT");
    SqlEngine::Pg.insert_rows(&table, "id, v", 1..=80, |i| format!("({i}, {i})"));
    let lines = [
        "chunk_column: id",
        "chunk_size: 10",
        "chunk_checkpoint: true",
        "parallel: 2",
    ];
    let rig = SqlEngine::Pg.staged(Rig::pg_batch(&table), "chunked", &lines);
    let db = ScratchStateDb::new("claim_held");
    let url = db.url();
    let mut live = rig.spawn_mid_run(&held_at_each_part(&url), |r| r.has_a_part());
    let still = rig.held_still(live.id(), &url);
    let mut other = db.client();
    let mut open = other.transaction().expect("begin");
    let held = open
        .query("SELECT run_id FROM chunk_run FOR UPDATE", &[])
        .expect("hold the row of the run");
    assert_eq!(held.len(), 1, "one chunked run");
    drop(still);
    let left = || -> i64 {
        db.client()
            .query_one(
                "SELECT count(*) FROM chunk_task WHERE status <> 'completed'",
                &[],
            )
            .expect("chunk_task")
            .get(0)
    };
    let since = Instant::now();
    while left() > 0 && since.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(100));
    }
    let unclaimed = left();
    open.rollback().expect("let the row go");
    let status = std::process::Child::wait(&mut live).expect("reap the run");
    let said = live.reaped_beside_a_delivery(status);
    assert_eq!(
        unclaimed,
        0,
        "chunks nobody did while the row was held: {}",
        String::from_utf8_lossy(&said.stderr)
    );
    assert!(status.success());
    assert_eq!(total_parquet_rows(&rig.out_dir()), 80);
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
