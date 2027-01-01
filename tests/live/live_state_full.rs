//! Live cells: a state database that takes no more writes stops the run by its exit, and the next run delivers once it takes them again.

use crate::common::need::{PostgresState, needs_source};
use crate::common::*;
use crate::property_no_debris_after_stop::{Src, delivered_ids};
use crate::property_no_debris_after_stop_axes::Shape;
use rivet::config::SourceType;

const SOME_PARTS: &str = "max_file_size: 1KB";

/// The ids `rig` delivered, each once.
fn ids_at_the_destination(rig: &Rig, src: Src, ids: &[i64]) -> Vec<i64> {
    let mut delivered = delivered_ids(rig, src, ids);
    delivered.sort_unstable();
    delivered.dedup();
    delivered
}

/// The disk of the PostgreSQL state fills once the run has a part: every mode stops with exit 2, and with room again the next run delivers the source.
fn a_full_state_disk_stops_the_run_as_retryable(kind: SourceType) {
    needs_source::<PostgresState>(kind);
    let src = Src::of(kind);
    let shapes: &[(Shape, &str)] = match src {
        Src::Sql(_) => &[
            (Shape::Full, "RIVET_STATE_BACKEND_FAILED"),
            (Shape::Incremental, "RIVET_STATE_CURSOR_NOT_STORED"),
            (Shape::Range, "RIVET_STATE_BACKEND_FAILED"),
        ],
        Src::Mongo => &[(Shape::MongoFull, "RIVET_STATE_BACKEND_FAILED")],
    };
    for &(shape, code) in shapes {
        let (rig, _table, ids, _guard) = src.seed();
        let lines: &[&str] = if shape == Shape::Range {
            &[]
        } else {
            &[SOME_PARTS]
        };
        let rig = src.staged(rig, shape, lines);
        let db = ScratchStateDb::new("state_full");
        let url = db.url();
        let held = [
            ("RIVET_STATE_URL", url.as_str()),
            ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
            ("RIVET_TEST_BLOCK_MS", "1500"),
        ];
        let mut live = rig.spawn_mid_run(&held, |r| r.has_a_part());
        let held = rig.held_still(live.id(), &url);
        db.fill_up();
        drop(held);
        let status = std::process::Child::wait(&mut live).expect("reap the run");
        let out = live.reaped_beside_a_delivery(status);
        assert_refused(&out, Refused::by_code(code, 2));

        db.free_up();
        let next = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
        assert!(
            next.status.success(),
            "{shape:?}: the next run\n{}",
            String::from_utf8_lossy(&next.stderr)
        );
        let mut expected = ids.clone();
        expected.sort_unstable();
        let delivered = ids_at_the_destination(&rig, src, &ids);
        assert_eq!(delivered, expected, "{shape:?}: the ids delivered");
    }
}

/// A run whose state does not take the row of its end delivers the source and still does not exit 0; the next one does.
fn a_run_whose_end_is_not_stored_does_not_exit_zero(kind: SourceType) {
    needs_source::<()>(kind);
    let src = Src::of(kind);
    let (rig, _table, ids, _guard) = src.seed();
    let shape = match src {
        Src::Sql(_) => Shape::Full,
        Src::Mongo => Shape::MongoFull,
    };
    let rig = src.staged(rig, shape, &[]).a_failed_run_may_leave(
        &[Leftover::DeliveredRun],
        "the run delivered; only its end is not in the state",
    );
    let made = rig.cli(&["state", "show"]);
    assert!(made.status.success(), "the state is made: {made:?}");
    let db = rig.state_db(&[]);
    db.refuse_the_end_of_runs();
    let out = rig.run();
    assert_refused(&out, Refused::by_code("RIVET_STATE_BACKEND_FAILED", 1));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("did not store its end"), "{said}");
    let mut expected = ids.clone();
    expected.sort_unstable();
    assert_eq!(ids_at_the_destination(&rig, src, &ids), expected);
    db.take_the_end_of_runs();
    rig.run_ok();
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_state_disk_stops_the_run_as_retryable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_state_disk_stops_the_run_as_retryable(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_state_disk_stops_the_run_as_retryable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_state_disk_stops_the_run_as_retryable(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_state_disk_stops_the_run_as_retryable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_state_disk_stops_the_run_as_retryable(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_state_disk_stops_the_run_as_retryable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_state_disk_stops_the_run_as_retryable(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_state_disk_stops_the_run_as_retryable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_state_disk_stops_the_run_as_retryable(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_end_is_not_stored_does_not_exit_zero_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_whose_end_is_not_stored_does_not_exit_zero(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_end_is_not_stored_does_not_exit_zero_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_whose_end_is_not_stored_does_not_exit_zero(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_end_is_not_stored_does_not_exit_zero_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_whose_end_is_not_stored_does_not_exit_zero(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_end_is_not_stored_does_not_exit_zero_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_whose_end_is_not_stored_does_not_exit_zero(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_whose_end_is_not_stored_does_not_exit_zero_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_whose_end_is_not_stored_does_not_exit_zero(SourceType::Mongo)
}

// @generated end
