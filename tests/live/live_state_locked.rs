//! Live cells: a SQLite state file another program holds past rivet's wait stops the run as retryable, and the same command passes once the file is free.

use crate::common::*;
use crate::live_sabotage::not_sqlite_state;
use rivet::config::SourceType;

/// Hold the write lock of `rig`'s SQLite state until the connection is dropped.
fn hold(rig: &Rig) -> rusqlite::Connection {
    let file = rig.config_path().with_file_name(".rivet_state.db");
    let held = rusqlite::Connection::open(file).expect("the rig's state");
    held.busy_timeout(std::time::Duration::from_secs(60))
        .expect("wait for the run");
    held.execute_batch("BEGIN IMMEDIATE")
        .expect("take the lock");
    held
}

/// The sabotage row `takeaway_state_file_held_by_another_program` on the source `kind`: `rivet run` and `rivet state reset` give up as retryable, and pass once the file is free.
fn a_held_state_file_stops_the_run_as_retryable(kind: SourceType) {
    let seeded = seeded_full(kind, 200);
    if not_sqlite_state("the lock of a SQLite state file") {
        return;
    }
    let rig = &seeded.rig;
    rig.run_ok();
    let export = rig.export_name().to_string();
    let reset = ["state", "reset", "--export", export.as_str()];
    let held = hold(rig);
    for out in [rig.run(), rig.cli(&reset)] {
        assert_refused(&out, Refused::by_code("RIVET_STATE_BACKEND_FAILED", 2));
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            said.contains("another program held the SQLite state"),
            "{said}"
        );
    }
    drop(held);
    let after = rig.cli(&reset);
    assert!(
        after.status.success(),
        "{}",
        String::from_utf8_lossy(&after.stderr)
    );
    rig.run_ok();
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_held_state_file_stops_the_run_as_retryable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_held_state_file_stops_the_run_as_retryable(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_held_state_file_stops_the_run_as_retryable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_held_state_file_stops_the_run_as_retryable(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_held_state_file_stops_the_run_as_retryable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_held_state_file_stops_the_run_as_retryable(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_held_state_file_stops_the_run_as_retryable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_held_state_file_stops_the_run_as_retryable(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_held_state_file_stops_the_run_as_retryable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_held_state_file_stops_the_run_as_retryable(SourceType::Mongo)
}

// @generated end
