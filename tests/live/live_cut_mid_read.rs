//! A source connection cut while the rows are being read: the retry the type of the driver's error decides, on every engine, through a forwarder that closes the socket after a byte budget.

use crate::common::*;
use rivet::config::SourceType;
use std::time::{Duration, Instant};

const ROWS: i64 = 20_000;
/// Past every handshake and well before the last row.
const CUT_AFTER_BYTES: u64 = 100_000;

/// A full export whose connection is closed mid-read, before a part is written, retries on a fresh one, exits 0 and delivers every row once.
fn a_connection_cut_mid_read_is_retried(kind: SourceType) {
    let source = seeded_full(kind, ROWS);
    let (forward, _) = respelled_source(source.rig.cdc_source_url());
    let mut rig = source.rig;
    if kind == SourceType::Mongo {
        rig = rig.mongo("page_size: 20000");
    }
    let rig = rig
        .source_url_through(&forward)
        .export_line("tuning: { max_retries: 3, retry_backoff_ms: 3000 }");
    forward.cut_after(CUT_AFTER_BYTES);
    let mut run = rig.spawn_args_env(&[], &[]);
    let deadline = Instant::now() + Duration::from_secs(120);
    while !run.stderr_so_far().contains("retry 1/")
        && run.try_wait().expect("poll the run").is_none()
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(25));
    }
    forward.lift();
    let out = run.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the cut must be retried:\n{said}");
    assert!(said.contains("retry 1/"), "the read was never cut:\n{said}");
    duckdb_assert_rows_and_distinct(rig.duckdb_dir(), source.key, ROWS, ROWS, "after the retry");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_connection_cut_mid_read_is_retried_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_connection_cut_mid_read_is_retried(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_connection_cut_mid_read_is_retried_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_connection_cut_mid_read_is_retried(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_connection_cut_mid_read_is_retried_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_connection_cut_mid_read_is_retried(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_connection_cut_mid_read_is_retried_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_connection_cut_mid_read_is_retried(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_connection_cut_mid_read_is_retried_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_connection_cut_mid_read_is_retried(SourceType::Mongo)
}

// @generated end
