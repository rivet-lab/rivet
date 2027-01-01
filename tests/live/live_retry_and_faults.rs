//! Runtime retry behaviour and network faults on the source link, through Toxiproxy.
//!
//! One body per fault, called with the engine as a value: the stand registry gives PostgreSQL, MySQL and MongoDB a
//! `fronts` route. The bodies take their route from `ensure_toxi_front_of`, which creates it on demand, enables it and
//! clears leftover toxics, so the suite is resilient to interleaved reruns.
//!
//! The retryable-read command codes of MongoDB (replica-set failover) are server errors, which a network proxy cannot induce.

use std::time::Duration;

use crate::common::need::{Alone, DuckDb, Postgres, Toxiproxy, needs, needs_source};
use crate::common::*;
use rivet::config::SourceType;

const TOXIC_MS: u64 = 50;

/// The keys a seed wrote into the column `.0`.
type Keys = (&'static str, std::ops::Range<i64>);

/// A full export of a fresh `rows`-row table of `kind` that reads through `front`, its keys and the table's guard.
fn read_through(
    kind: SourceType,
    front: &Front,
    rows: i64,
    max_retries: u32,
) -> (Rig, Keys, Box<dyn std::any::Any>) {
    let retries = format!("tuning: {{ max_retries: {max_retries} }}");
    if kind == SourceType::Mongo {
        let db = unique_name("rt_fault");
        let mongo = MongoTest::connect(27017, &db);
        mongo.seed_int_id("t", rows);
        let rig = Rig::mongo_batch("t")
            .source_url(&mongo_toxi_url(front, &db))
            .mongo("page_size: 2000")
            .export_line(&retries);
        return (rig, ("_id", 1..rows + 1), Box::new(mongo));
    }
    let e = sql(kind);
    let (table, guard) = e.numeric_table(rows);
    let rig = e
        .rig(&table)
        .source_url(front.url())
        .query(&format!("SELECT id FROM {table}"))
        .mode("full")
        .export_line(&retries);
    (rig, ("id", 0..rows), guard)
}

/// Every seeded key lies under the rig's output exactly once, read by DuckDB.
fn every_key_landed_once(rig: &Rig, (column, keys): Keys) {
    let rows = keys.end - keys.start;
    let distinct = duckdb_dir_parquet_distinct_strings(&rig.out_dir(), column);
    assert!(
        distinct == keys.map(|k| k.to_string()).collect(),
        "the delivered keys must be the {rows} seeded ones; got {}",
        distinct.len()
    );
    let total = duckdb_total_parquet_rows(&rig.out_dir());
    assert_eq!(i64::try_from(total).unwrap(), rows, "no key may land twice");
}

/// The outcome the run of `rig` recorded.
fn recorded(rig: &Rig) -> RunOutcome {
    recorded_run_outcome(&rig.config_path(), rig.export_name()).expect("the run's metrics row")
}

/// The proxy without a toxic changes nothing: every row lands and no retry is spent. The negative control of the faults below.
fn a_route_without_a_toxic_delivers_every_row(kind: SourceType) {
    let (_duckdb, toxi) = needs_source::<(DuckDb, Alone<Toxiproxy>)>(kind);
    let front = ensure_toxi_front_of(&toxi, kind);
    let (rig, keys, _guard) = read_through(kind, &front, 5, 0);
    rig.run_ok();
    every_key_landed_once(&rig, keys);
}

/// A slow link slows the run, costs no retry and loses no row.
fn a_slow_link_costs_no_retry_and_no_row(kind: SourceType) {
    let (_duckdb, toxi) = needs_source::<(DuckDb, Alone<Toxiproxy>)>(kind);
    let front = ensure_toxi_front_of(&toxi, kind);
    let (rig, keys, _guard) = read_through(kind, &front, 8000, 2);
    toxi_add_latency(&front, TOXIC_MS);
    let t0 = std::time::Instant::now();
    rig.run_ok();
    let took = t0.elapsed();
    toxi_reset_toxics(&front);
    assert!(
        took >= Duration::from_millis(3 * TOXIC_MS),
        "the {TOXIC_MS} ms toxic must have slowed at least three sequential round trips; took {took:?}"
    );
    let ran = recorded(&rig);
    assert_eq!(ran.retries, 0, "latency must not cost a retry: {ran:?}");
    every_key_landed_once(&rig, keys);
}

/// A closed route with `max_retries: 0` fails the run, which records a lost connection that says `said`, no retry and no part.
fn a_closed_route_fails_the_run_and_is_recorded(kind: SourceType, said: &[&str]) {
    let (_duckdb, toxi) = needs_source::<(DuckDb, Alone<Toxiproxy>)>(kind);
    let front = ensure_toxi_front_of(&toxi, kind);
    let (rig, _keys, _guard) = read_through(kind, &front, 5, 0);
    toxi_disable(&front);
    rig.run_expect_fail();
    toxi_enable(&front);
    let failed = assert_recorded_failure(&rig.config_path(), rig.export_name(), said);
    assert_eq!(
        failed.retries, 0,
        "max_retries 0 is not retried: {failed:?}"
    );
    assert_eq!(
        failed.error_class.as_deref(),
        Some("connection"),
        "{failed:?}"
    );
    assert!(files_with_extension(&rig.out_dir(), "parquet").is_empty());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn clean_postgres_via_toxi_works_as_a_baseline_and_exports_successfully() {
    a_route_without_a_toxic_delivers_every_row(SourceType::Postgres);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_clean_via_toxi_works_as_a_baseline_and_exports_successfully() {
    a_route_without_a_toxic_delivers_every_row(SourceType::Mysql);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn export_survives_transient_latency_added_via_toxiproxy() {
    a_slow_link_costs_no_retry_and_no_row(SourceType::Postgres);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_export_survives_transient_latency_added_via_toxiproxy() {
    a_slow_link_costs_no_retry_and_no_row(SourceType::Mysql);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_export_survives_transient_latency_added_via_toxiproxy() {
    a_slow_link_costs_no_retry_and_no_row(SourceType::Mongo);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn export_fails_cleanly_when_toxiproxy_is_disabled_before_run() {
    a_closed_route_fails_the_run_and_is_recorded(SourceType::Postgres, &["CONNECT_FAILED"]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_export_fails_cleanly_when_toxiproxy_is_disabled_before_run() {
    a_closed_route_fails_the_run_and_is_recorded(SourceType::Mysql, &["CONNECT_FAILED"]);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_export_fails_cleanly_when_proxy_is_disabled_before_run() {
    a_closed_route_fails_the_run_and_is_recorded(
        SourceType::Mongo,
        &["no answer from", "server selection timeout"],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn export_recovers_after_mid_stream_connection_reset_with_retries() {
    let (pg, _duckdb, toxi) = needs::<(Postgres, DuckDb, Alone<Toxiproxy>)>();
    let front = ensure_toxi_front(&toxi, &pg);

    let table = seed_pg_numeric_table(50);
    let export_name = unique_name("qa42_midstream");
    let (out_host, out_container) = duckdb_shared_workdir("qa42_midstream_oracle");
    let rig = Rig::pg_batch(&export_name)
        .source_url(front.url())
        .query(&format!(
            r#"SELECT id FROM {table_name}"#,
            table_name = table.name()
        ))
        .mode("full")
        .export_line("tuning:")
        .export_line("  max_retries: 3")
        .dest_path(out_host.clone());

    let marker = std::env::temp_dir().join(format!("rivet-{export_name}.paused"));
    let _ = std::fs::remove_file(&marker);
    let marker_env = marker.to_string_lossy().into_owned();
    let mut run = rig.spawn_args_env(
        &["--export", &export_name],
        &[
            ("RIVET_TEST_PAUSE_AT", "pg_after_snapshot_open:2000"),
            ("RIVET_TEST_PAUSE_MARKER", &marker_env),
        ],
    );
    let reset = reset_peer_until(&front, &marker, || {
        run.stderr_so_far().contains("retry 2/") || matches!(run.try_wait(), Ok(Some(_)))
    });
    let out_run = run.wait_with_output().expect("reap the run");
    let _ = std::fs::remove_file(&marker);

    assert!(
        reset,
        "the run never paused after its snapshot: nothing was cut"
    );
    assert!(
        out_run.status.success(),
        "export must recover after a mid-stream reset and a refused reconnect; stderr:\n{}",
        String::from_utf8_lossy(&out_run.stderr),
    );
    let ran =
        recorded_run_outcome(&rig.config_path(), &export_name).expect("the run's metrics row");
    assert!(
        ran.status == "success" && ran.retries >= 2,
        "the run must have retried the cut and the refused reconnect; recorded: {ran:?}"
    );
    let files = files_with_extension(&out_host, "parquet");
    assert_eq!(files.len(), 1, "one part expected; got {files:?}");
    duckdb_assert_complete(
        &out_container,
        "id",
        50,
        "a retry across a mid-stream reset",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mongo_export_recovers_after_mid_stream_connection_cut_with_retries() {
    let (_duckdb, toxi) = needs_source::<(DuckDb, Alone<Toxiproxy>)>(SourceType::Mongo);
    let front = ensure_toxi_front_of(&toxi, SourceType::Mongo);
    let (rig, keys, _guard) = read_through(SourceType::Mongo, &front, 100_000, 4);
    let out = run_cut_until_retry(&rig, &[], &front, 30_000, 1);
    assert!(
        out.status.success(),
        "a cut before any part is durable must be retried on a fresh connection; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ran = recorded(&rig);
    assert!(
        ran.status == "success" && ran.retries >= 1,
        "the run must have retried the cut; recorded: {ran:?}"
    );
    every_key_landed_once(&rig, keys);
}

/// A statement the server cannot parse is not retried, however many retries are left: the run ends at once and records the server's own words.
fn a_permanent_sql_error_is_not_retried(kind: SourceType) {
    let e = sql(kind);
    e.alive();
    let rig = e
        .rig(&unique_name("qa43_permerr"))
        .query("SELCT 1")
        .mode("full")
        .export_line("tuning: { max_retries: 5 }");
    let t0 = std::time::Instant::now();
    rig.run_expect_fail();
    let took = t0.elapsed();
    assert!(
        took < Duration::from_secs(15),
        "five retries wait over a minute; took {took:?}"
    );
    let said = match kind {
        SourceType::Mysql => "1064",
        SourceType::Mssql => "code: 2812",
        SourceType::Oracle => "ORA-00900",
        SourceType::Postgres | SourceType::Mongo => "syntax error at or near",
    };
    let failed = assert_recorded_failure(&rig.config_path(), rig.export_name(), &[said]);
    assert_eq!(
        failed.retries, 0,
        "a permanent error is not retried: {failed:?}"
    );
}

const CUT_ROWS: i64 = 100;
const CUT_PAD_BYTES: u32 = 60_000;

/// A connection cut in the middle of a wide row of `kind` is retried, and every row lands whole and once.
fn a_connection_cut_in_the_middle_of_a_row_is_retried(kind: SourceType, wide_text: &str) {
    let (_duckdb, toxi) = needs_source::<(DuckDb, Alone<Toxiproxy>)>(kind);
    let front = ensure_toxi_front_of(&toxi, kind);
    let e = sql(kind);
    let columns = format!("id BIGINT PRIMARY KEY, pad {wide_text} NOT NULL");
    let (table, _guard) = e.create("rivet_qa_cut", &columns);
    e.insert_rows(&table, "id, pad", 1..=CUT_ROWS, |i| {
        format!("({i}, REPEAT('x', {CUT_PAD_BYTES}))")
    });
    let (out_host, out_container) = duckdb_shared_workdir("cut_midrow_oracle");
    let rig = e
        .rig(&table)
        .source_url(front.url())
        .query(&format!("SELECT id, pad FROM {table}"))
        .mode("full")
        .export_line("tuning: { max_retries: 3 }")
        .dest_path(out_host);
    assert_midrow_cut_retried_and_delivered_exactly_once(
        &rig,
        rig.export_name(),
        &front,
        u64::from(CUT_PAD_BYTES * 11 / 2),
        CUT_ROWS,
        usize::try_from(CUT_PAD_BYTES).unwrap(),
        &out_container,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once() {
    a_connection_cut_in_the_middle_of_a_row_is_retried(SourceType::Postgres, "TEXT");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once() {
    a_connection_cut_in_the_middle_of_a_row_is_retried(SourceType::Mysql, "LONGTEXT");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn permanent_sql_error_not_retried_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_permanent_sql_error_is_not_retried(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn permanent_sql_error_not_retried_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_permanent_sql_error_is_not_retried(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn permanent_sql_error_not_retried_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_permanent_sql_error_is_not_retried(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn permanent_sql_error_not_retried_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_permanent_sql_error_is_not_retried(SourceType::Oracle)
}

// @generated end
