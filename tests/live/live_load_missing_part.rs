//! `rivet load` over a run whose manifest names a part the destination no longer holds refuses before it writes, and the warehouse keeps what it served (docs/guarantee-matrix.yaml, `load_refuses_a_run_with_a_missing_part`).

use super::live_resume_then_load::{ROWS, Seeded, parquet_objects, seed_mysql, seed_postgres};
use crate::common::*;

/// The refusal every load over a missing part raises.
const REFUSAL: Refused<'static> = Refused::by_code("RIVET_LOAD_RUN_NOT_LOADABLE", 5);

/// `(id, id * 10 + shift)` for ids `1..=ROWS`.
fn rows(shift: i64) -> Vec<(i64, i64)> {
    (1..=ROWS).map(|i| (i, i * 10 + shift)).collect()
}

/// The part paths the destination's `manifest.json` names.
fn manifest_parts(rig: &Rig) -> Vec<String> {
    let (bucket, prefix) = rig.fake_gcs_destination();
    let pulled = tempfile::tempdir().expect("tempdir");
    gcs_pull_prefix(FAKE_GCS_ENDPOINT, &bucket, &prefix, None, pulled.path());
    let body = std::fs::read_to_string(pulled.path().join("manifest.json")).expect("manifest.json");
    let manifest: serde_json::Value = serde_json::from_str(&body).expect("manifest json");
    manifest["parts"]
        .as_array()
        .expect("manifest parts")
        .iter()
        .map(|p| p["path"].as_str().expect("part path").to_string())
        .collect()
}

/// Remove `part` from the rig's fake-gcs destination.
fn lose(rig: &Rig, part: &str) {
    let (bucket, prefix) = rig.fake_gcs_destination();
    assert_eq!(
        fake_gcs_delete_prefix(&bucket, &format!("{prefix}{part}")),
        1,
        "the part {part} must be at the destination before it is lost"
    );
}

/// Full run, load, a changed source, a second full run, one of its parts lost: the load refuses, the table serves the first load, and a re-export then a load serves the second.
fn full_load_over_a_missing_part(e: SqlEngine, seed: fn() -> Seeded) {
    e.alive();
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "lmp") else {
        return;
    };
    let (table, _guard) = seed();
    w.adopt(&table);
    let rig = w.shape(
        e.rig(&table)
            .export_line("max_file_size: 128KB")
            .export_line("tuning: {batch_size: 500}"),
        "id",
    );

    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        rows(0),
        "the first load serves the source"
    );

    e.exec(&format!("UPDATE {table} SET v = v + 1"));
    rig.run_ok();
    let parts = manifest_parts(&rig);
    assert!(
        parts.len() >= 4,
        "the cell needs a many-part export: {parts:?}"
    );
    let gone = parts[parts.len() / 2].clone();
    lose(&rig, &gone);
    let held = parquet_objects(&rig);
    let still: Vec<&String> = parts
        .iter()
        .filter(|p| held.iter().any(|h| h.ends_with(p.as_str())))
        .collect();
    assert_eq!(
        still.len() + 1,
        parts.len(),
        "exactly the one part of the manifest is gone: held {held:?}"
    );

    let before = w.fingerprint(&rig, &table);
    let out = rig.load_args_env(&[], &w.load_envs());
    assert_refused(&out, REFUSAL);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        said.contains(&gone),
        "the refusal names the part {gone}:\n{said}"
    );
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused load writes nothing to the warehouse"
    );
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        rows(0),
        "the table keeps serving the previous load"
    );

    rig.run_ok();
    w.load(&rig);
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        rows(1),
        "a re-export then a load serves the changed source"
    );
    rig.empty_fake_gcs_destination();
}

/// Incremental run, load, new rows, a second run, its only part lost: the load refuses, appends nothing, and the table keeps the first load.
fn incremental_load_over_a_missing_part(e: SqlEngine, seed: fn() -> Seeded) {
    e.alive();
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "lmp") else {
        return;
    };
    let (table, _guard) = seed();
    w.adopt(&table);
    let rig = w.shape(
        e.rig(&table)
            .mode("incremental")
            .export_line("cursor_column: id")
            .export_line("max_file_size: 128KB")
            .export_line("tuning: {batch_size: 500}"),
        "id",
    );

    rig.run_ok();
    w.load(&rig);
    assert_eq!(w.pairs(&rig, &table, "id", "v", false, false), rows(0));

    e.exec(&format!(
        "INSERT INTO {table} (id, v, p) VALUES ({}, 1, 'x'), ({}, 2, 'y')",
        ROWS + 1,
        ROWS + 2
    ));
    rig.run_ok();
    let parts = manifest_parts(&rig);
    assert_eq!(
        parts.len(),
        1,
        "the second run holds the two new rows: {parts:?}"
    );
    lose(&rig, &parts[0]);

    let before = w.fingerprint(&rig, &table);
    let out = rig.load_args_env(&[], &w.load_envs());
    assert_refused(&out, REFUSAL);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        said.contains(&parts[0]),
        "the refusal names the part {}:\n{said}",
        parts[0]
    );
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused append loads nothing"
    );
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        rows(0),
        "the table keeps the rows of the first load"
    );
    rig.empty_fake_gcs_destination();
}

#[test]
#[ignore = "live: requires docker compose postgres clickhouse fake-gcs"]
fn a_full_load_over_a_missing_part_refuses_and_keeps_the_table_postgres() {
    full_load_over_a_missing_part(SqlEngine::Pg, seed_postgres);
}

#[test]
#[ignore = "live: requires docker compose mysql clickhouse fake-gcs"]
fn a_full_load_over_a_missing_part_refuses_and_keeps_the_table_mysql() {
    full_load_over_a_missing_part(SqlEngine::Mysql, seed_mysql);
}

#[test]
#[ignore = "live: requires docker compose postgres clickhouse fake-gcs"]
fn an_incremental_load_over_a_missing_part_refuses_and_appends_nothing_postgres() {
    incremental_load_over_a_missing_part(SqlEngine::Pg, seed_postgres);
}

#[test]
#[ignore = "live: requires docker compose mysql clickhouse fake-gcs"]
fn an_incremental_load_over_a_missing_part_refuses_and_appends_nothing_mysql() {
    incremental_load_over_a_missing_part(SqlEngine::Mysql, seed_mysql);
}
