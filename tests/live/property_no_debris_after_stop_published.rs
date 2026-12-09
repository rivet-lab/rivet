//! Live cells: a part a published manifest names survives the next run, whatever the state recorded about the run that wrote it.

use crate::common::*;
use crate::property_no_debris_after_stop::{Src, delivered_ids};
use crate::property_no_debris_after_stop_axes as axes;
use std::path::Path;

const MANY_PARTS: &str = "max_file_size: 200B";

/// The part files under `dir`, by name.
fn part_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("the destination")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    names.sort();
    names
}

/// The part paths `manifest.json` under `dir` names.
fn manifest_names(dir: &Path) -> Vec<String> {
    let bytes = std::fs::read(dir.join("manifest.json")).expect("manifest.json");
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).expect("manifest.json parses");
    manifest["parts"]
        .as_array()
        .expect("manifest parts")
        .iter()
        .map(|p| p["path"].as_str().expect("part path").to_string())
        .collect()
}

/// Every part the manifest names is a file of the destination, and the files hold every source id once.
fn assert_whole(rig: &Rig, src: Src, ids: &[i64], when: &str) {
    let out = rig.out_dir();
    let named = manifest_names(&out);
    let held = part_names(&out);
    let missing: Vec<&String> = named.iter().filter(|n| !held.contains(n)).collect();
    assert!(
        missing.is_empty(),
        "{when}: manifest.json names {missing:?}, absent from {held:?}"
    );
    let mut delivered = delivered_ids(rig, src, ids);
    delivered.sort_unstable();
    let mut expected = ids.to_vec();
    expected.sort_unstable();
    assert_eq!(delivered, expected, "{when}: the ids the destination holds");
}

/// A run that finished and published, whose status row was left `running`, keeps every part when the next run starts and stops.
fn a_finished_run_recorded_running_keeps_its_parts(src: Src) {
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    rig.run_ok();
    let out = rig.out_dir();
    let delivered = part_names(&out);
    assert!(delivered.len() > 1, "fixture: one part only: {delivered:?}");
    assert_whole(&rig, src, &ids, "after the first run");

    let stamped = stamp_runs_running(&rig.config_path(), rig.export_name());
    assert_eq!(stamped, 1, "fixture: one run row");

    let next = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_source_read")]);
    assert!(
        !next.status.success(),
        "the second run must stop at its fault"
    );
    assert_eq!(
        part_names(&out),
        delivered,
        "the second run removed or added a part"
    );
    assert_whole(&rig, src, &ids, "after the second run");
}

/// A run stalled past its lease TTL while another run took the export over refuses to publish, and the manifest left names only parts that exist.
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(src: Src) {
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let db = ScratchStateDb::new("run_lease_lost");
    let url = db.url();
    let a_env = [
        ("RIVET_STATE_URL", url.as_str()),
        ("RIVET_STATE_LEASE_TTL_S", "3"),
        ("RIVET_TEST_BLOCK_AT", "before_commit_rename"),
        ("RIVET_TEST_BLOCK_MS", "1500"),
    ];
    let mut a = rig.spawn_mid_run(&a_env, |r| r.has_a_part());
    let held = Held::stop(a.id());
    std::thread::sleep(std::time::Duration::from_secs(8));
    let b = rig.run_args_env(&[], &[("RIVET_STATE_URL", url.as_str())]);
    assert!(
        b.status.success(),
        "the run that took the export over must succeed:\n{}",
        String::from_utf8_lossy(&b.stderr)
    );
    drop(held);
    let status = std::process::Child::wait(&mut a).expect("reap the stalled run");
    let said = a.reaped_beside_a_delivery(status);
    let said = String::from_utf8_lossy(&said.stderr).into_owned();
    assert_eq!(
        status.code(),
        Some(2),
        "the stalled run must stop as busy:\n{said}"
    );
    assert!(
        said.contains("RIVET_STATE_RUN_LEASE_LOST"),
        "the stalled run must name its refusal:\n{said}"
    );
    assert_whole(&rig, src, &ids, "after the stalled run resumed");
}

/// The parts `manifest.json` names hold the source once: ids where the parts carry the source id column, the row count where they do not (Mongo's `_id` is not an integer).
fn assert_named_hold_the_source(dir: &Path, src: Src, ids: &[i64]) {
    let named = manifest_names(dir);
    match src {
        Src::Sql(_) => {
            let mut got: Vec<i64> = named
                .iter()
                .flat_map(|n| parquet_ids(&dir.join(n)))
                .collect();
            got.sort_unstable();
            let mut want = ids.to_vec();
            want.sort_unstable();
            assert_eq!(got, want, "the ids the manifest names, against the source");
        }
        Src::Mongo => {
            let rows: usize = named.iter().map(|n| parquet_rows(&dir.join(n))).sum();
            assert_eq!(
                rows,
                ids.len(),
                "the rows the manifest names, against the source"
            );
        }
    }
}

/// A killed run recorded by a release that does not stop on a lost lease keeps its parts, and the next run's manifest holds every row once.
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts(src: Src) {
    src.alive();
    let (rig, _table, ids, _guard) = src.seed();
    let rig = src.staged(rig, axes::Shape::Full, &[MANY_PARTS]);
    let dead = rig.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", "after_file_write")]);
    assert!(
        !dead.status.success(),
        "fixture: the first run must stop at its fault"
    );
    let out = rig.out_dir();
    let left = part_names(&out);
    assert!(!left.is_empty(), "fixture: the killed run left no part");
    let stamped = stamp_runs_without_the_lease_stop_mark(&rig.config_path(), rig.export_name());
    assert_eq!(stamped, 1, "fixture: one run row");

    let next = rig.run_args_env(&[], &[]);
    let said = String::from_utf8_lossy(&next.stderr).into_owned();
    assert!(next.status.success(), "the next run must succeed:\n{said}");
    let held = part_names(&out);
    let gone: Vec<&String> = left.iter().filter(|n| !held.contains(n)).collect();
    assert!(
        gone.is_empty(),
        "a run without the lease stop mark lost parts {gone:?}:\n{said}"
    );
    assert!(
        said.contains("does not stop on a lost lease"),
        "the next run must warn that it kept the parts:\n{said}"
    );
    let named = manifest_names(&out);
    assert!(
        named.iter().all(|n| held.contains(n)),
        "manifest.json names {named:?}, absent from {held:?}"
    );
    assert_named_hold_the_source(&out, src, &ids);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_finished_run_recorded_running_keeps_its_parts_postgres() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Pg));
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_finished_run_recorded_running_keeps_its_parts_mysql() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Mysql));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_finished_run_recorded_running_keeps_its_parts_mssql() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Mssql));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_finished_run_recorded_running_keeps_its_parts_oracle() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Sql(SqlEngine::Oracle));
}

#[test]
#[ignore = "live: requires docker compose mongo"]
fn a_finished_run_recorded_running_keeps_its_parts_mongo() {
    a_finished_run_recorded_running_keeps_its_parts(Src::Mongo);
}

#[test]
#[ignore = "live: requires docker compose postgres and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_postgres() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Pg,
    ));
}

#[test]
#[ignore = "live: requires docker compose mysql and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mysql() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Mysql,
    ));
}

#[test]
#[ignore = "live: requires docker compose mssql and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mssql() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Mssql,
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_oracle() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Sql(
        SqlEngine::Oracle,
    ));
}

#[test]
#[ignore = "live: requires docker compose mongo and postgres-state"]
fn a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole_mongo() {
    a_run_that_lost_its_lease_publishes_nothing_and_keeps_the_manifest_whole(Src::Mongo);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_postgres() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Pg));
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mysql() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Mysql));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mssql() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Mssql));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_oracle() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Sql(SqlEngine::Oracle));
}

#[test]
#[ignore = "live: requires docker compose mongo"]
fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_mongo() {
    a_dead_run_without_the_lease_stop_mark_keeps_its_parts(Src::Mongo);
}
