//! ADR-0042 step 6: a parallel Mongo keyset export with `source.mongo.resume: true` resumes a crashed run with every `_id` once, opens one driver client per run, and names its own setting in a refusal; run by the built binary against the in-process fake Mongo server.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use mongodb::bson::{Document, doc};

#[path = "../../crates/rivet-source/src/source/mongo/fake_server.rs"]
mod fake_server;

use fake_server::FakeMongo;

#[path = "../common/part_names.rs"]
mod part_names;

#[allow(dead_code)]
#[path = "../common/mongo_hold.rs"]
mod mongo_hold;

/// The documents the fake collection holds: `_id` 1..=DOCS.
const DOCS: i32 = 400;

/// The UUID the fake lists the collection under.
const UUID: [u8; 16] = [7; 16];

/// One cell's fake server, config and destination, kept alive for the cell.
struct Cell {
    _dir: tempfile::TempDir,
    fake: FakeMongo,
    cfg: PathBuf,
    out: PathBuf,
}

/// The workers of the cells' export.
const PARALLEL: usize = 4;

/// The config of a `parallel`-worker export of collection `t` with `resume: true` and `page_size: 25`.
fn config(url: &str, out: &Path, parallel: usize) -> String {
    format!(
        "source:\n  type: mongo\n  url: \"{url}\"\n  mongo: {{ page_size: 25, resume: true }}\nexports:\n  - name: t\n    table: t\n    mode: full\n    parallel: {parallel}\n    format: parquet\n    destination:\n      type: local\n      path: \"{}\"\n",
        out.display()
    )
}

/// A cell whose export runs `parallel` workers.
fn cell_of(parallel: usize) -> Cell {
    let docs: Vec<Document> = (1..=DOCS).map(|i| doc! { "_id": i, "v": i }).collect();
    let fake = FakeMongo::serving(&UUID, docs);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let cfg = dir.path().join("rivet.yaml");
    std::fs::write(&cfg, config(&fake.url("shop"), &out, parallel)).unwrap();
    Cell {
        _dir: dir,
        fake,
        cfg,
        out,
    }
}

/// A `parallel: 4` cell.
fn cell() -> Cell {
    cell_of(PARALLEL)
}

/// `rivet run` of the cell's config with only `envs` among the `RIVET_*` variables, not started.
fn rivet_run(cell: &Cell, envs: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rivet"));
    cmd.args(["run", "--config"]).arg(&cell.cfg);
    for (key, _) in std::env::vars() {
        if key.starts_with("RIVET_") {
            cmd.env_remove(key);
        }
    }
    cmd.envs(envs.iter().copied());
    cmd
}

/// `rivet run` of the cell's config with only `envs` among the `RIVET_*` variables.
fn run(cell: &Cell, envs: &[(&str, &str)]) -> Output {
    rivet_run(cell, envs).output().unwrap()
}

/// The success manifests under `dir`, parsed.
fn success_manifests(dir: &Path) -> Vec<serde_json::Value> {
    let mut manifests = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !(name.starts_with("manifest-") && name.ends_with(".json")) {
            continue;
        }
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(entry.path()).unwrap()).unwrap();
        if manifest["status"].as_str() == Some("success") {
            manifests.push(manifest);
        }
    }
    manifests
}

/// The parts the success manifests under `dir` declare.
fn declared_parts(dir: &Path) -> Vec<PathBuf> {
    let mut parts = BTreeSet::new();
    for manifest in success_manifests(dir) {
        for part in manifest["parts"].as_array().into_iter().flatten() {
            if let Some(path) = part["path"].as_str() {
                parts.insert(dir.join(path));
            }
        }
    }
    parts.into_iter().collect()
}

/// Every `_id` the declared parts hold, in read order.
fn declared_ids(dir: &Path) -> Vec<String> {
    use arrow::array::{Array, StringArray};
    let mut ids = Vec::new();
    for part in declared_parts(dir) {
        let file = std::fs::File::open(&part).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let col = batch
                .column_by_name("_id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone();
            ids.extend((0..col.len()).map(|i| col.value(i).to_string()));
        }
    }
    ids
}

/// The run's output, for a failure message.
fn said(out: &Output) -> String {
    format!(
        "exit {:?}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// Crash a fresh cell's run at `env`=`point`, run it again, and require every `_id` declared exactly once.
fn resumes_after_a_crash_at(env: &str, point: &str) {
    let cell = cell();
    let crashed = run(&cell, &[(env, point)]);
    assert!(
        !crashed.status.success() && said(&crashed).contains("test-hook"),
        "the run must die at {point}, after its config is accepted; {}",
        said(&crashed)
    );
    let resumed = run(&cell, &[]);
    assert!(
        resumed.status.success(),
        "the run after the crash at {point} must succeed; {}",
        said(&resumed)
    );
    let ids = declared_ids(&cell.out);
    let distinct: BTreeSet<&String> = ids.iter().collect();
    let want: BTreeSet<String> = (1..=DOCS).map(|i| i.to_string()).collect();
    assert_eq!(
        (ids.len(), distinct.len()),
        (want.len(), want.len()),
        "after the crash at {point} the manifests must declare every _id once: no loss, no duplicate"
    );
    assert_eq!(
        distinct.into_iter().cloned().collect::<BTreeSet<String>>(),
        want
    );
    assert!(
        cell.fake.shelf.lock().unwrap().finds > 0,
        "the cell read the fake server"
    );
}

/// Whether a `find` reads the first page of range 0: an `_id` upper bound with no lower one.
fn reads_range_zero(find: &Document) -> bool {
    find.get_document("filter")
        .and_then(|f| f.get_document("_id"))
        .is_ok_and(|w| w.contains_key("$lte") && !w.contains_key("$gt"))
}

/// The resumed run re-reads none of range 0, which the crashed run committed before it died.
#[test]
fn a_resumed_run_does_not_read_the_range_the_crash_committed_again() {
    let cell = cell();
    let crashed = run(
        &cell,
        &[("RIVET_TEST_PANIC_AT", "keyset_parallel_range_committed:0")],
    );
    assert!(!crashed.status.success(), "{}", said(&crashed));
    let seen = record_finds(&cell);
    let resumed = run(&cell, &[]);
    assert!(resumed.status.success(), "{}", said(&resumed));
    let finds = seen.lock().unwrap().clone();
    assert!(!finds.is_empty(), "the resumed run read the fake server");
    assert!(
        !finds.iter().any(reads_range_zero),
        "the resumed run read range 0 again: {finds:?}"
    );
    let ids = declared_ids(&cell.out);
    let distinct: BTreeSet<&String> = ids.iter().collect();
    assert_eq!(
        (ids.len(), distinct.len()),
        (
            usize::try_from(DOCS).unwrap(),
            usize::try_from(DOCS).unwrap()
        ),
        "every _id once after the resume"
    );
}

/// A crash right after range 0's checkpoint commit resumes with every `_id` once.
#[test]
fn a_crash_between_committed_ranges_resumes_every_id_once() {
    resumes_after_a_crash_at("RIVET_TEST_PANIC_AT", "keyset_parallel_range_committed:0");
}

/// The callback of `for_each_unit_phase!`: one crash-and-resume cell per `UnitPhase` on the parallel keyset runner over MongoDB.
macro_rules! keyset_parallel_mongo_cells {
    ([] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        /// `UnitPhase` x `BatchRunner::KeysetParallel` on MongoDB with `resume: true`.
        mod keyset_parallel_mongo {
            use super::*;
            $(
                $(#[doc = $doc])*
                #[test]
                fn $hook() {
                    resumes_after_a_crash_at("RIVET_TEST_PANIC_AT", stringify!($hook));
                }
            )+

            /// The cells unfolded here are exactly `UnitPhase::ALL`, and they grade the runner the dispatch takes.
            #[test]
            fn one_cell_per_unit_phase_on_the_keyset_parallel_runner() {
                let hooks = [$(stringify!($hook)),+];
                let phases: Vec<&str> = rivet::pipeline::UnitPhase::ALL.iter().map(|p| p.hook()).collect();
                assert_eq!(hooks.to_vec(), phases);
                assert!(rivet::pipeline::BatchRunner::ALL.contains(&rivet::pipeline::BatchRunner::KeysetParallel));
            }
        }
    };
}

rivet::for_each_unit_phase!(keyset_parallel_mongo_cells);

/// Every `find` the fake server answers from now on, recorded.
fn record_finds(cell: &Cell) -> std::sync::Arc<std::sync::Mutex<Vec<Document>>> {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Document>::new()));
    let record = seen.clone();
    cell.fake.shelf.lock().unwrap().on_find = Some(Box::new(move |_, find| {
        record.lock().unwrap().push(find.clone())
    }));
    seen
}

/// Whether a `find` is one half of an `_id` span probe: no filter, sorted on `_id`, one document.
fn spans_the_ids(find: &Document) -> bool {
    let one = find
        .get("limit")
        .and_then(|l| l.as_i64().or_else(|| l.as_i32().map(i64::from)))
        .is_some_and(|n| n.abs() == 1);
    let unfiltered = find.get_document("filter").map_or(true, Document::is_empty);
    let on_id = find
        .get_document("sort")
        .is_ok_and(|s| s.contains_key("_id"));
    one && unfiltered && on_id
}

/// Connections a run opens besides one per worker: the driver's server monitor and its RTT monitor.
const CONNECTIONS_BESIDES_WORKERS: usize = 2;

/// Sources a run opens besides its range workers, each probing the `_id` span once.
const SOURCES_BESIDES_WORKERS: usize = 3;

/// A `parallel`-worker run opens at most `parallel + 2` connections and probes the `_id` span once per source, however many key ranges it cuts.
fn opens_one_client_per_run(parallel: usize) {
    let cell = cell_of(parallel);
    let seen = record_finds(&cell);
    let out = run(&cell, &[]);
    assert!(out.status.success(), "{}", said(&out));
    let (connections, finds) = {
        let shelf = cell.fake.shelf.lock().unwrap();
        (shelf.accepted, shelf.finds)
    };
    let spans = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|f| spans_the_ids(f))
        .count();
    let parts = declared_parts(&cell.out).len();
    eprintln!(
        "census parallel {parallel}: {connections} connections, {finds} finds, {spans} id-span finds, {parts} part files"
    );
    let bound = parallel + CONNECTIONS_BESIDES_WORKERS;
    assert!(
        connections <= bound,
        "parallel {parallel} opened {connections} connections, more than parallel + {CONNECTIONS_BESIDES_WORKERS} = {bound}: the run opens more than one driver client"
    );
    let sources = parallel + SOURCES_BESIDES_WORKERS;
    assert!(
        spans <= 2 * sources,
        "parallel {parallel} sent {spans} id-span finds, more than one span probe per source of {sources}: the `_id` check scales with the range count"
    );
}

/// A `parallel: 1` run opens at most 3 connections.
#[test]
fn a_parallel_1_run_opens_one_client_per_run() {
    opens_one_client_per_run(1);
}

/// A `parallel: 4` run opens at most 6 connections: one driver client per run, not one per worker.
#[test]
fn a_parallel_4_run_opens_one_client_per_run_not_one_per_worker() {
    opens_one_client_per_run(PARALLEL);
}

/// A parallel run after an unfinished sequential `resume` run is refused with a remedy that names `source.mongo.resume`, not `keyset_incremental`.
#[test]
fn a_parallel_run_after_an_unfinished_sequential_one_names_the_mongo_setting() {
    let cell = cell_of(1);
    let crashed = run(
        &cell,
        &[("RIVET_TEST_PANIC_AT", "keyset_after_data_complete")],
    );
    assert!(!crashed.status.success(), "{}", said(&crashed));
    std::fs::write(
        &cell.cfg,
        config(&cell.fake.url("shop"), &cell.out, PARALLEL),
    )
    .unwrap();
    let refused = run(&cell, &[]);
    let told = said(&refused);
    assert!(!refused.status.success(), "{told}");
    assert!(
        told.contains("RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED"),
        "{told}"
    );
    assert!(
        told.contains("source.mongo.resume") && !told.contains("keyset_incremental"),
        "the remedy must name the Mongo setting: {told}"
    );
}

/// Every part a parallel run declares is named `<export>_<yyyymmdd>_<hhmmss>_<mmm>_<pid>_` after that run, as the live `parallel_parts_are_named_after_their_run_mongo` cell grades it.
#[test]
fn every_part_of_a_parallel_run_is_named_after_its_run() {
    let cell = cell();
    let out = run(&cell, &[]);
    assert!(out.status.success(), "{}", said(&out));
    let manifests = success_manifests(&cell.out);
    let parts: usize = manifests
        .iter()
        .map(|m| m["parts"].as_array().map_or(0, Vec::len))
        .sum();
    assert!(parts > 1, "fixture: a parallel run writes several parts");
    let odd: Vec<String> = manifests
        .iter()
        .flat_map(part_names::not_named_by_its_run)
        .collect();
    assert!(odd.is_empty(), "parts not named after their run: {odd:?}");
}

/// What happens to the fake collection while the proxy holds the range reads.
#[derive(Clone, Copy)]
enum UnderHold {
    Dropped,
    CreatedAgain,
}

/// The port of the fake server `url` names.
fn port_of(url: &str) -> u16 {
    url.split("127.0.0.1:")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .and_then(|port| port.parse().ok())
        .unwrap()
}

/// A parallel run whose every range worker's read is held by the live cells' wire proxy while the collection changes under it, then released: the run is refused `RIVET_SOURCE_COLLECTION_NOT_FOUND` naming the change.
fn refused_when_the_collection_changes_under_held_range_reads(under: UnderHold) {
    let cell = cell();
    let hold = mongo_hold::WireHold::holding(port_of(&cell.fake.url("shop")), |c| {
        mongo_hold::an_id_range_worker(c)
    });
    let url = cell.fake.url("shop").replace(
        &format!("127.0.0.1:{}", port_of(&cell.fake.url("shop"))),
        &format!("127.0.0.1:{}", hold.port()),
    );
    std::fs::write(&cell.cfg, config(&url, &cell.out, PARALLEL)).unwrap();
    hold.arm();
    let mut child = rivet_run(&cell, &[])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let t0 = std::time::Instant::now();
    while !hold.holds(PARALLEL) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the run exited before its {PARALLEL} range reads were held"
        );
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(60),
            "the {PARALLEL} range reads were not held"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    cell.fake.shelf.lock().unwrap().uuid = match under {
        UnderHold::Dropped => None,
        UnderHold::CreatedAgain => Some([9; 16].to_vec()),
    };
    hold.release();
    let out = child.wait_with_output().unwrap();
    let told = said(&out);
    let named = match under {
        UnderHold::Dropped => "was dropped while the run read it",
        UnderHold::CreatedAgain => "was dropped and created again while the run read it",
    };
    assert!(!out.status.success(), "{told}");
    assert!(
        told.contains("RIVET_SOURCE_COLLECTION_NOT_FOUND") && told.contains(named),
        "{told}"
    );
    assert!(
        declared_parts(&cell.out).is_empty(),
        "the refused run declares no part"
    );
}

/// The collection dropped under the held range reads of a parallel run is refused by code, as the live `a_collection_dropped_before_an_id_range_read_is_refused_by_code_mongo` cell grades it.
#[test]
fn a_collection_dropped_under_held_range_reads_is_refused_by_code() {
    refused_when_the_collection_changes_under_held_range_reads(UnderHold::Dropped);
}

/// The collection created again under the held range reads of a parallel run is refused by code, as the live `a_collection_created_again_under_an_id_range_read_is_refused_by_code_mongo` cell grades it.
#[test]
fn a_collection_created_again_under_held_range_reads_is_refused_by_code() {
    refused_when_the_collection_changes_under_held_range_reads(UnderHold::CreatedAgain);
}
