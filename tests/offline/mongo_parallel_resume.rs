//! ADR-0042 step 6: a parallel Mongo keyset export with `source.mongo.resume: true` resumes a crashed run with every `_id` once, opens one client per worker, and names its own setting in a refusal; run by the built binary against the in-process fake Mongo server.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use mongodb::bson::{Document, doc};

#[path = "../../src/source/mongo/fake_server.rs"]
mod fake_server;

use fake_server::FakeMongo;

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

/// The documents one keyset page reads.
const PAGE_SIZE: usize = 25;

/// The config of a `parallel`-worker export of collection `t` with `resume: true` and `page_size: PAGE_SIZE`.
fn config(url: &str, out: &Path, parallel: usize) -> String {
    format!(
        "source:\n  type: mongo\n  url: \"{url}\"\n  mongo: {{ page_size: {PAGE_SIZE}, resume: true }}\nexports:\n  - name: t\n    table: t\n    mode: full\n    parallel: {parallel}\n    format: parquet\n    destination:\n      type: local\n      path: \"{}\"\n",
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

/// `rivet run` of the cell's config with only `envs` among the `RIVET_*` variables.
fn run(cell: &Cell, envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rivet"));
    cmd.args(["run", "--config"]).arg(&cell.cfg);
    for (key, _) in std::env::vars() {
        if key.starts_with("RIVET_") {
            cmd.env_remove(key);
        }
    }
    cmd.envs(envs.iter().copied());
    cmd.output().unwrap()
}

/// The parts the success manifests under `dir` declare.
fn declared_parts(dir: &Path) -> Vec<PathBuf> {
    let mut parts = BTreeSet::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !(name.starts_with("manifest-") && name.ends_with(".json")) {
            continue;
        }
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(entry.path()).unwrap()).unwrap();
        if manifest["status"].as_str() != Some("success") {
            continue;
        }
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

/// Connections the Mongo driver may open per client against the fake: its monitor, its RTT monitor and one pooled connection.
const CONNECTIONS_PER_CLIENT: usize = 3;

/// Clients a run opens besides its range workers, before the runner fans out.
const CLIENTS_BESIDES_WORKERS: usize = 3;

/// A `parallel: 4` run opens one client per worker, probes the `_id` span once per client and writes one part per page of at most `parallel` ranges.
#[test]
fn a_parallel_run_opens_one_client_per_worker_not_one_per_range() {
    let cell = cell();
    let seen = record_finds(&cell);
    let out = run(&cell, &[]);
    assert!(out.status.success(), "{}", said(&out));
    let connections = cell.fake.shelf.lock().unwrap().accepted;
    let spans = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|f| spans_the_ids(f))
        .count();
    let parts = declared_parts(&cell.out).len();
    eprintln!(
        "census parallel {PARALLEL}: {connections} connections, {spans} id-span finds, {parts} part files"
    );
    let clients = PARALLEL + CLIENTS_BESIDES_WORKERS;
    assert!(
        connections <= CONNECTIONS_PER_CLIENT * clients,
        "parallel {PARALLEL} opened {connections} connections, more than {CONNECTIONS_PER_CLIENT} per client of {clients}: the clients scale with the range count"
    );
    let docs = usize::try_from(DOCS).unwrap();
    let most_parts = docs.div_ceil(PAGE_SIZE) + PARALLEL;
    assert!(
        parts <= most_parts,
        "parallel {PARALLEL} wrote {parts} part files, more than {most_parts} (one per full page plus one short page per worker range): the ranges scale past the workers"
    );
    assert!(
        spans <= 2 * clients,
        "parallel {PARALLEL} sent {spans} id-span finds, more than one span probe per client of {clients}: the `_id` check scales with the range count"
    );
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
