//! The CDC job's baseline, key-type and grants checks, graded over the engines that answer them.

use crate::config::ExportConfig;
use crate::destination::dest_for_table;
use crate::engines::ENGINES;
use crate::pipeline::cdc_admission::{AdmittedStream, Asker, Stream, pending_legs};
use crate::pipeline::cdc_job::{refuse_mixed_id_types, resolve_grants};
use crate::state::StateStore;

/// The path of the config file in `dir`.
fn config_in(dir: &tempfile::TempDir) -> String {
    dir.path().join("rivet.yaml").display().to_string()
}

/// A capture-instance export resolves its source object before the baseline.
#[test]
fn a_capture_instance_is_resolved_before_the_snapshot_baseline() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "source:\n  type: mssql\n  url: \"mssql://u:p@127.0.0.1:1/app\"\nexports:\n  - name: o\n    \
         table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n      checkpoint: ./cdc/o.ckpt\n      \
         initial: snapshot\n      capture_instance: dbo_orders\n    destination: { type: local, path: ./out }\n";
    let path = dir.path().join("rivet.yaml");
    std::fs::write(&path, yaml).unwrap();
    std::fs::create_dir_all(dir.path().join("cdc")).unwrap();
    std::fs::write(dir.path().join("cdc/o.ckpt"), "{}").unwrap();
    let config = crate::config::Config::load(&path.display().to_string()).unwrap();
    let export = config.exports[0].clone();
    let state = StateStore::open_in_memory().unwrap();
    let table_dest = dest_for_table(&export.destination, "orders");
    let snap_prefix = dest_for_table(&table_dest, "snapshot").state_key();
    state
        .baselines()
        .mark_snapshot_done("o", "orders", &snap_prefix, "run-1")
        .unwrap();
    let err = begun(stream(&config, &export, &config_in(&dir)), &state, false)
        .expect_err("the capture-instance lookup dials the server before the baseline");
    assert!(format!("{err:#}").contains("TCP connect failed"), "{err:#}");
}

/// The CDC `export` of `config` as its admission takes it.
fn stream<'a>(
    config: &'a crate::config::Config,
    export: &'a ExportConfig,
    config_path: &'a str,
) -> Stream<'a> {
    Stream::alone(crate::targets::ASSEMBLY, config, export, config_path)
}

/// The baseline legs a run takes after its admission.
fn begun(
    stream: Stream<'_>,
    state: &StateStore,
    validated: bool,
) -> crate::error::Result<Vec<ExportConfig>> {
    AdmittedStream::of(stream, Some(state), None, Asker::Run { validated })?.begin(state)
}

fn mongo_baseline_scenario(
    dir: &tempfile::TempDir,
) -> (crate::config::Config, ExportConfig, StateStore, String) {
    let out = dir.path().join("out");
    let yaml = format!(
        "source:\n  type: mongo\n  url: \"mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300\"\nexports:\n  - name: o\n    \
         table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n      checkpoint: ./cdc/o.ckpt\n      \
         initial: snapshot\n    destination: {{ type: local, path: \"{}\" }}\n",
        out.display()
    );
    let path = dir.path().join("rivet.yaml");
    std::fs::write(&path, yaml).unwrap();
    std::fs::create_dir_all(dir.path().join("cdc")).unwrap();
    std::fs::write(dir.path().join("cdc/o.ckpt"), "{}").unwrap();
    let config = crate::config::Config::load(&path.display().to_string()).unwrap();
    let export = config.exports[0].clone();
    let key = dest_for_table(&export.destination, "snapshot").state_key();
    std::fs::create_dir_all(out.join("snapshot")).unwrap();
    (config, export, StateStore::open_in_memory().unwrap(), key)
}

#[test]
fn a_baseline_the_state_records_done_is_not_pending_while_its_marker_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export, state, key) = mongo_baseline_scenario(&dir);
    state
        .baselines()
        .mark_snapshot_done("o", "orders", &key, "run-1")
        .unwrap();
    let pending = pending_legs(stream(&config, &export, &config_in(&dir)), Some(&state)).unwrap();
    let legs: Vec<&str> = pending.iter().map(|l| l.name.as_str()).collect();
    assert_eq!(legs, Vec::<&str>::new());
}

#[test]
fn a_baseline_whose_marker_is_present_is_not_pending_while_the_state_has_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export, state, _) = mongo_baseline_scenario(&dir);
    let marker = dir.path().join("out").join("snapshot");
    std::fs::write(marker.join("_SUCCESS"), "{}").unwrap();
    let pending = pending_legs(stream(&config, &export, &config_in(&dir)), Some(&state)).unwrap();
    let legs: Vec<&str> = pending.iter().map(|l| l.name.as_str()).collect();
    assert_eq!(legs, Vec::<&str>::new());
}

/// A run whose baseline is taken asks no source before its stream opens, and records the tables it captures.
#[test]
fn a_begun_stream_records_its_tables_and_leaves_the_server_to_the_open() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export, state, key) = mongo_baseline_scenario(&dir);
    state
        .baselines()
        .mark_snapshot_done("o", "orders", &key, "run-1")
        .unwrap();
    let legs = begun(stream(&config, &export, &config_in(&dir)), &state, false).unwrap();
    assert!(legs.is_empty());
    let tables = vec!["orders".to_string()];
    let capture = crate::state::ProgressKey::cdc("o", &config.source.state_key(), &tables);
    let recorded = state
        .baselines()
        .captured_tables(&capture, &export.destination.state_key());
    assert_eq!(recorded.unwrap(), Some(tables));
}

/// Only a validated run refuses the pending baseline; the plain run still takes it.
#[test]
fn a_validated_run_refuses_an_unmeetable_pending_baseline() {
    let dir = tempfile::tempdir().unwrap();
    let (config, mut export, state, _) = mongo_baseline_scenario(&dir);
    export.verify = crate::config::VerifyMode::Content;
    let pending = |validated| {
        begun(
            stream(&config, &export, &config_in(&dir)),
            &state,
            validated,
        )
    };
    let refused = pending(true).expect_err("a validated baseline `content` cannot pass");
    assert!(
        format!("{refused:#}").contains("`verify: content` can never be met"),
        "{refused:#}"
    );
    let plain = pending(false).expect_err("the plain run goes on to its unreachable source");
    assert!(
        format!("{plain:#}").contains("nothing is listening"),
        "{plain:#}"
    );
    let legs = pending_legs(stream(&config, &export, &config_in(&dir)), Some(&state)).unwrap();
    assert_eq!(legs.len(), 1);
}

/// A keyed Mongo-or-other `mode: cdc` config in `dir` and its export; the source URL is dead.
fn keyed_cdc(
    dir: &std::path::Path,
    source_type: &str,
    url: &str,
    pk: &str,
) -> (crate::config::Config, ExportConfig) {
    let yaml = format!(
        "source:\n  type: {source_type}\n  url: \"{url}\"\nload: {{ target: clickhouse, \
         url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P, {pk} }}\n\
         exports:\n  - name: o\n    table: orders\n    mode: cdc\n    format: parquet\n    \
         cdc:\n      checkpoint: ./o.ckpt\n    destination: {{ type: gcs, bucket: b, prefix: \"p/\" }}\n"
    );
    let path = dir.join("rivet.yaml");
    std::fs::write(&path, yaml).unwrap();
    let mut config = crate::config::Config::load(&path.display().to_string()).unwrap();
    let export = config.exports.remove(0);
    (config, export)
}

const DEAD_MONGO: &str = "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300";

/// A position file in `dir` holding `json`.
fn kept(dir: &std::path::Path, json: serde_json::Value) -> crate::source::cdc::CheckpointFile {
    let file = crate::source::cdc::CheckpointFile(dir.join("o.ckpt"));
    crate::source::cdc::PositionStore::save(&file, &crate::source::cdc::Position::new(json))
        .unwrap();
    file
}

/// A keyed MongoDB export whose position already holds two `_id` types is refused by code, before the source is read.
#[test]
fn a_keyed_mongo_export_with_a_mixed_checkpoint_is_refused_by_code() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export) = keyed_cdc(dir.path(), "mongo", DEAD_MONGO, "pk: [_id]");
    let at = kept(dir.path(), serde_json::json!({"idt": {"orders": [0, 2]}}));
    let err = refuse_mixed_id_types(ENGINES, &config, &export, &at).unwrap_err();
    crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
}

/// A uniform position is not refused for `_id` types and a keyless export is never asked.
#[test]
fn a_uniform_or_keyless_mongo_export_is_not_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export) = keyed_cdc(dir.path(), "mongo", DEAD_MONGO, "pk: [_id]");
    let at = kept(dir.path(), serde_json::json!({"idt": {"orders": [0]}}));
    let err = refuse_mixed_id_types(ENGINES, &config, &export, &at).unwrap_err();
    assert_ne!(
        crate::error::code_of(&err).map(|c| c.id),
        Some(crate::error::codes::SOURCE_ID_TYPES_MIXED.id),
        "{err}"
    );
    let (config, export) = keyed_cdc(dir.path(), "mongo", DEAD_MONGO, "pk: []");
    let at = kept(dir.path(), serde_json::json!({"idt": {"orders": [0, 2]}}));
    refuse_mixed_id_types(ENGINES, &config, &export, &at).unwrap();
}

/// A keyed export of another engine is never asked for `_id` types, and never dials a MongoDB.
#[test]
fn a_keyed_export_of_another_engine_is_not_asked_for_id_types() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export) = keyed_cdc(
        dir.path(),
        "mysql",
        "mysql://u:p@127.0.0.1:1/app",
        "pk: [id]",
    );
    let at = kept(dir.path(), serde_json::json!({"idt": {"orders": [0, 2]}}));
    refuse_mixed_id_types(ENGINES, &config, &export, &at).unwrap();
}

/// A postgres `mode: cdc` config over `orders` with `cdc_lines` under `cdc:`, writing to `out`.
fn pending_config(
    out: &std::path::Path,
    cdc_lines: &str,
) -> (crate::config::Config, crate::config::ExportConfig) {
    let yaml = format!(
        "source:\n  type: postgres\n  url: \"postgres://u:p@localhost/app\"\nexports:\n  - name: o\n    \
         table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n{cdc_lines}    \
         destination: {{ type: local, path: {} }}\n",
        out.display()
    );
    let mut config = crate::config::Config::from_yaml(&yaml).unwrap();
    let export = config.exports.remove(0);
    (config, export)
}

/// A pending baseline is one `mode: full` leg named after its table; a done one and a stream-only export have none.
#[test]
fn the_legs_check_admits_are_the_pending_baselines_and_nothing_else() {
    let dir = tempfile::tempdir().unwrap();
    let (config, export) = pending_config(dir.path(), "      initial: snapshot\n");
    let legs = pending_legs(stream(&config, &export, "rivet.yaml"), None).unwrap();
    assert_eq!(legs.len(), 1);
    assert_eq!(legs[0].name, "o__snapshot_orders");
    assert_eq!(legs[0].mode, crate::config::ExportMode::Full);
    let snapshot = dir.path().join("snapshot");
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(snapshot.join("_SUCCESS"), b"{}").unwrap();
    assert!(
        pending_legs(stream(&config, &export, "rivet.yaml"), None)
            .unwrap()
            .is_empty()
    );
    let (config, export) = pending_config(dir.path(), "      slot: s\n");
    assert!(
        pending_legs(stream(&config, &export, "rivet.yaml"), None)
            .unwrap()
            .is_empty()
    );
}

/// A `columns_from` CDC config of `source_type` against a server that cannot be reached, and its export.
fn dead(
    source_type: &str,
    url: &str,
    columns_from: &str,
) -> (crate::config::Config, crate::config::ExportConfig) {
    let yaml = format!(
        "source:\n  type: {source_type}\n  url: \"{url}\"\n{columns_from}exports:\n  - name: o\n    \
         table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n      checkpoint: ./o.ckpt\n    \
         destination: {{ type: local, path: ./out }}\n"
    );
    let mut config = crate::config::Config::from_yaml(&yaml).unwrap();
    let export = config.exports.remove(0);
    (config, export)
}

/// A MongoDB run with the policy reads the grants from its own server and fails there, a run without it reads none.
#[test]
fn a_mongo_run_resolves_its_grants_through_the_mongo_reader_only_with_the_policy() {
    let (config, export) = dead("mongo", DEAD_MONGO, "  columns_from: grants\n");
    let err = resolve_grants(Stream::alone(
        crate::targets::ASSEMBLY,
        &config,
        &export,
        "r.yaml",
    ))
    .unwrap_err();
    let said = format!("{err:#}").to_lowercase();
    assert!(said.contains("server selection"), "{said}");
    let (config, export) = dead("mongo", DEAD_MONGO, "");
    assert!(
        resolve_grants(Stream::alone(
            crate::targets::ASSEMBLY,
            &config,
            &export,
            "r.yaml"
        ))
        .unwrap()
        .is_none()
    );
}
