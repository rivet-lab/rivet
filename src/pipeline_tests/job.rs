//! The export job's baseline refusals and harm snapshot, graded over the engines that answer them.

use crate::config::SourceConfig;
use crate::error::Result;
use crate::pipeline::RunOptions;
use crate::pipeline::job::{harm_snapshot, run_export_job_inner};
use crate::plan::test_support::test_plan;

/// A `mode: cdc` Mongo config in `dir`, keyed on `_id`, with the given `cdc:` block and a checkpoint of two `_id` types.
fn mixed_mongo_run(dir: &std::path::Path, cdc_block: &str) -> Result<()> {
    mongo_cdc_run(dir, "app", "", cdc_block, false, false)
}

/// One run of that config with extra export lines, under the given validation flags.
fn mongo_cdc_run(
    dir: &std::path::Path,
    database: &str,
    export_lines: &str,
    cdc_block: &str,
    validate: bool,
    reconcile: bool,
) -> Result<()> {
    let yaml = format!(
        "source:\n  type: mongo\n  url: \"mongodb://u@127.0.0.1:1/{database}?serverSelectionTimeoutMS=300\"\n  tls: {{ mode: disable }}\n\
         load: {{ target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P, pk: [_id] }}\n\
         exports:\n  - name: o\n    table: orders\n    mode: cdc\n    format: parquet\n{export_lines}    cdc:\n{cdc_block}      checkpoint: ./o.ckpt\n    \
         destination: {{ type: local, path: ./out }}\n"
    );
    let path = dir.join("a.yaml");
    std::fs::write(&path, yaml).unwrap();
    std::fs::write(
        dir.join("o.ckpt"),
        "{\"_data\":\"82\",\"idt\":{\"orders\":[0,2]}}",
    )
    .unwrap();
    let config_path = path.display().to_string();
    let config = crate::config::Config::load(&config_path).unwrap();
    let state = crate::state::StateStore::open_in_memory().unwrap();
    let mut opts = RunOptions::apply(crate::targets::ASSEMBLY, false, false);
    opts.validate = validate;
    opts.reconcile = reconcile;
    run_export_job_inner(
        &config_path,
        &config,
        &config.exports[0],
        &state,
        dir,
        &opts,
    )
    .0
}

/// `--validate` alone and `--reconcile` alone each refuse a pending baseline `verify: content` cannot pass.
#[test]
fn either_validation_flag_refuses_an_unmeetable_pending_baseline() {
    for (validate, reconcile) in [(true, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let err = mongo_cdc_run(
            dir.path(),
            "unmet",
            "    verify: content\n",
            "      initial: snapshot\n",
            validate,
            reconcile,
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE", 1);
    }
}

/// A pending baseline snapshot over a mixed `_id` checkpoint is refused by code before any write.
#[test]
fn a_pending_snapshot_over_mixed_id_types_is_refused_and_a_changes_only_run_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let result = mixed_mongo_run(dir.path(), "      initial: snapshot\n");
    crate::error::assert_coded(&result.unwrap_err(), "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    assert!(!dir.path().join("out").exists());
    let dir = tempfile::tempdir().unwrap();
    let result = mixed_mongo_run(dir.path(), "");
    let err = result.unwrap_err();
    assert_ne!(
        crate::error::code_of(&err).map(|c| c.id),
        Some(crate::error::codes::SOURCE_ID_TYPES_MIXED.id),
        "{err}"
    );
}

/// The run-level snapshot is the engine's counters under their own names.
#[test]
fn the_harm_snapshot_is_the_sources_named_counters_and_nothing_when_it_cannot_connect() {
    use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
    let (url, _queries) = answering_server(Answer::Rows(
        10,
        vec![
            ["11", "12", "13", "14", "15", "16", "17", "18", "19", "20"]
                .map(Some)
                .to_vec(),
        ],
    ));
    let mut source = SourceConfig {
        url: Some("postgresql://nobody@127.0.0.1:1/x".into()),
        ..test_plan().source
    };
    assert_eq!(harm_snapshot(crate::engines::ENGINES, &source), None);
    source.url = Some(url.into());
    let counters: Vec<(String, i64)> = [
        ("pg_blks_read", 11),
        ("pg_blks_hit", 12),
        ("pg_tup_returned", 13),
        ("pg_tup_fetched", 14),
        ("pg_temp_files", 15),
        ("pg_deadlocks", 16),
        (crate::source::PG_TEMP_BYTES_KEY, 17),
        ("pg_slot_spill_txns", 18),
        ("pg_slot_spill_bytes", 19),
        ("pg_slot_decoded_bytes", 20),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .collect();
    assert_eq!(
        harm_snapshot(crate::engines::ENGINES, &source),
        Some(counters)
    );
}
