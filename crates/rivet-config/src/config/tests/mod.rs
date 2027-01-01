mod anchored_files;
mod azure;
mod codes;
mod columns_from;
mod compression;
mod credential_file;
mod destination_credential;
mod goldens;
mod parse_helpers;
mod rules;
mod secops;
mod source_state_key_authority;
mod source_state_key_golden;
mod validation;

use crate::config::*;

const MINIMAL_YAML: &str = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: users
    query: "SELECT * FROM users"
    format: csv
    destination:
      type: local
      path: ./out
"#;

#[test]
fn parse_minimal_config() {
    let cfg = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(cfg.source.source_type, SourceType::Postgres);
    assert_eq!(cfg.exports.len(), 1);
    assert_eq!(cfg.exports[0].mode, ExportMode::Full);
    assert!(!cfg.parallel_exports);
    assert!(!cfg.parallel_export_processes);
}

#[test]
fn parallel_exports_parses() {
    let yaml = r#"
parallel_exports: true
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: a
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
  - name: b
    query: "SELECT 2"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    assert!(cfg.parallel_exports);
}

#[test]
fn parallel_export_processes_parses() {
    let yaml = r#"
parallel_export_processes: true
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: a
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
  - name: b
    query: "SELECT 2"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    assert!(cfg.parallel_export_processes);
}

#[test]
fn parse_config_with_tuning() {
    let yaml = r#"
source:
  type: mysql
  url: "mysql://localhost/test"
  tuning:
    throttle_ms: 5
    batch_size: 3000
exports:
  - name: orders
    query: "SELECT * FROM orders"
    format: parquet
    destination:
      type: s3
      bucket: my-bucket
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    let tuning = cfg.source.tuning.as_ref().unwrap();
    assert_eq!(tuning.throttle_ms, Some(5));
    assert_eq!(tuning.batch_size, Some(3000));
}

#[test]
fn parse_export_level_tuning_merges_with_source() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  tuning:
    throttle_ms: 5
    batch_size: 5000
exports:
  - name: a
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
    tuning:
      throttle_ms: 6
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    let merged = cfg.source.tuning_of(&cfg.exports[0]).expect("merged");
    assert_eq!(merged.throttle_ms, Some(6));
    assert_eq!(merged.batch_size, Some(5000));
}

#[test]
fn effective_tuning_rejects_cross_layer_batch_conflict() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  tuning:
    batch_size: 1000
exports:
  - name: a
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
    tuning:
      batch_size_memory_mb: 128
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    assert!(
        err.to_string().contains("effective tuning"),
        "expected effective tuning error, got: {err}"
    );
}

#[test]
fn incremental_without_cursor_column_is_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: incremental
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    assert!(err.to_string().contains("cursor_column"));
}

#[test]
fn chunk_by_key_with_query_is_not_the_generic_pick_a_strategy_error() {
    let with_key = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: c
    query: "SELECT id FROM t"
    mode: chunked
    chunk_by_key: id
    format: csv
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(with_key).is_ok(),
        "chunk_by_key+query must pass config validation (table: is a plan-build concern)"
    );

    let no_strategy = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: c
    query: "SELECT id FROM t"
    mode: chunked
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(no_strategy).unwrap_err();
    assert!(
        err.to_string().contains("needs a chunking strategy"),
        "a strategy-less chunked config must still get the pick-one guidance: {err}"
    );

    for strategy in ["chunk_column: id", "chunk_count: 4", "chunk_by_days: 7"] {
        let outcome = Config::from_yaml(
            &no_strategy.replace("mode: chunked", &format!("mode: chunked\n    {strategy}")),
        );
        let said = outcome.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(
            !said.contains("needs a chunking strategy"),
            "`{strategy}` is a strategy, so the pick-one guidance must not fire: {said}"
        );
    }
}

#[test]
fn incremental_with_cursor_column_is_accepted() {
    Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: good
    query: "SELECT * FROM t"
    mode: incremental
    cursor_column: updated_at
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
}

#[test]
fn incremental_coalesce_without_fallback_is_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: incremental
    cursor_column: updated_at
    incremental_cursor_mode: coalesce
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("cursor_fallback_column"));
}

#[test]
fn incremental_fallback_without_coalesce_is_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: incremental
    cursor_column: updated_at
    cursor_fallback_column: created_at
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("incremental_cursor_mode"));
}

#[test]
fn incremental_coalesce_config_parses() {
    Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: good
    query: "SELECT * FROM t"
    mode: incremental
    cursor_column: updated_at
    cursor_fallback_column: created_at
    incremental_cursor_mode: coalesce
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
}

#[test]
fn default_export_mode_is_full() {
    let cfg = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(cfg.exports[0].mode, ExportMode::Full);
}

#[test]
fn chunked_mode_requires_chunk_column() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: chunked
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("chunk_column"));
}

#[test]
fn chunked_mode_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    query: "SELECT * FROM orders"
    mode: chunked
    chunk_column: id
    chunk_size: 50000
    parallel: 4
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].mode, ExportMode::Chunked);
    assert_eq!(cfg.exports[0].chunk_column.as_deref(), Some("id"));
    assert_eq!(cfg.exports[0].chunk_size, 50000);
    assert_eq!(cfg.exports[0].parallel, 4);
}

#[test]
fn chunk_dense_true_is_refused_with_the_removal_message() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    query: "SELECT id, payload FROM orders"
    mode: chunked
    chunk_column: id
    chunk_dense: true
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "export 'orders': `chunk_dense` was removed: it re-numbered rows per chunk and \
         skipped or duplicated rows under concurrent writes. Use `chunk_by_key: \
         <unique key>` (keyset), or `chunk_column:` range chunking on an integer key."
    );
}

#[test]
fn chunk_by_days_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: events
    query: "SELECT * FROM events"
    mode: chunked
    chunk_column: created_at
    chunk_by_days: 7
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].chunk_by_days, Some(7));
}

#[test]
fn chunk_by_days_rejected_without_chunked_mode() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: full
    chunk_by_days: 7
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("chunk_by_days"));
}

#[test]
fn chunk_by_days_zero_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: chunked
    chunk_column: created_at
    chunk_by_days: 0
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("chunk_by_days"));
}

#[test]
fn time_window_requires_time_column_and_days() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT * FROM t"
    mode: time_window
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("time_column"));
}

#[test]
fn time_window_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: events
    query: "SELECT * FROM events"
    mode: time_window
    time_column: created_at
    time_column_type: timestamp
    days_window: 7
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].mode, ExportMode::TimeWindow);
    assert_eq!(cfg.exports[0].time_column.as_deref(), Some("created_at"));
    assert_eq!(cfg.exports[0].days_window, Some(7));
}

#[test]
fn query_and_query_file_both_set_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT 1"
    query_file: sql/test.sql
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("query"));
}

#[test]
fn neither_query_nor_query_file_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("query") || err.to_string().contains("table"));
}

#[test]
fn source_environment_local_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  environment: local
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .expect("environment: local should parse");
    assert!(matches!(
        cfg.source.environment,
        Some(crate::tuning::OlderEnvironment::Local)
    ));
}

/// A config of an older rivet still parses: an export's profile wins over the source's, which wins over the environment, and each key is named once with what to write.
#[test]
fn a_config_of_an_older_rivet_is_read_in_todays_settings() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  environment: local
  tuning: {max_batch_memory_mb: 16, min_parallel: 2}
exports:
  - {name: a, query: "SELECT 1", format: csv, destination: {type: local, path: ./a}}
  - {name: b, query: "SELECT 1", format: csv, tuning: {profile: safe}, destination: {type: local, path: ./b}}
"#,
    )
    .unwrap();
    let read = |i: usize| {
        let t = cfg.source.tuning_of(&cfg.exports[i]).unwrap();
        (t.batch_size_memory_mb, t.statement_timeout_s, t.max_retries)
    };
    assert_eq!(read(0), (Some(16), Some(0), Some(1)));
    assert_eq!(read(1), (None, None, None));
    assert_eq!(
        cfg.source.tuning_of(&cfg.exports[1]).unwrap().batch_size,
        Some(2000)
    );
    let lines = older_settings(&cfg);
    let named: Vec<&str> = lines.iter().map(|l| l.split('`').nth(1).unwrap()).collect();
    assert_eq!(
        named,
        [
            "tuning.max_batch_memory_mb: 16",
            "source.environment: local",
            "tuning.min_parallel",
            "tuning.profile: safe",
            "tuning.max_batch_memory_mb: 16",
        ]
    );
}

/// A `cursor_column` is named as unused in every mode but `incremental`.
#[test]
fn a_cursor_column_outside_incremental_is_named_as_unused() {
    let unused_on = |source: &str, rest: &str| {
        let yaml = format!(
            "source: {{{source}}}\nexports:\n  - {{name: a, table: t, \
             {rest}, format: parquet, destination: {{type: local, path: ./a}}}}\n"
        );
        unused_cursors(&Config::from_yaml(&yaml).unwrap())
    };
    let unused = |rest: &str| unused_on("type: postgres, url: 'postgresql://h/d'", rest);
    for mode in [
        "mode: full",
        "mode: chunked, chunk_column: id",
        "mode: time_window, time_column: d, days_window: 3",
        "mode: cdc, cdc: {checkpoint: ./c.json}",
    ] {
        assert!(unused(mode).is_empty(), "{mode}");
        let lines = unused(&format!("{mode}, cursor_column: u"));
        assert_eq!(lines.len(), 1, "{mode}: {lines:?}");
        assert!(
            lines[0].starts_with("export 'a': `cursor_column: u` is not used"),
            "{lines:?}"
        );
    }
    let sql = unused("cursor_column: u");
    assert!(sql[0].contains("Set `mode: incremental`"), "{sql:?}");
    let mongo = unused_on("type: mongo, url: 'mongodb://h/d'", "cursor_column: u");
    assert!(
        mongo[0].ends_with("reads from a cursor. Remove `cursor_column`."),
        "{mongo:?}"
    );
    assert!(unused("mode: incremental, cursor_column: u").is_empty());
}

/// Reading a config of an older rivet warns about each removed key, and reading one of today warns about nothing (read in a child of this test, because a process warns once).
#[test]
fn a_removed_tuning_key_is_warned_about_when_the_config_is_read() {
    const MARK: &str = "rivet_older_setting_child_marker";
    if !std::env::args().any(|a| a == MARK) {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "config::tests::a_removed_tuning_key_is_warned_about_when_the_config_is_read",
                "--skip",
                MARK,
            ])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains("1 passed"), "{text}");
        return;
    }
    rivet_core::facade::test_stub::warn_log::install_warn_capture();
    for (tuning, told) in [("batch_size: 10", 0), ("profile: fast", 1)] {
        Config::from_yaml(&format!(
            "source: {{type: postgres, url: 'postgresql://h/d', tuning: {{{tuning}}}}}\nexports:\n  \
             - {{name: a, table: t, format: csv, destination: {{type: local, path: ./a}}}}\n"
        ))
        .unwrap();
        let lines = rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning(
            "is an older setting",
        );
        assert_eq!(lines.len(), told, "{tuning}: {lines:?}");
    }
}

/// The older batch limit was the size of a batch on MongoDB alone, so only there may it be more than today's default.
#[test]
fn an_older_batch_limit_sizes_the_batches_of_mongodb_alone() {
    for (source, budget) in [
        ("mongo, url: 'mongodb://h/d'", Some(256)),
        ("postgres, url: 'postgresql://h/d'", None),
        ("mysql, url: 'mysql://h/d'", None),
        ("mssql, url: 'sqlserver://h/d'", None),
    ] {
        let cfg = Config::from_yaml(&format!(
            "source: {{type: {source}, tuning: {{max_batch_memory_mb: 256}}}}\nexports:\n  - \
             {{name: a, table: s.t, format: csv, destination: {{type: local, path: ./a}}}}\n"
        ))
        .unwrap();
        let read = cfg.source.tuning_of(&cfg.exports[0]).unwrap();
        assert_eq!(read.batch_size_memory_mb, budget, "{source}");
    }
}

#[test]
fn source_environment_invalid_value_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  environment: staging
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("environment") || msg.contains("unknown variant") || msg.contains("staging"),
        "got: {msg}"
    );
}

#[test]
fn source_environment_absent_keeps_balanced_default() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(cfg.source.environment.is_none());
}

#[test]
fn table_shortcut_parses_and_validates() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: users_full
    table: public.users
    format: parquet
    destination:
      type: local
      path: ./out
"#,
    )
    .expect("table: shortcut should parse");
    assert_eq!(cfg.exports[0].table.as_deref(), Some("public.users"));
    assert!(cfg.exports[0].query.is_none());
}

#[test]
fn table_and_query_both_set_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    table: public.users
    query: "SELECT * FROM something_else"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("exactly one"), "got: {msg}");
}

#[test]
fn table_and_query_file_both_set_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    table: public.users
    query_file: sql/x.sql
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("exactly one"), "got: {msg}");
}

#[test]
fn url_env_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url_env: DATABASE_URL
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(cfg.source.url.is_none());
    assert_eq!(cfg.source.url_env.as_deref(), Some("DATABASE_URL"));
}

#[test]
fn url_and_url_env_both_set_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  url_env: DATABASE_URL
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("exactly one"));
}

#[test]
fn no_url_at_all_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("source") && msg.contains("connection method"),
        "must explain the user has to configure a connection method: {msg}"
    );
    assert!(
        msg.contains("url_env") && msg.contains("DATABASE_URL"),
        "must guide to recommended url_env + DATABASE_URL: {msg}"
    );
}

#[test]
fn resolve_url_from_env() {
    crate::host_env::set("RIVET_TEST_DB_URL", "postgresql://test:test@localhost/db");
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url_env: RIVET_TEST_DB_URL
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let url = cfg.source.resolve_url().unwrap();
    let url = url.expose();
    assert_eq!(url, "postgresql://test:test@localhost/db");
    crate::host_env::remove("RIVET_TEST_DB_URL");
}

#[test]
fn env_var_substitution_in_url() {
    crate::host_env::set("RIVET_TEST_PASS", "s3cret");
    let resolved = resolve_env_vars("postgresql://user:${RIVET_TEST_PASS}@localhost/db").unwrap();
    assert_eq!(resolved, "postgresql://user:s3cret@localhost/db");
    crate::host_env::remove("RIVET_TEST_PASS");
}

#[test]
fn param_substitution_overrides_env() {
    crate::host_env::set("RIVET_TEST_PARAM", "from_env");
    let mut params = std::collections::BTreeMap::new();
    params.insert("RIVET_TEST_PARAM".into(), "from_param".into());
    let resolved = resolve_vars("val=${RIVET_TEST_PARAM}", Some(&params)).unwrap();
    assert_eq!(resolved, "val=from_param");
    crate::host_env::remove("RIVET_TEST_PARAM");
}

#[test]
fn param_substitution_falls_back_to_env() {
    crate::host_env::set("RIVET_TEST_FALLBACK", "env_val");
    let params = std::collections::BTreeMap::new();
    let resolved = resolve_vars("v=${RIVET_TEST_FALLBACK}", Some(&params)).unwrap();
    assert_eq!(resolved, "v=env_val");
    crate::host_env::remove("RIVET_TEST_FALLBACK");
}

#[test]
fn env_var_substitution_missing_var_is_hard_error() {
    crate::host_env::remove("RIVET_NONEXISTENT_VAR");
    let err = resolve_env_vars("prefix_${RIVET_NONEXISTENT_VAR}_suffix").unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("RIVET_NONEXISTENT_VAR") && msg.contains("--param"),
        "expected error to name the var and mention --param, got: {msg}"
    );
}

#[test]
fn env_var_substitution_empty_value_is_accepted() {
    crate::host_env::set("RIVET_TEST_EMPTY", "");
    let resolved = resolve_env_vars("prefix_${RIVET_TEST_EMPTY}_suffix").unwrap();
    assert_eq!(resolved, "prefix__suffix");
    crate::host_env::remove("RIVET_TEST_EMPTY");
}

#[test]
fn credentials_file_parses() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let yaml = format!(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: gcs
      bucket: my-bucket
      credentials_file: "{}"
"#,
        tmp.path().display()
    );
    let cfg = Config::from_yaml(&yaml).unwrap();
    assert!(cfg.exports[0].destination.credentials_file.is_some());
}

#[test]
fn s3_access_key_env_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access_key_env: MY_AWS_KEY
      secret_key_env: MY_AWS_SECRET
"#,
    )
    .unwrap();
    assert_eq!(
        cfg.exports[0].destination.access_key_env.as_deref(),
        Some("MY_AWS_KEY")
    );
    assert_eq!(
        cfg.exports[0].destination.secret_key_env.as_deref(),
        Some("MY_AWS_SECRET")
    );
}

#[test]
fn s3_only_one_of_access_key_env_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access_key_env: MY_AWS_KEY
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("access_key_env"));
    assert!(err.to_string().contains("secret_key_env"));
}

#[test]
fn gcs_allow_anonymous_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: gcs
      bucket: b
      endpoint: http://127.0.0.1:4443
      allow_anonymous: true
"#,
    )
    .unwrap();
    assert!(cfg.exports[0].destination.allow_anonymous);
}

#[test]
fn gcs_allow_anonymous_with_credentials_file_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    destination:
      type: gcs
      bucket: b
      allow_anonymous: true
      credentials_file: /x/sa.json
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("allow_anonymous"));
}

#[test]
fn structured_pg_credentials_build_url() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  host: db.example.com
  port: 5433
  user: admin
  password: s3cret
  database: mydb
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let url = cfg.source.resolve_url().unwrap();
    let url = url.expose();
    assert_eq!(url, "postgresql://admin:s3cret@db.example.com:5433/mydb");
}

#[test]
fn structured_mysql_credentials_default_port() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: mysql
  host: localhost
  user: root
  database: app
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let url = cfg.source.resolve_url().unwrap();
    let url = url.expose();
    assert_eq!(url, "mysql://root@localhost:3306/app");
}

#[test]
fn structured_with_password_env() {
    crate::host_env::set("RIVET_TEST_DBPASS", "topSecret");
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  host: localhost
  user: rivet
  password_env: RIVET_TEST_DBPASS
  database: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let url = cfg.source.resolve_url().unwrap();
    let url = url.expose();
    assert_eq!(url, "postgresql://rivet:topSecret@localhost:5432/rivet");
    crate::host_env::remove("RIVET_TEST_DBPASS");
}

#[test]
fn a_password_that_holds_a_placeholder_is_used_as_it_is() {
    crate::host_env::set("RIVET_TEST_ONCE_PW", "a${RIVET_TEST_ONCE_INNER}b${}c");
    crate::host_env::set("RIVET_TEST_ONCE_INNER", "WRONG");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rivet.yaml");
    let fields = "host: h, user: u, database: d";
    for (source, literal) in [
        (
            format!("{{ type: postgres, {fields}, password: '${{RIVET_TEST_ONCE_PW}}' }}"),
            true,
        ),
        (
            format!("{{ type: postgres, {fields}, password_env: RIVET_TEST_ONCE_PW }}"),
            true,
        ),
        (
            "{ type: postgres, url: 'postgresql://u:${RIVET_TEST_ONCE_PW}@h/d' }".to_string(),
            true,
        ),
        (
            "{ type: postgres, url_env: RIVET_TEST_ONCE_URL }".to_string(),
            false,
        ),
    ] {
        crate::host_env::set(
            "RIVET_TEST_ONCE_URL",
            "postgresql://u:${RIVET_TEST_ONCE_INNER}@h/d",
        );
        std::fs::write(&path, format!(
            "source: {source}\nexports: [{{ name: t, query: 'SELECT 1', format: csv, destination: {{ type: local, path: ./out }} }}]\n"
        )).unwrap();
        let cfg = Config::load(path.to_str().unwrap()).unwrap();
        let url = cfg.source.resolve_url().unwrap();
        assert_eq!(!url.expose().contains("WRONG"), literal, "{source}");
        assert_eq!(url.expose().contains("INNER"), literal, "{source}");
    }
    for name in ["PW", "INNER", "URL"] {
        crate::host_env::remove(format!("RIVET_TEST_ONCE_{name}"));
    }
}

#[test]
fn structured_missing_host_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  user: rivet
  database: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("host"));
}

#[test]
fn structured_missing_user_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  host: localhost
  database: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("user"));
}

#[test]
fn structured_missing_database_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  host: localhost
  user: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("database"));
}

#[test]
fn structured_and_url_both_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  host: localhost
  user: rivet
  database: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("not both"));
}

#[test]
fn gcs_credentials_file_missing_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rivet.yaml");
    std::fs::write(
        &path,
        "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    query: \"SELECT 1\"\n    format: parquet\n    destination:\n      type: gcs\n      bucket: b\n      credentials_file: /nonexistent/path/sa.json\n",
    )
    .unwrap();
    let err = Config::load(&path.display().to_string()).unwrap_err();
    assert!(
        format!("{err:#}").contains("does not exist"),
        "got: {err:#}"
    );
}

#[test]
fn structured_password_and_password_env_both_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  host: localhost
  user: rivet
  password: abc
  password_env: MY_PASS
  database: rivet
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("password"));
}

#[test]
fn compression_defaults_to_zstd() {
    let cfg = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(cfg.exports[0].compression, CompressionType::Zstd);
    assert!(cfg.exports[0].compression_level.is_none());
}

#[test]
fn compression_snappy_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: snappy
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].compression, CompressionType::Snappy);
}

#[test]
fn compression_zstd_with_level() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: zstd
    compression_level: 9
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].compression, CompressionType::Zstd);
    assert_eq!(cfg.exports[0].compression_level, Some(9));
}

#[test]
fn compression_gzip_with_level() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: gzip
    compression_level: 6
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].compression, CompressionType::Gzip);
    assert_eq!(cfg.exports[0].compression_level, Some(6));
}

#[test]
fn compression_none_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: none
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(cfg.exports[0].compression, CompressionType::None);
}

#[test]
fn compression_level_rejected_for_snappy() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: snappy
    compression_level: 5
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("compression_level"),
        "got: {}",
        err
    );
}

#[test]
fn zstd_compression_level_out_of_range_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: zstd
    compression_level: 30
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("1..22"), "got: {}", err);
}

#[test]
fn gzip_compression_level_out_of_range_rejected() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    compression: gzip
    compression_level: 15
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("0..9"), "got: {}", err);
}

#[test]
fn skip_empty_defaults_to_false() {
    let cfg = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert!(!cfg.exports[0].skip_empty);
}

#[test]
fn skip_empty_true_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    skip_empty: true
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(cfg.exports[0].skip_empty);
}

#[test]
fn meta_columns_defaults_to_disabled() {
    let cfg = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert!(!cfg.exports[0].meta_columns.exported_at);
    assert!(!cfg.exports[0].meta_columns.row_hash.enabled());
}

#[test]
fn meta_columns_both_enabled() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    meta_columns:
      exported_at: true
      row_hash: true
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(cfg.exports[0].meta_columns.exported_at);
    assert!(cfg.exports[0].meta_columns.row_hash.enabled());
}

#[test]
fn stdout_destination_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: stdout
"#,
    )
    .unwrap();
    assert_eq!(
        cfg.exports[0].destination.destination_type,
        DestinationType::Stdout
    );
}

#[test]
fn meta_columns_partial() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    meta_columns:
      row_hash: true
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(!cfg.exports[0].meta_columns.exported_at);
    assert!(cfg.exports[0].meta_columns.row_hash.enabled());
}

#[test]
fn quality_config_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    quality:
      row_count_min: 100
      row_count_max: 1000000
      null_ratio_max:
        email: 0.05
      unique_columns: [id]
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let q = cfg.exports[0].quality.as_ref().unwrap();
    assert_eq!(q.row_count_min, Some(100));
    assert_eq!(q.row_count_max, Some(1_000_000));
    assert_eq!(q.null_ratio_max.get("email"), Some(&0.05));
    assert_eq!(q.unique_columns, vec!["id".to_string()]);
}

#[test]
fn max_file_size_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    format: parquet
    max_file_size: 512MB
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert_eq!(
        cfg.exports[0].max_file_size_bytes(),
        Some(512 * 1024 * 1024)
    );
}

#[test]
fn parse_file_size_variants() {
    assert_eq!(parse_file_size("1GB").unwrap(), 1024 * 1024 * 1024);
    assert_eq!(parse_file_size("512MB").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_file_size("100KB").unwrap(), 100 * 1024);
    assert_eq!(parse_file_size("1024B").unwrap(), 1024);
    assert_eq!(parse_file_size("1024").unwrap(), 1024);
}

#[test]
fn notification_config_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
notifications:
  slack:
    webhook_url_env: SLACK_WEBHOOK
    on: [failure, schema_change]
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let n = cfg.notifications.as_ref().unwrap();
    let s = n.slack.as_ref().unwrap();
    assert_eq!(s.webhook_url_env.as_deref(), Some("SLACK_WEBHOOK"));
    assert_eq!(s.on.len(), 2);
}

#[test]
fn batch_size_memory_mb_parses() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  tuning:
    batch_size_memory_mb: 256
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    let t = cfg.source.tuning.as_ref().unwrap();
    assert_eq!(t.batch_size_memory_mb, Some(256));
}

#[test]
fn batch_size_and_memory_mb_mutually_exclusive() {
    let err = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  tuning:
    batch_size: 5000
    batch_size_memory_mb: 256
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"), "got: {err}");
}

#[test]
fn chunk_checkpoint_fields_parse() {
    let cfg = Config::from_yaml(
        r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    query: "SELECT 1"
    mode: chunked
    chunk_column: id
    chunk_checkpoint: true
    chunk_max_attempts: 7
    format: csv
    destination:
      type: local
      path: ./out
"#,
    )
    .unwrap();
    assert!(cfg.exports[0].chunk_checkpoint);
    assert_eq!(cfg.exports[0].chunk_max_attempts, Some(7));
}

/// A loaded config holds each `--param` as it was given: a value that reads as YAML or as another placeholder stays text, in a query too.
#[test]
fn a_loaded_param_is_a_value_and_is_substituted_once() {
    rivet_core::facade::test_stub::warn_log::install_warn_capture();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rivet.yaml");
    let written = "# was: ${doc_only}\nsource: {type: postgres, host: h, user: u, database: d, password: ${pw}}\nexports:\n  - name: o\n    query: SELECT * FROM t WHERE v = '${v}'\n    format: parquet\n    mode: chunked\n    chunk_column: id\n    chunk_size: ${n}\n    destination: {type: local, path: ./out}\n";
    std::fs::write(&path, written).unwrap();
    let pairs = [
        ("pw", "x, url: y #z"),
        ("v", "${pw}"),
        ("n", "7"),
        ("doc_only", "1"),
    ];
    let own = |(k, v): (&str, &str)| (k.to_string(), v.to_string());
    let params = Some(pairs.into_iter().map(own).collect());
    let config = Config::load_with_params(path.to_str().unwrap(), params.as_ref()).unwrap();
    assert_eq!(
        config
            .source
            .password
            .as_ref()
            .map(|p| p.expose().to_string()),
        Some("x, url: y #z".to_string())
    );
    let export = &config.exports[0];
    assert_eq!(export.chunk_size, 7);
    let (query, template) = export
        .resolve_query_and_template(dir.path(), params.as_ref())
        .unwrap();
    assert_eq!(query, "SELECT * FROM t WHERE v = '${pw}'");
    assert_eq!(
        template.as_deref(),
        Some("SELECT * FROM t WHERE v = '${v}'")
    );
    let warned =
        rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning("--param 'doc_only'");
    assert_eq!(warned.len(), 1, "{warned:?}");
}

/// A name with a control character or a space at an end is told, each once and on one line; any other name is not.
#[test]
fn a_name_with_an_unseen_character_is_told() {
    let told = |name: &str| {
        let yaml = format!(
            "source: {{type: postgres, url: 'postgresql://h/d'}}\nexports:\n  - {{name: {name}, table: t, format: parquet, destination: {{type: local, path: ./out}}}}\n"
        );
        unseen_in_names(&Config::from_yaml(&yaml).unwrap())
    };
    for (name, shown) in [
        (r#""orders ""#, "\"orders \""),
        (r#"" orders""#, "\" orders\""),
        (r#""a\nb""#, r#""a\nb""#),
        (r#""a\x1bb""#, r#""a\u{1b}b""#),
    ] {
        let lines = told(name);
        assert_eq!(lines.len(), 1, "{name}: {lines:?}");
        assert!(lines[0].contains(shown), "{name}: {lines:?}");
        assert!(!lines[0].contains('\n'), "{lines:?}");
    }
    for name in ["orders", r#""my orders""#, r#""\u0441""#] {
        assert!(told(name).is_empty(), "{name}");
    }
}
