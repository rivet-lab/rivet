//! Validation tests — invalid YAML combinations, error-message shape, query_file checks.

use super::*;

#[test]
fn misplaced_batch_size_in_source_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  batch_size: 1000
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("batch_size"),
        "expected batch_size mention: {msg}"
    );
    assert!(
        msg.contains("source.tuning"),
        "expected hint about tuning: {msg}"
    );
}

#[test]
fn chunk_column_without_chunked_mode_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    table: events
    chunk_column: id
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("chunk_column"), "names the knob: {msg}");
    assert!(msg.contains("mode: chunked"), "points at the fix: {msg}");
}

#[test]
fn nondefault_chunk_size_without_chunked_mode_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    chunk_size: 5000
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("chunk_size"), "names the knob: {msg}");
    assert!(msg.contains("mode: chunked"), "points at the fix: {msg}");
}

#[test]
fn chunk_knobs_accepted_under_chunked_mode() {
    let chunked = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: chunked
    table: events
    chunk_column: id
    chunk_size: 5000
    chunk_checkpoint: true
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(chunked).is_ok(),
        "chunk knobs must be accepted under mode: chunked"
    );

    let default_size_full = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(default_size_full).is_ok(),
        "a full export that never touches chunk knobs must stay valid"
    );
}

#[test]
fn cdc_tables_entry_with_traversal_rejected_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: leak
    mode: cdc
    tables: ["../../evil"]
    format: parquet
    cdc:
      slot: s
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("filename-safe"), "names the class: {msg}");
}

#[test]
fn partition_by_with_cdc_mode_rejected_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: cdc
    table: events
    partition_by: created_at
    format: parquet
    cdc:
      slot: s
    destination:
      type: local
      path: ./out
      prefix: "p/{partition}/"
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("partition_by"), "names the knob: {msg}");
    assert!(
        msg.to_lowercase().contains("cdc"),
        "names the incompatible mode: {msg}"
    );
}

#[test]
fn partition_by_column_name_traversal_rejected_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    partition_by: "../x"
    format: parquet
    destination:
      type: local
      path: ./out
      prefix: "p/{partition}/"
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("filename-safe"), "names the class: {msg}");
}

#[test]
fn partition_by_refuses_time_window_and_chunk_by_key_at_load() {
    let yaml = |extra: &str| {
        format!(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    table: events
    partition_by: created_at
    format: parquet
{extra}
    destination:
      type: local
      path: ./out
      prefix: "p/{{partition}}/"
"#
        )
    };
    let tw = format!(
        "{:#}",
        Config::from_yaml(&yaml(
            "    mode: time_window\n    time_column: created_at\n    days_window: 3"
        ))
        .unwrap_err()
    );
    assert!(
        tw.contains("partition_by is not compatible with `mode:"),
        "{tw}"
    );
    let key = format!(
        "{:#}",
        Config::from_yaml(&yaml("    mode: chunked\n    chunk_by_key: id")).unwrap_err()
    );
    assert!(
        key.contains("partition_by is not compatible with chunk_by_key"),
        "{key}"
    );
}

#[test]
fn partition_by_without_token_rejected_at_check_time() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    partition_by: created_at
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains("{partition}"),
        "names the missing token: {msg}"
    );
}

#[test]
fn chunk_size_and_memory_mb_both_set_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: chunked
    table: events
    chunk_column: id
    chunk_size: 5000
    chunk_size_memory_mb: 256
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("chunk_size"), "names the knob: {msg}");
    assert!(
        msg.contains("mutually exclusive"),
        "explains the rule: {msg}"
    );
}

#[test]
fn valid_partition_by_and_tables_configs_are_accepted() {
    let partitioned = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    partition_by: created_at
    format: parquet
    destination:
      type: local
      path: ./out
      prefix: "events/{partition}/"
"#;
    assert!(
        Config::from_yaml(partitioned).is_ok(),
        "a valid partition_by export must still load"
    );

    let cdc_tables = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: cdc
    tables: ["orders", "public.customers"]
    format: parquet
    cdc:
      slot: s
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(cdc_tables).is_ok(),
        "a well-formed multi-table CDC export (incl. a schema-qualified name) must still load"
    );
}

#[test]
fn misplaced_profile_in_source_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  profile: fast
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("profile"), "expected profile mention: {msg}");
    assert!(msg.contains("source.tuning"), "expected hint: {msg}");
}

#[test]
fn misplaced_multiple_tuning_fields_in_source_all_listed() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  batch_size: 500
  throttle_ms: 100
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("batch_size"), "missing batch_size: {msg}");
    assert!(msg.contains("throttle_ms"), "missing throttle_ms: {msg}");
}

#[test]
fn misplaced_batch_size_in_export_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    query: "SELECT 1"
    format: csv
    batch_size: 2000
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("batch_size"), "expected batch_size: {msg}");
    assert!(msg.contains("orders"), "expected export name: {msg}");
    assert!(msg.contains("exports[].tuning"), "expected hint: {msg}");
}

#[test]
fn correct_tuning_placement_accepted() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  tuning:
    profile: fast
    batch_size: 1000
exports:
  - name: t
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
    tuning:
      throttle_ms: 50
"#;
    Config::from_yaml(yaml).unwrap();
}

#[test]
fn empty_exports_list_is_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports: []
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.to_lowercase().contains("export"),
        "expected error mentioning 'export' for empty exports list: {msg}"
    );
}

#[test]
fn duplicate_export_names_are_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
  - name: orders
    query: "SELECT 2"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.to_lowercase().contains("duplicate") || msg.contains("orders"),
        "expected duplicate-name error mentioning 'orders': {msg}"
    );
}

#[test]
fn chunked_with_parallel_zero_is_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT 1"
    mode: chunked
    chunk_column: id
    parallel: 0
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    assert!(
        format!("{err:#}").contains("parallel"),
        "validation must mention 'parallel'"
    );
}

#[test]
fn chunked_with_chunk_size_zero_is_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: bad
    query: "SELECT 1"
    mode: chunked
    chunk_column: id
    chunk_size: 0
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    assert!(
        format!("{err:#}").contains("chunk_size"),
        "validation must mention 'chunk_size'"
    );
}

#[test]
fn structured_source_missing_host_includes_actionable_hint() {
    let yaml = r#"
source:
  type: postgres
  user: rivet
  database: rivetdb
exports:
  - name: u
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("host"), "must name 'host': {msg}");
    assert!(
        msg.contains("Hint") && msg.contains("localhost"),
        "must include 'Hint:' with a concrete suggestion (localhost): {msg}"
    );
    assert!(
        msg.contains("url_env") || msg.contains("DATABASE_URL"),
        "must offer the URL-based alternative: {msg}"
    );
}

#[test]
fn url_env_missing_var_lists_export_command_and_alternative() {
    unsafe { std::env::remove_var("RIVET_DOCTEST_DATABASE_URL_X") };
    let yaml = r#"
source:
  type: postgres
  url_env: RIVET_DOCTEST_DATABASE_URL_X
exports:
  - name: u
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    let err = cfg.source.resolve_url().unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("RIVET_DOCTEST_DATABASE_URL_X") && msg.contains("not set"),
        "must name the missing var: {msg}"
    );
    assert!(
        msg.contains("export"),
        "must show the `export VAR=...` shell hint: {msg}"
    );
    assert!(
        msg.contains("postgresql://"),
        "must include a concrete URL example: {msg}"
    );
}

#[test]
fn password_env_missing_var_includes_export_hint() {
    unsafe { std::env::remove_var("RIVET_DOCTEST_PASSWORD_Y") };
    let yaml = r#"
source:
  type: postgres
  host: localhost
  user: rivet
  database: rivetdb
  password_env: RIVET_DOCTEST_PASSWORD_Y
exports:
  - name: u
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let cfg = Config::from_yaml(yaml).unwrap();
    let err = cfg.source.resolve_url().unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("RIVET_DOCTEST_PASSWORD_Y") && msg.contains("password_env"),
        "must name the missing var + the field that referenced it: {msg}"
    );
    assert!(
        msg.contains("export"),
        "must show the `export VAR=...` shell hint: {msg}"
    );
}

#[test]
fn mixed_url_and_structured_fields_error_explains_choice() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  host: otherhost
  user: u
  database: d
exports:
  - name: u
    query: "SELECT 1"
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("Hint") && msg.contains("ambiguous"),
        "must explain why mixing is rejected: {msg}"
    );
}

#[test]
fn query_file_traversal_rejected_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: u
    query_file: ../../../../etc/passwd
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("must not contain '..'") && msg.contains("query_file"),
        "expected traversal-rejection at config-load; got: {msg}"
    );
}

#[test]
fn query_file_absolute_path_rejected_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: u
    query_file: /etc/passwd
    format: csv
    destination:
      type: local
      path: ./out
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("must be a relative path") && msg.contains("query_file"),
        "expected absolute-path rejection at config-load; got: {msg}"
    );
}

#[test]
fn query_file_relative_path_accepted_at_load() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: u
    query_file: queries/users.sql
    format: csv
    destination:
      type: local
      path: ./out
"#;
    Config::from_yaml(yaml).expect("relative path must pass validation");
}

#[test]
fn tab_indentation_gets_a_spaces_hint() {
    let yaml = "source:\n  type: postgres\n\tbad: tab\nexports: []\n";
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("TAB") && msg.contains("spaces"),
        "expected a tab→spaces hint, got: {msg}"
    );
}

#[test]
fn missing_source_field_gets_a_remediation_hint() {
    let yaml = "exports:\n  - name: t\n    query: \"SELECT 1\"\n    format: csv\n    destination: {type: local, path: /tmp}\n";
    let err = Config::from_yaml(yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("missing field `source`"), "got: {msg}");
    assert!(
        msg.contains("rivet init"),
        "expected a `rivet init` remediation hint, got: {msg}"
    );
}

fn cdc_pair_yaml(source: &str, cdc_a: &str, cdc_b: &str) -> String {
    format!(
        r#"
source:
  type: {source}
  url: "{source}://localhost/test"
exports:
  - name: orders_cdc
    table: orders
    mode: cdc
    format: parquet
    {cdc_a}
    destination:
      type: local
      path: ./out/orders
  - name: users_cdc
    table: users
    mode: cdc
    format: parquet
    {cdc_b}
    destination:
      type: local
      path: ./out/users
"#
    )
}

#[test]
fn two_pg_cdc_exports_defaulting_to_the_same_slot_are_rejected() {
    let yaml = cdc_pair_yaml("postgres", "", "");
    let err = Config::from_yaml(&yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("rivet_slot") && msg.contains("slot"),
        "expected a same-slot conflict naming the defaulted 'rivet_slot': {msg}"
    );
}

#[test]
fn two_cdc_exports_with_the_same_explicit_slot_are_rejected() {
    let yaml = cdc_pair_yaml(
        "postgres",
        "cdc: { slot: shared_slot }",
        "cdc: { slot: shared_slot }",
    );
    let err = Config::from_yaml(&yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("shared_slot"),
        "expected a same-slot conflict naming 'shared_slot': {msg}"
    );
}

#[test]
fn two_mysql_cdc_exports_defaulting_to_the_same_server_id_are_rejected() {
    let yaml = cdc_pair_yaml(
        "mysql",
        "cdc: { checkpoint: /tmp/ck_a }",
        "cdc: { checkpoint: /tmp/ck_b }",
    );
    let err = Config::from_yaml(&yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("4271") && msg.contains("server_id"),
        "expected a same-server_id conflict naming the defaulted 4271: {msg}"
    );
}

/// `Orders.ckpt` and `orders.ckpt` are two strings and ONE file on macOS / Windows.
#[test]
fn two_cdc_exports_whose_checkpoints_differ_only_by_case_are_rejected() {
    let yaml = cdc_pair_yaml(
        "postgres",
        "cdc: { slot: slot_a, checkpoint: ./cdc/Orders.ckpt }",
        "cdc: { slot: slot_b, checkpoint: ./cdc/orders.ckpt }",
    );
    let err = Config::from_yaml(&yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("checkpoint") && msg.contains("case-insensitively"),
        "expected a case-folded checkpoint conflict: {msg}"
    );
}

#[test]
fn two_cdc_exports_sharing_a_checkpoint_path_are_rejected() {
    let yaml = cdc_pair_yaml(
        "postgres",
        "cdc: { slot: slot_a, checkpoint: /var/lib/rivet/same.ckpt }",
        "cdc: { slot: slot_b, checkpoint: /var/lib/rivet/same.ckpt }",
    );
    let err = Config::from_yaml(&yaml).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("same.ckpt") && msg.contains("checkpoint"),
        "expected a shared-checkpoint conflict naming the path: {msg}"
    );
}

#[test]
fn cdc_exports_with_distinct_resources_validate_fine() {
    let yaml = cdc_pair_yaml(
        "postgres",
        "cdc: { slot: slot_orders, checkpoint: /var/lib/rivet/orders.ckpt }",
        "cdc: { slot: slot_users, checkpoint: /var/lib/rivet/users.ckpt }",
    );
    Config::from_yaml(&yaml).expect("distinct slots + checkpoints must validate");
}

#[test]
fn mysql_cdc_exports_with_distinct_server_ids_validate_fine() {
    let yaml = cdc_pair_yaml(
        "mysql",
        "cdc: { server_id: 4271, checkpoint: /tmp/ck_a }",
        "cdc: { server_id: 4272, checkpoint: /tmp/ck_b }",
    );
    Config::from_yaml(&yaml).expect("distinct server_ids must validate");
}

#[test]
fn cdc_table_and_tables_are_mutually_exclusive() {
    let yaml = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: app_cdc
    table: orders
    tables: [orders, users]
    mode: cdc
    format: parquet
    cdc: { slot: s1 }
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains(
            "export 'app_cdc': `table:` and `tables:` are mutually exclusive — use \
             `tables: [a, b]` for a multi-table stream"
        ),
        "{msg}"
    );
}

#[test]
fn cdc_tables_must_be_nonempty_and_unique() {
    let empty = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: app_cdc
    tables: []
    mode: cdc
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(empty).unwrap_err());
    assert!(msg.contains("at least one table"), "{msg}");

    let dup = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: app_cdc
    tables: [orders, orders]
    mode: cdc
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(dup).unwrap_err());
    assert!(msg.contains("duplicate table"), "{msg}");
}

#[test]
fn cdc_tables_on_mssql_is_rejected_for_now() {
    let yaml = r#"
source: { type: mssql, url: "sqlserver://sa:x@localhost:1434/rivet" }
exports:
  - name: app_cdc
    tables: [orders, users]
    mode: cdc
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("not yet supported for SQL Server"), "{msg}");
}

#[test]
fn cdc_tables_multi_table_stream_validates_on_postgres_and_mysql() {
    for source in ["postgres", "mysql"] {
        let yaml = format!(
            r#"
source: {{ type: {source}, url: "{source}://localhost/test" }}
exports:
  - name: app_cdc
    tables: [orders, users]
    mode: cdc
    format: parquet
    cdc: {{ slot: s1, server_id: 5000, checkpoint: /tmp/app.ckpt }}
    destination: {{ type: local, path: ./out }}
"#
        );
        Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("{source} multi-table cdc must validate: {e:#}"));
    }
}

/// `partition_by` on a Mongo `mode: full` export reached `quote_ident`'s `unreachable!` at run time.
#[test]
fn mongo_partition_by_is_rejected_at_load() {
    let yaml = r#"
source: { type: mongo, url: "mongodb://localhost:27017/testdb" }
exports:
  - name: e
    table: events
    mode: full
    partition_by: created_at
    format: parquet
    destination: { type: local, path: "./out/{partition}" }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains("export 'e': partition_by is not supported on a Mongo source"),
        "{msg}"
    );
}

#[test]
fn mongo_non_full_or_cdc_mode_is_rejected() {
    for (mode, extra) in [
        ("incremental", ""),
        ("incremental", "\n    cursor_column: updated_at"),
        ("chunked", ""),
        ("time_window", ""),
    ] {
        let yaml = format!(
            r#"
source: {{ type: mongo, url: "mongodb://localhost:27017/testdb" }}
exports:
  - name: t
    table: t
    mode: {mode}{extra}
    format: parquet
    destination: {{ type: local, path: ./out }}
"#
        );
        let msg = format!("{:#}", Config::from_yaml(&yaml).unwrap_err());
        assert!(
            msg.contains(&format!(
                "export 't': source type 'Mongo' supports `mode: full` (batch) and `mode: cdc` \
                 (change streams) (got `mode: {mode}`). MongoDB has no SQL"
            )),
            "mongo mode:{mode} must be rejected with the mode-unsupported message, got: {msg}"
        );
    }
}

#[test]
fn mongo_parallel_plus_resume_is_rejected() {
    let yaml = r#"
source:
  type: mongo
  url: "mongodb://localhost:27017/testdb"
  mongo:
    resume: true
exports:
  - name: t
    table: t
    mode: full
    parallel: 2
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains("resume") && msg.contains("parallel") && msg.contains("silently ignored"),
        "mongo parallel+resume must be rejected naming the silent-ignore risk, got: {msg}"
    );
}

#[test]
fn cdc_until_current_defaults_to_true_not_the_streaming_daemon() {
    let yaml = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: t
    table: t
    mode: cdc
    format: parquet
    cdc: { slot: s1 }
    destination: { type: local, path: ./out }
"#;
    let cfg = Config::from_yaml(yaml).expect("valid cdc config");
    assert!(
        cfg.exports[0]
            .cdc
            .as_ref()
            .expect("cdc block")
            .until_current,
        "omitting until_current must default to true (bounded), not the streaming daemon"
    );
}

#[test]
fn cdc_export_config_rust_default_is_bounded_not_a_daemon() {
    use crate::config::CdcExportConfig;
    use crate::source::cdc::DrainMode;
    let d = CdcExportConfig::default();
    assert!(
        d.until_current,
        "CdcExportConfig::default().until_current must be true (bounded), not the daemon default"
    );
    assert!(
        matches!(
            DrainMode::from_until_current(d.until_current),
            DrainMode::BoundedAtOpen
        ),
        "an omitted cdc: block (unwrap_or_default) must resolve to a bounded drain"
    );
}

#[test]
fn tables_outside_cdc_mode_is_rejected() {
    let yaml = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: orders
    tables: [orders, users]
    mode: full
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("only valid with `mode: cdc`"), "{msg}");
}

#[test]
fn qualified_override_for_unknown_table_is_rejected() {
    let yaml = r#"
source: { type: mysql, url: "mysql://localhost/test" }
exports:
  - name: app_cdc
    tables: [orders, users]
    mode: cdc
    format: parquet
    columns: { "ghost.v": "decimal(20,0)" }
    cdc: { checkpoint: /tmp/a.ckpt, server_id: 5001 }
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains("ghost") && msg.contains("does not capture"),
        "a qualified override must name a captured table: {msg}"
    );
}

#[test]
fn qualified_override_on_query_export_is_rejected() {
    let yaml = r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - name: orders
    query: "SELECT 1 AS v"
    mode: full
    format: parquet
    columns: { "orders.v": "int8" }
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(
        msg.contains("query"),
        "qualified overrides need a table-shaped export: {msg}"
    );
}

#[test]
fn qualified_override_matching_the_export_table_validates() {
    let yaml = r#"
source: { type: mysql, url: "mysql://localhost/test" }
exports:
  - name: app_cdc
    tables: [orders, users]
    mode: cdc
    format: parquet
    columns: { "orders.v": "decimal(20,0)", v: text }
    cdc: { checkpoint: /tmp/a.ckpt, server_id: 5001 }
    destination: { type: local, path: ./out }
"#;
    Config::from_yaml(yaml).expect("qualified + bare keys must validate");
}

#[test]
fn initial_snapshot_rejects_a_table_named_snapshot() {
    let yaml = r#"
source: { type: mysql, url: "mysql://localhost/test" }
exports:
  - name: app_cdc
    tables: [orders, snapshot]
    mode: cdc
    format: parquet
    cdc: { initial: snapshot, checkpoint: /tmp/a.ckpt, server_id: 5001 }
    destination: { type: local, path: ./out }
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("snapshot"), "must name the collision: {msg}");
}

#[test]
fn initial_mode_without_a_server_side_anchor_requires_a_checkpoint() {
    let yaml = |engine: &str, url: &str, extra: &str| {
        format!(
            "source: {{ type: {engine}, url: \"{url}\" }}\n\
             exports:\n  - name: c\n    table: orders\n    mode: cdc\n    format: parquet\n    \
             cdc: {{ initial: snapshot{extra} }}\n    \
             destination: {{ type: local, path: ./out }}\n"
        )
    };
    for (engine, url, sid) in [
        ("mysql", "mysql://localhost/test", ", server_id: 5001"),
        ("mssql", "mssql://sa:p@localhost/test", ""),
    ] {
        let msg = format!(
            "{:#}",
            Config::from_yaml(&yaml(engine, url, sid)).unwrap_err()
        );
        assert!(
            msg.contains("cdc.checkpoint") && msg.contains("cdc.initial"),
            "{engine} `initial:` without a checkpoint must be refused at config load, \
             naming the setting that is missing; got: {msg}"
        );
        Config::from_yaml(&yaml(
            engine,
            url,
            &format!(", checkpoint: /tmp/a.ckpt{sid}"),
        ))
        .unwrap_or_else(|e| panic!("{engine} `initial:` + checkpoint must load: {e:#}"));
    }
    Config::from_yaml(&yaml("postgres", "postgresql://localhost/test", ""))
        .expect("postgres anchors in the slot, so no checkpoint file is required");
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig {
        cases: 128, ..Default::default()
    })]

    #[test]
    fn config_parse_is_total_over_arbitrary_yaml(junk in ".{0,300}") {
        let _ = Config::from_yaml(&junk);
    }

    #[test]
    fn config_parse_is_total_over_structured_hostility(
        name in ".{0,30}",
        table in ".{0,30}",
        colkey in ".{0,20}",
        colval in ".{0,20}",
    ) {
        let yaml = format!(
            "source: {{ type: mysql, url: \"mysql://u:p@h/db\" }}\nexports:\n  - name: {name:?}\n    table: {table:?}\n    mode: cdc\n    format: parquet\n    columns: {{ {colkey:?}: {colval:?} }}\n    cdc: {{ checkpoint: /tmp/x, server_id: 5001 }}\n    destination: {{ type: local, path: ./out }}\n"
        );
        let _ = Config::from_yaml(&yaml);
    }
}

#[test]
fn keyset_incremental_without_chunked_mode_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: full
    table: events
    keyset_incremental: true
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("keyset_incremental"), "names the knob: {msg}");
    assert!(msg.contains("mode: chunked"), "points at the fix: {msg}");
}

fn settle_yaml(mode_lines: &str, settle: &str) -> String {
    format!(
        r#"
source:
  type: mysql
  url: "mysql://localhost/test"
exports:
  - name: t
    query: "SELECT * FROM events"
{mode_lines}
    settle: {settle}
    format: parquet
    destination:
      type: local
      path: ./out
"#
    )
}

#[test]
fn settle_outside_incremental_mode_rejected() {
    let yaml = settle_yaml("    mode: full", "{ after: 1h }");
    let msg = format!("{:#}", Config::from_yaml(&yaml).unwrap_err());
    assert!(
        msg.contains("settle") && msg.contains("mode: incremental"),
        "{msg}"
    );
}

#[test]
fn settle_after_must_be_a_positive_duration_with_a_unit() {
    for bad in ["3600", "0h", "1x", "h", "-1h", "1.5h", "99999999d"] {
        let yaml = settle_yaml(
            "    mode: incremental\n    cursor_column: id",
            &format!("{{ after: \"{bad}\" }}"),
        );
        let msg = format!("{:#}", Config::from_yaml(&yaml).unwrap_err());
        assert!(msg.contains("settle.after"), "{bad}: {msg}");
    }
}

#[test]
fn settle_accepted_under_incremental() {
    for settle in [
        "{ after: 1h }",
        "{ after: 90s, column: server_time }",
        "{ after: 2d }",
    ] {
        let yaml = settle_yaml("    mode: incremental\n    cursor_column: id", settle);
        Config::from_yaml(&yaml).unwrap_or_else(|e| panic!("{settle}: {e:#}"));
    }
}

#[test]
fn settle_unknown_key_rejected() {
    let yaml = settle_yaml(
        "    mode: incremental\n    cursor_column: id",
        "{ after: 1h, colum: ts }",
    );
    assert!(Config::from_yaml(&yaml).is_err());
}

#[test]
fn keyset_incremental_requires_chunk_by_key() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: chunked
    table: events
    chunk_column: id
    keyset_incremental: true
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("keyset_incremental"), "names the knob: {msg}");
    assert!(msg.contains("chunk_by_key"), "points at the fix: {msg}");
}

#[test]
fn keyset_incremental_accepted_under_chunked_with_key() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: chunked
    table: events
    chunk_by_key: id
    keyset_incremental: true
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(yaml).is_ok(),
        "keyset_incremental must be accepted under chunked + chunk_by_key"
    );
}

#[test]
fn mongo_resume_without_page_size_rejected() {
    let yaml = r#"
source:
  type: mongo
  url: "mongodb://localhost/test"
  mongo:
    resume: true
exports:
  - name: t
    mode: full
    table: events
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("resume"), "names the knob: {msg}");
    assert!(msg.contains("page_size"), "points at the fix: {msg}");
}

#[test]
fn mongo_resume_accepted_with_page_size() {
    let yaml = r#"
source:
  type: mongo
  url: "mongodb://localhost/test"
  mongo:
    resume: true
    page_size: 5000
exports:
  - name: t
    mode: full
    table: events
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(yaml).is_ok(),
        "resume must be accepted with page_size (keyset paging)"
    );
}

#[test]
fn gzip_compression_level_above_9_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    table: events
    format: parquet
    compression: gzip
    compression_level: 10
    destination:
      type: local
      path: ./out
"#;
    let msg = format!("{:#}", Config::from_yaml(yaml).unwrap_err());
    assert!(msg.contains("gzip"), "names the codec: {msg}");
    assert!(msg.contains("0..9"), "states the real ceiling: {msg}");
}

#[test]
fn gzip_compression_level_9_accepted() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    table: events
    format: parquet
    compression: gzip
    compression_level: 9
    destination:
      type: local
      path: ./out
"#;
    assert!(Config::from_yaml(yaml).is_ok(), "level 9 is the valid max");
}

#[test]
fn cdc_typoed_key_rejected_not_silently_defaulted() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: t
    mode: cdc
    table: events
    format: parquet
    cdc:
      checkpont: /tmp/x
      slot: s
    destination:
      type: local
      path: ./out
"#;
    assert!(
        Config::from_yaml(yaml).is_err(),
        "a typo'd CDC key must be rejected, not silently defaulted"
    );
}

/// #173: the misplaced-tuning-field detector's list must cover EVERY TuningConfig field.
#[test]
fn misplaced_tuning_list_covers_every_field() {
    let schema = schemars::schema_for!(crate::tuning::TuningConfig);
    let val = serde_json::to_value(&schema).unwrap();
    let props: std::collections::BTreeSet<String> = val["properties"]
        .as_object()
        .expect("TuningConfig schema has properties")
        .keys()
        .cloned()
        .collect();
    let listed: std::collections::BTreeSet<String> = crate::config::TUNING_FIELD_NAMES
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(
        listed, props,
        "TUNING_FIELD_NAMES must equal TuningConfig's own fields (schema-derived)"
    );
}

/// `deleted_flag` decides whether the base carries `__is_deleted`.
#[test]
fn deleted_flag_derives_from_the_mode_and_is_overridable_at_every_layer() {
    use crate::load::plan::resolved_deleted_flag;

    let cfg = |export_body: &str, section: &str| {
        Config::from_yaml(&format!(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n{export_body}\
             load:\n  target: bigquery\n  project: p\n  dataset: d{section}\n"
        ))
        .unwrap_or_else(|e| panic!("fixture must load: {e:#}"))
    };
    let full = |load: &str| {
        format!(
            "  - name: t\n    table: t\n    mode: full\n    format: parquet\n    \
             destination: {{ type: gcs, bucket: b, prefix: t/ }}\n{load}"
        )
    };
    let stream = |load: &str| {
        format!(
            "  - name: cdc\n    tables: [orders, customers]\n    mode: cdc\n    format: parquet\n    \
             cdc: {{ checkpoint: ./c.ckpt }}\n    destination: {{ type: gcs, bucket: b, prefix: cdc/ }}\n{load}"
        )
    };
    let flag = |c: &Config, table: Option<&str>| resolved_deleted_flag(c, &c.exports[0], table);

    assert!(
        !flag(&cfg(&full(""), ""), None),
        "a query-based export cannot express a delete, so it must not pay a column for one"
    );
    assert!(
        flag(&cfg(&stream(""), ""), None),
        "a CDC stream expresses deletes, so its base carries the flag by default"
    );

    assert!(
        !flag(&cfg(&stream(""), "\n  deleted_flag: false"), None),
        "`deleted_flag: false` must suppress the flag the CDC mode would have derived"
    );
    assert!(
        flag(&cfg(&full(""), "\n  deleted_flag: true"), None),
        "`deleted_flag: true` must reach a non-CDC export the derivation would have left bare"
    );

    assert!(
        flag(
            &cfg(
                &full("    load: { deleted_flag: true }\n"),
                "\n  deleted_flag: false"
            ),
            None
        ),
        "an export's `load:` must win over the shared section"
    );

    let per_table = cfg(
        &stream(
            "    load: { deleted_flag: false, tables: { customers: { deleted_flag: true } } }\n",
        ),
        "",
    );
    assert!(
        !flag(&per_table, Some("orders")),
        "a captured table with no block of its own inherits the export's value"
    );
    assert!(
        flag(&per_table, Some("customers")),
        "`load.tables.customers.deleted_flag` must be the third and last layer applied — \
         the layer a reader that stops at the export's block silently drops"
    );
}

/// `allow_source_drift`, `gc_orphans` and `cleanup_source` are the booleans of the typed `load:` block.
#[test]
fn load_block_flags_are_typed_overridable_and_a_typo_is_refused() {
    let head = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
load:
  target: bigquery
  project: p
  dataset: d
  FLAG: true
  gc_orphans: true
  cleanup_source: true
exports:
  - name: t
    table: t
    format: parquet
    destination:
      type: local
      path: ./out
"#;
    let yaml = |flag: &str, export_load: &str| head.replace("FLAG", flag).to_string() + export_load;

    let cfg = Config::from_yaml(&yaml(
        "allow_source_drift",
        "    load: { allow_source_drift: false }\n",
    ))
    .unwrap();
    let load = cfg.load.as_ref().expect("the typed load block");
    assert!(load.allow_source_drift && load.gc_orphans && load.cleanup_source);
    let eff = load.with_override(cfg.exports[0].load.as_ref().expect("the override"));
    assert!(
        !eff.allow_source_drift,
        "the export override flips the flag"
    );
    assert!(
        eff.gc_orphans && eff.cleanup_source,
        "and inherits the rest"
    );

    let err = format!(
        "{:#}",
        Config::from_yaml(&yaml("allow_source_drfit", "")).unwrap_err()
    );
    assert!(err.contains("allow_source_drfit"), "{err}");
    let err = format!(
        "{:#}",
        Config::from_yaml(&yaml(
            "allow_source_drift",
            "    load: { allow_source_drfit: false }\n"
        ))
        .unwrap_err()
    );
    assert!(err.contains("allow_source_drfit"), "{err}");
}

/// `layout: base_buffer` promises `rivet compact`, which BigQuery and Snowflake run.
#[test]
fn a_base_and_buffer_layout_needs_a_compacting_warehouse() {
    let cfg = |target: &str, export_load: &str| {
        format!(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n  - name: t\n    \
             table: t\n    mode: incremental\n    cursor_column: updated_at\n    format: parquet\n    \
             destination: {{ type: gcs, bucket: b, prefix: t/ }}\n{export_load}load:\n{target}"
        )
    };
    let snowflake = "  target: snowflake\n  account: a\n  user: u\n  private_key_path: /k.p8\n  warehouse: w\n  database: d\n  \
                     schema: s\n  storage_integration: i\n";
    let bigquery = "  target: bigquery\n  project: p\n  dataset: d\n";
    let clickhouse = "  target: clickhouse\n  url: \"http://localhost:8123\"\n  database: d\n  \
                      user: u\n  password_env: CH_PW\n";

    let err = format!(
        "{:#}",
        Config::from_yaml(&cfg(&format!("{clickhouse}  layout: base_buffer\n"), "")).unwrap_err()
    );
    assert!(
        err.contains("`load.layout`")
            && err.contains("`base_buffer` needs `target: bigquery` or `target: snowflake`")
            && err.contains("does not run on ClickHouse"),
        "{err}"
    );
    let err = format!(
        "{:#}",
        Config::from_yaml(&cfg(clickhouse, "    load: { layout: base_buffer }\n")).unwrap_err()
    );
    assert!(err.contains("export 't': `load.layout`"), "{err}");

    Config::from_yaml(&cfg(&format!("{bigquery}  layout: base_buffer\n"), ""))
        .expect("BigQuery compacts, so it may promise a base and a buffer");
    Config::from_yaml(&cfg(&format!("{snowflake}  layout: base_buffer\n"), ""))
        .expect("Snowflake compacts, so it may promise a base and a buffer");
    Config::from_yaml(&cfg(snowflake, "    load: { layout: base_buffer }\n"))
        .expect("an export's own key is taken on Snowflake too");
    Config::from_yaml(&cfg(clickhouse, "")).expect("no key written, no promise made");
}

/// On Snowflake `base_buffer` is the default, so a CDC stream that names nothing to build the base from would start it empty.
#[test]
fn a_snowflake_cdc_stream_without_a_baseline_is_refused_at_config_load() {
    let snowflake = "  target: snowflake\n  account: a\n  user: u\n  private_key_path: /k.p8\n  warehouse: w\n  database: d\n  \
                     schema: s\n  storage_integration: i\n";
    let bigquery = "  target: bigquery\n  project: p\n  dataset: d\n";
    let clickhouse = "  target: clickhouse\n  url: \"http://localhost:8123\"\n  database: d\n  \
                      user: u\n  password_env: CH_PW\n";
    let cfg = |load: &str, stream: &str, extra: &str| {
        format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/app\"\nexports:\n\
             \x20 - name: a_base\n    table: a\n    mode: full\n    format: parquet\n    \
             destination: {{ type: gcs, bucket: b, prefix: a/ }}\n\
             \x20 - name: b_base\n    table: b\n    mode: full\n    format: parquet\n    \
             destination: {{ type: gcs, bucket: b, prefix: b/ }}\n\
             \x20 - name: stream\n    tables: [a, b]\n    mode: cdc\n    format: parquet\n{stream}    \
             destination: {{ type: gcs, bucket: b, prefix: cdc/ }}\nload:\n{load}{extra}"
        )
    };
    let refused = |yaml: String| {
        let e = Config::from_yaml(&yaml).expect_err("a base with nothing to start from is refused");
        (
            format!("{e:#}"),
            crate::error::error_code(&e),
            crate::error::classify_exit(&e),
        )
    };
    let none = "    cdc: { slot: s }\n";
    let snapshot = "    cdc: { slot: s, initial: snapshot }\n";
    let backfill = "    cdc: { slot: s, backfill: auto }\n";

    let (said, code, exit) = refused(cfg(snowflake, none, ""));
    assert_eq!(code, Some("RIVET_CONFIG_LOAD_BLOCK_INVALID"), "{said}");
    assert_eq!(exit, 1, "a config usage stop exits 1: {said}");
    for want in [
        "export 'stream' (table 'a')",
        "on `target: snowflake` a `mode: cdc` export keeps a base table and a buffer",
        "neither `cdc.backfill:` nor `cdc.initial: snapshot`",
        "add `cdc.backfill:` (or `cdc.initial: snapshot`) to build the base from a snapshot of the table",
        "or write `load.layout: log_view` to keep the change log and its current-state view",
    ] {
        assert!(said.contains(want), "missing `{want}` in: {said}");
    }
    let (said, _, _) = refused(cfg(snowflake, none, "  layout: base_buffer\n"));
    assert!(
        said.contains("export 'stream'"),
        "a written base_buffer is no baseline: {said}"
    );

    for (what, yaml) in [
        ("initial: snapshot", cfg(snowflake, snapshot, "")),
        ("backfill: auto", cfg(snowflake, backfill, "")),
        (
            "layout: log_view written",
            cfg(snowflake, none, "  layout: log_view\n"),
        ),
        (
            "export load override",
            cfg(
                snowflake,
                &format!("{none}    load: {{ layout: log_view }}\n"),
                "",
            ),
        ),
        (
            "every table overridden",
            cfg(
                snowflake,
                &format!(
                    "{none}    load: {{ tables: {{ a: {{ layout: log_view }}, b: {{ layout: log_view }} }} }}\n"
                ),
                "",
            ),
        ),
        ("BigQuery, no baseline", cfg(bigquery, none, "")),
        (
            "BigQuery, written base_buffer",
            cfg(bigquery, none, "  layout: base_buffer\n"),
        ),
        ("ClickHouse, no baseline", cfg(clickhouse, none, "")),
    ] {
        Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("{what}: loads as before: {e:#}\n{yaml}"));
    }

    let (said, _, _) = refused(cfg(
        snowflake,
        &format!("{none}    load: {{ tables: {{ a: {{ layout: log_view }} }} }}\n"),
        "",
    ));
    assert!(
        said.contains("(table 'b')") && !said.contains("(table 'a')"),
        "only the table left without a baseline or a log_view is named: {said}"
    );

    let incremental = "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n  - name: t\n    \
                       table: t\n    mode: incremental\n    cursor_column: updated_at\n    format: parquet\n    \
                       destination: { type: gcs, bucket: b, prefix: t/ }\nload:\n";
    Config::from_yaml(&format!("{incremental}{snowflake}"))
        .expect("an incremental export builds its base from its first pass");
}

/// A ClickHouse `load:` carries `url`, `database`, `user` and `password_env`.
#[test]
fn a_clickhouse_load_names_its_own_fields_and_refuses_foreign_ones() {
    let cfg = |load: &str| {
        format!(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    \
             table: t\n    mode: full\n    format: parquet\n    \
             destination: {{ type: gcs, bucket: b, prefix: t/ }}\nload:\n  target: clickhouse\n{load}"
        )
    };
    let own = "  url: \"http://localhost:8123\"\n  database: d\n  user: u\n  password_env: CH_PW\n";
    let c = Config::from_yaml(&cfg(own)).expect("a complete ClickHouse load");
    assert_eq!(
        c.load.expect("load").target,
        load::LoadTarget::Clickhouse {
            url: "http://localhost:8123".into(),
            database: "d".into(),
            user: "u".into(),
            password_env: "CH_PW".into(),
            named_collection: None,
            ca_file: None,
            allow_plaintext: false,
        }
    );
    let pulled = Config::from_yaml(&cfg(&format!("{own}  named_collection: gcs_raw\n")))
        .expect("a named collection is optional and owned by ClickHouse");
    assert!(matches!(
        pulled.load.expect("load").target,
        load::LoadTarget::Clickhouse { named_collection: Some(ref n), .. } if n == "gcs_raw"
    ));
    let err = |load: &str| format!("{:#}", Config::from_yaml(&cfg(load)).unwrap_err());
    let missing = err("  url: \"http://localhost:8123\"\n  database: d\n  user: u\n");
    assert!(missing.contains("has no `password_env`"), "{missing}");
    let bq = err(&format!("{own}  project: p\n"));
    assert!(bq.contains("carries `project`, a `bigquery` field"), "{bq}");
    let sf = err(&format!("{own}  schema: s\n"));
    assert!(sf.contains("carries `schema`, a `snowflake` field"), "{sf}");
    let bad_nc = err(&format!("{own}  named_collection: \"x; DROP\"\n"));
    assert!(bad_nc.contains("is not a plain identifier"), "{bad_nc}");
    let ca = Config::from_yaml(&cfg(&format!("{own}  ca_file: /etc/rivet/ca.pem\n")))
        .expect("a private CA is optional");
    assert!(matches!(
        ca.load.expect("load").target,
        load::LoadTarget::Clickhouse { ca_file: Some(ref f), .. } if f == "/etc/rivet/ca.pem"
    ));
    let layout = err(&format!("{own}  layout: base_buffer\n"));
    assert!(layout.contains("does not run on ClickHouse"), "{layout}");
}

fn plaintext_cfg(load_url: &str, load_extra: &str, notifications: &str) -> String {
    format!(
        "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    \
         table: t\n    mode: full\n    format: parquet\n    \
         destination: {{ type: gcs, bucket: b, prefix: t/ }}\nload:\n  target: clickhouse\n  \
         url: \"{load_url}\"\n  database: d\n  user: u\n  password_env: CH_PW\n{load_extra}{notifications}"
    )
}

/// A ClickHouse `load.url` that is `http://` on a remote host is refused by code.
#[test]
fn a_remote_plaintext_clickhouse_url_is_refused_unless_allowed() {
    let refused = |url: &str, extra: &str| {
        let e = Config::from_yaml(&plaintext_cfg(url, extra, "")).unwrap_err();
        (
            crate::error::error_code(&e).map(str::to_string),
            format!("{e:#}"),
        )
    };
    let (code, text) = refused("http://clickhouse.internal:8123", "");
    assert_eq!(
        code.as_deref(),
        Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
        "{text}"
    );
    assert!(text.contains("`clickhouse.internal:8123`"), "{text}");
    assert!(text.contains("load.allow_plaintext: true"), "{text}");
    assert!(text.contains("https://"), "{text}");
    for url in [
        "HTTP://ch.example.com",
        "http://u:pw@ch.example.com:8123",
        "http://10.0.0.5:8123",
    ] {
        let (code, text) = refused(url, "");
        assert_eq!(
            code.as_deref(),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
            "{url}: {text}"
        );
        assert!(!text.contains("pw@"), "{text}");
    }
    for ok in [
        "https://ch.example.com:8443",
        "http://localhost:8123",
        "http://127.0.0.1:8123",
        "http://[::1]:8123",
    ] {
        Config::from_yaml(&plaintext_cfg(ok, "", "")).unwrap_or_else(|e| panic!("{ok}: {e:#}"));
    }
    let allowed = Config::from_yaml(&plaintext_cfg(
        "http://clickhouse.internal:8123",
        "  allow_plaintext: true\n",
        "",
    ))
    .expect("the operator's opt-in");
    assert!(matches!(
        allowed.load.expect("load").target,
        load::LoadTarget::Clickhouse {
            allow_plaintext: true,
            ..
        }
    ));
}

/// `allow_plaintext` is a ClickHouse field; another warehouse carrying it is refused.
#[test]
fn allow_plaintext_is_refused_on_another_warehouse() {
    let cfg = "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    \
         table: t\n    mode: full\n    format: parquet\n    \
         destination: { type: gcs, bucket: b, prefix: t/ }\nload:\n  target: bigquery\n  project: p\n  dataset: d\n  allow_plaintext: true\n";
    let err = format!("{:#}", Config::from_yaml(cfg).unwrap_err());
    assert!(
        err.contains("carries `allow_plaintext`, a `clickhouse` field"),
        "{err}"
    );
}

/// A literal Slack `webhook_url` that is `http://` on a remote host is refused by code; https and loopback load.
#[test]
fn a_remote_plaintext_slack_webhook_is_refused() {
    let slack = |url: &str| {
        format!("notifications:\n  slack:\n    webhook_url: \"{url}\"\n    on: [failure]\n")
    };
    let e = Config::from_yaml(&plaintext_cfg(
        "https://ch.example.com",
        "",
        &slack("http://hooks.internal/services/T000/B000/SECRETPATH"),
    ))
    .unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some("RIVET_CONFIG_REMOTE_PLAINTEXT")
    );
    let text = format!("{e:#}");
    assert!(text.contains("`hooks.internal`"), "{text}");
    assert!(!text.contains("SECRETPATH"), "{text}");
    for ok in [
        "https://hooks.slack.com/services/T000/B000/X",
        "http://127.0.0.1:9/services/T000/B000/X",
    ] {
        Config::from_yaml(&plaintext_cfg("https://ch.example.com", "", &slack(ok)))
            .unwrap_or_else(|e| panic!("{ok}: {e:#}"));
    }
}

/// A spelling only the HTTP client's parser reads as a remote `http://` host is refused for a ClickHouse `load.url` and a Slack `webhook_url`.
#[test]
fn a_remote_plaintext_url_in_a_spelling_the_client_normalises_is_refused() {
    let slack = |url: &str| {
        format!("notifications:\n  slack:\n    webhook_url: \"{url}\"\n    on: [failure]\n")
    };
    for url in [
        "http:/ch.example.com:8123",
        "http:ch.example.com:8123",
        "http://ch.example.com:8123\\\\@127.0.0.1:8123",
        "ht\\ttp://ch.example.com:8123",
    ] {
        let e = Config::from_yaml(&plaintext_cfg(url, "", "")).unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
            "{url}: {e:#}"
        );
        assert!(format!("{e:#}").contains("`ch.example.com:8123`"), "{url}");
        let e = Config::from_yaml(&plaintext_cfg("https://ch.example.com", "", &slack(url)))
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
            "{url}: {e:#}"
        );
        Config::from_yaml(&plaintext_cfg(url, "  allow_plaintext: true\n", ""))
            .unwrap_or_else(|e| panic!("{url}: the operator's opt-in: {e:#}"));
    }
}

/// An S3 export config whose destination carries `endpoint` and the extra `dest_extra` keys, signed with static keys.
fn remote_endpoint_cfg(dest_type: &str, endpoint: &str, dest_extra: &str) -> String {
    format!(
        "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    \
         table: t\n    mode: full\n    format: parquet\n    destination:\n      type: {dest_type}\n      \
         bucket: b\n      region: us-east-1\n      endpoint: \"{endpoint}\"\n      \
         access_key_env: AK\n      secret_key_env: SK\n{dest_extra}"
    )
}

/// The code and rendered text of a config load that must fail.
fn refusal(yaml: &str) -> (Option<String>, String) {
    let e = Config::from_yaml(yaml).unwrap_err();
    (
        crate::error::error_code(&e).map(str::to_string),
        format!("{e:#}"),
    )
}

#[test]
fn a_remote_s3_endpoint_with_credentials_needs_allow_remote_endpoint() {
    let (code, text) = refusal(&remote_endpoint_cfg(
        "s3",
        "https://minio.internal:9000",
        "",
    ));
    assert_eq!(
        code.as_deref(),
        Some("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE"),
        "{text}"
    );
    assert!(text.contains("allow_remote_endpoint: true"), "{text}");
    let cfg = Config::from_yaml(&remote_endpoint_cfg(
        "s3",
        "https://minio.internal:9000",
        "      allow_remote_endpoint: true\n",
    ))
    .expect("an opted-in https:// remote S3 endpoint is accepted");
    assert!(cfg.exports[0].destination.allow_remote_endpoint);
    Config::from_yaml(&remote_endpoint_cfg(
        "s3",
        "https://s3.example.com",
        "      allow_remote_endpoint: true\n",
    ))
    .expect("an opted-in https:// endpoint without a port is accepted");
}

#[test]
fn a_remote_http_s3_endpoint_needs_allow_plaintext_too() {
    let flag = "      allow_remote_endpoint: true\n";
    for url in ["http://minio.internal:9000", "http://10.0.0.5:9000"] {
        let (code, text) = refusal(&remote_endpoint_cfg("s3", url, flag));
        assert_eq!(
            code.as_deref(),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT"),
            "{url}: {text}"
        );
        assert!(text.contains("destination.allow_plaintext: true"), "{text}");
    }
    Config::from_yaml(&remote_endpoint_cfg(
        "s3",
        "http://minio.internal:9000",
        "      allow_remote_endpoint: true\n      allow_plaintext: true\n",
    ))
    .expect("http:// with both opt-ins is accepted");
}

#[test]
fn allow_remote_endpoint_refuses_userinfo_and_non_http_endpoints() {
    let flags = "      allow_remote_endpoint: true\n      allow_plaintext: true\n";
    for url in [
        "https://127.0.0.1@minio.internal:9000",
        "http://127.0.0.1\\\\@minio.internal:9000",
        "https://user:hunter2hunter2@minio.internal",
        "ftp://minio.internal",
        "minio.internal:9000",
        "https://minio.internal/path",
        "https://minio.internal?x=1",
        "https://minio.internal#@127.0.0.1",
        "HTTPS://minio.internal:9000",
        "Http://minio.internal:9000",
        " https://minio.internal:9000",
        "https:\\\\minio.internal:9000",
        "https:minio.internal:9000",
        "https://minio.internal:443",
        "https://MinIO.internal",
        "https://b.minio.internal",
        "https://s3.amazonaws.com",
    ] {
        let (code, text) = refusal(&remote_endpoint_cfg("s3", url, flags));
        assert_eq!(
            code.as_deref(),
            Some("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE"),
            "{url}: {text}"
        );
        assert!(!text.contains("hunter2"), "{text}");
    }
}

#[test]
fn allow_remote_endpoint_and_allow_plaintext_are_refused_where_they_would_be_ignored() {
    let cases = [
        (
            "gcs",
            "https://gcs.internal",
            "      allow_remote_endpoint: true\n",
        ),
        (
            "azure",
            "https://az.internal",
            "      allow_remote_endpoint: true\n",
        ),
        (
            "s3",
            "https://minio.internal",
            "      allow_plaintext: true\n",
        ),
    ];
    for (ty, url, extra) in cases {
        let (code, text) = refusal(&remote_endpoint_cfg(ty, url, extra));
        assert_eq!(
            code.as_deref(),
            Some("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE"),
            "{ty}: {text}"
        );
        assert!(text.contains("remove it"), "{text}");
    }
    let no_endpoint = "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: t\n    \
         table: t\n    mode: full\n    format: parquet\n    destination:\n      type: s3\n      \
         bucket: b\n      region: us-east-1\n      allow_remote_endpoint: true\n";
    let (code, text) = refusal(no_endpoint);
    assert_eq!(
        code.as_deref(),
        Some("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE"),
        "{text}"
    );
}

#[test]
fn a_loopback_s3_endpoint_is_unchanged_by_allow_remote_endpoint() {
    for extra in ["", "      allow_remote_endpoint: true\n"] {
        Config::from_yaml(&remote_endpoint_cfg("s3", "http://127.0.0.1:9000", extra))
            .unwrap_or_else(|e| panic!("{extra}: {e:#}"));
    }
}
