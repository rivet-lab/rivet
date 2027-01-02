//! Validation tests — invalid YAML combinations, error-message shape, query_file checks.

use crate::config::tests::*;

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
fn misplaced_lock_timeout_in_source_rejected() {
    let yaml = r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
  lock_timeout_s: 5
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
    assert!(msg.contains("lock_timeout_s"), "expected the field: {msg}");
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
    crate::host_env::remove("RIVET_DOCTEST_DATABASE_URL_X");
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
    crate::host_env::remove("RIVET_DOCTEST_PASSWORD_Y");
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

/// The engine x capability matrix, generated from `SourceType::ALL` and `Capability::every()`: the config check refuses a capability exactly where the seam does, with the seam's code and words.
#[test]
fn the_config_check_reads_the_capability_answer_on_every_engine() {
    let mut cells = 0;
    for engine in SourceType::ALL {
        for capability in Capability::every() {
            let Some(yaml) = crate::config::capability_cells::probe(engine, capability) else {
                continue;
            };
            cells += 1;
            let got = Config::from_yaml(&yaml);
            let cell = format!("{engine:?} x {capability:?}\n{yaml}");
            match engine.refusal(capability) {
                Some(r) => {
                    let err = got
                        .err()
                        .unwrap_or_else(|| panic!("{cell}: must be refused"));
                    assert_eq!(crate::error::code_of(&err), Some(r.code), "{cell}: {err:#}");
                    assert!(format!("{err:#}").contains(&r.why), "{cell}: {err:#}");
                }
                None => {
                    if let Err(e) = got {
                        panic!("{cell}: a supported capability must load: {e:#}");
                    }
                }
            }
        }
    }
    assert_eq!(
        cells,
        SourceType::ALL.len() * (Capability::every().len() - 1),
        "every capability but the range split has a config probe on every engine"
    );
}

#[test]
fn a_checkpointless_cdc_resume_leads_with_the_engine_and_the_checkpoint_key() {
    for engine in [SourceType::Mysql, SourceType::Oracle, SourceType::Mongo] {
        let yaml =
            crate::config::capability_cells::probe(engine, Capability::CdcResumeWithoutCheckpoint)
                .expect("every engine has the probe");
        let said = format!(
            "{:#}",
            Config::from_yaml(&yaml).expect_err("must be refused")
        );
        let lead = format!("{engine:?} `mode: cdc` requires `cdc.checkpoint:` — ");
        assert!(said.contains(&lead), "{said}");
    }
}

/// A `source.mongo:` block MongoDB refuses is ignored on every engine that does not honour it.
#[test]
fn a_mongo_block_is_read_only_by_the_engine_that_honours_it() {
    let refused: Vec<SourceType> = SourceType::ALL
        .into_iter()
        .filter(|engine| {
            let yaml = format!(
                "source: {{ type: {}, host: h, user: u, password: p, database: d, mongo: {{ resume: true, page_size: 0 }} }}\n\
                 exports:\n  - {{ name: t, table: t, mode: full, parallel: 2, format: parquet, destination: {{ type: local, path: ./out }} }}\n",
                engine.label()
            );
            Config::from_yaml(&yaml).is_err()
        })
        .collect();
    assert_eq!(refused, [SourceType::Mongo]);
}

/// Engines whose config with `exports` is refused with `text` in the message.
fn engines_refusing(exports: &str, text: &str) -> Vec<SourceType> {
    SourceType::ALL
        .into_iter()
        .filter(|engine| {
            let yaml = format!(
                "source: {{ type: {}, host: h, user: u, password: p, database: d }}\nexports:\n{exports}",
                engine.label()
            );
            Config::from_yaml(&yaml).is_err_and(|e| format!("{e:#}").contains(text))
        })
        .collect()
}

/// A bare and a schema-qualified spelling of one table collide only where a dot splits schema and table.
#[test]
fn a_bare_and_a_qualified_spelling_collide_only_on_sql_engines() {
    let exports = "  - { name: c, mode: cdc, tables: [orders, sales.orders], format: parquet, \
                   cdc: { checkpoint: ./c.ckpt }, destination: { type: local, path: ./out } }\n";
    assert_eq!(
        engines_refusing(exports, "can name the SAME relation"),
        [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle
        ]
    );
}

/// A backfill recipe over a three-part name is refused only where a table name has at most two parts.
#[test]
fn a_three_part_backfill_table_is_refused_only_on_sql_engines() {
    let exports = "  - { name: c, mode: cdc, table: app.v1.orders, format: parquet, \
                   cdc: { checkpoint: ./c.ckpt, backfill: auto }, destination: { type: local, path: ./out } }\n\
                   \x20 - { name: r, mode: full, table: app.v1.orders, format: parquet, destination: { type: local, path: ./out2 } }\n";
    assert_eq!(
        engines_refusing(exports, "must be `<name>` or `<schema>.<name>`"),
        [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle
        ]
    );
}

/// A paged MongoDB export with `resume: true` may fan out: its ranges are checkpointed like those of a SQL keyset export.
#[test]
fn mongo_parallel_plus_resume_is_accepted() {
    let yaml = r#"
source:
  type: mongo
  url: "mongodb://localhost:27017/testdb"
  mongo: { resume: true, page_size: 100 }
exports:
  - name: t
    table: t
    mode: full
    parallel: 2
    format: parquet
    destination: { type: local, path: ./out }
"#;
    let config = Config::from_yaml(yaml).expect("parallel with resume");
    assert_eq!(config.exports[0].parallel, 2);
    let unpaged = yaml.replace(", page_size: 100", "");
    let err = Config::from_yaml(&unpaged).unwrap_err();
    assert!(format!("{err:#}").contains("page_size"), "{err:#}");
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
fn settle_unknown_key_rejected() {
    let yaml = settle_yaml(
        "    mode: incremental\n    cursor_column: id",
        "{ after: 1h, colum: ts }",
    );
    assert!(Config::from_yaml(&yaml).is_err());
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
    let yaml = |flag: &str, export_load: &str| head.replace("FLAG", flag) + export_load;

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
        load_target::LoadTarget::Clickhouse {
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
        load_target::LoadTarget::Clickhouse { named_collection: Some(ref n), .. } if n == "gcs_raw"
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
        load_target::LoadTarget::Clickhouse { ca_file: Some(ref f), .. } if f == "/etc/rivet/ca.pem"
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
        load_target::LoadTarget::Clickhouse {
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

/// Every field of a Snowflake `load:` block reaches the effective section, an export's `cluster_by` and `deleted_flag` win over the block's.
#[test]
fn the_snowflake_load_fields_reach_the_effective_section() {
    let cfg = Config::from_yaml(
        "source: { type: mysql, url: \"mysql://localhost/test\" }\n\
         load: { target: snowflake, account: a, user: u, private_key_path: /k.p8, role: r, warehouse: w, \
         database: d, schema: s, storage_integration: i, cluster_by: [x], deleted_flag: false }\n\
         exports:\n  - { name: own, table: t, format: parquet, destination: { type: gcs, bucket: b, prefix: own/ }, \
         load: { cluster_by: [y], deleted_flag: true } }\n  \
         - { name: plain, table: p, format: parquet, destination: { type: gcs, bucket: b, prefix: plain/ } }\n",
    )
    .unwrap();
    let effective =
        |i: usize| crate::config::load::effective_load(&cfg, &cfg.exports[i], None).unwrap();
    let text = |s: &str| s.to_string();
    let (own, plain) = (effective(0), effective(1));
    assert_eq!(
        plain.target,
        crate::config::load_target::LoadTarget::Snowflake {
            account: text("a"),
            user: text("u"),
            private_key_path: text("/k.p8"),
            role: Some(text("r")),
            warehouse: text("w"),
            database: text("d"),
            schema: text("s"),
            storage_integration: text("i"),
        }
    );
    assert_eq!(
        plain.cluster_by,
        crate::config::load::KeyColumns::Columns(vec![text("x")])
    );
    assert_eq!(
        own.cluster_by,
        crate::config::load::KeyColumns::Columns(vec![text("y")])
    );
    assert_eq!(
        (plain.deleted_flag, own.deleted_flag),
        (Some(false), Some(true))
    );
}

/// Every key of an integer-range `partition:` and its two table options reach the effective section on BigQuery.
#[test]
fn the_bigquery_partition_keys_reach_the_effective_section() {
    use crate::config::load::{Granularity, PartitionForm, PartitionSpec};
    let partition = |block: &str| {
        let cfg = Config::from_yaml(&format!(
            "source: {{ type: mysql, url: \"mysql://localhost/test\" }}\n\
             load: {{ target: bigquery, project: p, dataset: d, partition: {block} }}\n\
             exports: [{{ name: t, table: t, format: parquet, destination: {{ type: gcs, bucket: b, prefix: t/ }} }}]\n"
        ))
        .unwrap();
        crate::config::load::effective_load(&cfg, &cfg.exports[0], None)
            .unwrap()
            .partition
    };
    assert_eq!(
        partition(
            "{ range: { column: n, start: 5, end: 105, interval: 10 }, require_filter: true }"
        ),
        Some(PartitionSpec {
            form: PartitionForm::Range {
                column: "n".into(),
                start: 5,
                end: 105,
                interval: 10,
            },
            expiration_days: None,
            require_filter: true,
        })
    );
    assert_eq!(
        partition("{ ingestion: day, expiration_days: 30 }"),
        Some(PartitionSpec {
            form: PartitionForm::Ingestion(Granularity::Day),
            expiration_days: Some(30),
            require_filter: false,
        })
    );
}

/// `url_secret:` and `password_secret:` each name the Secret Manager secret the source reads its URL or its password from.
#[test]
fn a_config_names_the_secret_of_its_url_or_its_password() {
    crate::config::gcp_secret::prime("projects/p/secrets/url-yaml", "postgresql://u:p@h:5432/app");
    crate::config::gcp_secret::prime("projects/p/secrets/pw-yaml", "s3cret");
    let url = |source: &str| {
        let cfg = Config::from_yaml(&format!(
            "source: {{ type: postgres, {source} }}\n\
             exports: [{{ name: t, table: t, format: parquet, destination: {{ type: local, path: ./out }} }}]\n"
        ))
        .unwrap();
        cfg.source.resolve_url().unwrap().expose().to_string()
    };
    assert_eq!(
        url("url_secret: projects/p/secrets/url-yaml"),
        "postgresql://u:p@h:5432/app"
    );
    let built = url("host: h, user: u, database: app, password_secret: projects/p/secrets/pw-yaml");
    assert!(built.contains(":s3cret@h"), "{built}");
}

/// `mongo.verify_json:` is off by default and on when written.
#[test]
fn a_config_turns_the_reading_back_of_documents_on() {
    let verify = |mongo: &str| {
        let cfg = Config::from_yaml(&format!(
            "source: {{ type: mongo, url: \"mongodb://localhost/app\", mongo: {{ {mongo} }} }}\n\
             exports: [{{ name: t, table: t, format: parquet, destination: {{ type: local, path: ./out }} }}]\n"
        ))
        .unwrap();
        cfg.source.mongo.unwrap().verify_json
    };
    assert!(verify("verify_json: true"));
    assert!(!verify("page_size: 10"));
}

/// The code and text of the refusal of a cloud destination at `endpoint` with `settings`, or `None` where the config loads.
fn endpoint_verdict(store: &str, endpoint: &str, settings: &str) -> Option<(String, String)> {
    let cfg = format!(
        "source: {{ type: postgres, url: \"postgresql://localhost/test\" }}\nexports:\n  - name: t\n    \
         table: t\n    format: parquet\n    \
         destination: {{ type: {store}, bucket: b, endpoint: \"{endpoint}\"{settings} }}\n"
    );
    let e = Config::from_yaml(&cfg).err()?;
    let code = crate::error::error_code(&e).unwrap_or("none").to_string();
    Some((code, format!("{e:#}")))
}

/// The three cloud stores with the credential each asks for.
const CLOUD_STORES: [(&str, &str); 3] = [
    ("s3", ", access_key_env: A, secret_key_env: B"),
    ("gcs", ""),
    ("azure", ", account_name: a, account_key_env: K"),
];

/// A remote `endpoint` loads only where the config allows the host, and a remote `http://` one only where it allows plaintext as well.
#[test]
fn a_remote_endpoint_needs_its_opt_in_and_http_a_second_one() {
    let (host, plain) = (
        ", allow_remote_endpoint: true",
        ", allow_remote_endpoint: true, allow_plaintext: true",
    );
    let unsafe_endpoint = Some("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE");
    let plaintext = Some("RIVET_CONFIG_REMOTE_PLAINTEXT");
    for (store, credential) in CLOUD_STORES {
        for (endpoint, settings, want) in [
            ("https://s3.corp.example", "", unsafe_endpoint),
            (
                "https://s3.corp.example",
                ", allow_plaintext: true",
                unsafe_endpoint,
            ),
            ("https://s3.corp.example", host, None),
            ("HTTPS://s3.corp.example:9000/p", host, None),
            ("http://s3.corp.example:9000", "", unsafe_endpoint),
            ("http://s3.corp.example:9000", host, plaintext),
            ("HTTP://10.0.0.5:9000", host, plaintext),
            (
                "http://s3.corp.example:9000\\\\@127.0.0.1:9000",
                host,
                plaintext,
            ),
            ("http://s3.corp.example:9000", plain, None),
            ("s3.corp.example", plain, unsafe_endpoint),
            ("s3.corp.example:9000", plain, unsafe_endpoint),
            ("https:/s3.corp.example", plain, unsafe_endpoint),
            ("https://", plain, unsafe_endpoint),
            ("ftp://s3.corp.example", plain, unsafe_endpoint),
            ("http://127.0.0.1:9000", "", None),
            ("http://localhost:9000", host, None),
        ] {
            let got = endpoint_verdict(store, endpoint, &format!("{credential}{settings}"));
            assert_eq!(
                got.as_ref().map(|(code, _)| code.as_str()),
                want,
                "{store} {endpoint}{settings}: {got:?}"
            );
        }
    }
}

/// Each refusal of a remote `endpoint` names the setting that lifts it.
#[test]
fn the_refusal_of_a_remote_endpoint_names_the_setting_that_lifts_it() {
    let said = |endpoint: &str, settings: &str| {
        let settings = format!("{}{settings}", CLOUD_STORES[0].1);
        endpoint_verdict("s3", endpoint, &settings)
            .expect("refused")
            .1
    };
    let unnamed = said("http://s3.corp.example", "");
    assert!(unnamed.contains("allow_remote_endpoint: true"), "{unnamed}");
    assert!(unnamed.contains("allow_plaintext: true"), "{unnamed}");
    let plaintext = said("http://s3.corp.example", ", allow_remote_endpoint: true");
    assert!(
        plaintext.contains("destination.allow_plaintext: true"),
        "{plaintext}"
    );
    assert!(plaintext.contains("`s3.corp.example`"), "{plaintext}");
    let bare = said("s3.corp.example", ", allow_remote_endpoint: true");
    assert!(bare.contains("https://host[:port]"), "{bare}");
}

/// A relative `destination.ca_file` names the file beside the config, and the settings stay out of a serialized destination that has none.
#[test]
fn a_destination_ca_file_is_read_beside_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rivet.yaml");
    std::fs::write(
        &path,
        "source: { type: postgres, url: \"postgresql://localhost/test\" }\nexports:\n  - name: t\n    table: t\n    format: parquet\n    destination: { type: s3, bucket: b, ca_file: tls/ca.pem }\n",
    )
    .unwrap();
    let ca = dir.path().join("tls/ca.pem");
    std::fs::create_dir(ca.parent().unwrap()).unwrap();
    std::fs::write(&ca, "not a certificate").unwrap();
    let refused = Config::load(path.to_str().unwrap()).unwrap_err();
    crate::error::assert_coded(&refused, "RIVET_CONFIG_TLS_CA_INVALID", 1);
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../dev/clickhouse/tls/ca.pem"
        ),
        &ca,
    )
    .unwrap();
    let cfg = Config::load(path.to_str().unwrap()).unwrap();
    assert_eq!(
        cfg.exports[0].destination.ca_file.as_deref(),
        dir.path().join("tls/ca.pem").to_str()
    );
    let plain = serde_json::to_string(&DestinationConfig::default()).unwrap();
    for setting in ["allow_remote_endpoint", "allow_plaintext", "ca_file"] {
        assert!(!plain.contains(setting), "{plain}");
    }
}
