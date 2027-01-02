//! Consolidated LIVE integration suite — ONE test binary instead of 49.
//!
//! Every `tests/live_*.rs` suite shared the same `mod common;` and was built as its
//! own integration-test target, so `cargo nextest run --all-targets` (run on every PR) linked the `common` harness 49 separate times even though
//! the tests themselves are `#[ignore]` and only run under docker. That link cost
//! dominated the offline build.
//!
//! The 49 suites now live under `tests/live/` — a subdir, so cargo does NOT build
//! each as its own target. This one entry declares `mod common;` ONCE and
//! `#[path]`-includes every suite as a nested module, so the whole set LINKS ONCE.
//! Run these under cargo-nextest (process-per-test): that isolation is what makes the
//! consolidation safe. Run them WITHOUT nextest (plain `cargo test`) and it is GONE — every
//! `#[test]` runs as a thread in one process, so an abort / SIGKILL / `std::process::exit` /
//! global-state corruption in one test takes its siblings with it. The default libtest harness
//! still collects every `#[test]`, and every `--ignored` / `--skip <name>` filter CI uses works
//! unchanged (those filter by test-name, not by `--test` target).
//!
//! NOT consolidated (still their own targets, named individually by CI via `--test`):
//! `live_differential` and `live_type_golden`.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
#![cfg_attr(test, expect(clippy::disallowed_methods))]

mod common;

#[path = "live/audit_cli_dispatch.rs"]
mod audit_cli_dispatch;
#[path = "live/audit_cloud_multipart.rs"]
mod audit_cloud_multipart;
#[path = "live/audit_column_validation.rs"]
mod audit_column_validation;
#[path = "live/audit_doctor_fastfail.rs"]
mod audit_doctor_fastfail;
#[path = "live/audit_doctor_probe.rs"]
mod audit_doctor_probe;
#[path = "live/audit_init_deferred.rs"]
mod audit_init_deferred;
#[path = "live/audit_maxfile.rs"]
mod audit_maxfile;
#[path = "live/audit_observability.rs"]
mod audit_observability;
#[path = "live/audit_plan_apply.rs"]
mod audit_plan_apply;
#[path = "live/audit_preflight_table.rs"]
mod audit_preflight_table;
#[path = "live/audit_repair.rs"]
mod audit_repair;
#[path = "live/audit_repair_chunk_index.rs"]
mod audit_repair_chunk_index;
#[path = "live/audit_rerun.rs"]
mod audit_rerun;
#[path = "live/audit_state.rs"]
mod audit_state;
#[path = "live/audit_target_typo.rs"]
mod audit_target_typo;
#[path = "live/batch_memory_policy.rs"]
mod batch_memory_policy;
#[path = "live/check_override_wire.rs"]
mod check_override_wire;
#[path = "live/check_override_wire_cdc.rs"]
mod check_override_wire_cdc;
#[path = "live/chunking_stand.rs"]
mod chunking_stand;
#[path = "live/gate_tls_failures.rs"]
mod gate_tls_failures;
#[path = "live/gremlin.rs"]
mod gremlin;
#[path = "live/gremlin_cdc.rs"]
mod gremlin_cdc;
#[path = "live/journal_manifest_gap.rs"]
mod journal_manifest_gap;
#[path = "live/journeys.rs"]
mod journeys;
#[path = "live/kept_types.rs"]
mod kept_types;
#[path = "live/live_apply_pool_stops.rs"]
mod live_apply_pool_stops;
#[path = "live/live_around.rs"]
mod live_around;
#[path = "live/live_audit_suspects.rs"]
mod live_audit_suspects;
#[path = "live/live_azure_multipart.rs"]
mod live_azure_multipart;
#[path = "live/live_batch_switch_golden.rs"]
mod live_batch_switch_golden;
#[path = "live/live_binary_to_string_override.rs"]
mod live_binary_to_string_override;
#[path = "live/live_catalog_hints.rs"]
mod live_catalog_hints;
#[path = "live/live_cdc.rs"]
mod live_cdc;
#[path = "live/live_cdc_axis.rs"]
mod live_cdc_axis;
#[path = "live/live_cdc_backfill.rs"]
mod live_cdc_backfill;
#[path = "live/live_cdc_batch_values.rs"]
mod live_cdc_batch_values;
#[path = "live/live_cdc_cli_surface.rs"]
mod live_cdc_cli_surface;
#[path = "live/live_cdc_column_grants.rs"]
mod live_cdc_column_grants;
#[path = "live/live_cdc_column_grants_mongo.rs"]
mod live_cdc_column_grants_mongo;
#[path = "live/live_cdc_column_grants_mssql.rs"]
mod live_cdc_column_grants_mssql;
#[cfg(feature = "oracle")]
#[path = "live/live_cdc_column_grants_oracle.rs"]
mod live_cdc_column_grants_oracle;
#[path = "live/live_cdc_column_grants_postgres.rs"]
mod live_cdc_column_grants_postgres;
#[path = "live/live_cdc_compact.rs"]
mod live_cdc_compact;
#[path = "live/live_cdc_full_cycle.rs"]
mod live_cdc_full_cycle;
#[path = "live/live_cdc_golden.rs"]
mod live_cdc_golden;
#[path = "live/live_cdc_harm.rs"]
mod live_cdc_harm;
#[path = "live/live_cdc_held.rs"]
mod live_cdc_held;
#[path = "live/live_cdc_mbt.rs"]
mod live_cdc_mbt;
#[path = "live/live_cdc_mongo.rs"]
mod live_cdc_mongo;
#[path = "live/live_cdc_mssql.rs"]
mod live_cdc_mssql;
#[path = "live/live_cdc_multi_table_cycle.rs"]
mod live_cdc_multi_table_cycle;
#[path = "live/live_cdc_mysql_reset.rs"]
mod live_cdc_mysql_reset;
#[path = "live/live_cdc_mysql_statement_seam.rs"]
mod live_cdc_mysql_statement_seam;
#[path = "live/live_cdc_oracle.rs"]
mod live_cdc_oracle;
#[cfg(feature = "oracle")]
#[path = "live/live_cdc_oracledb.rs"]
mod live_cdc_oracledb;
#[path = "live/live_cdc_property.rs"]
mod live_cdc_property;
#[path = "live/live_cdc_replica.rs"]
mod live_cdc_replica;
#[path = "live/live_cdc_run_aggregate.rs"]
mod live_cdc_run_aggregate;
#[path = "live/live_cdc_schema_drift.rs"]
mod live_cdc_schema_drift;
#[path = "live/live_cdc_source_connections.rs"]
mod live_cdc_source_connections;
#[path = "live/live_cdc_type_parity.rs"]
mod live_cdc_type_parity;
#[path = "live/live_cdc_value_parity.rs"]
mod live_cdc_value_parity;
#[path = "live/live_chaos.rs"]
mod live_chaos;
#[path = "live/live_check_warehouse_target.rs"]
mod live_check_warehouse_target;
#[path = "live/live_chunked_recovery.rs"]
mod live_chunked_recovery;
#[path = "live/live_cli_flags.rs"]
mod live_cli_flags;
#[path = "live/live_clickhouse_load.rs"]
mod live_clickhouse_load;
#[path = "live/live_config_fields.rs"]
mod live_config_fields;
#[path = "live/live_config_knob_counts.rs"]
mod live_config_knob_counts;
#[path = "live/live_config_paths.rs"]
mod live_config_paths;
#[path = "live/live_content_load.rs"]
mod live_content_load;
#[path = "live/live_continued_key_load.rs"]
mod live_continued_key_load;
#[path = "live/live_crash_recovery.rs"]
mod live_crash_recovery;

#[path = "live/live_bare_table_name.rs"]
mod live_bare_table_name;
#[path = "live/live_changed_columns.rs"]
mod live_changed_columns;
#[path = "live/live_crash_soak.rs"]
mod live_crash_soak;
#[path = "live/live_cross_config.rs"]
mod live_cross_config;
#[path = "live/live_cross_db_parity.rs"]
mod live_cross_db_parity;
#[path = "live/live_cursor_admission.rs"]
mod live_cursor_admission;
#[path = "live/live_cut_mid_read.rs"]
mod live_cut_mid_read;
#[path = "live/live_decimal_to_float_override.rs"]
mod live_decimal_to_float_override;
#[path = "live/live_density_probe.rs"]
mod live_density_probe;
#[path = "live/live_destination_credential.rs"]
mod live_destination_credential;
#[path = "live/live_destination_parity.rs"]
mod live_destination_parity;
#[path = "live/live_entry_points_run_set.rs"]
mod live_entry_points_run_set;
#[path = "live/live_governor.rs"]
mod live_governor;
#[path = "live/live_harness_canary.rs"]
mod live_harness_canary;
#[path = "live/live_incremental_settle.rs"]
mod live_incremental_settle;
#[path = "live/live_init.rs"]
mod live_init;
#[path = "live/live_init_delta.rs"]
mod live_init_delta;
#[path = "live/live_init_extended.rs"]
mod live_init_extended;
#[path = "live/live_init_refusals.rs"]
mod live_init_refusals;
#[path = "live/live_int_to_bool_override.rs"]
mod live_int_to_bool_override;
#[path = "live/live_int_to_float_override.rs"]
mod live_int_to_float_override;
#[path = "live/live_json_override_never_json.rs"]
mod live_json_override_never_json;
#[path = "live/live_json_override_stream_delivery.rs"]
mod live_json_override_stream_delivery;
#[path = "live/live_json_override_text.rs"]
mod live_json_override_text;
#[path = "live/live_keyset.rs"]
mod live_keyset;
#[path = "live/live_keyset_composite.rs"]
mod live_keyset_composite;
#[path = "live/live_keyset_key_type.rs"]
mod live_keyset_key_type;
#[path = "live/live_keyset_metrics.rs"]
mod live_keyset_metrics;
#[path = "live/live_keyset_parallel.rs"]
mod live_keyset_parallel;
#[path = "live/live_load_changed_type.rs"]
mod live_load_changed_type;
#[path = "live/live_load_column_case.rs"]
mod live_load_column_case;
#[path = "live/live_load_ended_run.rs"]
mod live_load_ended_run;
#[path = "live/live_load_key_admission.rs"]
mod live_load_key_admission;
#[path = "live/live_load_lease_keeper.rs"]
mod live_load_lease_keeper;
#[path = "live/live_load_lost_column.rs"]
mod live_load_lost_column;
#[path = "live/live_load_lost_ledger_row.rs"]
mod live_load_lost_ledger_row;
#[path = "live/live_load_missing_part.rs"]
mod live_load_missing_part;
#[path = "live/live_load_missing_table.rs"]
mod live_load_missing_table;
#[path = "live/live_load_partition_batches.rs"]
mod live_load_partition_batches;
#[path = "live/live_load_refusals.rs"]
mod live_load_refusals;
#[path = "live/live_load_replicated_database.rs"]
mod live_load_replicated_database;
#[path = "live/live_load_spec.rs"]
mod live_load_spec;
#[path = "live/live_load_spec_pin.rs"]
mod live_load_spec_pin;
#[path = "live/live_max_file_size.rs"]
mod live_max_file_size;
#[path = "live/live_metrics_persist.rs"]
mod live_metrics_persist;
#[path = "live/live_mode_switch.rs"]
mod live_mode_switch;
#[path = "live/live_mode_transition.rs"]
mod live_mode_transition;
#[path = "live/live_mongo.rs"]
mod live_mongo;
#[path = "live/live_mongo_crash_recovery.rs"]
mod live_mongo_crash_recovery;
#[path = "live/live_mongo_order_warehouses.rs"]
mod live_mongo_order_warehouses;
#[path = "live/live_mssql_catalog_hints_once.rs"]
mod live_mssql_catalog_hints_once;
#[path = "live/live_mssql_chunked.rs"]
mod live_mssql_chunked;
#[path = "live/live_mssql_harm_permission.rs"]
mod live_mssql_harm_permission;
#[path = "live/live_mssql_incremental_isolation.rs"]
mod live_mssql_incremental_isolation;
#[path = "live/live_mssql_money.rs"]
mod live_mssql_money;
#[path = "live/live_mssql_ns_override.rs"]
mod live_mssql_ns_override;
#[path = "live/live_mssql_variant.rs"]
mod live_mssql_variant;
#[path = "live/live_mssql_xml.rs"]
mod live_mssql_xml;
#[path = "live/live_mysql_schema_drift.rs"]
mod live_mysql_schema_drift;
#[path = "live/live_mysql_spatial.rs"]
mod live_mysql_spatial;
#[path = "live/live_narrowing_override.rs"]
mod live_narrowing_override;
#[cfg(feature = "oracle")]
#[path = "live/live_narrowing_override_cdc_oracle.rs"]
mod live_narrowing_override_cdc_oracle;
#[cfg(feature = "oracle")]
#[path = "live/live_narrowing_override_oracle.rs"]
mod live_narrowing_override_oracle;
#[path = "live/live_non_ascii_query.rs"]
mod live_non_ascii_query;
#[path = "live/live_oltp_load.rs"]
mod live_oltp_load;
#[path = "live/live_operator_contract.rs"]
mod live_operator_contract;
#[cfg(feature = "oracle")]
#[path = "live/live_oracle.rs"]
mod live_oracle;
#[path = "live/live_parallel_ux.rs"]
mod live_parallel_ux;
#[path = "live/live_parquet_roundtrip.rs"]
mod live_parquet_roundtrip;
#[path = "live/live_partition_by.rs"]
mod live_partition_by;
#[path = "live/live_partition_cloud.rs"]
mod live_partition_cloud;
#[path = "live/live_partition_footer.rs"]
mod live_partition_footer;
#[path = "live/live_performance_smoke.rs"]
mod live_performance_smoke;
#[path = "live/live_pg_server_text.rs"]
mod live_pg_server_text;
#[path = "live/live_pg_state.rs"]
mod live_pg_state;
#[path = "live/live_plan_apply.rs"]
mod live_plan_apply;
#[path = "live/live_plan_output_ux.rs"]
mod live_plan_output_ux;
#[path = "live/live_planner_zero_rows.rs"]
mod live_planner_zero_rows;
#[path = "live/live_pool_ledger.rs"]
mod live_pool_ledger;
#[path = "live/live_pool_safety.rs"]
mod live_pool_safety;
#[path = "live/live_pool_toxiproxy.rs"]
mod live_pool_toxiproxy;
#[path = "live/live_pooled_reads.rs"]
mod live_pooled_reads;
#[path = "live/live_quality_gate.rs"]
mod live_quality_gate;
#[path = "live/live_reconcile_repair.rs"]
mod live_reconcile_repair;
#[path = "live/live_reserved_column.rs"]
mod live_reserved_column;
#[path = "live/live_resume.rs"]
mod live_resume;
#[path = "live/live_resume_identity.rs"]
mod live_resume_identity;
#[path = "live/live_retry_and_faults.rs"]
mod live_retry_and_faults;
#[path = "live/live_rig_seams.rs"]
mod live_rig_seams;
#[path = "live/live_sabotage.rs"]
mod live_sabotage;
#[path = "live/live_sabotage_ops.rs"]
mod live_sabotage_ops;
#[path = "live/live_sabotage_walks.rs"]
mod live_sabotage_walks;
#[path = "live/live_schema_drift.rs"]
mod live_schema_drift;
#[path = "live/live_shape_drift.rs"]
mod live_shape_drift;
#[path = "live/live_shared_state_same_name.rs"]
mod live_shared_state_same_name;
#[path = "live/live_skip_empty.rs"]
mod live_skip_empty;
#[path = "live/live_snowflake_compact.rs"]
mod live_snowflake_compact;
#[path = "live/live_snowflake_load.rs"]
mod live_snowflake_load;
#[path = "live/live_source_conformance.rs"]
mod live_source_conformance;
#[path = "live/live_source_parity_sweep.rs"]
mod live_source_parity_sweep;
#[path = "live/live_source_refusals.rs"]
mod live_source_refusals;
#[path = "live/live_state_backend_parity.rs"]
mod live_state_backend_parity;
#[path = "live/live_temp_spill.rs"]
mod live_temp_spill;
#[path = "live/live_three_cycles.rs"]
mod live_three_cycles;
#[path = "live/live_type_fidelity.rs"]
mod live_type_fidelity;
#[path = "live/live_type_policy.rs"]
mod live_type_policy;
#[path = "live/live_unfinished_upload.rs"]
mod live_unfinished_upload;
#[path = "live/live_validate_source.rs"]
mod live_validate_source;
#[path = "live/live_value_refusal_text_remedy.rs"]
mod live_value_refusal_text_remedy;
#[path = "live/live_value_refusal_text_remedy_cdc.rs"]
mod live_value_refusal_text_remedy_cdc;
#[path = "live/live_value_refusal_text_remedy_cursor.rs"]
mod live_value_refusal_text_remedy_cursor;
#[path = "live/live_value_refusal_text_remedy_load.rs"]
mod live_value_refusal_text_remedy_load;
#[path = "live/live_wave_apply.rs"]
mod live_wave_apply;
#[path = "live/live_zero_date_fidelity.rs"]
mod live_zero_date_fidelity;
#[path = "live/mcp_receivers.rs"]
mod mcp_receivers;
#[path = "live/mcp_receivers_log.rs"]
mod mcp_receivers_log;
#[path = "live/preflight_missing_table.rs"]
mod preflight_missing_table;
#[path = "live/preflight_target_fail_note.rs"]
mod preflight_target_fail_note;
#[path = "live/property_check_equals_run.rs"]
mod property_check_equals_run;
#[path = "live/property_no_debris_after_stop.rs"]
mod property_no_debris_after_stop;
#[allow(dead_code)]
#[path = "live/property_no_debris_after_stop_axes.rs"]
mod property_no_debris_after_stop_axes;
#[path = "live/property_no_debris_after_stop_published.rs"]
mod property_no_debris_after_stop_published;
#[path = "live/property_no_debris_after_stop_stops.rs"]
mod property_no_debris_after_stop_stops;
#[path = "live/quality_live.rs"]
mod quality_live;
#[path = "live/resilience_batch_crash.rs"]
mod resilience_batch_crash;
#[path = "live/roast_metric_validated_ordering.rs"]
mod roast_metric_validated_ordering;
#[path = "live/roast_mssql_decimal_scale.rs"]
mod roast_mssql_decimal_scale;
#[path = "live/roast_part_loss.rs"]
mod roast_part_loss;
#[path = "live/roast_pg_json_fidelity.rs"]
mod roast_pg_json_fidelity;
#[path = "live/roast_small_table_escape.rs"]
mod roast_small_table_escape;
#[path = "live/roast_validate_exit.rs"]
mod roast_validate_exit;
#[path = "live/sec_exit_codes.rs"]
mod sec_exit_codes;
#[path = "live/sec_keyword_value_credentials.rs"]
mod sec_keyword_value_credentials;
#[path = "live/sec_mcp_tls.rs"]
mod sec_mcp_tls;
#[path = "live/sec_preflight_sqli.rs"]
mod sec_preflight_sqli;
#[path = "live/sec_state_url_query_password.rs"]
mod sec_state_url_query_password;
#[path = "live/sec_terminal_inject.rs"]
mod sec_terminal_inject;
#[path = "live/sec_tls_defaults.rs"]
mod sec_tls_defaults;
#[path = "live/seek_order_matrix.rs"]
mod seek_order_matrix;
#[path = "live/server_scene.rs"]
mod server_scene;
#[path = "live/server_truth.rs"]
mod server_truth;

#[path = "live/oracle_sensitivity.rs"]
mod oracle_sensitivity;

#[path = "live/live_batch_census.rs"]
mod live_batch_census;

#[path = "live/live_single_abort.rs"]
mod live_single_abort;

#[path = "live/soak_spill.rs"]
mod soak_spill;

#[path = "live/live_load_second_server.rs"]
mod live_load_second_server;
#[path = "live/live_load_unit_upgrade.rs"]
mod live_load_unit_upgrade;
#[path = "live/live_session_state.rs"]
mod live_session_state;
#[path = "live/live_state_backend.rs"]
mod live_state_backend;
#[path = "live/live_state_clock.rs"]
mod live_state_clock;
#[path = "live/live_state_copy.rs"]
mod live_state_copy;
#[path = "live/live_state_full.rs"]
mod live_state_full;
#[path = "live/live_state_locked.rs"]
mod live_state_locked;
#[path = "live/live_state_nul_text.rs"]
mod live_state_nul_text;
#[path = "live/live_state_pooler.rs"]
mod live_state_pooler;
#[path = "live/live_state_reset_live_run.rs"]
mod live_state_reset_live_run;
#[path = "live/live_state_reset_partition.rs"]
mod live_state_reset_partition;
#[path = "live/live_state_session.rs"]
mod live_state_session;
#[path = "live/live_stated_guarantees.rs"]
mod live_stated_guarantees;
#[path = "live/live_stop_class.rs"]
mod live_stop_class;
#[path = "live/live_way_out.rs"]
mod live_way_out;
