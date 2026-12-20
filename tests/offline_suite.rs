//! Consolidated offline integration suite — ONE test binary instead of N.
//!
//! These self-contained offline tests (no shared `mod common`, no live `#[ignore]`, not named
//! individually by CI, no path-relative includes) live under `tests/offline/` — a subdir, so
//! cargo does NOT build each as its own target. This one entry `#[path]`-includes them, so the
//! whole set LINKS ONCE instead of N times (PoC measured 21 files: 42s -> 8s, 5x). The default
//! harness still collects every `#[test]` from each module.
//!
//! Run under cargo-nextest (process per test): the CI `Tests` shards do.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "offline/attestation_matrix_guard.rs"]
mod attestation_matrix_guard;
#[path = "offline/audit_validate_warning_label.rs"]
mod audit_validate_warning_label;
#[path = "offline/bench_matrix_guard.rs"]
mod bench_matrix_guard;
#[path = "offline/capability_cells.rs"]
mod capability_cells;
#[path = "offline/capability_matrix_guard.rs"]
mod capability_matrix_guard;
#[path = "offline/cargo_manifest_chef.rs"]
mod cargo_manifest_chef;
#[path = "offline/cdc_axis_matrix_guard.rs"]
mod cdc_axis_matrix_guard;
#[path = "offline/ci_gate_steps_guard.rs"]
mod ci_gate_steps_guard;
#[path = "offline/connect_error_hints.rs"]
mod connect_error_hints;
#[path = "offline/contract_cells_guard.rs"]
mod contract_cells_guard;
#[path = "offline/cycle_matrix_guard.rs"]
mod cycle_matrix_guard;
#[path = "offline/dead_upstream.rs"]
mod dead_upstream;
#[path = "offline/field_state_guard.rs"]
mod field_state_guard;
#[path = "offline/fix_cells_guard.rs"]
mod fix_cells_guard;
#[path = "offline/form_a_checksum_guard.rs"]
mod form_a_checksum_guard;
#[path = "offline/init_snowflake_flags.rs"]
mod init_snowflake_flags;
#[path = "offline/memory_throttle_wiring.rs"]
mod memory_throttle_wiring;
#[path = "offline/one_sanitizer_guard.rs"]
mod one_sanitizer_guard;
#[path = "offline/one_seed_guard.rs"]
mod one_seed_guard;
#[path = "offline/property_no_debris_after_stop.rs"]
mod property_no_debris_after_stop;
#[path = "offline/property_no_silent_null_cloud_legs.rs"]
mod property_no_silent_null_cloud_legs;
#[path = "offline/renderer_locality_guard.rs"]
mod renderer_locality_guard;
#[path = "offline/rule_matrix_guard.rs"]
mod rule_matrix_guard;
#[path = "offline/seek_order_matrix.rs"]
mod seek_order_matrix;
#[path = "common/skip.rs"]
mod skip;
#[path = "offline/skip_is_not_a_pass_guard.rs"]
mod skip_is_not_a_pass_guard;
#[path = "offline/testkit_release_guard.rs"]
mod testkit_release_guard;
#[path = "offline/tls_ca_file_sole_anchor.rs"]
mod tls_ca_file_sole_anchor;
#[path = "offline/validate_cdc_union.rs"]
mod validate_cdc_union;

#[path = "offline/batch_oracle_gate.rs"]
mod batch_oracle_gate;

#[path = "offline/capture_markers.rs"]
mod capture_markers;

#[path = "offline/cdc_cli_claims_checkpoint.rs"]
mod cdc_cli_claims_checkpoint;
#[path = "offline/cdc_cli_surface_guard.rs"]
mod cdc_cli_surface_guard;
#[path = "offline/mongo_keyed_id_types_refusal.rs"]
mod mongo_keyed_id_types_refusal;
#[path = "offline/mongo_parallel_resume.rs"]
mod mongo_parallel_resume;
#[path = "offline/oracle_keyset_part_names.rs"]
mod oracle_keyset_part_names;

#[path = "offline/cdc_evidence_matrix_guard.rs"]
mod cdc_evidence_matrix_guard;
#[path = "offline/changelog_guard.rs"]
mod changelog_guard;
#[path = "offline/chunking_matrix_guard.rs"]
mod chunking_matrix_guard;
#[path = "offline/cli_contract.rs"]
mod cli_contract;
#[path = "offline/config_fuzz.rs"]
mod config_fuzz;
#[path = "offline/config_knob_counts.rs"]
mod config_knob_counts;
#[path = "offline/config_parse_errors.rs"]
mod config_parse_errors;
#[path = "offline/config_secrets.rs"]
mod config_secrets;
#[path = "offline/cross_crate_pub_guard.rs"]
mod cross_crate_pub_guard;
#[path = "offline/destructive_delete_gate.rs"]
mod destructive_delete_gate;
#[path = "offline/error_sites_guard.rs"]
mod error_sites_guard;
#[path = "offline/examples_parse.rs"]
mod examples_parse;
#[path = "offline/extension_seam.rs"]
mod extension_seam;
#[path = "offline/fail_loud_codes_guard.rs"]
mod fail_loud_codes_guard;
#[path = "offline/format_fuzz.rs"]
mod format_fuzz;
#[path = "offline/guarantee_cells.rs"]
mod guarantee_cells;
#[path = "offline/guarantee_matrix_guard.rs"]
mod guarantee_matrix_guard;
#[path = "offline/harness_census_ratchet.rs"]
mod harness_census_ratchet;
#[path = "offline/harness_env_hygiene_guard.rs"]
mod harness_env_hygiene_guard;
#[path = "offline/harness_metrics_guard.rs"]
mod harness_metrics_guard;
#[path = "offline/jemalloc_decay_guard.rs"]
mod jemalloc_decay_guard;
#[path = "offline/keyword_value_credentials.rs"]
mod keyword_value_credentials;
#[path = "offline/live_clickhouse_endpoint_guard.rs"]
mod live_clickhouse_endpoint_guard;
#[path = "offline/mssql_ag_setup_guard.rs"]
mod mssql_ag_setup_guard;
#[path = "offline/mssql_column_data_fixture_guard.rs"]
mod mssql_column_data_fixture_guard;
#[path = "offline/mutation_gate_config.rs"]
mod mutation_gate_config;
#[path = "offline/mutation_gate_priority_guard.rs"]
mod mutation_gate_priority_guard;
#[path = "offline/mysql_binlog_time_fraction.rs"]
mod mysql_binlog_time_fraction;
#[path = "offline/mysql_wire_type_fixture_guard.rs"]
mod mysql_wire_type_fixture_guard;
#[path = "offline/oneshot_budget.rs"]
mod oneshot_budget;
#[path = "offline/secret_expose_ratchet.rs"]
mod secret_expose_ratchet;
// Not a test module: the shared non-vacuity rule the grep-shaped guards call so
// a moved subject fails LOUDLY instead of grading the empty set.
#[path = "offline/no_rust_seeder_guard.rs"]
mod no_rust_seeder_guard;
#[path = "offline/nonvacuity.rs"]
mod nonvacuity;
#[path = "offline/open_defects_guard.rs"]
mod open_defects_guard;
#[path = "offline/oracle_read_scope_guard.rs"]
mod oracle_read_scope_guard;
#[path = "offline/perf_matrix_guard.rs"]
mod perf_matrix_guard;
#[path = "offline/planner_fuzz.rs"]
mod planner_fuzz;
#[path = "offline/property_no_secret_in_output.rs"]
mod property_no_secret_in_output;
#[path = "offline/property_no_silent_null.rs"]
mod property_no_silent_null;
#[path = "offline/rebaseline_remedy_one_home.rs"]
mod rebaseline_remedy_one_home;
#[path = "offline/redaction_invariant.rs"]
mod redaction_invariant;
#[path = "offline/release_gate_matrix_guard.rs"]
mod release_gate_matrix_guard;
#[path = "offline/release_oracle_entrypoint_guard.rs"]
mod release_oracle_entrypoint_guard;
#[path = "offline/resource_smoke.rs"]
mod resource_smoke;
#[path = "offline/retry_integration.rs"]
mod retry_integration;
#[path = "offline/retry_pause_cell.rs"]
mod retry_pause_cell;
#[path = "offline/run_summary_contract.rs"]
mod run_summary_contract;
#[path = "offline/scheduler_contract.rs"]
mod scheduler_contract;

#[path = "offline/cli_flag_coverage_guard.rs"]
mod cli_flag_coverage_guard;
#[path = "offline/cli_flag_matrix_guard.rs"]
mod cli_flag_matrix_guard;
#[path = "offline/cli_reference.rs"]
mod cli_reference;
#[path = "offline/compatibility_doc_guard.rs"]
mod compatibility_doc_guard;
#[path = "offline/compose_image_pins_guard.rs"]
mod compose_image_pins_guard;
#[path = "offline/doc_symbol_guard.rs"]
mod doc_symbol_guard;
#[path = "offline/engine_interface_ratchets.rs"]
mod engine_interface_ratchets;
#[path = "offline/error_code_ratchet.rs"]
mod error_code_ratchet;
#[path = "offline/invariant_ratchets.rs"]
mod invariant_ratchets;
#[path = "offline/known_red_guard.rs"]
mod known_red_guard;
#[path = "offline/live_call_graph.rs"]
mod live_call_graph;
#[path = "offline/live_only_purity_gate.rs"]
mod live_only_purity_gate;
#[path = "offline/live_service_ports_guard.rs"]
mod live_service_ports_guard;
#[path = "offline/live_shared_tmp_resolution.rs"]
mod live_shared_tmp_resolution;
#[path = "offline/live_skip_policy_guard.rs"]
mod live_skip_policy_guard;
#[path = "offline/load_allow_source_drift.rs"]
mod load_allow_source_drift;
#[path = "offline/module_layer_guard.rs"]
mod module_layer_guard;
#[allow(dead_code)]
#[path = "common/need.rs"]
mod need;
#[path = "offline/nextest_groups_guard.rs"]
mod nextest_groups_guard;
#[path = "offline/property_refusal_names_true_cause.rs"]
mod property_refusal_names_true_cause;
#[path = "offline/rig_adoption_guard.rs"]
mod rig_adoption_guard;
#[path = "offline/rig_oracle_ratchet.rs"]
mod rig_oracle_ratchet;
#[path = "offline/runner_frame_gate.rs"]
mod runner_frame_gate;
#[path = "offline/scenario_artifact_matrix_guard.rs"]
mod scenario_artifact_matrix_guard;
#[path = "offline/schema_drift.rs"]
mod schema_drift;
#[path = "offline/schema_evolution.rs"]
mod schema_evolution;
#[path = "offline/seam_bypass_guard.rs"]
mod seam_bypass_guard;
#[path = "offline/seam_map_guard.rs"]
mod seam_map_guard;
#[path = "offline/silent_degrade_ratchet.rs"]
mod silent_degrade_ratchet;
#[path = "offline/site_ledger.rs"]
mod site_ledger;
#[path = "offline/slot_guard_order_guard.rs"]
mod slot_guard_order_guard;
#[path = "offline/source_tree.rs"]
mod source_tree;
#[path = "offline/sprawl_ratchets.rs"]
mod sprawl_ratchets;
#[path = "common/stand.rs"]
mod stand;
#[path = "offline/stand_census_ratchet.rs"]
mod stand_census_ratchet;
#[path = "offline/stand_database_owner_guard.rs"]
mod stand_database_owner_guard;
#[path = "offline/stand_needs_guard.rs"]
mod stand_needs_guard;
#[path = "offline/stand_readiness_guard.rs"]
mod stand_readiness_guard;
#[path = "offline/stand_refusal_guard.rs"]
mod stand_refusal_guard;
#[path = "offline/stand_registry_guard.rs"]
mod stand_registry_guard;
#[path = "offline/state_compat.rs"]
mod state_compat;
#[path = "offline/state_identity_pinned.rs"]
mod state_identity_pinned;
#[path = "offline/state_reset_family.rs"]
mod state_reset_family;
#[path = "offline/statement_census_ratchet.rs"]
mod statement_census_ratchet;
#[path = "offline/test_checks_guard.rs"]
mod test_checks_guard;
#[path = "offline/test_process_helpers.rs"]
mod test_process_helpers;
#[path = "offline/time_window.rs"]
mod time_window;
#[path = "offline/trust_artifacts_integration.rs"]
mod trust_artifacts_integration;
#[path = "offline/type_capability_matrix_guard.rs"]
mod type_capability_matrix_guard;
#[path = "offline/typed_seed_guard.rs"]
mod typed_seed_guard;
#[path = "offline/validate_historical.rs"]
mod validate_historical;
#[path = "offline/validate_recorded_delivery.rs"]
mod validate_recorded_delivery;
#[path = "offline/validate_regression.rs"]
mod validate_regression;
#[path = "offline/workflow_stack_guard.rs"]
mod workflow_stack_guard;

/// The loopback listener the fake Mongo server of `mongo_parallel_resume` binds, under the name the product's test stub gives it.
mod test_stub {
    /// A listener on a free loopback port.
    pub fn bind() -> std::net::TcpListener {
        std::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback stub")
    }
}
