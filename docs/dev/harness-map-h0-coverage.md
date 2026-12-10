# Harness map H0: per-file offline line coverage (2026-12-07)

Step 2 and 3 of the H0 handover (#1422). Measured on devbox at `origin/main` 26fd1314 (the SHA of the H0 map). Coverage shows which src lines a test file's own tests execute; it does not show what the assertions check.

## Method

- Instrumented build: `cargo llvm-cov show-env` environment (`-C instrument-coverage`), `cargo nextest run --no-run --all-targets --locked`, into `target/debug` of a detached worktree.
- One group per T0b row (358 tests/ files, 124 src unit-test modules over 300 lines) plus one `REST` group for every non-ignored test that no row owns (1,663 tests). Each group is one `cargo nextest run --profile pr --no-fail-fast` per mount target (`--test <root>`, `--lib`, or `--bin`) with a filterset: `test(/^<module>(::|$)/)` for a module mounted in a root binary (module path from the `mod`/`#[path]` tree), `test(/^<module path>(::|$)/)` for a src unit-test module. A parent module excludes its mounted children (`not (test(...))`), so each group holds only its own tests.
- Each group's count is checked: the run must report exactly the expected number of passed tests and exit 0, else the group is FAIL. Result: 266 groups OK, 0 FAIL, 217 live-only (no non-ignored test, not run).
- Per group, `LLVM_PROFILE_FILE` is per group; the spawned `rivet` binary writes its profile into the same group directory (test subprocesses are covered). `llvm-profdata merge -sparse` then `llvm-cov export -format=lcov` with the group's test binaries plus `target/debug/rivet`. Covered src lines = lines with a hit count > 0.
- Test-only src lines are removed before counting: whole files named `tests.rs`, `*_tests.rs` or under a `tests/` dir, and every `#[cfg(test)]` block (brace-matched, string and comment aware).
- Unique = a src line covered by this group and by no other group (including REST and every other row). Duplicate = unique 0 with covered > 0; the partners are the greedy minimal set of other groups that cover all of its covered lines.
- Grades: `unique coverage N lines in <top 3 src files>`; `duplicates by coverage (<partners>)`; `covers no src line` (covered = 0 and unique = 0; these are not duplicates, the empty set is not a superset of anything); `live-only, not measured`.

## Versions

- rustc 1.94.1 (e408947bf 2026-03-25), cargo 1.94.1 (29ea6fb6a 2026-03-24)
- cargo-llvm-cov 0.9.4 (already installed on devbox; `cargo install` was not re-run; `llvm-tools-preview` is installed for the toolchain, llvm-cov `LLVM version 21.1.8-rust-1.94.1-stable`)
- cargo-nextest 0.9.150 (already installed at /opt/homebrew/bin/cargo-nextest; the nextest profile is `pr`)

## Totals

- 245 `unknown` tests/ rows (T0b): 116 live-only, 15 unique, 31 duplicates by coverage, 83 covers no src line.
- 46 `unknown` src unit-test modules (T0b src table): 39 unique, 7 duplicates by coverage.
- REST group: 1663 non-ignored tests not owned by any row (grade: unique coverage, unique 7756).

## Not measured

- Ignored and live-only tests (7,096 non-ignored tests in the full nextest list): not run here, since the offline lanes need no docker. A group with no non-ignored test is listed as `live-only, not measured`.
- Mutants: not measured (cargo-mutants runs `--lib --bins` only). Assertions: coverage shows execution, not assertion.
- The 4 T0b rows with `unknown; partial` notes are graded like the others (their partial note is kept in T0b).

## Per-file table

| Row | Kind | LOC | Tests (ign) | Run | Src lines covered | Unique | Top 3 src by unique | Grade | Partners (duplicates) | T0b verdict before |
|---|---|---:|---|---:|---:|---:|---|---|---|---|
| tests/artifact_legacy_compat.rs | tests | 218 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/cdc_conformance_gate.rs | tests | 1431 | 9 (0) | 9 | 0 | 0 | - | covers no src line | - | unknown |
| tests/chunked_sparse_ids.rs | tests | 49 | 4 (0) | 4 | 19 | 0 | - | duplicates by coverage | src/pipeline/chunked/math.rs::tests (19) | unknown |
| tests/common/bigquery.rs | tests | 744 | 20 (0) | 20 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/mod.rs | tests | 657 | 10 (0) | 10 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/refusal.rs | tests | 1578 | 130 (0) | 130 | 84 | 0 | - | duplicates by coverage | REST:not-in-any-row (84) | unknown |
| tests/common/rig/beside.rs | tests | 687 | 45 (0) | 50 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/consequence.rs | tests | 219 | 20 (0) | 20 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/invoke.rs | tests | 706 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/materialize.rs | tests | 311 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/mod.rs | tests | 1781 | 70 (0) | 70 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/remedy.rs | tests | 839 | 80 (0) | 80 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/render.rs | tests | 193 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/sabotage.rs | tests | 575 | 40 (0) | 40 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/stop.rs | tests | 347 | 20 (0) | 20 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/rig/verify.rs | tests | 220 | 25 (0) | 25 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/runner.rs | tests | 636 | 65 (0) | 65 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/sql_engine.rs | tests | 847 | 15 (0) | 15 | 0 | 0 | - | covers no src line | - | unknown |
| tests/common/verify.rs | tests | 2213 | 70 (0) | 70 | 95 | 0 | - | duplicates by coverage | src/config/cdc.rs::tests (89), REST:not-in-any-row (6) | unknown |
| tests/compat_gate.rs | tests | 65 | 3 (0) | 3 | 3 | 0 | - | duplicates by coverage | REST:not-in-any-row (3) | unknown |
| tests/format_golden.rs | tests | 763 | 31 (0) | 31 | 203 | 0 | - | duplicates by coverage | REST:not-in-any-row (193), tests/offline/format_fuzz.rs (7), src/format/csv.rs::tests (3) | unknown |
| tests/invariants.rs | tests | 424 | 13 (0) | 13 | 606 | 0 | - | duplicates by coverage | tests/recovery.rs (590), src/state/checkpoint.rs::tests (16) | unknown |
| tests/journal_invariants.rs | tests | 549 | 22 (0) | 22 | 67 | 0 | - | duplicates by coverage | REST:not-in-any-row (67) | unknown |
| tests/live/audit_cli_dispatch.rs | tests | 302 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/audit_cloud_multipart.rs | tests | 228 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_column_validation.rs | tests | 255 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_doctor_fastfail.rs | tests | 86 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_doctor_probe.rs | tests | 76 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_init_deferred.rs | tests | 158 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_maxfile.rs | tests | 199 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_observability.rs | tests | 123 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_plan_apply.rs | tests | 442 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_preflight_table.rs | tests | 303 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_repair.rs | tests | 531 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_repair_chunk_index.rs | tests | 101 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_rerun.rs | tests | 344 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/audit_state.rs | tests | 288 | 5 (5) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/audit_target_typo.rs | tests | 123 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/batch_memory_policy.rs | tests | 357 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/check_override_wire.rs | tests | 1235 | 46 (46) | 0 | - | - | - | live-only, not measured | - | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/check_override_wire_cdc.rs | tests | 1093 | 35 (35) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/chunking_stand.rs | tests | 3427 | 90 (90) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/gate_tls_failures.rs | tests | 100 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/gremlin.rs | tests | 562 | 11 (11) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/gremlin_cdc.rs | tests | 441 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/journal_manifest_gap.rs | tests | 320 | 20 (20) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_audit_suspects.rs | tests | 1147 | 29 (29) | 0 | - | - | - | live-only, not measured | - | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_azure_multipart.rs | tests | 135 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_batch_census.rs | tests | 490 | 7 (7) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_batch_switch_golden.rs | tests | 206 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_binary_to_string_override.rs | tests | 305 | 5 (5) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_catalog_hints.rs | tests | 458 | 9 (9) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc.rs | tests | 9292 | 167 (166) | 1 | 0 | 0 | - | covers no src line | - | catches; partial: 7 test(s) outside nightly (see table below) |
| tests/live/live_cdc_backfill.rs | tests | 657 | 11 (11) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_cli_surface.rs | tests | 182 | 8 (8) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_column_grants.rs | tests | 3412 | 73 (73) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_column_grants_mongo.rs | tests | 570 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_column_grants_mssql.rs | tests | 779 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_column_grants_oracle.rs | tests | 430 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_column_grants_postgres.rs | tests | 588 | 10 (10) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_compact.rs | tests | 1291 | 16 (16) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_full_cycle.rs | tests | 548 | 8 (8) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_golden.rs | tests | 726 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_harm.rs | tests | 238 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_mbt.rs | tests | 2260 | 34 (34) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_mongo.rs | tests | 1373 | 34 (34) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_mssql.rs | tests | 3173 | 54 (54) | 0 | - | - | - | live-only, not measured | - | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_cdc_multi_table_cycle.rs | tests | 498 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_mysql_reset.rs | tests | 157 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_mysql_statement_seam.rs | tests | 462 | 10 (10) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_oracle.rs | tests | 416 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_oracledb.rs | tests | 1921 | 52 (52) | 0 | - | - | - | live-only, not measured | - | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_cdc_property.rs | tests | 196 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_replica.rs | tests | 382 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cdc_run_aggregate.rs | tests | 547 | 9 (9) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_schema_drift.rs | tests | 1104 | 21 (21) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_source_connections.rs | tests | 289 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cdc_type_parity.rs | tests | 2244 | 11 (5) | 6 | 0 | 0 | - | covers no src line | - | catches |
| tests/live/live_cdc_value_parity.rs | tests | 728 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_chaos.rs | tests | 236 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_check_warehouse_target.rs | tests | 409 | 9 (9) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_chunked_recovery.rs | tests | 2064 | 33 (33) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_cli_flags.rs | tests | 2110 | 44 (44) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_clickhouse_load.rs | tests | 5569 | 104 (104) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_config_knob_counts.rs | tests | 642 | 38 (38) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_config_paths.rs | tests | 248 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches; partial: 2 test(s) outside nightly (see table below) |
| tests/live/live_content_load.rs | tests | 389 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_continued_key_load.rs | tests | 50 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_crash_recovery.rs | tests | 542 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_crash_soak.rs | tests | 106 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cross_db_parity.rs | tests | 439 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_cursor_admission.rs | tests | 683 | 41 (41) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_decimal_to_float_override.rs | tests | 98 | 3 (3) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_density_probe.rs | tests | 254 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_destination_credential.rs | tests | 305 | 4 (4) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_destination_parity.rs | tests | 445 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_entry_points_run_set.rs | tests | 875 | 27 (27) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_governor.rs | tests | 1834 | 15 (14) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/live/live_harness_canary.rs | tests | 250 | 12 (12) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_incremental_settle.rs | tests | 146 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_init.rs | tests | 643 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_init_delta.rs | tests | 2152 | 30 (29) | 1 | 0 | 0 | - | covers no src line | - | catches |
| tests/live/live_init_extended.rs | tests | 599 | 9 (9) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_int_to_bool_override.rs | tests | 446 | 19 (19) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_int_to_float_override.rs | tests | 637 | 12 (12) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_json_override_never_json.rs | tests | 727 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_json_override_stream_delivery.rs | tests | 167 | 4 (4) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_json_override_text.rs | tests | 492 | 8 (8) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_keyset.rs | tests | 2572 | 32 (32) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_keyset_composite.rs | tests | 276 | 16 (16) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_keyset_key_type.rs | tests | 1526 | 45 (45) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_keyset_metrics.rs | tests | 127 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_keyset_parallel.rs | tests | 2546 | 54 (54) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_load_key_admission.rs | tests | 445 | 12 (12) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_load_lease_keeper.rs | tests | 972 | 11 (11) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_load_partition_batches.rs | tests | 299 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_load_spec.rs | tests | 1268 | 31 (31) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_load_spec_pin.rs | tests | 90 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_load_unit_upgrade.rs | tests | 84 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_max_file_size.rs | tests | 61 | 2 (2) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_metrics_persist.rs | tests | 360 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mode_transition.rs | tests | 2519 | 164 (164) | 0 | - | - | - | live-only, not measured | - | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_mongo.rs | tests | 742 | 18 (18) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mongo_crash_recovery.rs | tests | 167 | 5 (5) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mongo_harm_permission.rs | tests | 54 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mongo_order_warehouses.rs | tests | 549 | 10 (10) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mongo_retry_and_faults.rs | tests | 143 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mssql_catalog_hints_once.rs | tests | 325 | 3 (3) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mssql_chunked.rs | tests | 179 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mssql_chunked_recovery.rs | tests | 482 | 4 (4) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mysql_chunked_recovery.rs |
| tests/live/live_mssql_crash_recovery.rs | tests | 348 | 4 (4) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mysql_crash_recovery.rs |
| tests/live/live_mssql_harm_permission.rs | tests | 150 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mssql_incremental_isolation.rs | tests | 190 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mssql_money.rs | tests | 207 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mssql_ns_override.rs | tests | 843 | 18 (18) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mssql_reconcile_repair.rs | tests | 290 | 7 (7) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mysql_reconcile_repair.rs |
| tests/live/live_mssql_resume.rs | tests | 378 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mssql_variant.rs | tests | 1044 | 20 (20) | 0 | - | - | - | live-only, not measured | - | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_mssql_xml.rs | tests | 182 | 4 (4) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mysql_chunked.rs | tests | 93 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_mysql_chunked_recovery.rs | tests | 482 | 4 (4) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mssql_chunked_recovery.rs |
| tests/live/live_mysql_crash_recovery.rs | tests | 362 | 4 (4) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mssql_crash_recovery.rs |
| tests/live/live_mysql_reconcile_repair.rs | tests | 311 | 7 (7) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_mssql_reconcile_repair.rs |
| tests/live/live_mysql_resume.rs | tests | 384 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mysql_retry_and_faults.rs | tests | 281 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_mysql_schema_drift.rs | tests | 190 | 3 (3) | 0 | - | - | - | live-only, not measured | - | duplicates tests/live/live_schema_drift.rs |
| tests/live/live_mysql_spatial.rs | tests | 1143 | 23 (23) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_narrowing_override.rs | tests | 330 | 2 (2) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_narrowing_override_cdc_oracle.rs | tests | 111 | 1 (1) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_narrowing_override_oracle.rs | tests | 102 | 1 (1) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_non_ascii_query.rs | tests | 241 | 9 (9) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_oltp_load.rs | tests | 336 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_operator_contract.rs | tests | 5401 | 244 (244) | 0 | - | - | - | live-only, not measured | - | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_oracle.rs | tests | 3708 | 78 (76) | 2 | 0 | 0 | - | covers no src line | - | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_parallel_ux.rs | tests | 47 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_parquet_roundtrip.rs | tests | 443 | 10 (10) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_partition_by.rs | tests | 295 | 5 (5) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_partition_cloud.rs | tests | 225 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_partition_footer.rs | tests | 259 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_performance_smoke.rs | tests | 240 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_pg_server_text.rs | tests | 815 | 25 (25) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_pg_state.rs | tests | 897 | 16 (16) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_plan_apply.rs | tests | 1655 | 39 (39) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_plan_output_ux.rs | tests | 209 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_planner_zero_rows.rs | tests | 459 | 17 (17) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_pool_ledger.rs | tests | 361 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_pool_safety.rs | tests | 864 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_pool_toxiproxy.rs | tests | 635 | 7 (7) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_pooled_reads.rs | tests | 559 | 32 (32) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_quality_gate.rs | tests | 642 | 30 (30) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_reconcile_repair.rs | tests | 483 | 12 (12) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_reserved_column.rs | tests | 214 | 15 (15) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_resume.rs | tests | 809 | 13 (13) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_resume_identity.rs | tests | 757 | 64 (64) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_retry_and_faults.rs | tests | 296 | 6 (6) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_rig_seams.rs | tests | 189 | 7 (7) | 0 | - | - | - | live-only, not measured | - | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_sabotage.rs | tests | 6400 | 471 (471) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_sabotage_ops.rs | tests | 509 | 58 (58) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_schema_drift.rs | tests | 678 | 20 (20) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_session_state.rs | tests | 413 | 10 (10) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_shape_drift.rs | tests | 160 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_shared_state_same_name.rs | tests | 659 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_single_abort.rs | tests | 76 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_skip_empty.rs | tests | 280 | 11 (11) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_snowflake_compact.rs | tests | 444 | 12 (12) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_snowflake_load.rs | tests | 344 | 10 (10) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_source_conformance.rs | tests | 388 | 5 (5) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_source_parity_sweep.rs | tests | 71 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_state_backend.rs | tests | 376 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_state_backend_parity.rs | tests | 241 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_state_clock.rs | tests | 50 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_state_pooler.rs | tests | 167 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_state_reset_live_run.rs | tests | 961 | 29 (29) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_state_reset_partition.rs | tests | 1142 | 64 (64) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_stated_guarantees.rs | tests | 998 | 35 (33) | 2 | 0 | 0 | - | covers no src line | - | catches |
| tests/live/live_stop_class.rs | tests | 266 | 19 (19) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_temp_spill.rs | tests | 88 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_three_cycles.rs | tests | 974 | 72 (72) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_type_policy.rs | tests | 479 | 9 (9) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_validate_source.rs | tests | 183 | 12 (12) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_value_refusal_text_remedy.rs | tests | 327 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_value_refusal_text_remedy_cdc.rs | tests | 427 | 3 (3) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_value_refusal_text_remedy_cursor.rs | tests | 103 | 2 (2) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/live_value_refusal_text_remedy_load.rs | tests | 222 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_wave_apply.rs | tests | 365 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/live_zero_date_fidelity.rs | tests | 171 | 5 (5) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/oracle_sensitivity.rs | tests | 391 | 12 (5) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/live/preflight_missing_table.rs | tests | 49 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/preflight_target_fail_note.rs | tests | 114 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/property_check_equals_run.rs | tests | 2639 | 9 (1) | 8 | 6299 | 23 | src/cli/dispatch.rs 11, src/pipeline/job.rs 11, src/pipeline/plan_cmd.rs 1 | unique coverage | - | unknown |
| tests/live/property_no_debris_after_stop.rs | tests | 1087 | 5 (5) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/quality_live.rs | tests | 274 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/roast_metric_validated_ordering.rs | tests | 82 | 1 (1) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/roast_mssql_decimal_scale.rs | tests | 228 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/roast_part_loss.rs | tests | 357 | 7 (7) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/roast_pg_json_fidelity.rs | tests | 156 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/roast_small_table_escape.rs | tests | 123 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/roast_validate_exit.rs | tests | 217 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/sec_exit_codes.rs | tests | 200 | 5 (4) | 1 | 211 | 0 | - | duplicates by coverage | tests/offline/property_refusal_names_true_cause.rs (211) | unknown |
| tests/live/sec_keyword_value_credentials.rs | tests | 198 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/sec_mcp_tls.rs | tests | 252 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/sec_preflight_sqli.rs | tests | 171 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/sec_state_url_query_password.rs | tests | 259 | 3 (3) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/sec_terminal_inject.rs | tests | 180 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/sec_tls_defaults.rs | tests | 236 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live/seek_order_matrix.rs | tests | 198 | 4 (4) | 0 | - | - | - | live-only, not measured | - | catches |
| tests/live/soak_spill.rs | tests | 543 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live_differential.rs | tests | 875 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/live_type_golden.rs | tests | 1547 | 13 (13) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/mcp_contract.rs | tests | 197 | 6 (0) | 6 | 207 | 82 | src/mcp.rs 82 | unique coverage | - | unknown |
| tests/offline/attestation_matrix_guard.rs | tests | 281 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/audit_validate_warning_label.rs | tests | 162 | 1 (0) | 1 | 1448 | 0 | - | duplicates by coverage | tests/offline/trust_artifacts_integration.rs (1444), src/pipeline/validate_cmd.rs::tests (1), tests/offline/validate_cdc_union.rs (3) | unknown |
| tests/offline/batch_oracle_gate.rs | tests | 426 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/cargo_manifest_chef.rs | tests | 131 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/cdc_axis_matrix_guard.rs | tests | 279 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/cdc_cli_claims_checkpoint.rs | tests | 242 | 4 (0) | 4 | 4662 | 137 | src/source/cdc/mod.rs 61, src/cli/dispatch.rs 33, src/pipeline/cdc_job.rs 22 | unique coverage | - | unknown |
| tests/offline/cdc_cli_surface_guard.rs | tests | 281 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/cdc_evidence_matrix_guard.rs | tests | 305 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/changelog_guard.rs | tests | 33 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/chunking_matrix_guard.rs | tests | 1995 | 20 (0) | 20 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/ci_gate_steps_guard.rs | tests | 433 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/cli_contract.rs | tests | 806 | 22 (0) | 22 | 6368 | 378 | src/pipeline/parallel_children.rs 235, src/pipeline/run.rs 66, src/pipeline/aggregate.rs 44 | unique coverage | - | unknown |
| tests/offline/cli_flag_coverage_guard.rs | tests | 142 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/compatibility_doc_guard.rs | tests | 246 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/compose_image_pins_guard.rs | tests | 337 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/config_fuzz.rs | tests | 67 | 2 (0) | 2 | 241 | 0 | - | duplicates by coverage | src/config/tests/mod.rs (237), REST:not-in-any-row (4) | unknown |
| tests/offline/config_knob_counts.rs | tests | 119 | 3 (0) | 3 | 632 | 0 | - | duplicates by coverage | REST:not-in-any-row (619), src/config/tests/mod.rs (13) | unknown |
| tests/offline/config_parse_errors.rs | tests | 471 | 14 (0) | 14 | 848 | 3 | src/config/cdc.rs 2, src/config/mod.rs 1 | unique coverage | - | unknown |
| tests/offline/config_secrets.rs | tests | 268 | 8 (0) | 8 | 867 | 0 | - | duplicates by coverage | REST:not-in-any-row (819), src/config/tests/mod.rs (48) | unknown |
| tests/offline/connect_error_hints.rs | tests | 43 | 2 (0) | 2 | 935 | 0 | - | duplicates by coverage | tests/offline/tls_ca_file_sole_anchor.rs (924), tests/offline/keyword_value_credentials.rs (9), REST:not-in-any-row (2) | unknown |
| tests/offline/dead_upstream.rs | tests | 87 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/destructive_delete_gate.rs | tests | 204 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/error_code_ratchet.rs | tests | 295 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/error_sites_guard.rs | tests | 34 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/examples_parse.rs | tests | 38 | 1 (0) | 1 | 690 | 0 | - | duplicates by coverage | src/config/tests/mod.rs (688), REST:not-in-any-row (2) | unknown |
| tests/offline/extension_seam.rs | tests | 60 | 1 (0) | 1 | 184 | 0 | - | duplicates by coverage | src/load/bigquery/tests.rs (184) | unknown |
| tests/offline/field_state_guard.rs | tests | 119 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/fix_cells_guard.rs | tests | 35 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/form_a_checksum_guard.rs | tests | 115 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/format_fuzz.rs | tests | 295 | 10 (0) | 10 | 295 | 0 | - | duplicates by coverage | REST:not-in-any-row (287), tests/format_golden.rs (7), src/format/csv.rs::tests (1) | unknown |
| tests/offline/guarantee_matrix_guard.rs | tests | 430 | 9 (0) | 9 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/harness_env_hygiene_guard.rs | tests | 463 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/harness_metrics_guard.rs | tests | 487 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/init_snowflake_flags.rs | tests | 105 | 1 (0) | 1 | 375 | 0 | - | duplicates by coverage | tests/offline/keyword_value_credentials.rs (363), REST:not-in-any-row (6), tests/offline/property_refusal_names_true_cause.rs (6) | unknown |
| tests/offline/invariant_ratchets.rs | tests | 489 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/jemalloc_decay_guard.rs | tests | 48 | 2 (0) | 2 | 27 | 0 | - | duplicates by coverage | tests/offline/trust_artifacts_integration.rs (27) | unknown |
| tests/offline/keyword_value_credentials.rs | tests | 316 | 2 (0) | 2 | 6923 | 90 | src/pipeline/single.rs 32, src/preflight/mongo.rs 9, src/preflight/mssql.rs 8 | unique coverage | - | unknown |
| tests/offline/known_red_guard.rs | tests | 227 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/live_clickhouse_endpoint_guard.rs | tests | 59 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/live_only_purity_gate.rs | tests | 1011 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/live_service_ports_guard.rs | tests | 328 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/live_shared_tmp_resolution.rs | tests | 81 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/live_skip_policy_guard.rs | tests | 595 | 8 (0) | 8 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/load_allow_source_drift.rs | tests | 91 | 1 (0) | 1 | 74 | 0 | - | duplicates by coverage | src/load/reconcile.rs::tests (74) | unknown |
| tests/offline/memory_throttle_wiring.rs | tests | 65 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/module_layer_guard.rs | tests | 1190 | 13 (0) | 13 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/mongo_keyed_id_types_refusal.rs | tests | 71 | 2 (0) | 2 | 5777 | 7 | src/pipeline/job.rs 7 | unique coverage | - | catches |
| tests/offline/mssql_column_data_fixture_guard.rs | tests | 196 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/mutation_gate_config.rs | tests | 341 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/mutation_gate_priority_guard.rs | tests | 406 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/mysql_binlog_time_fraction.rs | tests | 53 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/mysql_wire_type_fixture_guard.rs | tests | 171 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/nextest_groups_guard.rs | tests | 386 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/no_rust_seeder_guard.rs | tests | 100 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/one_sanitizer_guard.rs | tests | 82 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/oneshot_budget.rs | tests | 105 | 3 (0) | 3 | 520 | 0 | - | duplicates by coverage | REST:not-in-any-row (520) | unknown |
| tests/offline/open_defects_guard.rs | tests | 17 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | duplicates tests/offline/field_state_guard.rs |
| tests/offline/oracle_read_scope_guard.rs | tests | 184 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/perf_matrix_guard.rs | tests | 151 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/planner_fuzz.rs | tests | 88 | 2 (0) | 2 | 53 | 0 | - | duplicates by coverage | REST:not-in-any-row (33), src/pipeline/chunked/math.rs::tests (20) | unknown |
| tests/offline/property_no_debris_after_stop.rs | tests | 517 | 19 (0) | 19 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/property_no_secret_in_output.rs | tests | 24 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/property_no_silent_null.rs | tests | 63 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/property_no_silent_null_cloud_legs.rs | tests | 72 | 2 (0) | 2 | 4909 | 199 | src/load/orchestrate.rs 114, src/load/pin.rs 45, src/load/bigquery/mod.rs 24 | unique coverage | - | unknown |
| tests/offline/property_refusal_names_true_cause.rs | tests | 2476 | 10 (0) | 10 | 8065 | 28 | src/cli/dispatch.rs 10, src/state/copy.rs 6, src/pipeline/cli.rs 4 | unique coverage | - | catches |
| tests/offline/rebaseline_remedy_one_home.rs | tests | 64 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/redaction_invariant.rs | tests | 377 | 10 (0) | 10 | 4917 | 2 | src/pipeline/run.rs 2 | unique coverage | - | unknown |
| tests/offline/release_gate_matrix_guard.rs | tests | 483 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/release_oracle_entrypoint_guard.rs | tests | 485 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/renderer_locality_guard.rs | tests | 459 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/resource_smoke.rs | tests | 38 | 4 (0) | 4 | 55 | 0 | - | duplicates by coverage | REST:not-in-any-row (55) | unknown |
| tests/offline/retry_integration.rs | tests | 246 | 12 (0) | 12 | 146 | 0 | - | duplicates by coverage | src/error/retry.rs::tests (146) | unknown |
| tests/offline/rig_adoption_guard.rs | tests | 121 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/rig_oracle_ratchet.rs | tests | 374 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/run_summary_contract.rs | tests | 172 | 8 (0) | 8 | 99 | 0 | - | duplicates by coverage | REST:not-in-any-row (98), src/pipeline/job.rs::tests (1) | unknown |
| tests/offline/runner_frame_gate.rs | tests | 497 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/scenario_artifact_matrix_guard.rs | tests | 259 | 6 (0) | 6 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/scheduler_contract.rs | tests | 1187 | 10 (0) | 10 | 367 | 0 | - | duplicates by coverage | tests/offline/property_refusal_names_true_cause.rs (359), tests/offline/keyword_value_credentials.rs (2), REST:not-in-any-row (2), tests/offline/property_no_silent_null_cloud_legs.rs (3) | unknown |
| tests/offline/schema_drift.rs | tests | 66 | 3 (0) | 3 | 88 | 0 | - | duplicates by coverage | REST:not-in-any-row (88) | unknown |
| tests/offline/schema_evolution.rs | tests | 314 | 16 (0) | 16 | 200 | 0 | - | duplicates by coverage | REST:not-in-any-row (200) | unknown |
| tests/offline/seam_bypass_guard.rs | tests | 738 | 12 (0) | 12 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/secret_expose_ratchet.rs | tests | 118 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/seek_order_matrix.rs | tests | 81 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/silent_degrade_ratchet.rs | tests | 60 | 1 (0) | 1 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/site_ledger.rs | tests | 199 | 4 (0) | 4 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/skip_is_not_a_pass_guard.rs | tests | 542 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/slot_guard_order_guard.rs | tests | 93 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/sprawl_ratchets.rs | tests | 534 | 11 (0) | 11 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/stand_registry_guard.rs | tests | 178 | 5 (0) | 5 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/state_compat.rs | tests | 241 | 8 (0) | 8 | 434 | 0 | - | duplicates by coverage | tests/recovery.rs (404), REST:not-in-any-row (18), src/state/migrations.rs::tests (12) | unknown |
| tests/offline/state_reset_family.rs | tests | 356 | 9 (0) | 9 | 1726 | 0 | - | duplicates by coverage | src/pipeline/cli.rs::tests (1543), tests/offline/cli_contract.rs (166), tests/offline/property_refusal_names_true_cause.rs (17) | catches |
| tests/offline/test_checks_guard.rs | tests | 36 | 2 (0) | 2 | 0 | 0 | - | covers no src line | - | unknown |
| tests/offline/time_window.rs | tests | 58 | 3 (0) | 3 | 32 | 0 | - | duplicates by coverage | REST:not-in-any-row (32) | unknown |
| tests/offline/tls_ca_file_sole_anchor.rs | tests | 462 | 15 (0) | 8 | 1051 | 13 | src/source/mssql/mod.rs 8, src/connect/tls.rs 4, src/error/retry.rs 1 | unique coverage | - | unknown |
| tests/offline/trust_artifacts_integration.rs | tests | 2741 | 79 (0) | 79 | 5884 | 48 | src/pipeline/report.rs 29, src/pipeline/job.rs 10, src/pipeline/summary.rs 8 | unique coverage | - | unknown |
| tests/offline/type_capability_matrix_guard.rs | tests | 1513 | 34 (0) | 34 | 375 | 9 | src/types/target.rs 9 | unique coverage | - | unknown |
| tests/offline/validate_cdc_union.rs | tests | 189 | 2 (0) | 2 | 1694 | 8 | src/pipeline/validate_manifest.rs 5, src/pipeline/validate_cmd.rs 3 | unique coverage | - | unknown |
| tests/offline/validate_historical.rs | tests | 249 | 4 (0) | 4 | 1429 | 2 | src/pipeline/validate_cmd.rs 2 | unique coverage | - | unknown |
| tests/offline/validate_recorded_delivery.rs | tests | 321 | 11 (0) | 11 | 2018 | 9 | src/pipeline/validate_cmd.rs 5, src/pipeline/validate_manifest.rs 4 | unique coverage | - | catches |
| tests/offline/validate_regression.rs | tests | 225 | 14 (0) | 14 | 173 | 0 | - | duplicates by coverage | REST:not-in-any-row (172), tests/offline/format_fuzz.rs (1) | unknown |
| tests/offline/workflow_stack_guard.rs | tests | 255 | 7 (0) | 7 | 0 | 0 | - | covers no src line | - | unknown |
| tests/oracle_fixture_matrix.rs | tests | 252 | 21 (14) | 0 | - | - | - | live-only, not measured | - | unknown; partial: 14 test(s) outside nightly (see table below) |
| tests/parquet_bytes_golden.rs | tests | 261 | 3 (1) | 2 | 48 | 0 | - | duplicates by coverage | REST:not-in-any-row (48) | catches |
| tests/recovery.rs | tests | 446 | 10 (0) | 10 | 646 | 1 | src/state/checkpoint.rs 1 | unique coverage | - | unknown |
| tests/s3_named_profile.rs | tests | 426 | 16 (0) | 16 | 357 | 32 | src/destination/s3.rs 32 | unique coverage | - | catches |
| tests/suite_completeness.rs | tests | 118 | 3 (0) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/type_roundtrip/all_types_oracle.rs | tests | 259 | 5 (0) | 5 | 384 | 9 | src/types/target.rs 9 | unique coverage | - | unknown |
| tests/type_roundtrip/bigquery_load.rs | tests | 739 | 4 (4) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/checksum_guard.rs | tests | 129 | 3 (3) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/clickhouse_load.rs | tests | 399 | 6 (3) | 3 | 0 | 0 | - | covers no src line | - | unknown |
| tests/type_roundtrip/compression_matrix.rs | tests | 90 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/contract.rs | tests | 177 | 8 (0) | 8 | 117 | 0 | - | duplicates by coverage | REST:not-in-any-row (116), src/types/mapping.rs::tests (1) | unknown |
| tests/type_roundtrip/csv_load.rs | tests | 109 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/duckdb_load.rs | tests | 600 | 6 (6) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/mysql_csv_roundtrip.rs | tests | 50 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/mysql_decimal_auto_resolve.rs | tests | 76 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/mysql_edge_cases.rs | tests | 290 | 5 (5) | 0 | - | - | - | live-only, not measured | - | duplicates tests/type_roundtrip/pg_edge_cases.rs |
| tests/type_roundtrip/mysql_parquet_roundtrip.rs | tests | 27 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/mysql_uint64_decimal_override.rs | tests | 107 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/parquet_metadata.rs | tests | 246 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/parquet_schema.rs | tests | 289 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/pg_edge_cases.rs | tests | 434 | 8 (8) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/pg_uuid_string_override.rs | tests | 93 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/postgres_csv_roundtrip.rs | tests | 102 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/postgres_parquet_roundtrip.rs | tests | 30 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/property.rs | tests | 151 | 1 (1) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/pyarrow_load.rs | tests | 304 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| tests/type_roundtrip/snowflake_load.rs | tests | 420 | 2 (2) | 0 | - | - | - | live-only, not measured | - | unknown |
| src/source/postgres/cdc.rs::tests | src | 4437 | 109 (24) | 85 | 1522 | 704 | src/source/postgres/cdc.rs 660, src/source/postgres/td_line.rs 38, src/source/cdc/mod.rs 5 | unique coverage | - | catches |
| src/pipeline/cdc/sink.rs::tests | src | 3679 | 66 (0) | 66 | 2599 | 774 | src/pipeline/cdc/sink.rs 744, src/source/cdc/value.rs 14, src/source/cdc/partition_guard.rs 5 | unique coverage | - | catches |
| src/init/yaml_scaffold.rs::tests | src | 2851 | 66 (0) | 66 | 2840 | 147 | src/init/yaml_scaffold.rs 125, src/init/mod.rs 21, src/config/source.rs 1 | unique coverage | - | catches |
| src/source/mysql/cdc.rs::tests | src | 2597 | 76 (4) | 72 | 1092 | 321 | src/source/mysql/cdc.rs 321 | unique coverage | - | catches |
| src/load/orchestrate.rs::load_ledger_tests | src | 2547 | 56 (0) | 56 | 3545 | 417 | src/load/orchestrate.rs 403, src/load/mod.rs 8, src/load/target_range.rs 4 | unique coverage | - | catches |
| src/load/mod.rs::tests | src | 2521 | 66 (0) | 66 | 2408 | 346 | src/load/mod.rs 282, src/load/clickhouse.rs 40, src/load/bq_rest.rs 24 | unique coverage | - | catches |
| src/state/cursor.rs::tests | src | 2342 | 81 (0) | 81 | 1649 | 78 | src/state/cursor.rs 76, src/state/checkpoint.rs 2 | unique coverage | - | catches |
| src/init/mod.rs::tests | src | 2341 | 91 (0) | 91 | 2542 | 469 | src/init/mod.rs 435, src/init/yaml_scaffold.rs 32, src/init/postgres.rs 2 | unique coverage | - | catches |
| src/load/plan.rs::tests | src | 2336 | 52 (0) | 52 | 3414 | 455 | src/load/plan.rs 333, src/load/bigquery/mod.rs 55, src/load/clickhouse.rs 33 | unique coverage | - | catches |
| src/pipeline/job.rs::tests | src | 2329 | 70 (0) | 70 | 7176 | 460 | src/pipeline/job.rs 349, src/source/postgres/mod.rs 47, src/preflight/type_report.rs 18 | unique coverage | - | catches |
| src/plan/build.rs::tests | src | 2273 | 60 (0) | 60 | 3448 | 467 | src/plan/build.rs 404, src/source/mod.rs 51, src/plan/test_support.rs 6 | unique coverage | - | catches |
| src/pipeline/sink/tests.rs | src | 1939 | 74 (0) | 74 | 1383 | 153 | src/pipeline/sink/mod.rs 127, src/types/override_type.rs 9, src/tuning/profile.rs 7 | unique coverage | - | unknown |
| src/source/cdc/value.rs::tests | src | 1892 | 58 (0) | 58 | 1107 | 436 | src/source/cdc/value.rs 436 | unique coverage | - | catches |
| src/load/bigquery/tests.rs | src | 1883 | 65 (4) | 61 | 2248 | 620 | src/load/bigquery/shape.rs 257, src/load/bigquery/mod.rs 171, src/load/bigquery/ddl.rs 156 | unique coverage | - | catches |
| src/config/tests/validation.rs | src | 1873 | 74 (0) | 74 | 1637 | 0 | - | duplicates by coverage | src/config/tests/mod.rs (1637) | catches |
| src/pipeline/validate_manifest.rs::tests | src | 1656 | 45 (0) | 45 | 992 | 96 | src/pipeline/validate_manifest.rs 95, src/config/export.rs 1 | unique coverage | - | catches |
| src/source/mysql/arrow_convert.rs::roast_mysql_bit_decode_tests | src | 1633 | 25 (0) | 25 | 1263 | 419 | src/source/mysql/arrow_convert.rs 418, src/types/decimal.rs 1 | unique coverage | - | catches |
| src/load/orchestrate.rs::live_only_decisions | src | 1628 | 56 (0) | 56 | 1840 | 150 | src/load/orchestrate.rs 62, src/load/staging.rs 44, src/load/pin.rs 41 | unique coverage | - | catches |
| src/config/tests/mod.rs | src | 1612 | 235 (0) | 126 | 2540 | 54 | src/config/mod.rs 24, src/config/export.rs 10, src/config/destination_credential.rs 9 | unique coverage | - | unknown |
| src/load/reconcile.rs::tests | src | 1603 | 72 (1) | 71 | 747 | 27 | src/load/reconcile.rs 27 | unique coverage | - | catches |
| src/pipeline/cli.rs::tests | src | 1580 | 61 (0) | 61 | 3782 | 201 | src/pipeline/cli.rs 199, src/state/cursor.rs 1, src/pipeline/chunked/mod.rs 1 | unique coverage | - | catches |
| src/pipeline/keyset.rs::tests | src | 1566 | 48 (0) | 48 | 2883 | 795 | src/pipeline/keyset.rs 765, src/pipeline/sink/mod.rs 18, src/source/mod.rs 7 | unique coverage | - | catches |
| src/pipeline/chunked/resume_m8.rs::tests | src | 1523 | 26 (0) | 26 | 1396 | 304 | src/pipeline/chunked/resume_m8.rs 240, src/pipeline/chunked/part_keys.rs 44, src/state/checkpoint.rs 20 | unique coverage | - | catches |
| src/state/migrations.rs::tests | src | 1519 | 35 (0) | 35 | 427 | 138 | src/state/migrations.rs 114, src/state/load_lease.rs 24 | unique coverage | - | catches |
| src/types/override_table.rs::tests | src | 1500 | 50 (0) | 50 | 461 | 40 | src/types/override_table.rs 40 | unique coverage | - | catches |
| src/load/clickhouse.rs::tests | src | 1467 | 38 (3) | 35 | 1747 | 540 | src/load/clickhouse.rs 518, src/load/mod.rs 21, src/load/cdc.rs 1 | unique coverage | - | catches |
| src/pipeline/run.rs::pool_harm_tests | src | 1449 | 14 (0) | 14 | 176 | 104 | src/pipeline/run.rs 104 | unique coverage | - | unknown |
| src/preflight/mod.rs::tests | src | 1407 | 112 (0) | 112 | 2441 | 199 | src/preflight/mod.rs 113, src/preflight/analysis.rs 70, src/preflight/type_report.rs 9 | unique coverage | - | catches |
| src/source/cdc/mod.rs::tests | src | 1382 | 30 (0) | 30 | 620 | 163 | src/source/cdc/mod.rs 162, src/source/cdc/value.rs 1 | unique coverage | - | catches |
| src/preflight/type_report.rs::tests | src | 1320 | 53 (0) | 53 | 2223 | 242 | src/preflight/type_report.rs 207, src/types/narrowing.rs 19, src/source/mysql/cdc.rs 7 | unique coverage | - | catches |
| src/load/snowflake.rs::tests | src | 1309 | 41 (2) | 39 | 1245 | 508 | src/load/snowflake.rs 508 | unique coverage | - | catches |
| src/types/target.rs::tests | src | 1290 | 53 (0) | 53 | 552 | 81 | src/types/target.rs 81 | unique coverage | - | catches |
| src/load/bq_rest.rs::tests | src | 1274 | 47 (0) | 47 | 998 | 171 | src/load/bq_rest.rs 171 | unique coverage | - | catches |
| src/pipeline/validate_cmd.rs::tests | src | 1196 | 37 (0) | 37 | 3315 | 328 | src/pipeline/validate_cmd.rs 136, src/source/mysql/mod.rs 58, src/pipeline/validate_source.rs 58 | unique coverage | - | unknown |
| src/pipeline/finalize.rs::tests | src | 1178 | 34 (0) | 34 | 2601 | 184 | src/pipeline/finalize.rs 170, src/destination/cloud.rs 13, src/pipeline/split.rs 1 | unique coverage | - | catches |
| src/preflight/analysis.rs::tests | src | 1118 | 75 (0) | 75 | 1079 | 301 | src/preflight/analysis.rs 293, src/state/run_status_store.rs 7, src/config/export.rs 1 | unique coverage | - | unknown |
| src/pipeline/cdc_job.rs::tests | src | 1074 | 45 (0) | 45 | 3091 | 105 | src/pipeline/cdc_job.rs 69, src/source/mssql/cdc.rs 24, src/source/cdc/checkpoint_identity.rs 9 | unique coverage | - | catches |
| src/pipeline/planning.rs::tests | src | 1066 | 24 (0) | 24 | 4269 | 164 | src/pipeline/planning.rs 100, src/source/mssql/cdc.rs 25, src/source/cdc/mod.rs 10 | unique coverage | - | catches |
| src/source/value_checksum.rs::tests | src | 1029 | 24 (0) | 24 | 530 | 37 | src/source/value_checksum.rs 37 | unique coverage | - | catches |
| src/pipeline/split.rs::tests | src | 1025 | 28 (0) | 28 | 2007 | 301 | src/pipeline/split.rs 291, src/state/checkpoint.rs 10 | unique coverage | - | catches |
| src/source/postgres/pgoutput.rs::tests | src | 1016 | 19 (0) | 19 | 1011 | 310 | src/source/postgres/pgoutput.rs 292, src/source/postgres/arrow_convert.rs 15, src/source/cdc/mod.rs 1 | unique coverage | - | unknown |
| src/sql.rs::tests | src | 966 | 38 (0) | 38 | 514 | 114 | src/sql.rs 114 | unique coverage | - | catches |
| src/pipeline/plan_cmd.rs::tests | src | 943 | 33 (0) | 33 | 2391 | 255 | src/pipeline/plan_cmd.rs 247, src/pipeline/pool.rs 7, src/pipeline/planning.rs 1 | unique coverage | - | unknown |
| src/load/partition_budget.rs::tests | src | 932 | 25 (0) | 25 | 417 | 154 | src/load/partition_budget.rs 153, src/config/load.rs 1 | unique coverage | - | catches |
| src/pipeline/chunked/mod.rs::tests | src | 855 | 28 (0) | 28 | 2385 | 218 | src/pipeline/chunked/mod.rs 217, src/state/checkpoint.rs 1 | unique coverage | - | catches |
| src/enrich.rs::tests | src | 853 | 27 (0) | 27 | 314 | 57 | src/enrich.rs 56, src/config/export.rs 1 | unique coverage | - | unknown |
| src/error/retry.rs::tests | src | 839 | 39 (0) | 39 | 363 | 69 | src/error/retry.rs 48, src/error.rs 21 | unique coverage | - | catches |
| src/source/mssql/arrow_convert.rs::tests | src | 832 | 30 (0) | 30 | 756 | 32 | src/source/mssql/arrow_convert.rs 31, src/source/value_checksum.rs 1 | unique coverage | - | catches |
| src/pipeline/commit.rs::tests | src | 830 | 21 (0) | 21 | 1011 | 39 | src/pipeline/commit.rs 19, src/pipeline/summary.rs 11, src/pipeline/manifest_writer.rs 9 | unique coverage | - | unknown |
| src/source/query.rs::tests | src | 822 | 35 (0) | 35 | 546 | 280 | src/source/query.rs 280 | unique coverage | - | catches |
| src/gcp_auth.rs::tests | src | 789 | 34 (0) | 34 | 481 | 36 | src/gcp_auth.rs 36 | unique coverage | - | unknown |
| src/tuning/adaptive.rs::tests | src | 789 | 33 (0) | 33 | 116 | 26 | src/tuning/adaptive.rs 26 | unique coverage | - | unknown |
| src/preflight/doctor.rs::tests | src | 787 | 38 (0) | 38 | 1574 | 70 | src/preflight/doctor.rs 70 | unique coverage | - | catches |
| src/source/oracle/cdc.rs::tests | src | 777 | 35 (0) | 35 | 551 | 411 | src/source/oracle/cdc.rs 411 | unique coverage | - | catches |
| src/pipeline/summary.rs::tests | src | 775 | 28 (0) | 28 | 739 | 108 | src/pipeline/summary.rs 108 | unique coverage | - | unknown |
| src/load/cdc.rs::compact_tests | src | 770 | 12 (0) | 12 | 554 | 185 | src/load/cdc.rs 185 | unique coverage | - | unknown |
| src/pipeline/aggregate.rs::tests | src | 765 | 28 (0) | 28 | 952 | 85 | src/pipeline/aggregate.rs 85 | unique coverage | - | catches |
| src/pipeline/apply_cmd.rs::tests | src | 723 | 17 (0) | 17 | 3090 | 267 | src/pipeline/apply_cmd.rs 210, src/state/run_status_store.rs 31, src/pipeline/job.rs 12 | unique coverage | - | catches |
| src/config/source.rs::tests | src | 719 | 41 (0) | 41 | 712 | 23 | src/config/source.rs 17, src/config/gcp_secret.rs 6 | unique coverage | - | catches |
| src/pipeline/run.rs::run_tail_tests | src | 703 | 16 (0) | 16 | 704 | 28 | src/state/metrics.rs 18, src/pipeline/run.rs 7, src/pipeline/aggregate.rs 3 | unique coverage | - | unknown |
| src/pipeline/manifest_writer.rs::tests | src | 691 | 29 (0) | 29 | 488 | 0 | - | duplicates by coverage | src/pipeline/finalize.rs::tests (433), REST:not-in-any-row (51), tests/offline/trust_artifacts_integration.rs (4) | unknown |
| src/pipeline/chunked/detect.rs::tests | src | 684 | 36 (0) | 36 | 550 | 132 | src/pipeline/chunked/detect.rs 132 | unique coverage | - | unknown |
| src/manifest/census.rs::tests | src | 655 | 17 (0) | 17 | 265 | 13 | src/manifest/census.rs 13 | unique coverage | - | unknown |
| src/source/mssql/cdc.rs::tests | src | 638 | 20 (1) | 19 | 304 | 194 | src/source/mssql/cdc.rs 186, src/source/cdc/mod.rs 5, src/source/mssql/arrow_convert.rs 3 | unique coverage | - | catches |
| src/source/cdc/partition_guard.rs::tests | src | 635 | 16 (0) | 16 | 286 | 54 | src/source/cdc/partition_guard.rs 54 | unique coverage | - | catches |
| src/state/run_status_store.rs::tests | src | 630 | 22 (0) | 22 | 399 | 1 | src/state/run_status_store.rs 1 | unique coverage | - | catches |
| src/source/mysql/arrow_convert/common_kind_tests.rs | src | 629 | 6 (0) | 6 | 433 | 1 | src/types/kind_doc.rs 1 | unique coverage | - | unknown |
| src/plan/validate.rs::tests | src | 629 | 33 (0) | 33 | 268 | 35 | src/plan/validate.rs 35 | unique coverage | - | unknown |
| src/source/oracle/arrow_convert.rs::tests | src | 624 | 24 (0) | 24 | 516 | 78 | src/source/oracle/arrow_convert.rs 78 | unique coverage | - | catches |
| src/config/mod.rs::audit_unquoted_template_brace | src | 612 | 10 (0) | 10 | 692 | 44 | src/config/mod.rs 44 | unique coverage | - | catches |
| src/pipeline/sink/cursor.rs::tests | src | 592 | 26 (0) | 26 | 321 | 139 | src/pipeline/sink/cursor.rs 139 | unique coverage | - | catches |
| src/pipeline/repair_cmd.rs::tests | src | 588 | 16 (0) | 16 | 2825 | 246 | src/pipeline/repair_cmd.rs 225, src/source/value_checksum.rs 20, src/pipeline/manifest_reconcile.rs 1 | unique coverage | - | catches |
| src/source/cdc/mod.rs::mod_decisions | src | 587 | 14 (0) | 14 | 645 | 117 | src/source/cdc/mod.rs 114, src/source/mod.rs 3 | unique coverage | - | catches |
| src/cli/args.rs::tests | src | 576 | 27 (0) | 27 | 64 | 0 | - | duplicates by coverage | REST:not-in-any-row (64) | unknown |
| src/destination/local.rs::tests | src | 575 | 31 (0) | 31 | 161 | 11 | src/destination/local.rs 11 | unique coverage | - | unknown |
| src/load/snowflake_rest.rs::tests | src | 568 | 22 (0) | 22 | 632 | 124 | src/load/snowflake_rest.rs 113, src/error.rs 11 | unique coverage | - | catches |
| src/state/checkpoint.rs::tests | src | 549 | 19 (0) | 19 | 666 | 26 | src/state/checkpoint.rs 26 | unique coverage | - | catches |
| src/config/cdc.rs::tests | src | 519 | 13 (0) | 13 | 815 | 63 | src/config/cdc.rs 63 | unique coverage | - | unknown |
| src/state/load_spec_store.rs::tests | src | 502 | 14 (0) | 14 | 465 | 32 | src/state/load_spec_store.rs 32 | unique coverage | - | catches |
| src/preflight/cdc_health.rs::tests | src | 498 | 21 (0) | 21 | 1261 | 288 | src/preflight/cdc_health.rs 288 | unique coverage | - | unknown |
| src/destination/azure.rs::tests | src | 493 | 28 (0) | 28 | 639 | 57 | src/destination/azure.rs 57 | unique coverage | - | unknown |
| src/pipeline/chunked/math.rs::tests | src | 492 | 34 (0) | 34 | 207 | 16 | src/pipeline/chunked/math.rs 16 | unique coverage | - | catches |
| src/pipeline/schema_drift.rs::tests | src | 490 | 14 (0) | 14 | 566 | 173 | src/pipeline/schema_drift.rs 170, src/state/schema.rs 3 | unique coverage | - | catches |
| src/destination/cloud.rs::tests | src | 490 | 17 (0) | 17 | 331 | 53 | src/destination/cloud.rs 53 | unique coverage | - | catches |
| src/format/csv.rs::tests | src | 484 | 34 (0) | 34 | 308 | 6 | src/format/csv.rs 6 | unique coverage | - | catches |
| src/source/cdc/spill.rs::tests | src | 483 | 19 (0) | 19 | 181 | 39 | src/source/cdc/spill.rs 39 | unique coverage | - | unknown |
| src/error.rs::tests | src | 481 | 25 (0) | 25 | 318 | 41 | src/error.rs 41 | unique coverage | - | catches |
| src/pipeline/single.rs::tests | src | 474 | 19 (0) | 19 | 2520 | 172 | src/pipeline/single.rs 129, src/pipeline/sink/pipelined.rs 28, src/pipeline/finalize.rs 15 | unique coverage | - | unknown |
| src/pipeline/pool.rs::prediction_tests | src | 473 | 10 (0) | 10 | 439 | 124 | src/pipeline/pool.rs 124 | unique coverage | - | unknown |
| src/source/oracle/arrow_convert/common_kind_tests.rs | src | 464 | 8 (0) | 8 | 318 | 0 | - | duplicates by coverage | REST:not-in-any-row (318) | unknown |
| src/plan/artifact.rs::tests | src | 457 | 26 (0) | 26 | 553 | 25 | src/plan/artifact.rs 25 | unique coverage | - | unknown |
| src/notify.rs::tests | src | 443 | 23 (0) | 23 | 281 | 13 | src/notify.rs 13 | unique coverage | - | catches |
| src/pipeline/cdc_release.rs::tests | src | 434 | 15 (0) | 15 | 1389 | 49 | src/pipeline/cdc_release.rs 43, src/source/postgres/cdc.rs 6 | unique coverage | - | catches |
| src/gcp_auth.rs::token_endpoint_tests | src | 430 | 19 (0) | 19 | 713 | 35 | src/gcp_auth.rs 35 | unique coverage | - | catches |
| src/preflight/postgres.rs::tests | src | 417 | 34 (0) | 34 | 512 | 88 | src/preflight/postgres.rs 88 | unique coverage | - | unknown |
| src/source/mssql/mod.rs::tests | src | 412 | 22 (0) | 22 | 538 | 70 | src/source/mssql/mod.rs 70 | unique coverage | - | catches |
| src/workers.rs::tests | src | 410 | 12 (0) | 12 | 67 | 12 | src/workers.rs 12 | unique coverage | - | unknown |
| src/pipeline/governor.rs::tests | src | 410 | 10 (0) | 10 | 209 | 63 | src/pipeline/governor.rs 53, src/tuning/adaptive.rs 10 | unique coverage | - | unknown |
| src/source/mongo/mod.rs::tests | src | 402 | 21 (0) | 21 | 391 | 58 | src/source/mongo/mod.rs 58 | unique coverage | - | unknown |
| src/config/export.rs::tests | src | 397 | 29 (0) | 29 | 252 | 16 | src/config/export.rs 16 | unique coverage | - | unknown |
| src/config/tests/codes.rs | src | 395 | 21 (0) | 21 | 1027 | 0 | - | duplicates by coverage | src/config/tests/mod.rs (1027) | catches |
| src/pipeline/parallel_children.rs::foreign_counter_tests | src | 395 | 3 (0) | 3 | 14 | 0 | - | duplicates by coverage | tests/offline/cli_contract.rs (14) | unknown |
| src/plan/load_settings.rs::tests | src | 387 | 10 (0) | 10 | 871 | 2 | src/plan/load_settings.rs 2 | unique coverage | - | catches |
| src/types/decimal.rs::tests | src | 386 | 27 (0) | 27 | 174 | 7 | src/types/decimal.rs 7 | unique coverage | - | catches |
| src/source/oracle/mod.rs::tests | src | 385 | 23 (0) | 23 | 403 | 120 | src/source/oracle/mod.rs 120 | unique coverage | - | catches |
| src/source/mongo/cdc.rs::tests | src | 385 | 16 (0) | 16 | 209 | 125 | src/source/mongo/cdc.rs 125 | unique coverage | - | catches |
| src/source/cdc/spill.rs::frame_tests | src | 382 | 6 (0) | 6 | 441 | 82 | src/source/cdc/spill.rs 82 | unique coverage | - | unknown |
| src/pipeline/fan_in.rs::tests | src | 374 | 14 (0) | 14 | 762 | 61 | src/pipeline/fan_in.rs 61 | unique coverage | - | catches |
| src/source/mysql/folded_name.rs::tests | src | 362 | 16 (0) | 16 | 188 | 1 | src/source/mysql/folded_name.rs 1 | unique coverage | - | catches |
| src/types/mapping.rs::tests | src | 360 | 19 (0) | 19 | 152 | 13 | src/types/mapping.rs 8, src/types/delivery.rs 3, src/types/rivet_type.rs 2 | unique coverage | - | catches |
| src/plan/inputs.rs::tests | src | 356 | 16 (0) | 16 | 221 | 62 | src/plan/inputs.rs 62 | unique coverage | - | unknown |
| src/pipeline/load_spec.rs::tests | src | 356 | 6 (0) | 6 | 1990 | 105 | src/pipeline/load_spec.rs 101, src/state/load_spec_store.rs 4 | unique coverage | - | unknown |
| src/load/cdc.rs::tests | src | 352 | 16 (0) | 16 | 222 | 9 | src/load/cdc.rs 9 | unique coverage | - | catches |
| src/config/load.rs::tests | src | 351 | 10 (0) | 10 | 316 | 39 | src/config/load.rs 39 | unique coverage | - | unknown |
| src/pipeline/parent_ui.rs::tests | src | 349 | 23 (0) | 23 | 355 | 79 | src/pipeline/parent_ui.rs 79 | unique coverage | - | unknown |
| src/manifest.rs::tests | src | 343 | 22 (0) | 22 | 87 | 0 | - | duplicates by coverage | tests/offline/trust_artifacts_integration.rs (73), src/pipeline/validate_cmd.rs::tests (4), src/load/orchestrate.rs::load_ledger_tests (4), src/load/reconcile.rs::tests (3) | unknown |
| src/quality.rs::tests | src | 342 | 15 (0) | 15 | 340 | 18 | src/quality.rs 16, src/enrich.rs 2 | unique coverage | - | catches |
| src/plan/cursor_admission.rs::tests | src | 340 | 17 (0) | 17 | 1001 | 93 | src/plan/cursor_admission.rs 79, src/plan/test_support.rs 14 | unique coverage | - | unknown |
| src/config/tests/secops.rs | src | 323 | 14 (0) | 14 | 750 | 0 | - | duplicates by coverage | src/config/tests/mod.rs (750) | unknown |
| src/source/cdc/order.rs::tests | src | 323 | 17 (0) | 17 | 166 | 3 | src/source/cdc/order.rs 3 | unique coverage | - | catches |
| src/pipeline/reconcile_cmd.rs::tests | src | 314 | 14 (0) | 14 | 2291 | 126 | src/pipeline/reconcile_cmd.rs 126 | unique coverage | - | catches |
| src/load/result.rs::tests | src | 309 | 8 (0) | 8 | 382 | 7 | src/load/result.rs 7 | unique coverage | - | unknown |
| src/pipeline/mod.rs::tests | src | 309 | 15 (0) | 15 | 593 | 0 | - | duplicates by coverage | REST:not-in-any-row (558), tests/offline/mongo_keyed_id_types_refusal.rs (15), src/pipeline/apply_cmd.rs::tests (9), tests/offline/keyword_value_credentials.rs (1) | unknown |
| src/source/cdc/tx_buffer.rs::tests | src | 301 | 11 (0) | 11 | 586 | 64 | src/source/cdc/tx_buffer.rs 64 | unique coverage | - | unknown |

## Live-only list (no non-ignored test, not measured)

| Row | LOC | Ignored tests |
|---|---:|---:|
| tests/live/audit_cli_dispatch.rs | 302 | 7 |
| tests/live/audit_cloud_multipart.rs | 228 | 2 |
| tests/live/audit_column_validation.rs | 255 | 4 |
| tests/live/audit_doctor_fastfail.rs | 86 | 1 |
| tests/live/audit_doctor_probe.rs | 76 | 1 |
| tests/live/audit_init_deferred.rs | 158 | 3 |
| tests/live/audit_maxfile.rs | 199 | 2 |
| tests/live/audit_observability.rs | 123 | 2 |
| tests/live/audit_plan_apply.rs | 442 | 4 |
| tests/live/audit_preflight_table.rs | 303 | 4 |
| tests/live/audit_repair.rs | 531 | 6 |
| tests/live/audit_repair_chunk_index.rs | 101 | 1 |
| tests/live/audit_rerun.rs | 344 | 4 |
| tests/live/audit_state.rs | 288 | 5 |
| tests/live/audit_target_typo.rs | 123 | 3 |
| tests/live/batch_memory_policy.rs | 357 | 6 |
| tests/live/check_override_wire.rs | 1235 | 46 |
| tests/live/check_override_wire_cdc.rs | 1093 | 35 |
| tests/live/chunking_stand.rs | 3427 | 90 |
| tests/live/gate_tls_failures.rs | 100 | 3 |
| tests/live/gremlin.rs | 562 | 11 |
| tests/live/gremlin_cdc.rs | 441 | 4 |
| tests/live/journal_manifest_gap.rs | 320 | 20 |
| tests/live/live_audit_suspects.rs | 1147 | 29 |
| tests/live/live_azure_multipart.rs | 135 | 1 |
| tests/live/live_batch_census.rs | 490 | 7 |
| tests/live/live_batch_switch_golden.rs | 206 | 2 |
| tests/live/live_binary_to_string_override.rs | 305 | 5 |
| tests/live/live_catalog_hints.rs | 458 | 9 |
| tests/live/live_cdc_backfill.rs | 657 | 11 |
| tests/live/live_cdc_cli_surface.rs | 182 | 8 |
| tests/live/live_cdc_column_grants.rs | 3412 | 73 |
| tests/live/live_cdc_column_grants_mongo.rs | 570 | 13 |
| tests/live/live_cdc_column_grants_mssql.rs | 779 | 13 |
| tests/live/live_cdc_column_grants_oracle.rs | 430 | 7 |
| tests/live/live_cdc_column_grants_postgres.rs | 588 | 10 |
| tests/live/live_cdc_compact.rs | 1291 | 16 |
| tests/live/live_cdc_full_cycle.rs | 548 | 8 |
| tests/live/live_cdc_golden.rs | 726 | 2 |
| tests/live/live_cdc_harm.rs | 238 | 4 |
| tests/live/live_cdc_mbt.rs | 2260 | 34 |
| tests/live/live_cdc_mongo.rs | 1373 | 34 |
| tests/live/live_cdc_mssql.rs | 3173 | 54 |
| tests/live/live_cdc_multi_table_cycle.rs | 498 | 4 |
| tests/live/live_cdc_mysql_reset.rs | 157 | 3 |
| tests/live/live_cdc_mysql_statement_seam.rs | 462 | 10 |
| tests/live/live_cdc_oracle.rs | 416 | 3 |
| tests/live/live_cdc_oracledb.rs | 1921 | 52 |
| tests/live/live_cdc_property.rs | 196 | 2 |
| tests/live/live_cdc_replica.rs | 382 | 4 |
| tests/live/live_cdc_run_aggregate.rs | 547 | 9 |
| tests/live/live_cdc_schema_drift.rs | 1104 | 21 |
| tests/live/live_cdc_source_connections.rs | 289 | 6 |
| tests/live/live_cdc_value_parity.rs | 728 | 6 |
| tests/live/live_chaos.rs | 236 | 4 |
| tests/live/live_check_warehouse_target.rs | 409 | 9 |
| tests/live/live_chunked_recovery.rs | 2064 | 33 |
| tests/live/live_cli_flags.rs | 2110 | 44 |
| tests/live/live_clickhouse_load.rs | 5569 | 104 |
| tests/live/live_config_knob_counts.rs | 642 | 38 |
| tests/live/live_config_paths.rs | 248 | 13 |
| tests/live/live_content_load.rs | 389 | 2 |
| tests/live/live_continued_key_load.rs | 50 | 1 |
| tests/live/live_crash_recovery.rs | 542 | 6 |
| tests/live/live_crash_soak.rs | 106 | 1 |
| tests/live/live_cross_db_parity.rs | 439 | 8 |
| tests/live/live_cursor_admission.rs | 683 | 41 |
| tests/live/live_decimal_to_float_override.rs | 98 | 3 |
| tests/live/live_density_probe.rs | 254 | 4 |
| tests/live/live_destination_credential.rs | 305 | 4 |
| tests/live/live_destination_parity.rs | 445 | 7 |
| tests/live/live_entry_points_run_set.rs | 875 | 27 |
| tests/live/live_harness_canary.rs | 250 | 12 |
| tests/live/live_incremental_settle.rs | 146 | 8 |
| tests/live/live_init.rs | 643 | 13 |
| tests/live/live_init_extended.rs | 599 | 9 |
| tests/live/live_int_to_bool_override.rs | 446 | 19 |
| tests/live/live_int_to_float_override.rs | 637 | 12 |
| tests/live/live_json_override_never_json.rs | 727 | 6 |
| tests/live/live_json_override_stream_delivery.rs | 167 | 4 |
| tests/live/live_json_override_text.rs | 492 | 8 |
| tests/live/live_keyset.rs | 2572 | 32 |
| tests/live/live_keyset_composite.rs | 276 | 16 |
| tests/live/live_keyset_key_type.rs | 1526 | 45 |
| tests/live/live_keyset_metrics.rs | 127 | 6 |
| tests/live/live_keyset_parallel.rs | 2546 | 54 |
| tests/live/live_load_key_admission.rs | 445 | 12 |
| tests/live/live_load_lease_keeper.rs | 972 | 11 |
| tests/live/live_load_partition_batches.rs | 299 | 3 |
| tests/live/live_load_spec.rs | 1268 | 31 |
| tests/live/live_load_spec_pin.rs | 90 | 1 |
| tests/live/live_load_unit_upgrade.rs | 84 | 2 |
| tests/live/live_max_file_size.rs | 61 | 2 |
| tests/live/live_metrics_persist.rs | 360 | 6 |
| tests/live/live_mode_transition.rs | 2519 | 164 |
| tests/live/live_mongo.rs | 742 | 18 |
| tests/live/live_mongo_crash_recovery.rs | 167 | 5 |
| tests/live/live_mongo_harm_permission.rs | 54 | 2 |
| tests/live/live_mongo_order_warehouses.rs | 549 | 10 |
| tests/live/live_mongo_retry_and_faults.rs | 143 | 3 |
| tests/live/live_mssql_catalog_hints_once.rs | 325 | 3 |
| tests/live/live_mssql_chunked.rs | 179 | 4 |
| tests/live/live_mssql_chunked_recovery.rs | 482 | 4 |
| tests/live/live_mssql_crash_recovery.rs | 348 | 4 |
| tests/live/live_mssql_harm_permission.rs | 150 | 2 |
| tests/live/live_mssql_incremental_isolation.rs | 190 | 3 |
| tests/live/live_mssql_money.rs | 207 | 7 |
| tests/live/live_mssql_ns_override.rs | 843 | 18 |
| tests/live/live_mssql_reconcile_repair.rs | 290 | 7 |
| tests/live/live_mssql_resume.rs | 378 | 7 |
| tests/live/live_mssql_variant.rs | 1044 | 20 |
| tests/live/live_mssql_xml.rs | 182 | 4 |
| tests/live/live_mysql_chunked.rs | 93 | 2 |
| tests/live/live_mysql_chunked_recovery.rs | 482 | 4 |
| tests/live/live_mysql_crash_recovery.rs | 362 | 4 |
| tests/live/live_mysql_reconcile_repair.rs | 311 | 7 |
| tests/live/live_mysql_resume.rs | 384 | 7 |
| tests/live/live_mysql_retry_and_faults.rs | 281 | 6 |
| tests/live/live_mysql_schema_drift.rs | 190 | 3 |
| tests/live/live_mysql_spatial.rs | 1143 | 23 |
| tests/live/live_narrowing_override.rs | 330 | 2 |
| tests/live/live_narrowing_override_cdc_oracle.rs | 111 | 1 |
| tests/live/live_narrowing_override_oracle.rs | 102 | 1 |
| tests/live/live_non_ascii_query.rs | 241 | 9 |
| tests/live/live_oltp_load.rs | 336 | 4 |
| tests/live/live_operator_contract.rs | 5401 | 244 |
| tests/live/live_parallel_ux.rs | 47 | 1 |
| tests/live/live_parquet_roundtrip.rs | 443 | 10 |
| tests/live/live_partition_by.rs | 295 | 5 |
| tests/live/live_partition_cloud.rs | 225 | 3 |
| tests/live/live_partition_footer.rs | 259 | 8 |
| tests/live/live_performance_smoke.rs | 240 | 3 |
| tests/live/live_pg_server_text.rs | 815 | 25 |
| tests/live/live_pg_state.rs | 897 | 16 |
| tests/live/live_plan_apply.rs | 1655 | 39 |
| tests/live/live_plan_output_ux.rs | 209 | 3 |
| tests/live/live_planner_zero_rows.rs | 459 | 17 |
| tests/live/live_pool_ledger.rs | 361 | 3 |
| tests/live/live_pool_safety.rs | 864 | 13 |
| tests/live/live_pool_toxiproxy.rs | 635 | 7 |
| tests/live/live_pooled_reads.rs | 559 | 32 |
| tests/live/live_quality_gate.rs | 642 | 30 |
| tests/live/live_reconcile_repair.rs | 483 | 12 |
| tests/live/live_reserved_column.rs | 214 | 15 |
| tests/live/live_resume.rs | 809 | 13 |
| tests/live/live_resume_identity.rs | 757 | 64 |
| tests/live/live_retry_and_faults.rs | 296 | 6 |
| tests/live/live_rig_seams.rs | 189 | 7 |
| tests/live/live_sabotage.rs | 6400 | 471 |
| tests/live/live_sabotage_ops.rs | 509 | 58 |
| tests/live/live_schema_drift.rs | 678 | 20 |
| tests/live/live_session_state.rs | 413 | 10 |
| tests/live/live_shape_drift.rs | 160 | 8 |
| tests/live/live_shared_state_same_name.rs | 659 | 3 |
| tests/live/live_single_abort.rs | 76 | 1 |
| tests/live/live_skip_empty.rs | 280 | 11 |
| tests/live/live_snowflake_compact.rs | 444 | 12 |
| tests/live/live_snowflake_load.rs | 344 | 10 |
| tests/live/live_source_conformance.rs | 388 | 5 |
| tests/live/live_source_parity_sweep.rs | 71 | 2 |
| tests/live/live_state_backend.rs | 376 | 6 |
| tests/live/live_state_backend_parity.rs | 241 | 3 |
| tests/live/live_state_clock.rs | 50 | 1 |
| tests/live/live_state_pooler.rs | 167 | 3 |
| tests/live/live_state_reset_live_run.rs | 961 | 29 |
| tests/live/live_state_reset_partition.rs | 1142 | 64 |
| tests/live/live_stop_class.rs | 266 | 19 |
| tests/live/live_temp_spill.rs | 88 | 1 |
| tests/live/live_three_cycles.rs | 974 | 72 |
| tests/live/live_type_policy.rs | 479 | 9 |
| tests/live/live_validate_source.rs | 183 | 12 |
| tests/live/live_value_refusal_text_remedy.rs | 327 | 2 |
| tests/live/live_value_refusal_text_remedy_cdc.rs | 427 | 3 |
| tests/live/live_value_refusal_text_remedy_cursor.rs | 103 | 2 |
| tests/live/live_value_refusal_text_remedy_load.rs | 222 | 3 |
| tests/live/live_wave_apply.rs | 365 | 6 |
| tests/live/live_zero_date_fidelity.rs | 171 | 5 |
| tests/live/preflight_missing_table.rs | 49 | 4 |
| tests/live/preflight_target_fail_note.rs | 114 | 2 |
| tests/live/property_no_debris_after_stop.rs | 1087 | 5 |
| tests/live/quality_live.rs | 274 | 6 |
| tests/live/roast_metric_validated_ordering.rs | 82 | 1 |
| tests/live/roast_mssql_decimal_scale.rs | 228 | 3 |
| tests/live/roast_part_loss.rs | 357 | 7 |
| tests/live/roast_pg_json_fidelity.rs | 156 | 2 |
| tests/live/roast_small_table_escape.rs | 123 | 2 |
| tests/live/roast_validate_exit.rs | 217 | 3 |
| tests/live/sec_keyword_value_credentials.rs | 198 | 1 |
| tests/live/sec_mcp_tls.rs | 252 | 4 |
| tests/live/sec_preflight_sqli.rs | 171 | 2 |
| tests/live/sec_state_url_query_password.rs | 259 | 3 |
| tests/live/sec_terminal_inject.rs | 180 | 2 |
| tests/live/sec_tls_defaults.rs | 236 | 3 |
| tests/live/seek_order_matrix.rs | 198 | 4 |
| tests/live/soak_spill.rs | 543 | 4 |
| tests/live_differential.rs | 875 | 8 |
| tests/live_type_golden.rs | 1547 | 13 |
| tests/oracle_fixture_matrix.rs | 252 | 14 |
| tests/type_roundtrip/bigquery_load.rs | 739 | 4 |
| tests/type_roundtrip/checksum_guard.rs | 129 | 3 |
| tests/type_roundtrip/compression_matrix.rs | 90 | 1 |
| tests/type_roundtrip/csv_load.rs | 109 | 1 |
| tests/type_roundtrip/duckdb_load.rs | 600 | 6 |
| tests/type_roundtrip/mysql_csv_roundtrip.rs | 50 | 1 |
| tests/type_roundtrip/mysql_decimal_auto_resolve.rs | 76 | 1 |
| tests/type_roundtrip/mysql_edge_cases.rs | 290 | 5 |
| tests/type_roundtrip/mysql_parquet_roundtrip.rs | 27 | 1 |
| tests/type_roundtrip/mysql_uint64_decimal_override.rs | 107 | 1 |
| tests/type_roundtrip/parquet_metadata.rs | 246 | 2 |
| tests/type_roundtrip/parquet_schema.rs | 289 | 2 |
| tests/type_roundtrip/pg_edge_cases.rs | 434 | 8 |
| tests/type_roundtrip/pg_uuid_string_override.rs | 93 | 1 |
| tests/type_roundtrip/postgres_csv_roundtrip.rs | 102 | 2 |
| tests/type_roundtrip/postgres_parquet_roundtrip.rs | 30 | 1 |
| tests/type_roundtrip/property.rs | 151 | 1 |
| tests/type_roundtrip/pyarrow_load.rs | 304 | 2 |
| tests/type_roundtrip/snowflake_load.rs | 420 | 2 |

## Sanity

Unique example: `tests/offline/redaction_invariant.rs` (grade unique 2 in `src/pipeline/run.rs`). The two lines reached only by this file are 553 and 554, the `machine_output && summary_output` branch and its `aggregate::write_json` call. The file's test `summary_json_does_not_carry_url_password` runs the binary with `Command::new(RIVET_BIN).args(["run", "--config", ..., "--summary-output", ...])` (tests/offline/redaction_invariant.rs:310-318), so it reaches that branch through the spawned `rivet` process. No other group reaches lines 553-554.

Duplicate example: `tests/chunked_sparse_ids.rs` (covers 19 lines of `src/pipeline/chunked/math.rs`). Its covered set is a subset of the `src/pipeline/chunked/math.rs::tests` group's covered set (19 of 19 in that group; subset check true). Its tests call `generate_chunks` (tests/chunked_sparse_ids.rs:6,28,36,47), which is defined at src/pipeline/chunked/math.rs:55.

