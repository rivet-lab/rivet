# Harness map H0 (2026-12-07): size, duplication, value, dead code

Measured at `origin/main` 26fd1314bad8 (release 0.34.0). Read-only: no live run, no stand. Every number below comes from a script or a grep given in this file; "unknown" means not measured, never assumed.

## Size

| Area | v0.25.0 | main (this map) | Growth |
|---|---:|---:|---:|
| tests/**/*.rs | 88,714 | 215,385 | 2.43x |
| tests/live/*.rs (205 files) | n/m | 143,116 | |
| dev/**/*.py | 39,718 | 90,235 | 2.27x |
| dev/release_oracle/*.py | n/m | 42,240 | |
| dev/pytools/*.py | n/m | 42,050 | |
| src/**/*.rs (incl. inline unit tests) | 163,901 | 279,965 | 1.71x |
| src inline unit-test modules (441 `#[cfg(test)] mod` blocks + test-only files) | n/m | 152,900 | |

Command: `git ls-files '<glob>' | xargs cat | wc -l` at each ref (`git fetch origin refs/tags/v0.25.0`). n/m = not measured at v0.25.0. The src unit-test figure counts brace-matched `#[cfg(test)] mod x { }` bodies and `tests.rs`/`*_tests.rs` files (script `srctests.py`, method below); helpers outside those blocks are not counted, so it is below the owner's ~170k estimate.

Test inventory (`cargo test --test <bin> -- --list` and `-- --list --ignored`, built at this SHA, default features incl. `oracle`): live_suite 3,715 tests (3,561 `#[ignore]`), offline_suite 644, type_roundtrip 189 (48 ignored), live_type_golden 138 (13), live_differential 133 (8), mcp_contract 131, oracle_fixture_matrix 21 (14), lib 5,695 (45 ignored). Note: listing counts in live_differential, live_type_golden and mcp_contract include `common::` unit tests compiled into each binary.

## T0a Duplication

Method: `simil.py` (appendix A). Units = every Rust `fn` body (brace-matched) and every Python `def` (ast) under tests/, dev/, scripts/, .github/scripts/ with at least 80 tokens, plus whole files. Comments stripped; tokens normalised (string literal -> S, number -> N, any identifier whose `_`-parts name an engine/backend -> E); 6-token shingles; MinHash (64 perms, 16 bands) for candidates, then exact Jaccard. Clusters = connected components of pairs with Jaccard >= **0.8**. Nested fns in the same file are not paired with their parent. "Removable" = cluster lines minus its largest member (the upper bound a fold saves; a parametrised body adds back a case table of a few lines).

Units scanned: 6,524 functions, 585 files. Sensitivity: threshold 0.70 -> 190 fn clusters, 8,189 removable lines; 0.80 -> 131 clusters, 5,287 lines; 0.90 -> 90 clusters, 3,381 lines.

"What differs" is computed from a raw-token diff of each member against the first: `engine name only` (only engine-bearing identifiers/strings), `engine + data literals`, `data only`, `names/literals (no operator change)` (identifiers and literals, no punctuation/operator change), `logic differs` (any operator or punctuation token differs; this is conservative, a reordered argument list lands here), `identical`. The 12 most frequent differing tokens are listed so a reader can check the class.

Removable lines at 0.80 by area of the first member: tests/live 4,128, tests/*.rs 392, tests/type_roundtrip 261, tests/common 203, tests/offline 139, dev/pytools 91, dev/cdc 48, dev/release_oracle 25.

### Whole-file clusters (Jaccard >= 0.80)

| Files | Lines | Removable | Min sim | What differs | Fold target |
|---|---:|---:|---:|---|---|
| tests/live/live_mssql_chunked_recovery.rs<br>tests/live/live_mysql_chunked_recovery.rs | 966 | 483 | 0.986 | logic differs: `( ) parquet_files . , =` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| dev/release_oracle/init_delta.py<br>dev/release_oracle/warehouse_layout.py | 105 | 51 | 0.836 | logic differs: `, : "The 0.27 warehouse layout ... "The guarantee path on ... "base_and_buffer_cycle_run_... "a_generated_config_drives_...` | none existing (dev/): one function with an engine table |

### Function clusters (Jaccard >= 0.80), largest removable first

| # | Members (file:lines fn) | n | Lines | Removable | Min sim | What differs | Top differing tokens | Fold target |
|---:|---|---:|---:|---:|---:|---|---|---|
| 1 | tests/live/live_mysql_chunked_recovery.rs:102-171 mysql_chunked_crash_after_first_chunk_complete_resume_finishes_export<br>tests/live/live_mysql_chunked_recovery.rs:177-257 mysql_chunked_crash_after_chunk_file_before_commit_resume_reruns_chunk_atleastonce<br>tests/live/live_mssql_chunked_recovery.rs:102-171 mssql_chunked_crash_after_first_chunk_complete_resume_finishes_export<br>tests/live/live_mssql_chunked_recovery.rs:177-257 mssql_chunked_crash_after_chunk_file_before_commit_resume_reruns_chunk_atleastonce | 4 | 302 | 221 | 0.85 | logic differs | `)`, `(`, `,`, `.`, `150`, `!`, `=`, `3` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 2 | tests/live/live_schema_drift.rs:47-102 schema_drift_added_column_is_detected_and_second_run_succeeds<br>tests/live/live_schema_drift.rs:106-154 schema_drift_removed_column_is_detected<br>tests/live/live_mysql_schema_drift.rs:51-106 mysql_schema_drift_added_column_is_detected_and_second_run_succeeds<br>tests/live/live_mysql_schema_drift.rs:110-160 mysql_schema_drift_removed_column_is_detected | 4 | 212 | 156 | 0.81 | logic differs | `(`, `)`, `!`, `query_drop`, `.`, `changed`, `assert_eq`, `;` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 3 | tests/type_roundtrip/pg_edge_cases.rs:282-316 pg_edge_json_content_round_trip<br>tests/type_roundtrip/pg_edge_cases.rs:400-434 pg_edge_string_extremes_round_trip<br>tests/type_roundtrip/mysql_edge_cases.rs:185-216 mysql_edge_json_content_round_trip<br>tests/type_roundtrip/mysql_edge_cases.rs:222-252 mysql_edge_string_extremes_round_trip<br>tests/type_roundtrip/mysql_edge_cases.rs:258-290 mysql_edge_native_types_round_trip | 5 | 166 | 131 | 0.945 | logic differs | `,`, `)`, `(`, `pg_edge_json_content_round_...`, `"CREATE TABLE {table_name} (...`, `"pg_edge_json"`, `"JSON with unicode key"`, `.` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 4 | tests/live_type_golden.rs:300-363 golden_bytea_exact_binary_roundtrip<br>tests/live_type_golden.rs:640-698 mysql_golden_blob_exact_binary_roundtrip<br>tests/live_type_golden.rs:702-765 mysql_golden_fixed_binary_four_is_arrow_binary_not_utf8 | 3 | 187 | 123 | 0.801 | logic differs | `&`, `)`, `(`, `,`, `.`, `payload`, `"blob"`, `!` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 5 | tests/live/live_mysql_chunked_recovery.rs:263-370 mysql_parallel_chunked_crash_after_chunk_complete_resume_finishes_with_no_duplicates<br>tests/live/live_mssql_chunked_recovery.rs:263-370 mssql_parallel_chunked_crash_after_chunk_complete_resume_finishes_with_no_duplicates | 2 | 216 | 108 | 0.985 | logic differs | `(`, `)`, `parquet_files`, `.`, `,`, `=`, `;`, `len` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 6 | tests/live/live_mysql_chunked_recovery.rs:376-482 mysql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk<br>tests/live/live_mssql_chunked_recovery.rs:376-482 mssql_parallel_chunked_crash_after_chunk_file_stuck_running_resume_reruns_chunk | 2 | 214 | 107 | 0.983 | logic differs | `(`, `)`, `parquet_files`, `.`, `,`, `=`, `;`, `len` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 7 | tests/live_type_golden.rs:98-203 golden_decimal_payments_exact_sums_and_decimal128_types<br>tests/live_type_golden.rs:448-544 mysql_golden_decimal_payments_exact_sums_and_decimal128_types | 2 | 203 | 97 | 0.818 | logic differs | `total_rows`, `usize`, `assert_eq`, `!`, `(`, `,`, `golden_decimal_payments_...`, `mysql_golden_decimal_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 8 | tests/live/live_mssql_reconcile_repair.rs:176-222 mssql_repair_report_flag_uses_precomputed_reconcile_json<br>tests/live/live_reconcile_repair.rs:173-222 repair_report_flag_uses_precomputed_reconcile_json<br>tests/live/live_mysql_reconcile_repair.rs:197-243 mysql_repair_report_flag_uses_precomputed_reconcile_json | 3 | 144 | 94 | 0.977 | names/literals (no operator change) | `mssql_repair_report_flag_...`, `Mssql`, `repair_report_flag_uses_...`, `Postgres`, `mysql_repair_report_flag_...`, `Mysql` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 9 | tests/live/live_mysql_resume.rs:294-338 mysql_chunked_resume_with_completed_run_gives_actionable_message<br>tests/live/live_resume.rs:470-521 chunked_resume_with_completed_run_gives_actionable_message<br>tests/live/live_mssql_resume.rs:288-332 mssql_chunked_resume_with_completed_run_gives_actionable_message | 3 | 142 | 90 | 0.981 | names/literals (no operator change) | `mysql_chunked_resume_with_...`, `Mysql`, `seed_mysql_numeric_table`, `"qa12my_resume_done"`, `mysql_batch`, `chunked_resume_with_...`, `Postgres`, `seed_pg_numeric_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 10 | tests/live/live_mssql_reconcile_repair.rs:54-84 mssql_reconcile_all_match_exits_zero_with_pretty_output<br>tests/live/live_mssql_reconcile_repair.rs:228-246 mssql_repair_dryrun_exits_zero_when_nothing_to_repair<br>tests/live/live_reconcile_repair.rs:49-80 reconcile_all_match_exits_zero_with_pretty_output<br>tests/live/live_reconcile_repair.rs:228-247 repair_dryrun_exits_zero_when_nothing_to_repair<br>tests/live/live_mysql_reconcile_repair.rs:249-267 mysql_repair_dryrun_exits_zero_when_nothing_to_repair | 5 | 121 | 89 | 0.808 | logic differs | `)`, `(`, `,`, `;`, `!`, `.`, `mssql_reconcile_all_match_...`, `"reconcile"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 11 | tests/live_differential.rs:366-409 batch_chunked_export_complete_across_boundaries_via_duckdb<br>tests/live_differential.rs:724-766 mysql_chunked_export_complete_across_boundaries_via_duckdb<br>tests/live_differential.rs:828-874 mssql_chunked_export_complete_across_boundaries_via_duckdb | 3 | 134 | 87 | 0.816 | logic differs | `rows`, `,`, `(`, `)`, `;`, `batch_chunked_export_...`, `Postgres`, `"rivet_bp"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 12 | tests/live/live_mysql_resume.rs:342-384 mysql_full_mode_resume_flag_is_rejected<br>tests/live/live_resume.rs:525-570 full_mode_resume_flag_is_rejected<br>tests/live/live_mssql_resume.rs:336-378 mssql_full_mode_resume_flag_is_rejected | 3 | 132 | 86 | 0.981 | names/literals (no operator change) | `mysql_full_mode_resume_flag_...`, `Mysql`, `seed_mysql_numeric_table`, `"qa12my_full_norsm"`, `mysql_batch`, `full_mode_resume_flag_is_...`, `Postgres`, `seed_pg_numeric_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 13 | tests/live/live_mssql_reconcile_repair.rs:90-130 mssql_reconcile_format_json_emits_valid_json_report<br>tests/live/live_reconcile_repair.rs:86-127 reconcile_format_json_emits_valid_json_report<br>tests/live/live_mysql_reconcile_repair.rs:111-151 mysql_reconcile_format_json_emits_valid_json_report | 3 | 124 | 82 | 0.979 | names/literals (no operator change) | `mssql_reconcile_format_json_...`, `Mssql`, `reconcile_format_json_emits_...`, `Postgres`, `mysql_reconcile_format_json_...`, `Mysql` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 14 | tests/type_roundtrip/bigquery_load.rs:46-73 skip_live<br>tests/type_roundtrip/snowflake_load.rs:52-79 skip_live<br>tests/common/mod.rs:98-122 skip_live<br>tests/offline/trust_artifacts_integration.rs:28-55 skip_live | 4 | 109 | 81 | 0.853 | logic differs | `f`, `.`, `(`, `)`, `pub`, `writeln`, `write_all`, `format` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 15 | tests/live/quality_live.rs:59-98 unique_column_on_duplicate_data_fails_export<br>tests/live/quality_live.rs:146-182 row_count_min_gate_fails_when_below_threshold<br>tests/live/quality_live.rs:186-222 row_count_max_gate_fails_when_above_threshold | 3 | 114 | 74 | 0.919 | logic differs | `\|`, `unique_column_on_duplicate_...`, `10`, `"ql_uniq_dup"`, `"SELECT id FROM {t} UNION ...`, `r#"SELECT id FROM {table_...`, `t`, `table_name` | case table inside the file (no existing body) |
| 16 | tests/live/live_clickhouse_load.rs:4333-4370 a_mongo_transaction_cut_mid_tie_loads_in_source_order<br>tests/live/live_clickhouse_load.rs:4375-4410 a_mongo_run_killed_mid_tie_resumes_in_source_order<br>tests/live/live_clickhouse_load.rs:4415-4449 a_mongo_run_killed_before_its_checkpoint_replays_the_same_tie_in_source_order | 3 | 109 | 71 | 0.809 | logic differs | `,`, `)`, `(`, `.`, `!`, `2`, `"b4"`, `"w2"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 17 | tests/live/live_mssql_reconcile_repair.rs:136-170 mssql_reconcile_format_json_output_flag_writes_report_to_file<br>tests/live/live_reconcile_repair.rs:133-167 reconcile_format_json_output_flag_writes_report_to_file<br>tests/live/live_mysql_reconcile_repair.rs:157-191 mysql_reconcile_format_json_output_flag_writes_report_to_file | 3 | 105 | 70 | 0.977 | names/literals (no operator change) | `mssql_reconcile_format_json_...`, `Mssql`, `reconcile_format_json_...`, `Postgres`, `mysql_reconcile_format_json_...`, `Mysql` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 18 | tests/live/live_mysql_resume.rs:256-290 mysql_chunked_resume_without_prior_run_fails_with_actionable_message<br>tests/live/live_resume.rs:428-466 chunked_resume_without_prior_run_fails_with_actionable_message<br>tests/live/live_mssql_resume.rs:250-284 mssql_chunked_resume_without_prior_run_fails_with_actionable_message | 3 | 109 | 70 | 0.978 | names/literals (no operator change) | `mysql_chunked_resume_...`, `Mysql`, `seed_mysql_numeric_table`, `"qa12my_chunk"`, `mysql_batch`, `chunked_resume_without_...`, `Postgres`, `seed_pg_numeric_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 19 | tests/live/live_keyset.rs:1632-1700 snapshot_pg_uuid_pk_roundtrips_full_uuid_set<br>tests/live/live_keyset.rs:1971-2039 keyset_pg_uuid_pk_via_explicit_chunk_by_key_roundtrips_full_set | 2 | 138 | 69 | 0.877 | logic differs | `)`, `.`, `(`, `export_line`, `snapshot_pg_uuid_pk_...`, `keyset_pg_uuid_pk_via_...`, `"pg_snap_uuid_rt"`, `"pg_keyset_uuid_explicit"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 20 | tests/live/live_cdc_column_grants_mssql.rs:111-127 changes<br>tests/live/live_cdc_column_grants_postgres.rs:121-137 changes<br>tests/live/live_cdc_column_grants_oracle.rs:67-83 changes<br>tests/live/live_cdc_column_grants_mongo.rs:136-149 changes<br>tests/live/live_cdc_column_grants.rs:146-162 changes | 5 | 82 | 65 | 0.871 | logic differs | `"id"`, `"name"`, `)`, `.`, `(`, `"ID"`, `"NAME"`, `i64` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 21 | tests/type_roundtrip/helpers.rs:462-492 run_pg_matrix_export_with_compression<br>tests/type_roundtrip/helpers.rs:540-570 run_mysql_matrix_export<br>tests/type_roundtrip/helpers.rs:589-621 run_mssql_matrix_export | 3 | 95 | 62 | 0.894 | names/literals (no operator change) | `run_pg_matrix_export_with_...`, `compression`, `format`, `"type_rt_pg_cmp"`, `r#" source:   type: ...`, `POSTGRES_URL`, `" exports:   - name: {...`, `"postgres type-matrix ...` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 22 | tests/live/live_mssql_reconcile_repair.rs:27-48 seed_and_run_chunked<br>tests/live/audit_repair.rs:32-47 seed_and_run_chunked<br>tests/live/live_reconcile_repair.rs:22-43 seed_and_run_chunked<br>tests/live/live_mysql_reconcile_repair.rs:26-47 seed_and_run_chunked | 4 | 82 | 60 | 0.904 | names/literals (no operator change) | `MssqlTable`, `seed_mssql_numeric_table`, `mssql_batch`, `PgTable`, `seed_pg_numeric_table`, `pg_batch`, `MysqlTable`, `seed_mysql_numeric_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 23 | tests/live/live_oltp_load.rs:93-152 pg_export_survives_concurrent_inserts<br>tests/live/live_oltp_load.rs:156-215 pg_export_adaptive_under_write_pressure | 2 | 120 | 60 | 0.904 | logic differs | `,`, `5_000`, `20_000`, `1`, `sink`, `.`, `pg_export_survives_...`, `pg_export_adaptive_under_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 24 | tests/live/live_cdc_compact.rs:418-481 a_key_changed_across_the_partition_split_ends_at_its_latest_change<br>tests/live/live_cdc_compact.rs:558-615 a_change_that_moves_a_row_to_another_partition_lands_in_its_new_day | 2 | 122 | 58 | 0.874 | logic differs | `)`, `(`, `&`, `.`, `,`, `;`, `!`, `said` | case table inside the file (no existing body) |
| 25 | tests/common/mysql.rs:127-145 mysql_globals_guard<br>tests/common/toxi.rs:224-243 toxiproxy_guard<br>tests/common/mod.rs:472-490 cross_process_serial<br>tests/common/mod.rs:587-605 quiet_window_guard | 4 | 77 | 57 | 0.816 | logic differs | `MysqlGlobalsGuard`, `QuietWindowGuard`, `mysql_globals_guard`, `"rivet_qa_mysql_globals....`, `"open mysql globals lock {}:...`, `ToxiproxyGuard`, `:`, `toxiproxy_guard` | merge into one tests/common helper |
| 26 | tests/live/live_config_knob_counts.rs:51-75 delivered_ids<br>tests/live/live_keyset_key_type.rs:366-397 delivered_ids<br>tests/live/live_cursor_admission.rs:102-134 delivered_ids | 3 | 90 | 57 | 0.823 | logic differs | `.`, `(`, `)`, `::`, `,`, `ids`, `Int32`, `=>` | case table inside the file (no existing body) |
| 27 | tests/live/live_oltp_load.rs:221-276 mysql_export_survives_concurrent_inserts<br>tests/live/live_oltp_load.rs:280-336 mysql_export_adaptive_under_write_pressure | 2 | 113 | 56 | 0.902 | logic differs | `5_000`, `20_000`, `batch_count`, `mysql_export_survives_...`, `mysql_export_adaptive_under_...`, `1_000_000`, `2_000_000`, `"INSERT IGNORE INTO {tname_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 28 | tests/common/refusal.rs:1302-1329 a_baseline_leg_covers_the_snapshot_directory_named_like_its_export<br>tests/common/refusal.rs:1332-1368 a_baseline_leg_covers_the_snapshot_directory_of_every_export_sharing_its_root<br>tests/common/refusal.rs:1371-1397 a_baseline_leg_covers_the_snapshot_directory_of_an_export_rooted_inside_it | 3 | 92 | 55 | 0.832 | logic differs | `,`, `(`, `)`, `"orders"`, `::`, `"orders__snapshot_orders"`, `"cdc_a__snapshot_orders"`, `"cdc_b"` | merge into one tests/common helper |
| 29 | tests/live/live_crash_recovery.rs:424-476 manifest_driven_bigint_ids<br>tests/live/live_cdc_mbt.rs:477-530 manifest_driven_int_ids | 2 | 107 | 53 | 0.878 | names/literals (no operator change) | `col`, `id`, `manifest_driven_bigint_ids`, `manifest_driven_int_ids`, `Int64Array`, `Int32Array`, `as`, `i64` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 30 | tests/live/live_mssql_crash_recovery.rs:296-348 mssql_crash_after_cursor_commit_is_recoverable_with_full_state<br>tests/live/live_mysql_crash_recovery.rs:309-362 mysql_crash_after_cursor_commit_is_recoverable_with_full_state | 2 | 107 | 53 | 1.0 | engine + data literals | `mssql_crash_after_cursor_...`, `mysql_crash_after_cursor_...`, `Mssql`, `Mysql`, `seed_mssql_cursor_table`, `seed_mysql_cursor_table`, `"qa11ms_curs"`, `"qa11my_curs"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 31 | tests/live/live_mssql_crash_recovery.rs:198-249 mssql_crash_after_file_write_leaves_file_but_no_manifest_or_cursor<br>tests/live/live_mysql_crash_recovery.rs:209-262 mysql_crash_after_file_write_leaves_file_but_no_manifest_or_cursor | 2 | 106 | 52 | 1.0 | engine + data literals | `mssql_crash_after_file_...`, `mysql_crash_after_file_...`, `Mssql`, `Mysql`, `seed_mssql_cursor_table`, `seed_mysql_cursor_table`, `"qa11ms_file"`, `"qa11my_file"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 32 | tests/live/live_cli_flags.rs:1062-1088 state_files_shows_manifest_row<br>tests/live/live_cli_flags.rs:1426-1451 metrics_shows_run_history<br>tests/live/live_cli_flags.rs:1502-1527 journal_shows_run_summary | 3 | 79 | 52 | 0.848 | logic differs | `,`, `table`, `.`, `name`, `(`, `)`, `state_files_shows_manifest_...`, `"state"` | case table inside the file (no existing body) |
| 33 | tests/live/live_entry_points_run_set.rs:451-467 stdout_survives_child_processes_postgres<br>tests/live/live_entry_points_run_set.rs:471-487 stdout_survives_child_processes_mysql<br>tests/live/live_entry_points_run_set.rs:491-507 stdout_survives_child_processes_mssql<br>tests/live/live_entry_points_run_set.rs:512-528 stdout_survives_child_processes_oracle | 4 | 68 | 51 | 1.0 | engine + data literals | `seed_pg_numeric_table`, `stdout_survives_child_...`, `Postgres`, `pg_batch`, `seed_mysql_numeric_table`, `seed_mssql_numeric_table`, `seed_oracle_numeric_table`, `stdout_survives_child_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 34 | tests/live/live_sabotage.rs:2831-2847 hostile_bytes<br>tests/live/live_sabotage.rs:2866-2907 hostile_numbers<br>tests/live/live_sabotage.rs:2910-2943 hostile_dates | 3 | 93 | 51 | 0.803 | logic differs | `,`, `(`, `)`, `"DATE"`, `"VARBINARY(16)"`, `"BIGINT"`, `"BYTEA"`, `"DOUBLE PRECISION"` | case table inside the file (no existing body) |
| 35 | dev/pytools/sweep.py:174-200 _sweep_postgres<br>dev/pytools/sweep.py:217-238 _sweep_mysql<br>dev/pytools/sweep.py:257-283 _sweep_mssql | 3 | 76 | 49 | 0.828 | logic differs | `pg`, `"postgres"`, `my`, `ms`, `""`, `"pg"`, `"mysql"`, `"mssql"` | none existing (dev/): one function with an engine table |
| 36 | tests/live/live_cdc_column_grants_mssql.rs:97-108 names_and_cells<br>tests/live/live_cdc_column_grants_postgres.rs:88-99 names_and_cells<br>tests/live/live_cdc_column_grants_oracle.rs:53-64 names_and_cells<br>tests/live/live_cdc_column_grants_mongo.rs:122-133 names_and_cells<br>tests/live/live_cdc_column_grants.rs:132-143 names_and_cells | 5 | 60 | 48 | 1.0 | identical |  | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 37 | tests/live/live_mysql_resume.rs:74-121 mysql_full_mode_repeated_run_accumulates_manifest_entries<br>tests/live/live_mssql_resume.rs:71-118 mssql_full_mode_repeated_run_accumulates_manifest_entries | 2 | 96 | 48 | 1.0 | engine + data literals | `mysql_full_mode_repeated_...`, `mssql_full_mode_repeated_...`, `Mysql`, `Mssql`, `seed_mysql_numeric_table`, `seed_mssql_numeric_table`, `"qa12my_full"`, `"qa12ms_full"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 38 | tests/live/live_cdc_mbt.rs:1240-1263 mysql_cdc_negative_time_fraction_matches_the_snapshot<br>tests/live/live_cdc_mbt.rs:1268-1291 mysql_cdc_time_past_a_day_matches_the_source<br>tests/live/live_cdc_mbt.rs:1296-1347 mysql_cdc_time_values_beside_a_negative_fraction_match_the_source | 3 | 100 | 48 | 0.81 | logic differs | `,`, `mysql_cdc_negative_time_...`, `"cdc_tfrac"`, `"CREATE TABLE {tbl} (id INT ...`, `"-00:00:00.5"`, `"-00:00:00.50"`, `"-00:00:01.2"`, `"-00:00:01.25"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 39 | tests/live/oracle_sensitivity.rs:153-169 oracle_declared_parts_skips_an_uncommitted_part<br>tests/live/oracle_sensitivity.rs:180-193 oracle_declared_parts_ignores_an_orphan_part_on_disk<br>tests/live/oracle_sensitivity.rs:199-214 oracle_declared_parts_documents_excluding_a_declared_but_missing_file<br>tests/live/oracle_sensitivity.rs:222-246 oracle_declared_parts_prefers_copies_over_the_canonical | 4 | 72 | 47 | 0.802 | logic differs | `(`, `)`, `,`, `.`, `"pb.parquet"`, `d`, `path`, `oracle_declared_parts_skips_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 40 | tests/live/live_keyset.rs:474-519 chunked_export_records_form_b_checksums_and_validate_passes<br>tests/live/live_keyset.rs:527-573 chunked_checkpoint_export_records_form_b_checksums_and_validate_passes | 2 | 93 | 46 | 0.903 | logic differs | `chunked_export_records_form_...`, `chunked_checkpoint_export_...`, `"chunked_formb"`, `"ckpt_formb"`, `"chunked_formb_exp"`, `"ckpt_formb_exp"`, `)`, `.` | case table inside the file (no existing body) |
| 41 | tests/live/live_clickhouse_load.rs:1071-1115 a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_postgres<br>tests/live/live_clickhouse_load.rs:1156-1203 a_gc_orphans_load_from_another_state_db_spares_a_cdc_runs_first_part_postgres | 2 | 93 | 45 | 1.0 | engine + data literals | `a_gc_orphans_load_from_...`, `a_gc_orphans_load_from_...`, `"rivet_ch_pggc"`, `"rivet_ch_pgstart"`, `"rivet_ch_pggc_slot"`, `"rivet_ch_pgstart_slot"`, `");     let loader =        ...`, `");     let loader = staged_...` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 42 | tests/live/live_cli_flags.rs:259-303 run_param_flag_substitutes_in_query<br>tests/live/live_cli_flags.rs:307-353 run_multi_param_substitutes_multiple_variables | 2 | 92 | 45 | 0.98 | logic differs | `,`, `31`, `11`, `run_param_flag_substitutes_...`, `run_multi_param_substitutes_...`, `"SELECT id, name FROM {name}...`, `"SELECT id, name FROM {name}...`, `"max_id=30"` | case table inside the file (no existing body) |
| 43 | tests/live/chunking_stand.rs:1324-1345 run_keyset_non_usable_bail<br>tests/live/chunking_stand.rs:1530-1552 run_null_keyed_bail<br>tests/live/chunking_stand.rs:1580-1602 run_non_integer_chunk_column_bail | 3 | 68 | 45 | 0.815 | logic differs | `run_keyset_non_usable_bail`, `seed_dense`, `"chunk_by_key: {}"`, `"chunk_column: {}"`, `"payload"`, `"k"`, `)`, `.` | case table inside the file (no existing body) |
| 44 | tests/live/live_keyset_parallel.rs:143-164 parallel_keyset_parity_mysql<br>tests/live/live_keyset_parallel.rs:298-319 parallel_keyset_crash_recovery_mysql<br>tests/live/live_keyset_parallel.rs:406-438 parallel_keyset_incremental_mysql | 3 | 77 | 44 | 0.875 | logic differs | `n`, `{`, `}`, `seq`, `SELECT`, `parallel_keyset_parity_mysql`, `"pk_par_my"`, `N` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 45 | tests/live/live_binary_to_string_override.rs:75-116 table<br>tests/live/live_json_override_text.rs:78-119 table | 2 | 84 | 42 | 1.0 | engine + data literals | `"bso_or"`, `"jot_or"`, `"bso_x"`, `"jot_x"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 46 | tests/live/live_mssql_reconcile_repair.rs:270-290 mssql_repair_format_json_emits_valid_json_plan<br>tests/live/live_reconcile_repair.rs:271-292 repair_format_json_emits_valid_json_plan<br>tests/live/live_mysql_reconcile_repair.rs:291-311 mysql_repair_format_json_emits_valid_json_plan | 3 | 64 | 42 | 0.969 | names/literals (no operator change) | `mssql_repair_format_json_...`, `Mssql`, `repair_format_json_emits_...`, `Postgres`, `mysql_repair_format_json_...`, `Mysql` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 47 | tests/live/live_mssql_crash_recovery.rs:153-194 mssql_crash_after_source_read_leaves_state_completely_clean<br>tests/live/live_mysql_crash_recovery.rs:163-205 mysql_crash_after_source_read_leaves_state_completely_clean | 2 | 85 | 42 | 1.0 | engine + data literals | `mssql_crash_after_source_...`, `mysql_crash_after_source_...`, `Mssql`, `Mysql`, `seed_mssql_cursor_table`, `seed_mysql_cursor_table`, `"qa11ms_src"`, `"qa11my_src"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 48 | tests/type_roundtrip/pg_edge_cases.rs:237-276 pg_edge_timestamp_boundaries_round_trip<br>tests/type_roundtrip/mysql_edge_cases.rs:138-179 mysql_edge_datetime_boundaries_round_trip | 2 | 82 | 40 | 1.0 | engine + data literals | `pg_edge_timestamp_...`, `mysql_edge_datetime_...`, `pg_edge_export_ok`, `mysql_edge_export_ok`, `"CREATE TABLE {table_name} (...`, `"CREATE TABLE {table_name} (...`, `"SELECT id, t_pre, t_far, t_...`, `"SELECT id, dt_pre, dt_far, ...` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 49 | tests/live/live_cdc_column_grants_mssql.rs:85-94 parquet_dirs<br>tests/live/live_cdc_column_grants_postgres.rs:68-77 parquet_dirs<br>tests/live/live_cdc_column_grants_oracle.rs:33-42 parquet_dirs<br>tests/live/live_cdc_column_grants_mongo.rs:111-120 parquet_dirs<br>tests/live/live_cdc_column_grants.rs:120-129 parquet_dirs | 5 | 50 | 40 | 1.0 | identical |  | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 50 | tests/live/live_mssql_crash_recovery.rs:253-292 mssql_crash_after_manifest_update_leaves_file_and_manifest_but_no_cursor<br>tests/live/live_mysql_crash_recovery.rs:266-305 mysql_crash_after_manifest_update_leaves_file_and_manifest_but_no_cursor | 2 | 80 | 40 | 1.0 | engine + data literals | `mssql_crash_after_manifest_...`, `mysql_crash_after_manifest_...`, `Mssql`, `Mysql`, `seed_mssql_cursor_table`, `seed_mysql_cursor_table`, `"qa11ms_mani"`, `"qa11my_mani"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 51 | tests/live/live_cli_flags.rs:1455-1494 metrics_last_flag_limits_output<br>tests/live/live_cli_flags.rs:1531-1570 journal_last_flag_limits_output | 2 | 80 | 40 | 0.938 | logic differs | `,`, `.`, `(`, `)`, `result`, `&`, `;`, `=` | case table inside the file (no existing body) |
| 52 | tests/live/check_override_wire.rs:145-159 check_says_it_read_no_values_only_under_columns_postgres<br>tests/live/check_override_wire.rs:163-175 check_says_it_read_no_values_only_under_columns_mysql<br>tests/live/check_override_wire.rs:179-191 check_says_it_read_no_values_only_under_columns_mssql<br>tests/live/check_override_wire.rs:195-207 check_says_it_read_no_values_only_under_columns_oracle | 4 | 54 | 39 | 1.0 | engine + data literals | `check_says_it_read_no_...`, `Postgres`, `"ovw_note_pg"`, `pg_batch`, `"SELECT id, quantity FROM ...`, `"  quantity: \"int64\""`, `"  n: \"int64\""`, `check_says_it_read_no_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 53 | tests/live/live_cdc_mssql.rs:16-54 mssql_cdc_resume_captures_only_new_changes<br>tests/live/live_cdc_mssql.rs:147-184 mssql_cdc_idle_first_run_then_change_is_captured_not_skipped | 2 | 77 | 38 | 0.945 | logic differs | `(`, `)`, `,`, `2`, `1`, `&`, `;`, `4` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 54 | tests/live/live_mssql_chunked.rs:10-46 mssql_chunked_auto_resolves_chunk_column_from_pk<br>tests/live/live_mysql_chunked.rs:9-45 mysql_chunked_auto_resolves_chunk_column_from_pk | 2 | 74 | 37 | 1.0 | engine name only | `mssql_chunked_auto_resolves_...`, `mysql_chunked_auto_resolves_...`, `Mssql`, `Mysql`, `seed_mssql_numeric_table`, `seed_mysql_numeric_table`, `mssql_batch`, `mysql_batch` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 55 | tests/live/live_cdc_mbt.rs:627-665 cdc_mid_window_ddl_maps_by_name_under_full_metadata<br>tests/live/live_cdc_mbt.rs:984-1020 cdc_unicode_enum_labels_survive_end_to_end | 2 | 76 | 37 | 0.841 | logic differs | `)`, `(`, `.`, `unwrap`, `;`, `c`, `query_drop`, `format` | case table inside the file (no existing body) |
| 56 | tests/live/live_cdc_column_grants_mssql.rs:130-141 assert_no_hidden<br>tests/live/live_cdc_column_grants_postgres.rs:140-151 assert_no_hidden<br>tests/live/live_cdc_column_grants_oracle.rs:86-97 assert_no_hidden<br>tests/live/live_cdc_column_grants.rs:298-309 assert_no_hidden | 4 | 48 | 36 | 1.0 | identical |  | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 57 | tests/live/check_override_wire.rs:31-42 check_refuses_a_float8_column_declared_string_postgres<br>tests/live/check_override_wire.rs:66-77 a_nanosecond_timestamp_override_is_refused_by_the_wire_check_postgres<br>tests/live/check_override_wire.rs:81-92 check_refuses_a_float_column_declared_string_mssql<br>tests/live/check_override_wire.rs:328-341 a_nanosecond_timestamp_override_is_refused_on_an_empty_source_mysql | 4 | 50 | 36 | 0.867 | logic differs | `check_refuses_a_float8_...`, `"ovw_wire_pg"`, `"SELECT CAST(1.5 AS DOUBLE ...`, `"  n: \"string\""`, `"  ts: \"timestamp_ns\""`, `Postgres`, `pg_batch`, `a_nanosecond_timestamp_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 58 | tests/live/live_partition_by.rs:157-192 partition_by_month_granularity_buckets_by_month<br>tests/live/live_partition_by.rs:196-239 partition_by_with_chunked_mode_preserves_row_counts | 2 | 80 | 36 | 0.933 | logic differs | `)`, `(`, `.`, `,`, `export_line`, `2`, `3`, `partition_by_month_...` | case table inside the file (no existing body) |
| 59 | tests/live/live_cdc.rs:440-480 pg_cdc_resume_captures_only_new_changes<br>tests/live/live_cdc.rs:3153-3187 pg_cdc_idle_first_run_then_change_is_captured_not_skipped | 2 | 76 | 35 | 0.884 | logic differs | `(`, `)`, `.`, `,`, `&`, `c`, `execute`, `[` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 60 | tests/live/live_mysql_resume.rs:217-252 mysql_incremental_third_run_picks_up_newly_inserted_rows<br>tests/live/live_mssql_resume.rs:212-246 mssql_incremental_third_run_picks_up_newly_inserted_rows | 2 | 71 | 35 | 0.813 | logic differs | `c`, `)`, `.`, `(`, `mysql_incremental_third_run_...`, `mssql_incremental_third_run_...`, `Mysql`, `Mssql` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 61 | tests/live/live_mysql_retry_and_faults.rs:191-225 mysql_permanent_sql_error_fails_fast_without_exhausting_retries<br>tests/live/live_retry_and_faults.rs:205-249 permanent_sql_error_fails_fast_without_exhausting_retries | 2 | 80 | 35 | 0.916 | logic differs | `mysql_permanent_sql_error_...`, `permanent_sql_error_fails_...`, `Mysql`, `Postgres`, `"qa43my_permerr"`, `"qa43_permerr"`, `mysql_batch`, `pg_batch` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 62 | tests/live/live_mysql_resume.rs:180-213 mysql_incremental_second_run_on_unchanged_source_exports_zero_new_rows<br>tests/live/live_mssql_resume.rs:175-208 mssql_incremental_second_run_on_unchanged_source_exports_zero_new_rows | 2 | 68 | 34 | 1.0 | engine + data literals | `mysql_incremental_second_...`, `mssql_incremental_second_...`, `Mysql`, `Mssql`, `"qa12my_inc_exp"`, `"qa12ms_inc_exp"`, `mysql_batch`, `mssql_batch` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 63 | tests/live/live_metrics_persist.rs:236-252 pg_run_persists_source_harm_rows<br>tests/live/live_metrics_persist.rs:256-272 mysql_run_persists_source_harm_rows<br>tests/live/live_metrics_persist.rs:276-296 mssql_run_persists_source_harm_rows | 3 | 55 | 34 | 1.0 | engine name only | `pg_run_persists_source_harm_...`, `Postgres`, `seed_pg_numeric_table`, `"metrics_harm_pg"`, `pg_batch`, `PG_HARM_COUNTERS`, `mysql_run_persists_source_...`, `Mysql` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 64 | tests/live/sec_preflight_sqli.rs:96-127 sec_pg_chunk_column_quoted_not_injected<br>tests/live/sec_preflight_sqli.rs:134-171 sec_mysql_chunk_column_quoted_not_injected | 2 | 70 | 32 | 0.931 | logic differs | `sec_pg_chunk_column_quoted_...`, `sec_mysql_chunk_column_...`, `Postgres`, `Mysql`, `"id)::text, max(id"`, `"id) AS CHAR), CAST(min(id"`, `"sec_pg_sqli"`, `"sec_mysql_sqli"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 65 | tests/live/check_override_wire.rs:211-241 check_still_accepts_overrides_the_run_accepts_postgres<br>tests/live/check_override_wire.rs:583-614 check_still_accepts_a_csv_decimal128_export_and_a_declared_cidr_postgres | 2 | 63 | 31 | 0.958 | logic differs | `,`, `.`, `[`, `]`, `check_still_accepts_...`, `check_still_accepts_a_csv_...`, `"ovw_ok_pg"`, `"fmt_ok_pg"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 66 | tests/live/live_mysql_retry_and_faults.rs:95-125 mysql_export_fails_cleanly_when_toxiproxy_is_disabled_before_run<br>tests/live/live_retry_and_faults.rs:98-134 export_fails_cleanly_when_toxiproxy_is_disabled_before_run | 2 | 68 | 31 | 0.876 | logic differs | `)`, `(`, `"mysql"`, `"postgres"`, `.`, `,`, `mysql_export_fails_cleanly_...`, `export_fails_cleanly_when_...` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 67 | tests/live/live_clickhouse_load.rs:1005-1034 a_load_from_another_state_db_does_not_strand_a_rolling_cdc_run_mysql<br>tests/live/live_clickhouse_load.rs:1038-1067 a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_mysql | 2 | 60 | 30 | 0.934 | logic differs | `a_load_from_another_state_...`, `a_gc_orphans_load_from_...`, `"rivet_ch_hdw1"`, `"rivet_ch_hdw1gc"`, `into_clickhouse_at`, `into_clickhouse_with_at`, `,`, `", gc_orphans: true"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 68 | tests/live/live_mongo_crash_recovery.rs:65-104 mongo_batch_two_rapid_runs_into_same_prefix_do_not_clobber<br>tests/live/live_mongo_crash_recovery.rs:114-143 mongo_parallel_two_rapid_runs_into_same_prefix_do_not_clobber | 2 | 70 | 30 | 0.942 | logic differs | `mongo_batch_two_rapid_runs_...`, `mongo_parallel_two_rapid_...`, `"mongo_clobber"`, `"mongo_par_clobber"`, `"page_size: 50"`, `"page_size: 30"`, `)`, `.` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 69 | tests/live/live_harness_canary.rs:69-85 minio_endpoint_responds_to_health_probe<br>tests/live/live_harness_canary.rs:89-103 fake_gcs_endpoint_responds_to_probe<br>tests/live/live_harness_canary.rs:107-121 toxiproxy_api_responds_with_json_version | 3 | 47 | 30 | 0.835 | names/literals (no operator change) | `minio_endpoint_responds_to_...`, `Minio`, `"127.0.0.1:9000"`, `"connect minio"`, `"GET /minio/health/live ...`, `"expected HTTP response ...`, `fake_gcs_endpoint_responds_...`, `FakeGcs` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 70 | dev/cdc/harm_mongo.py:53-67 cfg_path<br>dev/cdc/harm_mssql.py:61-76 cfg_path<br>dev/cdc/harm_mysql.py:89-103 cfg_path | 3 | 46 | 30 | 0.867 | engine + data literals | `"harm_mo_"`, `"mo.ckpt"`, `'source: {{type: mongo, url:...`, `"exports:\n  - name: {COLL}\...`, `"exports:\n  - name: {TABLE}...`, `'    cdc: {{ until_current: ...`, `"harm_ms_"`, `"ms.ckpt"` | none existing (dev/): one function with an engine table |
| 71 | tests/live/live_keyset_parallel.rs:168-182 parallel_keyset_parity_mssql<br>tests/live/live_keyset_parallel.rs:323-336 parallel_keyset_crash_recovery_mssql<br>tests/live/live_keyset_parallel.rs:442-461 parallel_keyset_incremental_mssql | 3 | 49 | 29 | 0.848 | logic differs | `n`, `{`, `}`, `nums`, `(`, `SELECT`, `)`, `parallel_keyset_parity_mssql` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 72 | tests/type_roundtrip/checksum_guard.rs:69-96 mysql_type_matrix_value_checksum_guard<br>tests/type_roundtrip/checksum_guard.rs:100-129 mssql_type_matrix_value_checksum_guard | 2 | 58 | 28 | 0.883 | names/literals (no operator change) | `mysql_type_matrix_value_...`, `mssql_type_matrix_value_...`, `"ck_guard_my"`, `"ck_guard_ms"`, `setup_mysql_matrix_table`, `setup_mssql_matrix_table`, `MysqlCleanup`, `MssqlCleanup` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 73 | tests/live/live_mysql_chunked_recovery.rs:83-96 chunk_task_status_counts<br>tests/live/live_chunked_recovery.rs:503-516 chunk_task_status_counts<br>tests/live/live_mssql_chunked_recovery.rs:83-96 chunk_task_status_counts | 3 | 42 | 28 | 1.0 | identical |  | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 74 | tests/live/live_crash_recovery.rs:69-82 open_state_db<br>tests/live/live_chunked_recovery.rs:36-49 open_state_db<br>tests/live/live_mysql_crash_recovery.rs:30-43 open_state_db | 3 | 42 | 28 | 1.0 | identical |  | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 75 | tests/live/live_partition_footer.rs:91-104 every_chunked_part_notes_its_partitions_sequential_and_parallel<br>tests/live/live_partition_footer.rs:108-122 every_chunked_checkpoint_part_notes_its_partitions_sequential_and_parallel<br>tests/live/live_partition_footer.rs:126-139 every_keyset_page_notes_its_partitions_sequential_and_parallel | 3 | 43 | 28 | 0.944 | logic differs | `every_chunked_part_notes_...`, `every_chunked_checkpoint_...`, `"chunk_checkpoint: true"`, `)`, `.`, `export_line`, `(`, `every_keyset_page_notes_its_...` | case table inside the file (no existing body) |
| 76 | tests/live/live_mysql_retry_and_faults.rs:253-281 mysql_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once<br>tests/live/live_retry_and_faults.rs:269-296 postgres_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once | 2 | 57 | 28 | 1.0 | engine name only | `mysql_export_retries_a_...`, `postgres_export_retries_a_...`, `Mysql`, `Postgres`, `reset_mysql_proxy`, `reset_postgres_proxy`, `seed_mysql_padded_table`, `seed_pg_padded_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 77 | tests/live/gremlin.rs:190-230 gremlin_auto_shrink_total_rows_correct_under_quality_gate<br>tests/live/gremlin.rs:400-426 gremlin_unique_columns_nullable_column_does_not_false_positive | 2 | 68 | 27 | 0.818 | logic differs | `)`, `(`, `.`, `,`, `export_line`, `2000`, `gremlin_auto_shrink_total_...`, `gremlin_unique_columns_...` | case table inside the file (no existing body) |
| 78 | tests/live/live_schema_drift.rs:459-486 stable_schema_across_runs_reports_no_drift<br>tests/live/live_mysql_schema_drift.rs:164-190 mysql_stable_schema_across_runs_reports_no_drift | 2 | 55 | 27 | 0.923 | logic differs | `stable_schema_across_runs_...`, `mysql_stable_schema_across_...`, `Postgres`, `Mysql`, `seed_pg_numeric_table`, `seed_mysql_numeric_table`, `"qa71_stable"`, `"qa71my_stable"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 79 | tests/offline/fix_cells_guard.rs:5-17 the_fix_cell_stage_grades_its_own_fixtures<br>tests/offline/open_defects_guard.rs:5-17 the_open_defect_check_grades_its_own_fixtures<br>tests/offline/field_state_guard.rs:11-23 the_field_state_stage_grades_its_own_fixtures | 3 | 39 | 26 | 0.947 | names/literals (no operator change) | `the_fix_cell_stage_grades_...`, `"dev.release_oracle.fix_...`, `"self-test ok: a fix cell ...`, `the_open_defect_check_...`, `"dev.release_oracle.open_...`, `"self-test ok: a cell red ...`, `the_field_state_stage_...`, `"dev.release_oracle.field_...` | none existing: table-driven case list inside the file |
| 80 | dev/pytools/cdc_interval.py:1194-1219 run_mysql<br>dev/pytools/cdc_interval.py:1222-1249 run_postgres | 2 | 54 | 26 | 0.821 | logic differs | `slot`, `None`, `=`, `,`, `or`, `.`, `run_mysql`, `run_postgres` | none existing (dev/): one function with an engine table |
| 81 | tests/live/live_binary_to_string_override.rs:212-236 matrix<br>tests/live/live_json_override_text.rs:271-295 matrix | 2 | 50 | 25 | 1.0 | engine + data literals | `"{eng:?}: a binary column ...`, `"{eng:?}: a column declared ...` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 82 | tests/live/live_keyset_composite.rs:79-103 composite_key_resume_after_a_crash_is_exact<br>tests/live/live_keyset_composite.rs:148-176 composite_key_parallel_resume_after_a_crash_is_exact | 2 | 54 | 25 | 0.869 | logic differs | `,`, `composite_key_resume_after_...`, `composite_key_parallel_...`, `"ck_resume"`, `"ck_parres"`, `"parallel: 4"`, `"after_keyset_page:1"`, `"keyset_parallel_range_...` | case table inside the file (no existing body) |
| 83 | tests/live/live_cdc_multi_table_cycle.rs:287-313 partner_shape_three_tables_one_stream_postgres<br>tests/live/live_cdc_multi_table_cycle.rs:474-498 a_table_empty_at_baseline_takes_its_first_changes_postgres | 2 | 52 | 25 | 0.942 | names/literals (no operator change) | `partner_shape_three_tables_...`, `a_table_empty_at_baseline_...`, `"multi_pg"`, `"empty_pg"`, `0..3`, `0..2`, `"multi_pg{i}"`, `"empty_pg{i}"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 84 | dev/release_oracle/scenarios.py:1640-1677 verify_network_faults<br>dev/release_oracle/scenarios.py:1680-1704 verify_tls_required | 2 | 63 | 25 | 0.821 | logic differs | `,`, `"network"`, `"tls"`, `"faults"`, `"policy"`, `8474`, `5432`, `verify_network_faults` | none existing (dev/): one function with an engine table |
| 85 | tests/live/live_keyset_parallel.rs:470-493 parallel_keyset_more_workers_than_rows_postgres<br>tests/live/live_keyset_parallel.rs:1027-1051 parallel_keyset_eight_workers_concurrency_postgres | 2 | 49 | 24 | 0.816 | logic differs | `workers`, `parallel_keyset_more_...`, `parallel_keyset_eight_...`, `"pk_fewrows"`, `"pk_conc"`, `"DROP TABLE IF EXISTS {...`, `"DROP TABLE IF EXISTS {...`, `"chunk_size: 2"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 86 | tests/live/live_keyset_parallel.rs:2083-2107 a_skewed_uuid_keyset_is_recut_by_density_postgres<br>tests/live/live_keyset_parallel.rs:2183-2206 uuid_v7_bursts_are_recut_into_balanced_ranges_postgres | 2 | 49 | 24 | 0.83 | logic differs | `a_skewed_uuid_keyset_is_...`, `uuid_v7_bursts_are_recut_...`, `"pk_skew_uuid"`, `"pk_v7"`, `;`, `let`, `last`, `=` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 87 | tests/live/live_mysql_retry_and_faults.rs:33-56 mysql_clean_via_toxi_works_as_a_baseline_and_exports_successfully<br>tests/live/live_retry_and_faults.rs:24-51 clean_postgres_via_toxi_works_as_a_baseline_and_exports_successfully | 2 | 52 | 24 | 1.0 | engine + data literals | `mysql_clean_via_toxi_works_...`, `clean_postgres_via_toxi_...`, `Mysql`, `Postgres`, `reset_mysql_proxy`, `reset_postgres_proxy`, `seed_mysql_numeric_table`, `seed_pg_numeric_table` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 88 | tests/live/chunking_stand.rs:1409-1432 run_range_gappy<br>tests/live/chunking_stand.rs:1436-1459 run_chunk_size_memory_mb | 2 | 48 | 24 | 0.859 | logic differs | `4000`, `run_range_gappy`, `run_chunk_size_memory_mb`, `seed_gappy`, `seed_dense`, `,`, `"chunk_size: 100"`, `"chunk_size_memory_mb: 1"` | case table inside the file (no existing body) |
| 89 | tests/live_type_golden.rs:64-86 sum_decimal128_scaled<br>tests/type_roundtrip/helpers.rs:101-123 sum_decimal128_scaled | 2 | 46 | 23 | 0.992 | names/literals (no operator change) | `pub`, `"golden contract: '{col}' ...`, `"contract: '{col}' must be ...` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 90 | tests/mcp_contract.rs:118-141 mcp_tool_call_unknown_tool_returns_error_in_result<br>tests/mcp_contract.rs:156-178 mcp_tool_call_no_pg_url_returns_error_content | 2 | 47 | 23 | 0.963 | names/literals (no operator change) | `mcp_tool_call_unknown_tool_...`, `mcp_tool_call_no_pg_url_...`, `"nonexistent_tool"`, `"pg_checkpoint_pressure"`, `"expected error prefix, got:...`, `"expected error when no pg_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 91 | tests/live/live_load_spec.rs:198-220 bigquery_full_load_follows_the_clustering_of_the_table_it_overwrites<br>tests/live/live_load_spec.rs:224-249 bigquery_full_load_refuses_its_table_when_the_clustering_changed | 2 | 49 | 23 | 0.829 | logic differs | `said`, `)`, `(`, `"bq_full_auto_cluster"`, `"bq_full_recluster"`, `.`, `contains`, `&` | case table inside the file (no existing body) |
| 92 | tests/live/live_keyset_key_type.rs:879-901 pg_cursor_keys<br>tests/live/live_keyset_key_type.rs:1043-1080 oracle_cursor_keys | 2 | 61 | 23 | 1.0 | logic differs | `,`, `\|`, `(`, `)`, `i`, `{`, `format`, `!` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 93 | tests/live/check_override_wire_cdc.rs:618-639 a_numeric_under_an_integer_override_is_refused_alike_on_every_leg_mssql<br>tests/live/check_override_wire_cdc.rs:643-664 a_text_under_an_integer_override_is_refused_alike_on_every_leg_mssql | 2 | 44 | 22 | 1.0 | engine + data literals | `a_numeric_under_an_integer_...`, `a_text_under_an_integer_...`, `"cdcn_{tag}_ms"`, `"cdct_{tag}_ms"`, `"id BIGINT PRIMARY KEY, v ...`, `"id BIGINT PRIMARY KEY, v ...`, `"43.00"`, `"'2'"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 94 | tests/live/live_catalog_hints.rs:311-332 chunked_nonsimple_query_resolves_numeric_via_base_catalog_hint<br>tests/live/live_catalog_hints.rs:340-360 time_window_resolves_numeric_via_base_catalog_hint | 2 | 43 | 21 | 0.879 | logic differs | `chunked_nonsimple_query_...`, `time_window_resolves_...`, `60`, `40`, `r#"SELECT id, amount FROM {...`, `r#"SELECT id, amount, ...`, `"chunked"`, `"time_window"` | case table inside the file (no existing body) |
| 95 | tests/live/live_cdc_multi_table_cycle.rs:262-283 partner_shape_three_tables_one_stream_mysql<br>tests/live/live_cdc_multi_table_cycle.rs:450-470 a_table_empty_at_baseline_takes_its_first_changes_mysql | 2 | 43 | 21 | 0.921 | names/literals (no operator change) | `partner_shape_three_tables_...`, `a_table_empty_at_baseline_...`, `"multi_my"`, `"empty_my"`, `0..3`, `0..2`, `"multi_my{i}"`, `"empty_my{i}"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 96 | tests/live/live_config_knob_counts.rs:91-100 probe<br>tests/live/live_stop_class.rs:17-26 probe<br>tests/live/live_keyset_key_type.rs:435-444 probe | 3 | 30 | 20 | 1.0 | identical |  | case table inside the file (no existing body) |
| 97 | tests/live/live_cli_flags.rs:1899-1908 parallel_processes_sigterm_reaps_children_no_orphans_mysql<br>tests/live/live_cli_flags.rs:1913-1922 parallel_processes_sigterm_reaps_children_no_orphans_mssql<br>tests/live/live_cli_flags.rs:1928-1937 parallel_processes_sigterm_reaps_children_no_orphans_oracle | 3 | 30 | 20 | 1.0 | engine name only | `seed_mysql_numeric_table`, `parallel_processes_sigterm_...`, `Mysql`, `seed_mssql_numeric_table`, `mysql_batch`, `seed_oracle_numeric_table`, `parallel_processes_sigterm_...`, `Mssql` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 98 | tests/offline/rig_oracle_ratchet.rs:60-69 rust_files<br>tests/offline/rebaseline_remedy_one_home.rs:12-21 rust_files<br>tests/offline/renderer_locality_guard.rs:178-188 rust_files | 3 | 31 | 20 | 0.916 | logic differs | `"read tests/"`, `"read src"`, `"read dir"`, `out`, `.`, `sort`, `(`, `)` | none existing: table-driven case list inside the file |
| 99 | tests/live/live_session_state.rs:130-148 pg_incremental_on_a_timestamptz_cursor_reads_each_row_once_across_runs_in_an_odd_session<br>tests/live/live_session_state.rs:167-193 pg_parallel_keyset_incremental_on_a_timestamptz_key_reads_each_row_once_in_an_odd_session | 2 | 46 | 19 | 0.805 | logic differs | `)`, `(`, `.`, `export_line`, `,`, `300`, `;`, `&` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 100 | tests/live/live_cdc_column_grants.rs:1863-1882 a_declared_key_the_account_cannot_read_is_refused_by_code_before_anything_is_written_mysql<br>tests/live/live_cdc_column_grants.rs:1886-1904 a_primary_key_the_account_cannot_read_is_refused_by_code_with_the_remedy_mysql | 2 | 39 | 19 | 0.887 | logic differs | `)`, `.`, `(`, `&`, `a_declared_key_the_account_...`, `a_primary_key_the_account_...`, `"cg_dk_no"`, `"cg_pk_no"` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 101 | tests/live/live_keyset_parallel.rs:2112-2129 a_skewed_integer_keyset_is_recut_by_density_mysql<br>tests/live/live_keyset_parallel.rs:2134-2151 a_skewed_uuid_keyset_is_recut_by_density_mysql | 2 | 36 | 18 | 0.907 | names/literals (no operator change) | `a_skewed_integer_keyset_is_...`, `a_skewed_uuid_keyset_is_...`, `"pk_skew_my"`, `"pk_skew_uuid_my"`, `mysql_skew_int`, `mysql_skew_uuid`, `assert_skew_int_delivered`, `assert_skew_uuid_delivered` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 102 | tests/live/live_pg_server_text.rs:434-454 a_bare_numeric_under_a_text_override_keeps_its_display_scale_postgres<br>tests/live/live_pg_server_text.rs:459-476 a_typed_numeric_under_a_text_override_is_the_servers_text_postgres | 2 | 39 | 18 | 0.805 | logic differs | `,`, `(`, `)`, `.`, `len`, `[`, `1`, `]` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 103 | tests/live/live_oracle.rs:1841-1858 check_names_an_invisible_key_column<br>tests/live/live_oracle.rs:1863-1880 check_suggests_the_real_spelling_of_a_quoted_lowercase_column | 2 | 36 | 18 | 0.962 | names/literals (no operator change) | `check_names_an_invisible_...`, `check_suggests_the_real_...`, `"ora_inv"`, `"ora_lc"`, `"k NUMBER(10) INVISIBLE ...`, `"\"id\" NUMBER(10) PRIMARY ...`, `"chunked"`, `"incremental"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 104 | tests/offline/state_reset_family.rs:127-144 state_reset_family_a_live_run_of_a_child_refuses_the_reset_and_touches_nothing<br>tests/offline/state_reset_family.rs:147-168 state_reset_family_a_wait_that_runs_out_on_a_child_is_refused_by_code_and_touches_nothing | 2 | 40 | 18 | 0.977 | logic differs | `)`, `"{said}"`, `(`, `state_reset_family_a_live_...`, `state_reset_family_a_wait_...`, `"0"`, `"2"`, `"RIVET_STATE_RUN_IN_...` | none existing: table-driven case list inside the file |
| 105 | dev/cdc/harm_mongo.py:70-87 phase<br>dev/cdc/harm_mssql.py:79-96 phase | 2 | 36 | 18 | 1.0 | identical |  | none existing (dev/): one function with an engine table |
| 106 | tests/offline/state_compat.rs:51-72 existing_db_missing_required_tables_is_healed_by_migration<br>tests/offline/state_compat.rs:225-241 db_with_only_schema_version_table_upgrades_cleanly | 2 | 39 | 17 | 0.854 | names/literals (no operator change) | `"heal_test"`, `"x"`, `"v1"`, `"y"`, `existing_db_missing_...`, `db_with_only_schema_version_...`, `"CREATE TABLE unrelated (x ...`, `"CREATE TABLE schema_...` | none existing: table-driven case list inside the file |
| 107 | tests/live/live_keyset_parallel.rs:124-139 parallel_keyset_parity_postgres<br>tests/live/live_keyset_parallel.rs:221-236 parallel_keyset_two_full_runs_into_same_prefix_no_clobber_postgres | 2 | 32 | 16 | 0.852 | names/literals (no operator change) | `parallel_keyset_parity_...`, `parallel_keyset_two_full_...`, `"pk_par_pg"`, `"pk_clob_pg"`, `assert_parallel_parity`, `assert_two_full_runs_no_...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 108 | tests/live/check_override_wire.rs:255-270 a_lossy_scale_override_is_refused_by_check_like_the_run_postgres<br>tests/live/check_override_wire.rs:274-289 a_lossy_scale_override_is_refused_by_check_like_the_run_mysql | 2 | 32 | 16 | 1.0 | engine name only | `a_lossy_scale_override_is_...`, `a_lossy_scale_override_is_...`, `Postgres`, `Mysql`, `seed_pg_numeric_table`, `seed_mysql_numeric_table`, `"ovw_scale_pg"`, `"ovw_scale_my"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 109 | tests/live/live_mssql_money.rs:28-43 table_of<br>tests/live/live_mssql_ns_override.rs:40-55 table_of | 2 | 32 | 16 | 1.0 | engine + data literals | `"mssql_money"`, `"mssql_nsovr"`, `"({}, CAST('{v}' AS {ty}))"`, `"({}, CAST({v} AS {ty}))"` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 110 | tests/live/live_resume_identity.rs:230-245 delivered_ids<br>tests/live/live_mode_transition.rs:1158-1173 delivered_ids | 2 | 32 | 16 | 1.0 | identical |  | case table inside the file (no existing body) |
| 111 | tests/live/live_clickhouse_load.rs:22-37 seeded<br>tests/live/live_cdc_backfill.rs:35-50 seeded | 2 | 32 | 16 | 1.0 | identical |  | case table inside the file (no existing body) |
| 112 | tests/live_type_golden.rs:55-61 read_parquet_batches<br>tests/type_roundtrip/helpers.rs:93-99 read_parquet_batches<br>tests/live/roast_mssql_decimal_scale.rs:21-27 read_parquet_batches | 3 | 21 | 14 | 0.865 | logic differs | `::`, `pub`, `std`, `path` | none existing: one engine-parametrised helper in tests/type_roundtrip/helpers.rs |
| 113 | tests/format_golden.rs:421-434 test_parquet_compression_snappy<br>tests/format_golden.rs:437-453 test_parquet_compression_none | 2 | 31 | 14 | 0.815 | names/literals (no operator change) | `test_parquet_compression_...`, `test_parquet_compression_...`, `Snappy`, `None`, `SNAPPY`, `UNCOMPRESSED` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 114 | tests/live/audit_cloud_multipart.rs:36-49 seed_distinct_payload<br>tests/live/live_azure_multipart.rs:35-48 seed_distinct_payload | 2 | 28 | 14 | 0.888 | names/literals (no operator change) | `"rivet_cloud_mp"`, `"rivet_azure_mp"`, `"create cloud-mp table"`, `"create azure-mp table"`, `cloud`, `azure` | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 115 | tests/live/live_value_refusal_text_remedy_cdc.rs:76-89 both_check_spellings_accept<br>tests/live/check_override_wire_cdc.rs:38-51 both_check_spellings_accept | 2 | 28 | 14 | 1.0 | identical |  | case table inside the file (no existing body) |
| 116 | tests/live/live_schema_drift.rs:30-43 latest_schema_changed<br>tests/live/live_mysql_schema_drift.rs:34-47 latest_schema_changed | 2 | 28 | 14 | 1.0 | identical |  | SqlEngine (tests/common/sql_engine.rs:21), one body x engines |
| 117 | tests/offline/schema_evolution.rs:71-85 detect_multiple_columns_added<br>tests/offline/schema_evolution.rs:135-148 detect_multiple_type_changes | 2 | 29 | 14 | 0.828 | logic differs | `,`, `)`, `(`, `"Utf8"`, `"Int32"`, `"ts"`, `"flag"`, `detect_multiple_columns_...` | none existing: table-driven case list inside the file |
| 118 | tests/s3_named_profile.rs:213-225 an_ambient_aws_profile_that_differs_is_refused_before_any_request<br>tests/s3_named_profile.rs:228-247 a_missing_named_profile_is_refused_before_any_request | 2 | 33 | 13 | 0.833 | logic differs | `,`, `"AWS_PROFILE"`, `"ambient-dev"`, `"named-prod"`, `"ghost"`, `an_ambient_aws_profile_that_...`, `a_missing_named_profile_is_...`, `"AWS_ACCESS_KEY_ID"` | case table inside the file (no existing body) |
| 119 | tests/oracle_fixture_matrix.rs:125-136 warehouse_cell_smoke_cdc_mysql<br>tests/oracle_fixture_matrix.rs:140-151 warehouse_cell_smoke_cdc_pg | 2 | 24 | 12 | 1.0 | engine name only | `warehouse_cell_smoke_cdc_...`, `warehouse_cell_smoke_cdc_pg`, `Mysql`, `Postgres` | CdcScenario (tests/common/rig/mod.rs:961), one body per engine |
| 120 | tests/live/live_audit_suspects.rs:718-729 incremental_over_an_mssql_varchar_cursor_takes_every_later_non_ascii_key_once<br>tests/live/live_audit_suspects.rs:734-748 keyset_incremental_over_an_mssql_varchar_key_takes_every_later_non_ascii_key_once | 2 | 27 | 12 | 0.981 | logic differs | `)`, `.`, `export_line`, `(`, `incremental_over_an_mssql_...`, `keyset_incremental_over_an_...`, `"inc_vc"`, `"kinc_vc"` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 121 | tests/live/live_sabotage.rs:2063-2074 new_then_old<br>tests/live/live_sabotage.rs:2077-2090 versions_alternate | 2 | 26 | 12 | 0.852 | logic differs | `new`, `)`, `;`, `(`, `&`, `2`, `new_then_old`, `versions_alternate` | case table inside the file (no existing body) |
| 122 | tests/offline/mutation_gate_priority_guard.rs:70-81 scratch<br>tests/offline/harness_metrics_guard.rs:75-86 scratch | 2 | 24 | 12 | 1.0 | engine + data literals | `"rivet-mutprio-{tag}-{}-{...`, `"rivet-harnessmetrics-{tag}-...` | none existing: table-driven case list inside the file |
| 123 | tests/offline/schema_evolution.rs:171-187 schema_updated_after_change_detected<br>tests/offline/schema_evolution.rs:256-267 column_order_change_not_detected_as_change | 2 | 29 | 12 | 0.807 | logic differs | `,`, `)`, `(`, `.`, `"name"`, `"Utf8"`, `;`, `s` | none existing: table-driven case list inside the file |
| 124 | dev/pytools/fix.py:97-108 json_block<br>dev/pytools/hunt.py:339-350 json_block | 2 | 24 | 12 | 1.0 | identical |  | none existing (dev/): one function with an engine table |
| 125 | tests/common/rig/invoke.rs:11-20 run_argv<br>tests/common/rig/invoke.rs:237-246 load_argv | 2 | 20 | 10 | 0.951 | names/literals (no operator change) | `run_argv`, `load_argv`, `"run"`, `"load"` | merge into one tests/common helper |
| 126 | tests/live/live_pool_safety.rs:239-248 single_conn_pool<br>tests/live/live_pool_safety.rs:358-370 proxysql_default_pool | 2 | 23 | 10 | 0.952 | names/literals (no operator change) | `single_conn_pool`, `proxysql_default_pool`, `MYSQL_URL`, `PROXYSQL_URL`, `"create single-conn mysql ...`, `"create single-conn ...` | SqlEngine (tests/common/sql_engine.rs:21) or a case table in the file |
| 127 | tests/offline/silent_degrade_ratchet.rs:18-27 rust_files<br>tests/offline/error_code_ratchet.rs:181-190 rust_files | 2 | 20 | 10 | 1.0 | engine + data literals | `"read src/source"`, `"read src"` | none existing: table-driven case list inside the file |
| 128 | tests/offline/validate_recorded_delivery.rs:126-139 a_prefix_of_a_recorded_delivery_that_holds_nothing_exits_3_by_code<br>tests/offline/validate_recorded_delivery.rs:219-228 an_intact_dataset_with_a_recorded_delivery_still_passes | 2 | 24 | 10 | 0.836 | logic differs | `)`, `(`, `&`, `;`, `text`, `o`, `,`, `a_prefix_of_a_recorded_...` | none existing: table-driven case list inside the file |
| 129 | tests/live/live_cdc_compact.rs:58-66 v_of<br>tests/live/live_cdc_compact.rs:241-249 v_by | 2 | 18 | 9 | 0.826 | logic differs | `:`, `&`, `str`, `,`, `v_of`, `v_by`, `key`, `value` | case table inside the file (no existing body) |
| 130 | tests/live/live_int_to_bool_override.rs:339-346 flags_are_delivered_in_cdc<br>tests/live/live_int_to_bool_override.rs:362-374 the_refusal_remedy_delivers_the_number_in_cdc | 2 | 21 | 8 | 0.8 | logic differs | `,`, `"5"`, `"-1"`, `(`, `)`, `flags_are_delivered_in_cdc`, `the_refusal_remedy_delivers_...`, `"bool"` | case table inside the file (no existing body) |
| 131 | dev/pytools/fix.py:111-114 parse_rules<br>dev/pytools/hunt.py:181-184 parse_rules | 2 | 8 | 4 | 0.854 | logic differs | `seams`, `.` | none existing (dev/): one function with an engine table |

## T0b Value per test file

Sources of evidence, all read at this SHA or from the GitHub Actions API on 2026-12-07:

- **Listed / ignored**: `cargo test --test <bin> -- --list [--ignored]` (built locally, `cargo test --no-run --tests --locked`, 5m46s).
- **PR**: non-ignored tests run on every PR (`.github/workflows/ci.yml:1254` `cargo nextest run --all-targets --profile pr`).
- **Nightly ran**: test name present in the nextest junit of the `Full live suite` job, union of 5 Nightly Live runs (47739319982, 47689697862, 47648958118, 47600996079, 47519663712; `evidence-ledger` artifact, `target/nextest/default/junit.xml`). Junit "pass" includes runtime skips (`RIVET-SKIP`), which that job does not upload.
- **E2E only**: ignored, not in the full-suite junit, and not matched by the E2E job's `--skip` list (`nightly-live.yml:687`), so the E2E legs run it; E2E uploads no junit, only `rivet-skips.log`.
- **Other lane**: Mongo lanes (`nightly-live.yml:265`, `test(mongo)`), the explicit `cargo test --test type_roundtrip|live_type_golden|live_differential` steps (`nightly-live.yml:632-640`); they upload no junit, so pass/skip there is unknown.
- **Outside nightly**: ignored, absent from the full-suite junit, and matched by an E2E `--skip`; each name then grepped in dev/ .github/ Makefile (table below): some run in the devbox gate, Nightly Gate `open-defects` or Nightly Recall, the rest have no lane.
- **RT-skip 3/3**: emitted `RIVET-SKIP` in every E2E leg of 3 Nightly Live runs (47739319982, 47689697862, 47600996079; `e2e-logs-*` artifacts): the body never ran there.
- **Seeds**: a test fn named as a `cells:` entry of a seed in `dev/seeded/seeds.yaml` whose seed row reads CAUGHT in the Nightly Recall run 47689691615 (`recall-shard-*/table.txt`, 447 seed rows, 0 MISSED). Recall records the seed verdict, not which cell went red, so a file listed here is a named detector of a caught seed, not proven to be the one that caught it.
- **Mutants**: cargo-mutants runs `--lib --bins` only (`ci.yml:514`), so no file under tests/ can kill a mutant: N/A for every tests/ row. For src modules the column gives adjudicated missed mutants in the same source file from `docs/mutants-baseline.txt`; per-test kill attribution is not recorded anywhere: unknown.
- **Coverage**: not measured. `cargo-llvm-cov` is not installed in this container and the owner's rule forbids network installs for this topic; the offline unique-line coverage column is open (see Handover).
- **Dup**: lines of the file inside a T0a 0.80 cluster, with the partner file holding most of them.

Verdict rule (mechanical): `catches` if at least one seed cell of a CAUGHT seed lives in the file; else `never runs` if no test of the file runs in any CI lane (gate-only cells say so); else `duplicates <file>` if at least 40% of its lines are in clusters with that file; else `unknown` (it runs, but nothing measured here says what it catches). `partial` notes list the tests that do not run.

| File | LOC | Tests (ign) | PR | Nightly ran | E2E only | Other lane | Outside nightly | RT-skip 3/3 | Seeds caught | Dup lines (partner) | Mutants | Coverage | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|---|---|
| tests/artifact_legacy_compat.rs | 218 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/cdc_conformance_gate.rs | 1431 | 9 (0) | 9 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/chunked_sparse_ids.rs | 49 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/pipeline/chunked/math.rs::tests) |
| tests/common/bigquery.rs | 744 | 20 (0) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/mod.rs | 657 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 63 (mysql.rs) | N/A | not measured | unknown |
| tests/common/refusal.rs | 1578 | 130 (0) | 130 | 0 | 0 | 0 | 0 | 0 | 0 | 92 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/common/rig/beside.rs | 687 | 45 (0) | 45 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/consequence.rs | 219 | 20 (0) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/invoke.rs | 706 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 20 | N/A | not measured | unknown |
| tests/common/rig/materialize.rs | 311 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/mod.rs | 1781 | 70 (0) | 70 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/remedy.rs | 839 | 80 (0) | 80 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/render.rs | 193 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/sabotage.rs | 575 | 40 (0) | 40 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/stop.rs | 347 | 20 (0) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/rig/verify.rs | 220 | 25 (0) | 25 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/runner.rs | 636 | 65 (0) | 65 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/sql_engine.rs | 847 | 15 (0) | 15 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/common/verify.rs | 2213 | 70 (0) | 70 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/config/cdc.rs::tests, REST:not-in-any-row) |
| tests/compat_gate.rs | 65 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/format_golden.rs | 763 | 31 (0) | 31 | 0 | 0 | 0 | 0 | 0 | 0 | 31 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, tests/offline/format_fuzz.rs, src/format/csv.rs::tests) |
| tests/invariants.rs | 424 | 13 (0) | 13 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/recovery.rs, src/state/checkpoint.rs::tests) |
| tests/journal_invariants.rs | 549 | 22 (0) | 22 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/live/audit_cli_dispatch.rs | 302 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 1 | 2: lease-file-named-by-a-lossy-token, pool-lines-on-stdout | 0 | N/A | not measured | catches |
| tests/live/audit_cloud_multipart.rs | 228 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 14 (live_azure_multipart.rs) | N/A | not measured | live-only, not measured |
| tests/live/audit_column_validation.rs | 255 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_doctor_fastfail.rs | 86 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_doctor_probe.rs | 76 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_init_deferred.rs | 158 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_maxfile.rs | 199 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_observability.rs | 123 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_plan_apply.rs | 442 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_preflight_table.rs | 303 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_repair.rs | 531 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 16 (live_mssql_reconcile_repair.rs) | N/A | not measured | live-only, not measured |
| tests/live/audit_repair_chunk_index.rs | 101 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_rerun.rs | 344 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/audit_state.rs | 288 | 5 (5) | 0 | 5 | 0 | 0 | 0 | 0 | 1: reset-clears-another-source | 0 | N/A | not measured | catches |
| tests/live/audit_target_typo.rs | 123 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/batch_memory_policy.rs | 357 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/check_override_wire.rs | 1235 | 46 (46) | 0 | 45 | 0 | 0 | 1 | 0 | 6: check-override-wire-not-refused, check-plans-a-name-a-refused-plan-shares, check-reprobes-an-admitted-override ... | 199 | N/A | not measured | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/check_override_wire_cdc.rs | 1093 | 35 (35) | 0 | 34 | 0 | 1 | 0 | 0 | 10: cdc-integer-override-skips-table, check-skips-cdc-baseline-leg, csv-text-types-refused ... | 58 (live_value_refusal_text_remedy_cdc.rs) | N/A | not measured | catches |
| tests/live/chunking_stand.rs | 3427 | 90 (90) | 0 | 86 | 0 | 4 | 0 | 0 | 9: empty-table-under-chunk-by-days, fractional-chunk-key-under-query, manifest-census-reads-unfiltered ... | 116 | N/A | not measured | catches |
| tests/live/gate_tls_failures.rs | 100 | 3 (3) | 0 | 2 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/gremlin.rs | 562 | 11 (11) | 0 | 11 | 0 | 0 | 0 | 0 | 0 | 68 | N/A | not measured | live-only, not measured |
| tests/live/gremlin_cdc.rs | 441 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/journal_manifest_gap.rs | 320 | 20 (20) | 0 | 16 | 0 | 4 | 0 | 0 | 1: journal-manifest-gap | 0 | N/A | not measured | catches |
| tests/live/live_audit_suspects.rs | 1147 | 29 (29) | 0 | 24 | 0 | 2 | 3 | 0 | 2: cdc-refusal-without-a-code, seek-literal-typed-by-value | 27 | N/A | not measured | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_azure_multipart.rs | 135 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 14 (audit_cloud_multipart.rs) | N/A | not measured | live-only, not measured |
| tests/live/live_batch_census.rs | 490 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_batch_switch_golden.rs | 206 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_binary_to_string_override.rs | 305 | 5 (5) | 0 | 5 | 0 | 0 | 0 | 0 | 1: mysql-string-override-replaces-bytes | 67 (live_json_override_text.rs) | N/A | not measured | catches |
| tests/live/live_catalog_hints.rs | 458 | 9 (9) | 0 | 9 | 0 | 0 | 0 | 0 | 1: pg-batch-catalog-casts-unqualified | 43 | N/A | not measured | catches |
| tests/live/live_cdc.rs | 9292 | 167 (166) | 1 | 158 | 0 | 1 | 7 | 6 | 23: ack-past-unwritten, baseline-mark-outlives-capture, capped-run-skips-remainder ... | 76 | N/A | not measured | catches; partial: 7 test(s) outside nightly (see table below) |
| tests/live/live_cdc_backfill.rs | 657 | 11 (11) | 0 | 11 | 0 | 0 | 0 | 1 | 0 | 16 (live_clickhouse_load.rs) | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_cli_surface.rs | 182 | 8 (8) | 0 | 6 | 0 | 2 | 0 | 0 | 1: message-only-window-ends-the-drain | 0 | N/A | not measured | catches |
| tests/live/live_cdc_column_grants.rs | 3412 | 73 (73) | 0 | 73 | 0 | 0 | 0 | 3 | 31: cdc-partial-image-projected, cdc-policy-name-arm-ignores-the-case-fold, cdc-policy-non-ascii-unit-stands-for-any-letter ... | 90 (live_cdc_column_grants_mssql.rs) | N/A | not measured | catches |
| tests/live/live_cdc_column_grants_mongo.rs | 570 | 13 (13) | 0 | 0 | 0 | 13 | 0 | 0 | 6: column-grants-boundary-unsaid, mongo-cdc-hidden-only-update-delivered, mongo-cdc-pipeline-unprojected ... | 36 (live_cdc_column_grants.rs) | N/A | not measured | catches |
| tests/live/live_cdc_column_grants_mssql.rs | 779 | 13 (13) | 0 | 13 | 0 | 0 | 0 | 0 | 10: cdc-capture-wider-than-grants-accepted, column-grants-batch-read-unprojected, column-grants-boundary-unsaid ... | 51 (live_cdc_column_grants.rs) | N/A | not measured | catches |
| tests/live/live_cdc_column_grants_oracle.rs | 430 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 6: column-grants-batch-read-unprojected, column-grants-boundary-unsaid, column-grants-hidden-cursor-column-uncoded ... | 51 (live_cdc_column_grants.rs) | N/A | not measured | catches |
| tests/live/live_cdc_column_grants_postgres.rs | 588 | 10 (10) | 0 | 10 | 0 | 0 | 0 | 0 | 5: column-grants-pg-batch-grants-not-reread, column-grants-pg-hidden-only-update-delivered, column-grants-pg-stream-unprojected ... | 51 (live_cdc_column_grants.rs) | N/A | not measured | catches |
| tests/live/live_cdc_compact.rs | 1291 | 16 (16) | 0 | 15 | 0 | 1 | 0 | 15 | 0 | 140 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_full_cycle.rs | 548 | 8 (8) | 0 | 7 | 0 | 1 | 0 | 6 | 3: pg-foreign-advance-adopted, pg-slot-advanced-by-another-reader, pg-upgrade-false-log-gap | 0 | N/A | not measured | catches |
| tests/live/live_cdc_golden.rs | 726 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_harm.rs | 238 | 4 (4) | 0 | 3 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_mbt.rs | 2260 | 34 (34) | 0 | 34 | 0 | 0 | 0 | 1 | 2: mysql-enum-4byte-label-wire-unread, mysql-enum-label-escapes-unread | 230 (live_crash_recovery.rs) | N/A | not measured | catches |
| tests/live/live_cdc_mongo.rs | 1373 | 34 (34) | 0 | 0 | 0 | 34 | 0 | 0 | 9: baseline-mark-outlives-capture, capped-run-skips-remainder, cdc-lost-file-anchor-reanchors ... | 0 | N/A | not measured | catches |
| tests/live/live_cdc_mssql.rs | 3173 | 54 (54) | 0 | 51 | 0 | 0 | 3 | 0 | 13: baseline-mark-outlives-capture, capped-run-skips-remainder, cdc-legacy-lob-delete-null ... | 77 | N/A | not measured | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_cdc_multi_table_cycle.rs | 498 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 4 | 0 | 95 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_mysql_reset.rs | 157 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_mysql_statement_seam.rs | 462 | 10 (10) | 0 | 10 | 0 | 0 | 0 | 0 | 3: cdc-drop-database-not-refused, cdc-no-policy-name-compare-ignores-the-fold, cdc-partition-data-change-not-refused | 0 | N/A | not measured | catches |
| tests/live/live_cdc_oracle.rs | 416 | 3 (3) | 0 | 2 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_oracledb.rs | 1921 | 52 (52) | 0 | 51 | 0 | 0 | 1 | 0 | 16: baseline-mark-outlives-capture, capped-run-skips-remainder, cdc-lost-file-anchor-reanchors ... | 0 | N/A | not measured | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_cdc_property.rs | 196 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_replica.rs | 382 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cdc_run_aggregate.rs | 547 | 9 (9) | 0 | 8 | 0 | 1 | 0 | 0 | 2: cdc-entry-without-snapshot-legs, child-entry-by-name-on-shared-state | 0 | N/A | not measured | catches |
| tests/live/live_cdc_schema_drift.rs | 1104 | 21 (21) | 0 | 20 | 0 | 1 | 0 | 2 | 3: cdc-roll-checkpoints-its-trigger, schema-baseline-before-refusal, upgrade-baseline-not-migrated | 0 | N/A | not measured | catches |
| tests/live/live_cdc_source_connections.rs | 289 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 6 | 1: mysql-proxy-probe-dials-its-own-connection | 0 | N/A | not measured | catches |
| tests/live/live_cdc_type_parity.rs | 2244 | 11 (5) | 6 | 5 | 0 | 0 | 0 | 0 | 9: cdc-mysql-spatial-cell-unconverted, fine-timestamp-lands-at-microseconds, interval-text-without-its-label ... | 0 | N/A | not measured | catches |
| tests/live/live_cdc_value_parity.rs | 728 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 3: cdc-array-text-parsed-as-list, cdc-bit-literal-delivered-as-server-text, oracle-cdc-number-infinity-uncoded | 0 | N/A | not measured | catches |
| tests/live/live_chaos.rs | 236 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_check_warehouse_target.rs | 409 | 9 (9) | 0 | 9 | 0 | 0 | 0 | 1 | 1: check-reads-denied-as-missing | 0 | N/A | not measured | catches |
| tests/live/live_chunked_recovery.rs | 2064 | 33 (33) | 0 | 33 | 0 | 0 | 0 | 0 | 1: batch-runner-stores-state-before-the-cross-shape-refusal | 28 (live_mssql_chunked_recovery.rs) | N/A | not measured | catches |
| tests/live/live_cli_flags.rs | 2110 | 44 (44) | 0 | 43 | 0 | 1 | 0 | 0 | 2: children-orphaned-on-sigterm, csv-text-types-refused | 281 | N/A | not measured | catches |
| tests/live/live_clickhouse_load.rs | 5569 | 104 (104) | 0 | 84 | 0 | 20 | 0 | 4 | 17: cdc-run-start-marker, ch-date-footer-guard-skips-dates, clickhouse-cdc-null-array-names-a-query ... | 278 (live_cdc_backfill.rs) | N/A | not measured | catches |
| tests/live/live_config_knob_counts.rs | 642 | 38 (38) | 0 | 32 | 0 | 6 | 0 | 0 | 3: cdc-rollover-flag-unrouted, config-knob-range-unchecked, key-span-read-in-i64 | 35 (live_keyset_key_type.rs) | N/A | not measured | catches |
| tests/live/live_config_paths.rs | 248 | 13 (13) | 0 | 11 | 0 | 0 | 2 | 1 | 1: url-file-moved-by-the-upgrade | 0 | N/A | not measured | catches; partial: 2 test(s) outside nightly (see table below) |
| tests/live/live_content_load.rs | 389 | 2 (2) | 0 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | N/A | not measured | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_continued_key_load.rs | 50 | 1 (1) | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_crash_recovery.rs | 542 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 67 (live_cdc_mbt.rs) | N/A | not measured | live-only, not measured |
| tests/live/live_crash_soak.rs | 106 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cross_db_parity.rs | 439 | 8 (8) | 0 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_cursor_admission.rs | 683 | 41 (41) | 0 | 41 | 0 | 0 | 0 | 0 | 5: check-skips-stored-progress, cursor-column-admitted-at-plan, cursor-nullability-claimed-without-the-table-catalog ... | 33 (live_config_knob_counts.rs) | N/A | not measured | catches |
| tests/live/live_decimal_to_float_override.rs | 98 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 1: decimal-float8-override-rounded | 0 | N/A | not measured | catches |
| tests/live/live_density_probe.rs | 254 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_destination_credential.rs | 305 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 1: destination-credential-read-by-one-leg | 0 | N/A | not measured | catches |
| tests/live/live_destination_parity.rs | 445 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 2 | 2: relative-destination-path-follows-the-cwd, relative-destination-path-moved-by-the-upgrade | 0 | N/A | not measured | catches |
| tests/live/live_entry_points_run_set.rs | 875 | 27 (27) | 0 | 25 | 0 | 2 | 0 | 0 | 6: apply-skips-partition-expansion, check-reads-declared-list-not-run-set, partition-by-sees-no-rows ... | 68 | N/A | not measured | catches |
| tests/live/live_governor.rs | 1834 | 15 (14) | 1 | 14 | 0 | 0 | 0 | 1 | 0 | 0 | N/A | not measured | unknown |
| tests/live/live_harness_canary.rs | 250 | 12 (12) | 0 | 12 | 0 | 0 | 0 | 0 | 0 | 47 | N/A | not measured | live-only, not measured |
| tests/live/live_incremental_settle.rs | 146 | 8 (8) | 0 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_init.rs | 643 | 13 (13) | 0 | 9 | 0 | 4 | 0 | 0 | 2: mssql-denied-counters-queried, mssql-shipped-tables-scaffolded | 0 | N/A | not measured | catches |
| tests/live/live_init_delta.rs | 2152 | 30 (29) | 1 | 28 | 0 | 1 | 0 | 10 | 2: init-cdc-checkpoint-shared-by-name, init-cdc-stream-names-shared | 0 | N/A | not measured | catches |
| tests/live/live_init_extended.rs | 599 | 9 (9) | 0 | 9 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_int_to_bool_override.rs | 446 | 19 (19) | 0 | 19 | 0 | 0 | 0 | 0 | 2: cdc-bool-cell-any-nonzero-true, mysql-flag-outside-zero-one-delivered-true | 21 | N/A | not measured | catches |
| tests/live/live_int_to_float_override.rs | 637 | 12 (12) | 0 | 11 | 0 | 1 | 0 | 0 | 1: mysql-override-unread-value-nulled | 0 | N/A | not measured | catches |
| tests/live/live_json_override_never_json.rs | 727 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 8: json-override-over-bytes-read, json-override-over-never-json-read, json-override-over-xml-read ... | 0 | N/A | not measured | catches |
| tests/live/live_json_override_stream_delivery.rs | 167 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 1: json-override-routes-json-text-columns | 0 | N/A | not measured | catches |
| tests/live/live_json_override_text.rs | 492 | 8 (8) | 0 | 7 | 0 | 1 | 0 | 0 | 1: json-override-unvalidated | 67 (live_binary_to_string_override.rs) | N/A | not measured | catches |
| tests/live/live_keyset.rs | 2572 | 32 (32) | 0 | 32 | 0 | 0 | 0 | 0 | 0 | 231 | N/A | not measured | live-only, not measured |
| tests/live/live_keyset_composite.rs | 276 | 16 (16) | 0 | 16 | 0 | 0 | 0 | 0 | 0 | 54 | N/A | not measured | live-only, not measured |
| tests/live/live_keyset_key_type.rs | 1526 | 45 (45) | 0 | 45 | 0 | 0 | 0 | 0 | 13: fine-timestamp-lands-at-microseconds, keyset-far-year-seek-literal, keyset-key-alias-type-by-name ... | 103 (live_config_knob_counts.rs) | N/A | not measured | catches |
| tests/live/live_keyset_metrics.rs | 127 | 6 (6) | 0 | 5 | 0 | 1 | 0 | 0 | 1: first-cursor-value-is-a-constant | 0 | N/A | not measured | catches |
| tests/live/live_keyset_parallel.rs | 2546 | 54 (54) | 0 | 54 | 0 | 0 | 0 | 1 | 4: keyset-sampler-scans-the-table, keyset-sampler-unbounded, keyset-uuid-not-recut ... | 292 | N/A | not measured | catches |
| tests/live/live_load_key_admission.rs | 445 | 12 (12) | 0 | 12 | 0 | 0 | 0 | 1 | 3: load-key-check-skips-cdc, load-key-landed-type-not-admitted, load-key-query-finer-unread | 0 | N/A | not measured | catches |
| tests/live/live_load_lease_keeper.rs | 972 | 11 (11) | 0 | 11 | 0 | 0 | 0 | 10 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_load_partition_batches.rs | 299 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 3 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_load_spec.rs | 1268 | 31 (31) | 0 | 30 | 0 | 1 | 0 | 19 | 1: load-spec-not-recorded-from-the-run | 49 | N/A | not measured | catches |
| tests/live/live_load_spec_pin.rs | 90 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 1 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_load_unit_upgrade.rs | 84 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 1 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_max_file_size.rs | 61 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 3: max-file-size-never-checked, parquet-writer-reports-no-bytes, row-lost-at-rotation | 0 | N/A | not measured | catches |
| tests/live/live_metrics_persist.rs | 360 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 55 | N/A | not measured | live-only, not measured |
| tests/live/live_mode_transition.rs | 2519 | 164 (164) | 0 | 156 | 0 | 7 | 1 | 0 | 11: accepted-edit-not-recorded, chunk-run-resumed-by-another-source, interrupted-run-continued-by-another-mode ... | 16 (live_resume_identity.rs) | N/A | not measured | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_mongo.rs | 742 | 18 (18) | 0 | 0 | 0 | 18 | 0 | 0 | 4: batch-runner-stores-state-before-the-cross-shape-refusal, keyset-anchor-kept-without-a-part, keyset-high-water-forgotten ... | 0 | N/A | not measured | catches |
| tests/live/live_mongo_crash_recovery.rs | 167 | 5 (5) | 0 | 0 | 0 | 5 | 0 | 0 | 0 | 70 | N/A | not measured | live-only, not measured |
| tests/live/live_mongo_harm_permission.rs | 54 | 2 (2) | 0 | 0 | 0 | 2 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_mongo_order_warehouses.rs | 549 | 10 (10) | 0 | 0 | 0 | 10 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_mongo_retry_and_faults.rs | 143 | 3 (3) | 0 | 0 | 0 | 3 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_mssql_catalog_hints_once.rs | 325 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 2: mssql-catalog-hints-failed-lookup-cached, mssql-catalog-hints-per-chunk | 0 | N/A | not measured | catches |
| tests/live/live_mssql_chunked.rs | 179 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 37 (live_mysql_chunked.rs) | N/A | not measured | live-only, not measured |
| tests/live/live_mssql_chunked_recovery.rs | 482 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 380 (live_mysql_chunked_recovery.rs) | N/A | not measured | duplicates tests/live/live_mysql_chunked_recovery.rs |
| tests/live/live_mssql_crash_recovery.rs | 348 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 187 (live_mysql_crash_recovery.rs) | N/A | not measured | duplicates tests/live/live_mysql_crash_recovery.rs |
| tests/live/live_mssql_harm_permission.rs | 150 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_mssql_incremental_isolation.rs | 190 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_mssql_money.rs | 207 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 1: mssql-money-decoded-as-f64 | 16 (live_mssql_ns_override.rs) | N/A | not measured | catches |
| tests/live/live_mssql_ns_override.rs | 843 | 18 (18) | 0 | 18 | 0 | 0 | 0 | 2 | 6: cdc-leg-mssql-datetime-text, cdc-stream-text-declaration-admitted, mssql-ns-override-out-of-range-null ... | 16 (live_mssql_money.rs) | N/A | not measured | catches |
| tests/live/live_mssql_reconcile_repair.rs | 290 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 0 | 216 (live_mysql_reconcile_repair.rs) | N/A | not measured | duplicates tests/live/live_mysql_reconcile_repair.rs |
| tests/live/live_mssql_resume.rs | 378 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 1: incremental-cursor-never-committed | 240 (live_mysql_resume.rs) | N/A | not measured | catches |
| tests/live/live_mssql_variant.rs | 1044 | 20 (20) | 0 | 19 | 0 | 0 | 1 | 4 | 3: mssql-clr-udt-unlabelled, mssql-sql-variant-unlabelled, schema-drift-label-migration-repeats | 0 | N/A | not measured | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_mssql_xml.rs | 182 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 1: mssql-xml-refused | 0 | N/A | not measured | catches |
| tests/live/live_mysql_chunked.rs | 93 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 37 (live_mssql_chunked.rs) | N/A | not measured | live-only, not measured |
| tests/live/live_mysql_chunked_recovery.rs | 482 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 380 (live_mssql_chunked_recovery.rs) | N/A | not measured | duplicates tests/live/live_mssql_chunked_recovery.rs |
| tests/live/live_mysql_crash_recovery.rs | 362 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 205 (live_mssql_crash_recovery.rs) | N/A | not measured | duplicates tests/live/live_mssql_crash_recovery.rs |
| tests/live/live_mysql_reconcile_repair.rs | 311 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 0 | 185 (live_mssql_reconcile_repair.rs) | N/A | not measured | duplicates tests/live/live_mssql_reconcile_repair.rs |
| tests/live/live_mysql_resume.rs | 384 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 1: incremental-cursor-never-committed | 241 (live_mssql_resume.rs) | N/A | not measured | catches |
| tests/live/live_mysql_retry_and_faults.rs | 281 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 1: connection-cut-mid-row-not-retried | 119 (live_retry_and_faults.rs) | N/A | not measured | catches |
| tests/live/live_mysql_schema_drift.rs | 190 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 148 (live_schema_drift.rs) | N/A | not measured | duplicates tests/live/live_schema_drift.rs |
| tests/live/live_mysql_spatial.rs | 1143 | 23 (23) | 0 | 23 | 0 | 0 | 0 | 7 | 6: cdc-mysql-spatial-cell-unconverted, cdc-spatial-new-column-adopted, mysql-spatial-ceiling-on-hex ... | 0 | N/A | not measured | catches |
| tests/live/live_narrowing_override.rs | 330 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 1: narrowing-override-reported-exact | 0 | N/A | not measured | catches |
| tests/live/live_narrowing_override_cdc_oracle.rs | 111 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 1: narrowing-override-reported-exact | 0 | N/A | not measured | catches |
| tests/live/live_narrowing_override_oracle.rs | 102 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 1: narrowing-override-reported-exact | 0 | N/A | not measured | catches |
| tests/live/live_non_ascii_query.rs | 241 | 9 (9) | 0 | 8 | 0 | 1 | 0 | 0 | 2: projection-scan-cut-mid-character, query-prefix-cut-mid-character | 0 | N/A | not measured | catches |
| tests/live/live_oltp_load.rs | 336 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 233 | N/A | not measured | live-only, not measured |
| tests/live/live_operator_contract.rs | 5401 | 244 (244) | 0 | 212 | 0 | 29 | 3 | 0 | 42: cdc-checkpoint-read-by-two-configs, cdc-first-run-refusal-keeps-anchor, cdc-run-without-lease ... | 0 | N/A | not measured | catches; partial: 3 test(s) outside nightly (see table below) |
| tests/live/live_oracle.rs | 3708 | 78 (76) | 2 | 75 | 0 | 0 | 1 | 2 | 8: incremental-cursor-never-committed, interval-text-without-its-label, keyset-key-oracle-exact-number-refused ... | 36 | N/A | not measured | catches; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_parallel_ux.rs | 47 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_parquet_roundtrip.rs | 443 | 10 (10) | 0 | 10 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_partition_by.rs | 295 | 5 (5) | 0 | 5 | 0 | 0 | 0 | 0 | 1: partition-child-loses-catalog-hints | 80 | N/A | not measured | catches |
| tests/live/live_partition_cloud.rs | 225 | 3 (3) | 0 | 2 | 0 | 0 | 1 | 1 | 0 | 0 | N/A | not measured | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_partition_footer.rs | 259 | 8 (8) | 0 | 7 | 0 | 1 | 0 | 0 | 0 | 43 | N/A | not measured | live-only, not measured |
| tests/live/live_performance_smoke.rs | 240 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_pg_server_text.rs | 815 | 25 (25) | 0 | 25 | 0 | 0 | 0 | 0 | 7: batch-absent-column-adopted, pg-bare-numeric-refused, pg-inet-host-text-gains-a-mask ... | 39 | N/A | not measured | catches |
| tests/live/live_pg_state.rs | 897 | 16 (16) | 0 | 16 | 0 | 0 | 0 | 0 | 4: remote-pg-state-plaintext-refused, setup-green-over-dead-state, sqlite-state-in-a-missing-directory-reads-as-absent ... | 0 | N/A | not measured | catches |
| tests/live/live_plan_apply.rs | 1655 | 39 (39) | 0 | 39 | 0 | 0 | 0 | 26 | 1: sealed-plan-freezes-the-date | 0 | N/A | not measured | catches |
| tests/live/live_plan_output_ux.rs | 209 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_planner_zero_rows.rs | 459 | 17 (17) | 0 | 17 | 0 | 0 | 0 | 0 | 3: aliased-projection-read-as-table, keyset-high-water-forgotten, unreadable-probe-read-as-no-rows | 0 | N/A | not measured | catches |
| tests/live/live_pool_ledger.rs | 361 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 3 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_pool_safety.rs | 864 | 13 (13) | 0 | 13 | 0 | 0 | 0 | 0 | 2: mysql-session-off-utc-read, mysql-session-set-per-chunk | 23 | N/A | not measured | catches |
| tests/live/live_pool_toxiproxy.rs | 635 | 7 (7) | 0 | 7 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_pooled_reads.rs | 559 | 32 (32) | 0 | 32 | 0 | 0 | 0 | 0 | 1: statement-described-by-another-read | 0 | N/A | not measured | catches |
| tests/live/live_quality_gate.rs | 642 | 30 (30) | 0 | 29 | 0 | 1 | 0 | 0 | 2: empty-page-fails-quality, refused-run-adopted | 0 | N/A | not measured | catches |
| tests/live/live_reconcile_repair.rs | 483 | 12 (12) | 0 | 12 | 0 | 0 | 0 | 0 | 1: repair-under-a-changed-chunk-plan | 223 (live_mssql_reconcile_repair.rs) | N/A | not measured | catches |
| tests/live/live_reserved_column.rs | 214 | 15 (15) | 0 | 15 | 0 | 0 | 0 | 12 | 1: reserved-column-checked-on-the-unpinned-plan-only | 0 | N/A | not measured | catches |
| tests/live/live_resume.rs | 809 | 13 (13) | 0 | 13 | 0 | 0 | 0 | 0 | 1: incremental-cursor-never-committed | 137 (live_mssql_resume.rs) | N/A | not measured | catches |
| tests/live/live_resume_identity.rs | 757 | 64 (64) | 0 | 64 | 0 | 0 | 0 | 0 | 1: resume-pins-only-the-chunk-plan | 16 (live_mode_transition.rs) | N/A | not measured | catches |
| tests/live/live_retry_and_faults.rs | 296 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 1: connection-cut-mid-row-not-retried | 138 (live_mysql_retry_and_faults.rs) | N/A | not measured | catches |
| tests/live/live_rig_seams.rs | 189 | 7 (7) | 0 | 5 | 0 | 1 | 1 | 0 | 0 | 0 | N/A | not measured | unknown; partial: 1 test(s) outside nightly (see table below) |
| tests/live/live_sabotage.rs | 6400 | 471 (471) | 0 | 430 | 0 | 41 | 0 | 23 | 29: cursor-continued-into-another-destination, cursor-continued-under-another-source, cursor-of-another-type-uncoded ... | 119 | N/A | not measured | catches |
| tests/live/live_sabotage_ops.rs | 509 | 58 (58) | 0 | 56 | 0 | 2 | 0 | 0 | 1: foreign-lease-taken-before-expiry | 0 | N/A | not measured | catches |
| tests/live/live_schema_drift.rs | 678 | 20 (20) | 0 | 20 | 0 | 0 | 0 | 0 | 2: chunked-drift-gate-skipped, schema-baseline-before-refusal | 147 (live_mysql_schema_drift.rs) | N/A | not measured | catches |
| tests/live/live_session_state.rs | 413 | 10 (10) | 0 | 10 | 0 | 0 | 0 | 0 | 0 | 46 | N/A | not measured | live-only, not measured |
| tests/live/live_shape_drift.rs | 160 | 8 (8) | 0 | 7 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_shared_state_same_name.rs | 659 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 2 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_single_abort.rs | 76 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_skip_empty.rs | 280 | 11 (11) | 0 | 10 | 0 | 1 | 0 | 0 | 1: summary-skip-reason-dropped | 0 | N/A | not measured | catches |
| tests/live/live_snowflake_compact.rs | 444 | 12 (12) | 0 | 10 | 0 | 2 | 0 | 10 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_snowflake_load.rs | 344 | 10 (10) | 0 | 10 | 0 | 0 | 0 | 10 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_source_conformance.rs | 388 | 5 (5) | 0 | 4 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_source_parity_sweep.rs | 71 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_state_backend.rs | 376 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_state_backend_parity.rs | 241 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_state_clock.rs | 50 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_state_pooler.rs | 167 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_state_reset_live_run.rs | 961 | 29 (29) | 0 | 29 | 0 | 0 | 0 | 0 | 5: checkpoint-gone-at-completion, chunk-run-end-check-blind-to-removed-rows, reset-chunks-by-export-name ... | 0 | N/A | not measured | catches |
| tests/live/live_state_reset_partition.rs | 1142 | 64 (64) | 0 | 64 | 0 | 0 | 0 | 0 | 10: reset-under-a-live-run, state-inspect-accepts-a-label-the-state-does-not-hold, state-inspect-of-a-partition-shows-nothing ... | 0 | N/A | not measured | catches |
| tests/live/live_stated_guarantees.rs | 998 | 35 (33) | 2 | 27 | 0 | 6 | 0 | 0 | 2: cdc-run-start-marker, session-set-on-a-pooled-connection | 0 | N/A | not measured | catches |
| tests/live/live_stop_class.rs | 266 | 19 (19) | 0 | 17 | 0 | 2 | 0 | 0 | 2: stop-class, stop-class-number | 10 (live_config_knob_counts.rs) | N/A | not measured | catches |
| tests/live/live_temp_spill.rs | 88 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_three_cycles.rs | 974 | 72 (72) | 0 | 64 | 0 | 8 | 0 | 32 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_type_policy.rs | 479 | 9 (9) | 0 | 9 | 0 | 0 | 0 | 0 | 5: narrowing-override-reported-exact, oracle-interval-ns-truncated, oracle-number-infinity-delivered-finite ... | 0 | N/A | not measured | catches |
| tests/live/live_validate_source.rs | 183 | 12 (12) | 0 | 12 | 0 | 0 | 0 | 0 | 1: validate-source-readback-ignores-columns | 0 | N/A | not measured | catches |
| tests/live/live_value_refusal_text_remedy.rs | 327 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_value_refusal_text_remedy_cdc.rs | 427 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 4: cdc-leg-text-declaration, cdc-stream-text-declaration-admitted, cdc-uuid-text-one-spelling ... | 14 (check_override_wire_cdc.rs) | N/A | not measured | catches |
| tests/live/live_value_refusal_text_remedy_cursor.rs | 103 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 1: text-declared-temporal-cursor | 0 | N/A | not measured | catches |
| tests/live/live_value_refusal_text_remedy_load.rs | 222 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 2 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_wave_apply.rs | 365 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/live_zero_date_fidelity.rs | 171 | 5 (5) | 0 | 5 | 0 | 0 | 0 | 0 | 1: mysql-zero-date-column-claims-exact | 0 | N/A | not measured | catches |
| tests/live/oracle_sensitivity.rs | 391 | 12 (5) | 7 | 5 | 0 | 0 | 0 | 0 | 0 | 72 | N/A | not measured | unknown |
| tests/live/preflight_missing_table.rs | 49 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/preflight_target_fail_note.rs | 114 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/property_check_equals_run.rs | 2639 | 9 (1) | 8 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 23 lines in src/cli/dispatch.rs, src/pipeline/job.rs, src/pipeline/plan_cmd.rs |
| tests/live/property_no_debris_after_stop.rs | 1087 | 5 (5) | 0 | 4 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/quality_live.rs | 274 | 6 (6) | 0 | 6 | 0 | 0 | 0 | 0 | 0 | 114 | N/A | not measured | live-only, not measured |
| tests/live/roast_metric_validated_ordering.rs | 82 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 1: failed-validation-exits-zero | 0 | N/A | not measured | catches |
| tests/live/roast_mssql_decimal_scale.rs | 228 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 7 (live_type_golden.rs) | N/A | not measured | live-only, not measured |
| tests/live/roast_part_loss.rs | 357 | 7 (7) | 0 | 6 | 0 | 1 | 0 | 0 | 3: max-file-size-never-checked, parquet-writer-reports-no-bytes, row-lost-at-rotation | 0 | N/A | not measured | catches |
| tests/live/roast_pg_json_fidelity.rs | 156 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/roast_small_table_escape.rs | 123 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/roast_validate_exit.rs | 217 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/sec_exit_codes.rs | 200 | 5 (4) | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/property_refusal_names_true_cause.rs) |
| tests/live/sec_keyword_value_credentials.rs | 198 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/sec_mcp_tls.rs | 252 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/sec_preflight_sqli.rs | 171 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 70 | N/A | not measured | live-only, not measured |
| tests/live/sec_state_url_query_password.rs | 259 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 2: query-secret-percent-key-unmasked, state-url-query-password-unmasked | 0 | N/A | not measured | catches |
| tests/live/sec_terminal_inject.rs | 180 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/sec_tls_defaults.rs | 236 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live/seek_order_matrix.rs | 198 | 4 (4) | 0 | 4 | 0 | 0 | 0 | 0 | 1: seek-literal-typed-by-value | 0 | N/A | not measured | catches |
| tests/live/soak_spill.rs | 543 | 4 (4) | 0 | 3 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/live_differential.rs | 875 | 8 (8) | 0 | 1 | 0 | 7 | 0 | 0 | 0 | 134 | N/A | not measured | live-only, not measured |
| tests/live_type_golden.rs | 1547 | 13 (13) | 0 | 13 | 0 | 0 | 0 | 0 | 0 | 420 (helpers.rs) | N/A | not measured | live-only, not measured |
| tests/mcp_contract.rs | 197 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 47 | N/A | not measured | unique coverage 82 lines in src/mcp.rs |
| tests/offline/attestation_matrix_guard.rs | 281 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/audit_validate_warning_label.rs | 162 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/trust_artifacts_integration.rs, src/pipeline/validate_cmd.rs::tests, tests/offline/validate_cdc_union.rs) |
| tests/offline/batch_oracle_gate.rs | 426 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/cargo_manifest_chef.rs | 131 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/cdc_axis_matrix_guard.rs | 279 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/cdc_cli_claims_checkpoint.rs | 242 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 137 lines in src/source/cdc/mod.rs, src/cli/dispatch.rs, src/pipeline/cdc_job.rs |
| tests/offline/cdc_cli_surface_guard.rs | 281 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/cdc_evidence_matrix_guard.rs | 305 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/changelog_guard.rs | 33 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/chunking_matrix_guard.rs | 1995 | 20 (0) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/ci_gate_steps_guard.rs | 433 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/cli_contract.rs | 806 | 22 (0) | 22 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 378 lines in src/pipeline/parallel_children.rs, src/pipeline/run.rs, src/pipeline/aggregate.rs |
| tests/offline/cli_flag_coverage_guard.rs | 142 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/compatibility_doc_guard.rs | 246 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/compose_image_pins_guard.rs | 337 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/config_fuzz.rs | 67 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/config/tests/mod.rs, REST:not-in-any-row) |
| tests/offline/config_knob_counts.rs | 119 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, src/config/tests/mod.rs) |
| tests/offline/config_parse_errors.rs | 471 | 14 (0) | 14 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 3 lines in src/config/cdc.rs, src/config/mod.rs |
| tests/offline/config_secrets.rs | 268 | 8 (0) | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, src/config/tests/mod.rs) |
| tests/offline/connect_error_hints.rs | 43 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/tls_ca_file_sole_anchor.rs, tests/offline/keyword_value_credentials.rs, REST:not-in-any-row) |
| tests/offline/dead_upstream.rs | 87 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/destructive_delete_gate.rs | 204 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/error_code_ratchet.rs | 295 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 10 (silent_degrade_ratchet.rs) | N/A | not measured | unknown |
| tests/offline/error_sites_guard.rs | 34 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/examples_parse.rs | 38 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/config/tests/mod.rs, REST:not-in-any-row) |
| tests/offline/extension_seam.rs | 60 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/load/bigquery/tests.rs) |
| tests/offline/field_state_guard.rs | 119 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 13 (fix_cells_guard.rs) | N/A | not measured | unknown |
| tests/offline/fix_cells_guard.rs | 35 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 13 (field_state_guard.rs) | N/A | not measured | unknown |
| tests/offline/form_a_checksum_guard.rs | 115 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/format_fuzz.rs | 295 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, tests/format_golden.rs, src/format/csv.rs::tests) |
| tests/offline/guarantee_matrix_guard.rs | 430 | 9 (0) | 9 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/harness_env_hygiene_guard.rs | 463 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/harness_metrics_guard.rs | 487 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 12 (mutation_gate_priority_guard.rs) | N/A | not measured | unknown |
| tests/offline/init_snowflake_flags.rs | 105 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/keyword_value_credentials.rs, REST:not-in-any-row, tests/offline/property_refusal_names_true_cause.rs) |
| tests/offline/invariant_ratchets.rs | 489 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/jemalloc_decay_guard.rs | 48 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/trust_artifacts_integration.rs) |
| tests/offline/keyword_value_credentials.rs | 316 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 90 lines in src/pipeline/single.rs, src/preflight/mongo.rs, src/preflight/mssql.rs |
| tests/offline/known_red_guard.rs | 227 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/live_clickhouse_endpoint_guard.rs | 59 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/live_only_purity_gate.rs | 1011 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/live_service_ports_guard.rs | 328 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/live_shared_tmp_resolution.rs | 81 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/live_skip_policy_guard.rs | 595 | 8 (0) | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/load_allow_source_drift.rs | 91 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/load/reconcile.rs::tests) |
| tests/offline/memory_throttle_wiring.rs | 65 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/module_layer_guard.rs | 1190 | 13 (0) | 13 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/mongo_keyed_id_types_refusal.rs | 71 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 1: mongo-id-types-guard-skips-the-default-pk | 0 | N/A | not measured | catches |
| tests/offline/mssql_column_data_fixture_guard.rs | 196 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/mutation_gate_config.rs | 341 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/mutation_gate_priority_guard.rs | 406 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 12 (harness_metrics_guard.rs) | N/A | not measured | unknown |
| tests/offline/mysql_binlog_time_fraction.rs | 53 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/mysql_wire_type_fixture_guard.rs | 171 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/nextest_groups_guard.rs | 386 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/no_rust_seeder_guard.rs | 100 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/one_sanitizer_guard.rs | 82 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/oneshot_budget.rs | 105 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/offline/open_defects_guard.rs | 17 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 13 (field_state_guard.rs) | N/A | not measured | duplicates tests/offline/field_state_guard.rs |
| tests/offline/oracle_read_scope_guard.rs | 184 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/perf_matrix_guard.rs | 151 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/planner_fuzz.rs | 88 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, src/pipeline/chunked/math.rs::tests) |
| tests/offline/property_no_debris_after_stop.rs | 517 | 19 (0) | 19 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/property_no_secret_in_output.rs | 24 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/property_no_silent_null.rs | 63 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/property_no_silent_null_cloud_legs.rs | 72 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 199 lines in src/load/orchestrate.rs, src/load/pin.rs, src/load/bigquery/mod.rs |
| tests/offline/property_refusal_names_true_cause.rs | 2476 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 2: remote-plaintext-every-sink, state-copy-corrupt-source-read-as-empty | 0 | N/A | not measured | catches |
| tests/offline/rebaseline_remedy_one_home.rs | 64 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 10 (renderer_locality_guard.rs) | N/A | not measured | unknown |
| tests/offline/redaction_invariant.rs | 377 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 2 lines in src/pipeline/run.rs |
| tests/offline/release_gate_matrix_guard.rs | 483 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/release_oracle_entrypoint_guard.rs | 485 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/renderer_locality_guard.rs | 459 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 11 (rebaseline_remedy_one_home.rs) | N/A | not measured | unknown |
| tests/offline/resource_smoke.rs | 38 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/offline/retry_integration.rs | 246 | 12 (0) | 12 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (src/error/retry.rs::tests) |
| tests/offline/rig_adoption_guard.rs | 121 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/rig_oracle_ratchet.rs | 374 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 10 (rebaseline_remedy_one_home.rs) | N/A | not measured | unknown |
| tests/offline/run_summary_contract.rs | 172 | 8 (0) | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, src/pipeline/job.rs::tests) |
| tests/offline/runner_frame_gate.rs | 497 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/scenario_artifact_matrix_guard.rs | 259 | 6 (0) | 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/scheduler_contract.rs | 1187 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (tests/offline/property_refusal_names_true_cause.rs, tests/offline/keyword_value_credentials.rs, REST:not-in-any-row) |
| tests/offline/schema_drift.rs | 66 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/offline/schema_evolution.rs | 314 | 16 (0) | 16 | 0 | 0 | 0 | 0 | 0 | 0 | 58 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/offline/seam_bypass_guard.rs | 738 | 12 (0) | 12 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/secret_expose_ratchet.rs | 118 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/seek_order_matrix.rs | 81 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/silent_degrade_ratchet.rs | 60 | 1 (0) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 10 (error_code_ratchet.rs) | N/A | not measured | unknown |
| tests/offline/site_ledger.rs | 199 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/skip_is_not_a_pass_guard.rs | 542 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/slot_guard_order_guard.rs | 93 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/sprawl_ratchets.rs | 534 | 11 (0) | 11 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/stand_registry_guard.rs | 178 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/state_compat.rs | 241 | 8 (0) | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 39 | N/A | not measured | duplicates by coverage (tests/recovery.rs, REST:not-in-any-row, src/state/migrations.rs::tests) |
| tests/offline/state_reset_family.rs | 356 | 9 (0) | 9 | 0 | 0 | 0 | 0 | 0 | 6: reset-under-a-live-run, state-inspect-accepts-a-label-the-state-does-not-hold, state-inspect-of-a-partition-shows-nothing ... | 40 | N/A | not measured | catches |
| tests/offline/test_checks_guard.rs | 36 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/offline/time_window.rs | 58 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row) |
| tests/offline/tls_ca_file_sole_anchor.rs | 462 | 15 (0) | 15 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 13 lines in src/source/mssql/mod.rs, src/connect/tls.rs, src/error/retry.rs |
| tests/offline/trust_artifacts_integration.rs | 2741 | 79 (0) | 79 | 0 | 0 | 0 | 0 | 0 | 0 | 28 (mod.rs) | N/A | not measured | unique coverage 48 lines in src/pipeline/report.rs, src/pipeline/job.rs, src/pipeline/summary.rs |
| tests/offline/type_capability_matrix_guard.rs | 1513 | 34 (0) | 34 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 9 lines in src/types/target.rs |
| tests/offline/validate_cdc_union.rs | 189 | 2 (0) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 8 lines in src/pipeline/validate_manifest.rs, src/pipeline/validate_cmd.rs |
| tests/offline/validate_historical.rs | 249 | 4 (0) | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 2 lines in src/pipeline/validate_cmd.rs |
| tests/offline/validate_recorded_delivery.rs | 321 | 11 (0) | 11 | 0 | 0 | 0 | 0 | 0 | 1: validate-reads-a-lost-delivery-as-never-delivered | 24 | N/A | not measured | catches |
| tests/offline/validate_regression.rs | 225 | 14 (0) | 14 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, tests/offline/format_fuzz.rs) |
| tests/offline/workflow_stack_guard.rs | 255 | 7 (0) | 7 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/oracle_fixture_matrix.rs | 252 | 21 (14) | 7 | 0 | 0 | 0 | 14 | 0 | 0 | 24 | N/A | not measured | unknown; partial: 14 test(s) outside nightly (see table below) |
| tests/parquet_bytes_golden.rs | 261 | 3 (1) | 2 | 1 | 0 | 0 | 0 | 0 | 1: parquet-writer-bytes-move-from-release | 0 | N/A | not measured | catches |
| tests/recovery.rs | 446 | 10 (0) | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 1 lines in src/state/checkpoint.rs |
| tests/s3_named_profile.rs | 426 | 16 (0) | 16 | 0 | 0 | 0 | 0 | 0 | 1: named-profile-falls-back | 33 | N/A | not measured | catches |
| tests/suite_completeness.rs | 118 | 3 (0) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/type_roundtrip/all_types_oracle.rs | 259 | 5 (0) | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | unique coverage 9 lines in src/types/target.rs |
| tests/type_roundtrip/bigquery_load.rs | 739 | 4 (4) | 0 | 0 | 0 | 4 | 0 | 0 | 0 | 28 (mod.rs) | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/checksum_guard.rs | 129 | 3 (3) | 0 | 3 | 0 | 0 | 0 | 0 | 0 | 58 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/clickhouse_load.rs | 399 | 6 (3) | 3 | 0 | 0 | 3 | 0 | 0 | 0 | 0 | N/A | not measured | unknown |
| tests/type_roundtrip/compression_matrix.rs | 90 | 1 (1) | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/contract.rs | 177 | 8 (0) | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | duplicates by coverage (REST:not-in-any-row, src/types/mapping.rs::tests) |
| tests/type_roundtrip/csv_load.rs | 109 | 1 (1) | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/duckdb_load.rs | 600 | 6 (6) | 0 | 3 | 0 | 3 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/mysql_csv_roundtrip.rs | 50 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/mysql_decimal_auto_resolve.rs | 76 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/mysql_edge_cases.rs | 290 | 5 (5) | 0 | 0 | 0 | 5 | 0 | 0 | 0 | 138 (pg_edge_cases.rs) | N/A | not measured | duplicates tests/type_roundtrip/pg_edge_cases.rs |
| tests/type_roundtrip/mysql_parquet_roundtrip.rs | 27 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/mysql_uint64_decimal_override.rs | 107 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/parquet_metadata.rs | 246 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/parquet_schema.rs | 289 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/pg_edge_cases.rs | 434 | 8 (8) | 0 | 0 | 0 | 8 | 0 | 0 | 0 | 110 (mysql_edge_cases.rs) | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/pg_uuid_string_override.rs | 93 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/postgres_csv_roundtrip.rs | 102 | 2 (2) | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/postgres_parquet_roundtrip.rs | 30 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/property.rs | 151 | 1 (1) | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/pyarrow_load.rs | 304 | 2 (2) | 0 | 0 | 0 | 2 | 0 | 0 | 0 | 0 | N/A | not measured | live-only, not measured |
| tests/type_roundtrip/snowflake_load.rs | 420 | 2 (2) | 0 | 0 | 0 | 2 | 0 | 2 | 0 | 28 (mod.rs) | N/A | not measured | live-only, not measured |

Verdict counts over tests/ files with at least one test: unknown 245, catches 104, duplicates 9.

### Tests outside both nightly filters (ignored, absent from the full-suite junit, matched by an E2E `--skip`)

| Binary | Test | Where it can run |
|---|---|---|
| live_suite | `check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run` | Nightly Gate part `open-defects` (nightly-gate.yml:28 -> `make open-defects`, Makefile:384); no junit read here |
| live_suite | `live_audit_suspects::a_cdc_export_altered_between_runs_loads_into_bigquery_or_refuses_by_column` | **no lane**: no hit outside tests/ |
| live_suite | `live_audit_suspects::cleanup_source_never_deletes_parts_an_extract_committed_during_the_load` | **no lane**: no hit outside tests/ |
| live_suite | `live_audit_suspects::compact_after_a_source_alter_carries_the_new_column_into_the_base` | **no lane**: no hit outside tests/ |
| live_suite | `live_cdc::a_pg_failover_to_the_standby_with_a_checkpoint_is_refused_not_resumed_on_a_new_slot` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc::a_pg_failover_to_the_standby_without_a_checkpoint_loses_the_rows_written_during_the_switch` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream` | Nightly Gate part `open-defects` (nightly-gate.yml:28 -> `make open-defects`, Makefile:384); no junit read here |
| live_suite | `live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream` | Nightly Gate part `open-defects` (nightly-gate.yml:28 -> `make open-defects`, Makefile:384); no junit read here |
| live_suite | `live_cdc::pg_cdc_follows_a_failover_to_the_standby` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc::pg_cdc_streams_changes_from_a_standby_in_continuous_mode` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc::roast_pg_cdc_bounded_on_a_standby_fails_loud` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc_mssql::mssql_cdc_reads_changes_from_a_readable_secondary` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc_mssql::mssql_checkpoint_follows_a_failover_to_the_secondary` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc_mssql::mssql_checkpoint_from_another_database_is_refused` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| live_suite | `live_cdc_oracledb::open_defect_an_oracle_julian_date_declared_text_is_delivered_by_the_stream_as_batch_delivers_it` | Nightly Gate part `open-defects` (nightly-gate.yml:28 -> `make open-defects`, Makefile:384); no junit read here |
| live_suite | `live_config_paths::url_file_follows_the_config_oracle` | Nightly Recall only, as a seed cell (dev/seeded/seeds.yaml) |
| live_suite | `live_config_paths::url_file_resolved_as_before_oracle` | **no lane**: only hit is the nightly-live.yml exclusion |
| live_suite | `live_content_load::pg_full_content_export_max_pressure` | **no lane**: only hit is the nightly-live.yml exclusion |
| live_suite | `live_mode_transition::range_chunk_shared_name_another_source_oracle` | **no lane**: only hit is the nightly-live.yml exclusion |
| live_suite | `live_mssql_variant::a_read_blocked_longer_than_thirty_seconds_still_completes` | **no lane**: only hit is the nightly-live.yml exclusion |
| live_suite | `live_operator_contract::a_bounded_cdc_run_refused_on_a_standby_leaves_nothing_and_its_remedy_runs_postgres` | Nightly Recall only, as a seed cell (dev/seeded/seeds.yaml) |
| live_suite | `live_operator_contract::doctor_is_not_green_where_the_cdc_run_refuses_a_replica_that_does_not_relog_mysql` | Nightly Recall only, as a seed cell (dev/seeded/seeds.yaml) |
| live_suite | `live_operator_contract::the_config_init_writes_runs_cdc_on_a_standby_postgres` | Nightly Recall only, as a seed cell (dev/seeded/seeds.yaml) |
| live_suite | `live_oracle::a_non_unicode_database_round_trips_character_types_byte_exact` | **no lane**: no hit outside tests/ |
| live_suite | `live_partition_cloud::open_defect_gcs_anonymous_partition_names` | Nightly Gate part `open-defects` (nightly-gate.yml:28 -> `make open-defects`, Makefile:384); no junit read here |
| live_suite | `live_rig_seams::an_initial_snapshot_stream_runs_continuously_from_a_standby` | devbox release gate only (named in dev/release_oracle/scenarios.py); result not readable here |
| oracle_fixture_matrix | `warehouse_cell_cdc_backfill_snapshot_mongo` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_cdc_backfill_snapshot_mssql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_cdc_backfill_snapshot_mysql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_cdc_backfill_snapshot_pg` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_heavy_content_batch_pg` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_heavy_content_cdc_mysql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_heavy_content_cdc_pg` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_incremental_dedup_mysql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_mongo_cdc_delete_flag` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_smoke_batch_mongo` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_smoke_batch_mysql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_smoke_batch_pg_snowflake` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_smoke_cdc_mysql` | **no lane**: no hit outside tests/ |
| oracle_fixture_matrix | `warehouse_cell_smoke_cdc_pg` | **no lane**: no hit outside tests/ |


Of these 40, 22 have no lane at all (no workflow, gate, recall or Make target runs them by name; `git grep -lw <fn> -- dev .github Makefile`). Only the manual catch-all `make live` (Makefile:124, `cargo nextest run --run-ignored all`) would reach them.

### src unit-test modules over 300 lines

All run on every PR (non-ignored, `ci.yml:1254`) and in the mutation lanes (`ci.yml:514`). Seeds = `lib:` cells of `dev/seeded/seeds.yaml` whose `fn` lives in the module body (all those seeds CAUGHT in recall 47689691615).

| Module | Lines | Tests (ign) | Seeds caught | Missed mutants in file (baseline) | Coverage | Verdict |
|---|---:|---:|---|---:|---|---|
| src/source/postgres/cdc.rs::tests | 4437 | 109 (24) | 24: ack-past-unwritten, cdc-array-text-parsed-as-list, cdc-bit-literal-delivered-as-server-text ... | 39 | not measured | catches |
| src/pipeline/cdc/sink.rs::tests | 3679 | 66 (0) | 8: cdc-bool-cell-any-nonzero-true, cdc-hot-added-column-dropped, cdc-roll-checkpoints-its-trigger ... | 1 | not measured | catches |
| src/init/yaml_scaffold.rs::tests | 2851 | 66 (0) | 4: init-cdc-checkpoint-shared-by-name, init-cdc-shares-batch-name, init-column-key-unquoted ... | 0 | not measured | catches |
| src/source/mysql/cdc.rs::tests | 2597 | 76 (4) | 9: cdc-drop-database-not-refused, cdc-no-policy-name-compare-ignores-the-fold, cdc-partition-data-change-not-refused ... | 20 | not measured | catches |
| src/load/orchestrate.rs::load_ledger_tests | 2547 | 56 (0) | 11: bigquery-null-array-loads-as-empty, bq-load-skips-range-guard, cdc-load-reports-the-stream-leg-only ... | 0 | not measured | catches |
| src/load/mod.rs::tests | 2521 | 66 (0) | 5: check-leaves-warehouse-target-unprobed, check-reads-denied-as-missing, cleanup-removes-a-pointer-that-changed-hands ... | 0 | not measured | catches |
| src/state/cursor.rs::tests | 2342 | 81 (0) | 12: accepted-edit-not-recorded, cursor-continued-into-another-destination, cursor-continued-under-another-source ... | 0 | not measured | catches |
| src/init/mod.rs::tests | 2341 | 91 (0) | 1: keyset-key-init-mirror | 5 | not measured | catches |
| src/load/plan.rs::tests | 2336 | 52 (0) | 5: delta-run-loaded-as-overwrite, load-block-missing-uncoded, load-spec-read-under-an-unresolved-source ... | 0 | not measured | catches |
| src/pipeline/job.rs::tests | 2329 | 70 (0) | 7: check-run-refusal-split, failed-validation-advances-cursor, keyset-anchor-kept-without-a-part ... | 0 | not measured | catches |
| src/plan/build.rs::tests | 2273 | 60 (0) | 8: chunked-shape-validated-only-past-one-chunk, chunked-stale-estimate-trusted, keyset-key-composite-ignores-the-catalog-fact ... | 3 | not measured | catches |
| src/pipeline/sink/tests.rs | 1939 | 74 (0) | 0 | 0 | not measured | unique coverage 153 lines in src/pipeline/sink/mod.rs, src/types/override_type.rs, src/tuning/profile.rs |
| src/source/cdc/value.rs::tests | 1892 | 58 (0) | 15: cdc-bool-cell-any-nonzero-true, cdc-mysql-spatial-cell-unconverted, cdc-ns-out-of-range-uncoded ... | 50 | not measured | catches |
| src/load/bigquery/tests.rs | 1883 | 65 (4) | 3: bigquery-transient-job-error-final, destination-credential-read-by-one-leg, token-endpoint-transient-final | 0 | not measured | catches |
| src/config/tests/validation.rs | 1873 | 74 (0) | 3: plaintext-gate-decides-by-text, remote-plaintext-every-sink, snowflake-cdc-base-without-baseline-accepted | 0 | not measured | catches |
| src/pipeline/validate_manifest.rs::tests | 1656 | 45 (0) | 4: marker-without-manifest-read-as-legacy, store-error-detail-unmasked, unmeetable-content-verify-runs ... | 18 | not measured | catches |
| src/source/mysql/arrow_convert.rs::roast_mysql_bit_decode_tests | 1633 | 25 (0) | 9: decimal-float8-override-rounded, mysql-bit64-signed-delivery, mysql-checksum-flag-any-nonzero ... | 142 | not measured | catches |
| src/load/orchestrate.rs::live_only_decisions | 1628 | 56 (0) | 2: gc-and-cleanup-spare-unlisted-cdc-run, state-prefix-match-reads-text-as-pattern | 0 | not measured | catches |
| src/config/tests/mod.rs | 1612 | 235 (0) | 0 | 0 | not measured | unique coverage 54 lines in src/config/mod.rs, src/config/export.rs, src/config/destination_credential.rs |
| src/load/reconcile.rs::tests | 1603 | 72 (1) | 1: nested-cdc-runs-loaded-by-batch | 0 | not measured | catches |
| src/pipeline/cli.rs::tests | 1580 | 61 (0) | 12: reset-chunks-by-export-name, reset-chunks-respelled-source-kept, reset-clears-another-source ... | 0 | not measured | catches |
| src/pipeline/keyset.rs::tests | 1566 | 48 (0) | 9: keyset-mssql-uuid-gets-an-axis, keyset-recut-quits-early, keyset-refine-span-never-splits ... | 6 | not measured | catches |
| src/pipeline/chunked/resume_m8.rs::tests | 1523 | 26 (0) | 4: resume-leaves-a-re-read-chunks-part-in-the-prefix, resume-trusts-a-completion-without-a-part, resume-trusts-a-declared-part-without-a-file-log-row ... | 2 | not measured | catches |
| src/state/migrations.rs::tests | 1519 | 35 (0) | 3: migration-beside-a-live-lease, migration-without-a-way-back, pg-migration-not-idempotent | 0 | not measured | catches |
| src/types/override_table.rs::tests | 1500 | 50 (0) | 5: json-override-over-xml-read, json-override-skips-bytes-routing, json-override-text-remedy-ignores-cdc-leg ... | 0 | not measured | catches |
| src/load/clickhouse.rs::tests | 1467 | 38 (3) | 7: ch-date-footer-guard-skips-dates, clickhouse-cdc-null-array-names-a-query, clickhouse-null-array-loads-as-empty ... | 0 | not measured | catches |
| src/pipeline/run.rs::pool_harm_tests | 1449 | 14 (0) | 0 | 0 | not measured | unique coverage 104 lines in src/pipeline/run.rs |
| src/preflight/mod.rs::tests | 1407 | 112 (0) | 2: check-describes-the-config-not-the-plan, load-refusal-not-journaled | 0 | not measured | catches |
| src/source/cdc/mod.rs::tests | 1382 | 30 (0) | 6: cdc-stdout-partial-before-image, cdc-stdout-partial-image, cdc-stream-text-declaration-admitted ... | 0 | not measured | catches |
| src/preflight/type_report.rs::tests | 1320 | 53 (0) | 3: decimal-float8-override-reported-exact, load-key-check-skips-cdc, narrowing-override-reported-exact | 0 | not measured | catches |
| src/load/snowflake.rs::tests | 1309 | 41 (2) | 8: snowflake-add-column-per-column-keyword, snowflake-baseline-flag-left-null, snowflake-binary-column-not-cast ... | 0 | not measured | catches |
| src/types/target.rs::tests | 1290 | 53 (0) | 2: bq-ns-zoned-timestamp-int64, snowflake-decimal-scale-past-37-built | 11 | not measured | catches |
| src/load/bq_rest.rs::tests | 1274 | 47 (0) | 3: bigquery-transient-job-error-final, remote-plaintext-every-sink, transient-warehouse-code-exits-by-text | 0 | not measured | catches |
| src/pipeline/validate_cmd.rs::tests | 1196 | 37 (0) | 0 | 8 | not measured | unique coverage 328 lines in src/pipeline/validate_cmd.rs, src/source/mysql/mod.rs, src/pipeline/validate_source.rs |
| src/pipeline/finalize.rs::tests | 1178 | 34 (0) | 2: failed-run-remarks-the-prefix-before-a-write, success-marker-precedes-validate-verdict | 19 | not measured | catches |
| src/preflight/analysis.rs::tests | 1118 | 75 (0) | 0 | 0 | not measured | unique coverage 301 lines in src/preflight/analysis.rs, src/state/run_status_store.rs, src/config/export.rs |
| src/pipeline/cdc_job.rs::tests | 1074 | 45 (0) | 3: cdc-lost-file-anchor-reanchors, check-skips-cdc-baseline-leg, unmeetable-content-verify-runs | 0 | not measured | catches |
| src/pipeline/planning.rs::tests | 1066 | 24 (0) | 3: check-run-refusal-split, check-skips-stored-progress, check-unreachable-override-admitted | 0 | not measured | catches |
| src/source/value_checksum.rs::tests | 1029 | 24 (0) | 1: manifest-census-reads-unfiltered | 0 | not measured | catches |
| src/pipeline/split.rs::tests | 1025 | 28 (0) | 6: ceased-split-units-left-running, manifest-census-reads-unfiltered, split-key-is-a-constant ... | 0 | not measured | catches |
| src/source/postgres/pgoutput.rs::tests | 1016 | 19 (0) | 0 | 0 | not measured | unique coverage 310 lines in src/source/postgres/pgoutput.rs, src/source/postgres/arrow_convert.rs, src/source/cdc/mod.rs |
| src/sql.rs::tests | 966 | 38 (0) | 3: aliased-projection-read-as-table, projection-scan-cut-mid-character, query-prefix-cut-mid-character | 0 | not measured | catches |
| src/pipeline/plan_cmd.rs::tests | 943 | 33 (0) | 0 | 42 | not measured | unique coverage 255 lines in src/pipeline/plan_cmd.rs, src/pipeline/pool.rs, src/pipeline/planning.rs |
| src/load/partition_budget.rs::tests | 932 | 25 (0) | 1: ch-date-footer-guard-skips-dates | 0 | not measured | catches |
| src/pipeline/chunked/mod.rs::tests | 855 | 28 (0) | 6: forced-resume-refused-as-nothing-to-continue, live-run-refusal-without-a-code, resume-accepts-overlapping-windows ... | 23 | not measured | catches |
| src/enrich.rs::tests | 853 | 27 (0) | 0 | 0 | not measured | unique coverage 57 lines in src/enrich.rs, src/config/export.rs |
| src/error/retry.rs::tests | 839 | 39 (0) | 3: connection-cut-mid-row-not-retried, missing-container-retried-as-timeout, stop-class-number | 0 | not measured | catches |
| src/source/mssql/arrow_convert.rs::tests | 832 | 30 (0) | 4: fine-timestamp-lands-at-microseconds, mssql-clr-udt-unlabelled, mssql-sql-variant-unlabelled ... | 107 | not measured | catches |
| src/pipeline/commit.rs::tests | 830 | 21 (0) | 0 | 0 | not measured | unique coverage 39 lines in src/pipeline/commit.rs, src/pipeline/summary.rs, src/pipeline/manifest_writer.rs |
| src/source/query.rs::tests | 822 | 35 (0) | 1: seek-literal-typed-by-value | 0 | not measured | catches |
| src/gcp_auth.rs::tests | 789 | 34 (0) | 0 | 0 | not measured | unique coverage 36 lines in src/gcp_auth.rs |
| src/tuning/adaptive.rs::tests | 789 | 33 (0) | 0 | 0 | not measured | unique coverage 26 lines in src/tuning/adaptive.rs |
| src/preflight/doctor.rs::tests | 787 | 38 (0) | 1: doctor-probe-fixed-temp-path | 0 | not measured | catches |
| src/source/oracle/cdc.rs::tests | 777 | 35 (0) | 3: oracle-cdc-log-gap-uncoded, oracle-cdc-number-infinity-uncoded, oracle-cdc-timestamp-fraction-truncated | 0 | not measured | catches |
| src/pipeline/summary.rs::tests | 775 | 28 (0) | 0 | 45 | not measured | unique coverage 108 lines in src/pipeline/summary.rs |
| src/load/cdc.rs::compact_tests | 770 | 12 (0) | 0 | 0 | not measured | unique coverage 185 lines in src/load/cdc.rs |
| src/pipeline/aggregate.rs::tests | 765 | 28 (0) | 2: cdc-entry-without-snapshot-legs, child-entry-by-name-on-shared-state | 0 | not measured | catches |
| src/pipeline/apply_cmd.rs::tests | 723 | 17 (0) | 4: already-applied-answer-text-only, applied-plan-replayed, incremental-plan-replay-answered ... | 6 | not measured | catches |
| src/config/source.rs::tests | 719 | 41 (0) | 3: source-key-as-spelled, source-key-keyword-password-at, url-authority-at-in-query | 0 | not measured | catches |
| src/pipeline/run.rs::run_tail_tests | 703 | 16 (0) | 0 | 0 | not measured | unique coverage 28 lines in src/state/metrics.rs, src/pipeline/run.rs, src/pipeline/aggregate.rs |
| src/pipeline/manifest_writer.rs::tests | 691 | 29 (0) | 0 | 0 | not measured | duplicates by coverage (src/pipeline/finalize.rs::tests, REST:not-in-any-row, tests/offline/trust_artifacts_integration.rs) |
| src/pipeline/chunked/detect.rs::tests | 684 | 36 (0) | 0 | 19 | not measured | unique coverage 132 lines in src/pipeline/chunked/detect.rs |
| src/manifest/census.rs::tests | 655 | 17 (0) | 0 | 0 | not measured | unique coverage 13 lines in src/manifest/census.rs |
| src/source/mssql/cdc.rs::tests | 638 | 20 (1) | 3: cdc-legacy-lob-delete-null, mssql-row-image-counts-columns, position-below-log-start-moved-up | 97 | not measured | catches |
| src/source/cdc/partition_guard.rs::tests | 635 | 16 (0) | 1: absent-old-cell-read-as-moved-key | 0 | not measured | catches |
| src/state/run_status_store.rs::tests | 630 | 22 (0) | 1: state-prefix-match-reads-text-as-pattern | 0 | not measured | catches |
| src/source/mysql/arrow_convert/common_kind_tests.rs | 629 | 6 (0) | 0 | 0 | not measured | unique coverage 1 lines in src/types/kind_doc.rs |
| src/plan/validate.rs::tests | 629 | 33 (0) | 0 | 0 | not measured | unique coverage 35 lines in src/plan/validate.rs |
| src/source/oracle/arrow_convert.rs::tests | 624 | 24 (0) | 7: keyset-key-oracle-inexact-number-admitted, keyset-key-type-unchecked, load-key-landed-type-not-admitted ... | 0 | not measured | catches |
| src/config/mod.rs::audit_unquoted_template_brace | 612 | 10 (0) | 1: plaintext-gate-decides-by-text | 0 | not measured | catches |
| src/pipeline/sink/cursor.rs::tests | 592 | 26 (0) | 4: keyset-far-year-seek-literal, keyset-key-refuses-what-main-paged-correctly, keyset-key-type-unchecked ... | 0 | not measured | catches |
| src/pipeline/repair_cmd.rs::tests | 588 | 16 (0) | 1: repair-rewrites-chunks-beside-a-live-run | 20 | not measured | catches |
| src/source/cdc/mod.rs::mod_decisions | 587 | 14 (0) | 1: narrowing-override-reported-exact | 0 | not measured | catches |
| src/cli/args.rs::tests | 576 | 27 (0) | 0 | 0 | not measured | duplicates by coverage (REST:not-in-any-row) |
| src/destination/local.rs::tests | 575 | 31 (0) | 0 | 4 | not measured | unique coverage 11 lines in src/destination/local.rs |
| src/load/snowflake_rest.rs::tests | 568 | 22 (0) | 1: snowflake-retry-read-from-answer-text | 0 | not measured | catches |
| src/state/checkpoint.rs::tests | 549 | 19 (0) | 7: checkpoint-gone-at-completion, chunk-run-end-check-blind-to-removed-rows, sqlite-chunk-claim-takes-no-turn ... | 0 | not measured | catches |
| src/config/cdc.rs::tests | 519 | 13 (0) | 0 | 0 | not measured | unique coverage 63 lines in src/config/cdc.rs |
| src/state/load_spec_store.rs::tests | 502 | 14 (0) | 1: load-spec-last-writer-of-one-name | 0 | not measured | catches |
| src/preflight/cdc_health.rs::tests | 498 | 21 (0) | 0 | 0 | not measured | unique coverage 288 lines in src/preflight/cdc_health.rs |
| src/destination/azure.rs::tests | 493 | 28 (0) | 0 | 0 | not measured | unique coverage 57 lines in src/destination/azure.rs |
| src/pipeline/chunked/math.rs::tests | 492 | 34 (0) | 1: resume-plans-no-hole-in-stored-windows | 0 | not measured | catches |
| src/pipeline/schema_drift.rs::tests | 490 | 14 (0) | 5: batch-absent-column-adopted, cdc-spatial-new-column-adopted, schema-baseline-before-refusal ... | 0 | not measured | catches |
| src/destination/cloud.rs::tests | 490 | 17 (0) | 1: missing-bucket-read-as-no-manifest | 14 | not measured | catches |
| src/format/csv.rs::tests | 484 | 34 (0) | 1: csv-empty-value-written-bare | 0 | not measured | catches |
| src/source/cdc/spill.rs::tests | 483 | 19 (0) | 0 | 0 | not measured | unique coverage 39 lines in src/source/cdc/spill.rs |
| src/error.rs::tests | 481 | 25 (0) | 3: busy-stop-not-retryable, check-values-unread-unsaid, stop-class | 0 | not measured | catches |
| src/pipeline/single.rs::tests | 474 | 19 (0) | 0 | 28 | not measured | unique coverage 172 lines in src/pipeline/single.rs, src/pipeline/sink/pipelined.rs, src/pipeline/finalize.rs |
| src/pipeline/pool.rs::prediction_tests | 473 | 10 (0) | 0 | 0 | not measured | unique coverage 124 lines in src/pipeline/pool.rs |
| src/source/oracle/arrow_convert/common_kind_tests.rs | 464 | 8 (0) | 0 | 0 | not measured | duplicates by coverage (REST:not-in-any-row) |
| src/plan/artifact.rs::tests | 457 | 26 (0) | 0 | 0 | not measured | unique coverage 25 lines in src/plan/artifact.rs |
| src/notify.rs::tests | 443 | 23 (0) | 1: remote-plaintext-every-sink | 0 | not measured | catches |
| src/pipeline/cdc_release.rs::tests | 434 | 15 (0) | 2: cdc-first-run-probe-opens-its-own-connection, cdc-first-run-refusal-keeps-anchor | 0 | not measured | catches |
| src/gcp_auth.rs::token_endpoint_tests | 430 | 19 (0) | 3: token-endpoint-transient-final, token-grant-asked-again-by-opendal-retries, token-loader-stop-lost-in-opendal | 0 | not measured | catches |
| src/preflight/postgres.rs::tests | 417 | 34 (0) | 0 | 0 | not measured | unique coverage 88 lines in src/preflight/postgres.rs |
| src/source/mssql/mod.rs::tests | 412 | 22 (0) | 5: mssql-doctor-reads-an-unreadable-instance-as-unscanned, mssql-doctor-reads-an-unscanned-instance-as-missing, mssql-scalar-text-debug-dump ... | 92 | not measured | catches |
| src/workers.rs::tests | 410 | 12 (0) | 0 | 0 | not measured | unique coverage 12 lines in src/workers.rs |
| src/pipeline/governor.rs::tests | 410 | 10 (0) | 0 | 0 | not measured | unique coverage 63 lines in src/pipeline/governor.rs, src/tuning/adaptive.rs |
| src/source/mongo/mod.rs::tests | 402 | 21 (0) | 0 | 51 | not measured | unique coverage 58 lines in src/source/mongo/mod.rs |
| src/config/export.rs::tests | 397 | 29 (0) | 0 | 0 | not measured | unique coverage 16 lines in src/config/export.rs |
| src/config/tests/codes.rs | 395 | 21 (0) | 1: snowflake-connection-line-ignored-at-config-load | 0 | not measured | catches |
| src/pipeline/parallel_children.rs::foreign_counter_tests | 395 | 3 (0) | 0 | 0 | not measured | duplicates by coverage (tests/offline/cli_contract.rs) |
| src/plan/load_settings.rs::tests | 387 | 10 (0) | 2: delta-run-loaded-as-overwrite, snowflake-base-buffer-not-the-default | 0 | not measured | catches |
| src/types/decimal.rs::tests | 386 | 27 (0) | 1: integer-text-cut-to-leading-digits | 0 | not measured | catches |
| src/source/oracle/mod.rs::tests | 385 | 23 (0) | 3: keyset-far-year-seek-literal, keyset-key-oracle-inexact-number-admitted, url-part-read-raw | 0 | not measured | catches |
| src/source/mongo/cdc.rs::tests | 385 | 16 (0) | 4: mongo-cdc-bound-wait-has-no-ceiling, mongo-cdc-sharded-drain-stops-at-the-bound-tick, mongo-cdc-stops-before-the-open-time-bound ... | 14 | not measured | catches |
| src/source/cdc/spill.rs::frame_tests | 382 | 6 (0) | 0 | 0 | not measured | unique coverage 82 lines in src/source/cdc/spill.rs |
| src/pipeline/fan_in.rs::tests | 374 | 14 (0) | 1: worker-error-loses-its-class | 0 | not measured | catches |
| src/source/mysql/folded_name.rs::tests | 362 | 16 (0) | 1: cdc-policy-non-ascii-unit-stands-for-any-letter | 0 | not measured | catches |
| src/types/mapping.rs::tests | 360 | 19 (0) | 1: interval-text-without-its-label | 0 | not measured | catches |
| src/plan/inputs.rs::tests | 356 | 16 (0) | 0 | 0 | not measured | unique coverage 62 lines in src/plan/inputs.rs |
| src/pipeline/load_spec.rs::tests | 356 | 6 (0) | 0 | 0 | not measured | unique coverage 105 lines in src/pipeline/load_spec.rs, src/state/load_spec_store.rs |
| src/load/cdc.rs::tests | 352 | 16 (0) | 1: mongo-warehouse-order-by-token | 0 | not measured | catches |
| src/config/load.rs::tests | 351 | 10 (0) | 0 | 0 | not measured | unique coverage 39 lines in src/config/load.rs |
| src/pipeline/parent_ui.rs::tests | 349 | 23 (0) | 0 | 0 | not measured | unique coverage 79 lines in src/pipeline/parent_ui.rs |
| src/manifest.rs::tests | 343 | 22 (0) | 0 | 1 | not measured | duplicates by coverage (tests/offline/trust_artifacts_integration.rs, src/pipeline/validate_cmd.rs::tests, src/load/orchestrate.rs::load_ledger_tests) |
| src/quality.rs::tests | 342 | 15 (0) | 1: empty-page-fails-quality | 0 | not measured | catches |
| src/plan/cursor_admission.rs::tests | 340 | 17 (0) | 0 | 0 | not measured | unique coverage 93 lines in src/plan/cursor_admission.rs, src/plan/test_support.rs |
| src/config/tests/secops.rs | 323 | 14 (0) | 0 | 0 | not measured | duplicates by coverage (src/config/tests/mod.rs) |
| src/source/cdc/order.rs::tests | 323 | 17 (0) | 1: mongo-warehouse-order-by-token | 0 | not measured | catches |
| src/pipeline/reconcile_cmd.rs::tests | 314 | 14 (0) | 1: repair-under-a-changed-chunk-plan | 12 | not measured | catches |
| src/load/result.rs::tests | 309 | 8 (0) | 0 | 0 | not measured | unique coverage 7 lines in src/load/result.rs |
| src/pipeline/mod.rs::tests | 309 | 15 (0) | 0 | 0 | not measured | duplicates by coverage (REST:not-in-any-row, tests/offline/mongo_keyed_id_types_refusal.rs, src/pipeline/apply_cmd.rs::tests) |
| src/source/cdc/tx_buffer.rs::tests | 301 | 11 (0) | 0 | 0 | not measured | unique coverage 64 lines in src/source/cdc/tx_buffer.rs |

src modules over 300 lines: 124 (118,225 lines); verdicts: catches 78, unknown 46.

## T0c Dead code in dev/

Method: `reach.py` builds a fixpoint over every tracked file under dev/ from these roots: Makefile, .github/**, .githooks/*, pyproject.toml, docker-compose.yaml, Dockerfile, build.rs, .config/nextest.toml, .cargo/mutants.toml, dev/pytools/pr_ready.py, scripts/**, tests/**/*.rs, src/**/*.rs. A file is reached when a reached file names its repo path, its dotted module, a relative path from the referrer's directory, or imports it (ast). Docs (*.md) are deliberately not roots: a README line is not automation. Every unreached code file was then re-checked by hand with `git grep -w -F <stem> -- . ':!<file>'` (docs/archive excluded); false positives found that way are listed as reached.

Result: 217 of 498 tracked dev/ files reached; 281 not reached by path. Most unreached files are data read by directory glob (cfg_matrix/cfg, stmt_truth seeds, workbench, golden) and are not claimed dead here.

### Python and shell modules

| File | Lines | Class | Evidence (grep) |
|---|---:|---|---|
| dev/pytools/wt_sweep.py | 283 | dead: no reference | `git grep -w wt_sweep` -> only itself |
| dev/pytools/keyset_ab.py | 233 | dead: no reference | `git grep -w keyset_ab` -> only itself |
| dev/pytools/strip_prose.py | 222 | dead: no reference | `git grep -w strip_prose` -> only itself |
| dev/cdc/harm_mssql.py | 140 | dead: no reference | `git grep -w harm_mssql -- . ':!CHANGELOG.md'` -> only itself and an unrelated table name `metrics_harm_mssql` (tests/live/live_metrics_persist.rs:280) |
| dev/pytools/state_concurrency.py | 223 | dead: no reference | `git grep -w state_concurrency` -> docs/release-gate-matrix.yaml:435 row `state_concurrency`, whose note names `src/state/run_status_store.rs`, not this module; tests/offline/release_gate_matrix_guard.rs names the row id |
| dev/pytools/validate.py | 593 | dead: no reference | `git grep -n 'pytools.validate\|pytools/validate'` -> nothing; only its own docstring (`python3 -m dev.pytools.validate exports`) |
| dev/pytools/paired_report.py | 952 | dead: CHANGELOG only | `git grep -w paired_report` -> CHANGELOG.md only |
| dev/clickhouse/tls_certs.py | 89 | manual generator: CHANGELOG only | `git grep -w tls_certs` -> CHANGELOG.md only; writes dev/clickhouse/tls/ which docker-compose.yaml:882 mounts (the certs are used, the generator is not called) |
| dev/pytools/nightly.py | 155 | manual only (launchd example) | `git grep -n 'pytools/nightly'` -> dev/launchd/ai.rivet.nightly.plist.example:12; the other hits are .github/scripts/nightly_*.py, different files |
| dev/pytools/fault_catalog.py | 125 | manual only (via nightly.py --faults) | dev/pytools/nightly.py:145 is its only caller; dev/fault_catalog.yaml:2 names it |
| dev/pytools/night_queue.py | 420 | manual only (launchd example) | dev/launchd/ai.rivet.weekly.plist.example:11 |
| dev/pytools/weekly_jobs.py | 689 | manual only (launchd example) | dev/launchd/weekly-queue.json.example:3-5, dev/pytools/night_queue.py |
| dev/pytools/dev_scripts.py | 1356 | manual only (docs) | dev/USER_TEST_PLAN.md:46,51,217,295,318; dev/scenarios/README.md:17 |
| dev/pytools/legacy_stand.py | 1109 | manual only (docs) | dev/stand/README.md:13-16; dev/cross_version_matrix/README.md:18,88 |
| dev/bench/smoke.py | 913 | manual only (docs) | docs/bench/README.md:12,44; docs/adr/0022-pace-aware-throttle.md:31; the Makefile hit is `docs/bench/matrix.yaml` text, not a call |
| dev/pytools/golden_catalog.py | 109 | manual only (docs) | dev/golden-catalog/README.md:43 |
| dev/pytools/hooks_venv.py | 107 | manual only (docs) | CONTRIBUTING.md:74 (`--self-test`); not called by .githooks/* |
| dev/correctness/verify_export.py | 126 | user-facing recipe, keep | docs/recipes/verify-your-export.md, docs/cheat-sheet.md |
| dev/cdc/harm_oracle.py | 265 | manual only (perf doc) | docs/perf-matrix.yaml names it; no runner calls it |
| dev/cdc/harm_heavy.py | 157 | manual only (perf doc) | docs/perf-matrix.yaml names it; own usage line only |
| dev/cdc/harm_mysql.py | 155 | manual only (perf doc) | docs/perf-matrix.yaml names it |
| dev/cdc/harm_mongo.py | 111 | manual only (docstring ref) | seeds/mongo_seed.py:5 docstring; tests/live/live_cdc_harm.rs:205 is a table name, not a call |

Unreached by the path fixpoint but reached on inspection (not dead):

- dev/docgen/config_md.py, expand_includes.py, type_delivery_table.py: reached: dev/pytools/docgen.py:35-37 builds the path `DOCGEN / "<name>.py"`
- dev/release-oracle/lib/{cfg,normalize_bq,parse_verdicts,verdict_diff}.py: reached: dev/release_oracle/scenarios.py:226,442,999,1041 `_asset("lib/<name>.py")`
- dev/oracle/init/03-latin1-pdb.sh: reached: docker-compose.yaml:228,242 mount `./dev/oracle/init` as the init directory

Totals: dead (no automation, no doc caller) 2,646 lines; manual-only entry points 5,760 lines (deleting them removes no graded check, but they are owner tools: decide per row).

### Functions never named outside their definition

`deadfn.py`: every `def`/`class` in dev/**/*.py whose name occurs exactly once (word match) across tracked .py/.sh/.rs/.yml/.yaml/.toml/.js, Makefile and .githooks. A lower bound: a name reused elsewhere hides a dead def.

| Def | Lines |
|---|---:|
| dev/release_oracle/property_no_secret_in_output.py:394 `_fwd` | 19 |
| dev/release_oracle/property_no_secret_in_output.py:428 `_echo` | 19 |
| dev/release_oracle/cdc.py:484 `_s3_dest` | 7 |
| dev/release_oracle/property_no_secret_in_output.py:386 `_rst` | 7 |
| dev/release_oracle/cloud_replay.py:168 `unfilled` | 3 |
| dev/release_oracle/type_matrix.py:295 `verdict_json` | 3 |
| dev/release_oracle/scenarios.py:482 `docker_names` | 2 |

### Make targets

53 targets (`grep -oE '^[a-zA-Z0-9_.-]+:' Makefile`). Each was grepped as `make <t>`, `target: <t>` (nightly-gate.yml matrix), `$(MAKE) <t>` and as a prerequisite. None is dead: every target is either called by automation or is a documented manual entry point. Manual-only (no workflow, hook or other target calls them): `release-oracle-bless` (dev/release-oracle/README.md:264), `error-sites`, `evidence-record`, `evidence-report`, `fix`, `fix-dry`, `hunt`, `hunt-dry`, `property-check-equals-run`, `property-cloud-legs`, `property-no-secret-in-output`, `property-no-silent-null-load-cloud`, `seed-*` (8), `seek-order-matrix`, `statement-truth-*` (4), `sweep-test-cloud*` (2), `test-types*` (6). Their recipes call reached modules, so they keep no dead module alive.

### YAML ledgers

dev/: every top-level YAML/JSON/TXT ledger has a reader (`git grep -lF <basename>`): dev/fault_catalog.yaml is read only by dev/pytools/fault_catalog.py, itself manual-only (chain above, 411 + 125 + 155 lines). docs/ matrices whose **only** machine reader is the name-existence drift guard `tests/offline/chunking_matrix_guard.rs` (it checks columns, `test:`/`gap:`/`na:` shape, that each named test fn exists, and a gap ratchet; it does not run or grade the tests):

| Ledger | Lines |
|---|---:|
| docs/cdc-matrix.yaml | 483 |
| docs/load-spec-matrix.yaml | 306 |
| docs/fail-loud-matrix.yaml | 295 |
| docs/load-mode-matrix.yaml | 201 |
| docs/durability-ordering-matrix.yaml | 188 |
| docs/warehouse-load-matrix.yaml | 143 |
| docs/csv-fidelity-matrix.yaml | 118 |
| docs/fuzz-matrix.yaml | 84 |
| docs/behaviour-matrix.yaml | 82 |
| docs/destination-matrix.yaml | 67 |

These are not dead (a PR-graded guard reads them), but they hold no check of their own: an H1 candidate to fold into one ledger. Also read only by guards plus at most one live test: guarantee-matrix (906), cdc-evidence-matrix (578), mode-transition-matrix (503), runner-coverage-matrix (677).

## Summary

Lines removable with no loss of a graded check, per area (a fold keeps every cell; a deletion removes only code no CI lane runs):

| Area | Fold (T0a, 0.80, upper bound) | Delete: dead (T0c) | Delete: never runs (T0b) | Owner decision: manual-only (T0c) |
|---|---:|---:|---:|---:|
| tests/live + tests/common | 4,331 | 0 | 0 | 0 |
| tests/ other | 792 | 0 | 0 | 0 |
| dev/ + .github/scripts | 164 | 2,646 | 0 | 5,760 |
| **Total** | **5,287** | **2,646** | **0** | 5,760 |

Never-running test files: none whole-file.

Reading: at a 0.80 shingle threshold the harness holds about 5.3k lines of fold-able near-duplicate bodies, about four fifths of them in tests/live, mostly per-engine copies (mysql/mssql/pg) of the same scenario. That is under 2% of the ~305k harness lines (tests/ + dev/), so duplication alone does not explain the 2.3x growth; the bulk is unique bodies whose catch value is unmeasured (`unknown` rows). The decisive missing measurement is per-file unique coverage and per-test mutant kills.

Fold totals count function clusters only; the two whole-file clusters overlap them (the chunked_recovery twin is the sum of its four fn clusters plus seeding helpers). Files marked `duplicates` come in pairs: keep one body, fold the other into it.

Proposed order:

1. **H2 (tests/live + common folds)** first: largest measured fold (whole-file twin live_mssql_chunked_recovery/live_mysql_chunked_recovery 98.6%, the reconcile_repair/resume/crash_recovery/schema_drift engine triplets), lands on existing bodies (SqlEngine, CdcScenario), every fold is checkable by the same nightly junit names.
2. **H4 (one parametrised body per test across engines)** next, reusing H2's folded bodies: it converts the remaining `mysql_*`/`mssql_*`/`pg_*` prefixed tests and the type_roundtrip/live_type_golden engine copies; needs the per-cell state DB / target dir / RIVET_* env isolation the rules require.
3. **H3 (dev/pytools)**: delete the dead modules above, decide the manual-only set with the owner, fold the sweep.py `_sweep_<engine>` triplet.
4. **H1 (oracle/ledgers)** last: needs owner decisions on which docs ledgers carry a graded check, and dev/release_oracle (42k) showed little near-duplication at 0.80 (25 removable lines in fn clusters, 51 in one whole-file pair), so its reduction is design work, not mechanical folding; measure per-module value first (Stand request on the draft PR).

## Not measured

- Offline unique line coverage per file (cargo-llvm-cov absent; no network install).
- Per-test mutant kills (cargo-mutants records per-mutant outcome, not the killing test).
- Pass/skip of Mongo lanes, CDC version lanes, explicit cargo-test steps and the devbox gate (no junit uploaded / not readable).
- Runtime skips inside the full-suite job (no skip log uploaded); E2E skip logs are the proxy.

## Appendix A: simil.py

```python
"""Token-shingle near-duplicate finder over Rust/Python/shell function bodies and whole files."""
import ast, collections, difflib, hashlib, json, os, random, re, sys

ROOT = sys.argv[1]
OUT = sys.argv[2]
THRESH = float(sys.argv[3]) if len(sys.argv) > 3 else 0.80
MINTOK = 80
K = 6
NPERM = 64
BANDS = 16
ENGINES = {"postgres", "pg", "postgresql", "mysql", "mssql", "sqlserver", "oracle", "mongo", "mongodb",
           "clickhouse", "duckdb", "bigquery", "bq", "snowflake", "sf", "sqlite", "maria", "mariadb",
           "gcs", "s3", "azure", "local", "redshift", "pgbouncer", "proxysql", "ch", "ora", "my", "ms"}
TOK = re.compile(r'r#*"(?:[^"\\]|\\.)*"#*|"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'|[A-Za-z_][A-Za-z0-9_]*|\d[\w.]*|::|->|=>|[^\s\w]')


def strip_comments(src, lang):
    if lang == "rs":
        src = re.sub(r"/\*.*?\*/", " ", src, flags=re.S)
        return re.sub(r"(?m)//.*$", "", src)
    return re.sub(r"(?m)^\s*#.*$", "", src)


def norm(tok):
    if tok[0] in "\"'" or tok.startswith("r#") or tok.startswith('r"'):
        return "S"
    if tok[0].isdigit():
        return "N"
    if re.match(r"[A-Za-z_]", tok):
        low = tok.lower()
        parts = set(re.split(r"_+", low))
        if parts & ENGINES:
            return "E"
        return tok
    return tok


def rust_units(path, src):
    units = []
    lines = src.split("\n")
    for m in re.finditer(r"(?m)^[ \t]*(?:pub(?:\([^)]*\))? )?(?:async )?fn ([A-Za-z0-9_]+)[^;{]*\{", src):
        start = m.end() - 1
        depth, i = 0, start
        while i < len(src):
            c = src[i]
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    break
            elif c == '"':
                i += 1
                while i < len(src) and src[i] != '"':
                    i += 2 if src[i] == "\\" else 1
            i += 1
        l0 = src.count("\n", 0, m.start()) + 1
        l1 = src.count("\n", 0, i) + 1
        units.append((m.group(1), l0, l1, src[m.start():i + 1]))
    return units


def py_units(path, src):
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return []
    lines = src.split("\n")
    out = []
    for n in ast.walk(tree):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            out.append((n.name, n.lineno, n.end_lineno, "\n".join(lines[n.lineno - 1:n.end_lineno])))
    return out


def sh_units(path, src):
    return []


def collect():
    units, files = [], []
    for base in ("tests", "dev", "scripts", ".github/scripts"):
        for dp, dn, fn in os.walk(os.path.join(ROOT, base)):
            if "/fixtures" in dp or "/target" in dp or "__pycache__" in dp:
                continue
            for f in fn:
                ext = f.rsplit(".", 1)[-1]
                if ext not in ("rs", "py", "sh"):
                    continue
                p = os.path.join(dp, f)
                rel = os.path.relpath(p, ROOT)
                try:
                    src = open(p, encoding="utf-8").read()
                except Exception:
                    continue
                lang = "rs" if ext == "rs" else ("py" if ext == "py" else "sh")
                clean = strip_comments(src, lang)
                files.append((rel, 1, src.count("\n") + 1, clean, "FILE"))
                fn_units = rust_units(rel, src) if lang == "rs" else py_units(rel, src) if lang == "py" else []
                for name, a, b, body in fn_units:
                    units.append((rel, a, b, strip_comments(body, lang), name))
    return units, files


def shingles(toks):
    return {hash(" ".join(toks[i:i + K])) for i in range(len(toks) - K + 1)}


random.seed(7)
P = (1 << 61) - 1
PERMS = [(random.randrange(1, P), random.randrange(0, P)) for _ in range(NPERM)]


def minhash(sh):
    return [min(((a * h + b) % P) for h in sh) for a, b in PERMS]


def run(items, kind):
    recs = []
    for rel, a, b, body, name in items:
        raw = TOK.findall(body)
        if len(raw) < MINTOK:
            continue
        nt = [norm(t) for t in raw]
        sh = shingles(nt)
        if not sh:
            continue
        recs.append(dict(file=rel, a=a, b=b, name=name, raw=raw, sh=sh, mh=minhash(sh), ntok=len(raw)))
    rows = NPERM // BANDS
    buckets = collections.defaultdict(list)
    for idx, r in enumerate(recs):
        for bi in range(BANDS):
            buckets[(bi, tuple(r["mh"][bi * rows:(bi + 1) * rows]))].append(idx)
    cand = set()
    for v in buckets.values():
        if 1 < len(v) < 400:
            for i in range(len(v)):
                for j in range(i + 1, len(v)):
                    cand.add((v[i], v[j]))
    parent = list(range(len(recs)))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    pairs = []
    for i, j in cand:
        A, B = recs[i]["sh"], recs[j]["sh"]
        jac = len(A & B) / len(A | B)
        if jac >= THRESH:
            ri, rj = recs[i], recs[j]
            overlap = ri["file"] == rj["file"] and ri["a"] <= rj["b"] and rj["a"] <= ri["b"]
            if not overlap:
                pairs.append((i, j, jac))
                parent[find(i)] = find(j)
    groups = collections.defaultdict(list)
    for i in range(len(recs)):
        groups[find(i)].append(i)
    clusters = []
    for g in groups.values():
        if len(g) < 2:
            continue
        mem = [recs[i] for i in g]
        sims = [p[2] for p in pairs if p[0] in g or p[1] in g]
        base = mem[0]["raw"]
        diffs = collections.Counter()
        for m in mem[1:]:
            sm = difflib.SequenceMatcher(None, base, m["raw"], autojunk=False)
            for op, i1, i2, j1, j2 in sm.get_opcodes():
                if op != "equal":
                    for t in base[i1:i2] + m["raw"][j1:j2]:
                        diffs[t] += 1
        cls = classify(diffs)
        lines = sum(m["b"] - m["a"] + 1 for m in mem)
        clusters.append(dict(kind=kind, n=len(mem), lines=lines, removable=lines - max(m["b"] - m["a"] + 1 for m in mem),
                             min_sim=round(min(sims), 3) if sims else None, differs=cls,
                             diff_tokens=[t for t, _ in diffs.most_common(12)],
                             members=[f'{m["file"]}:{m["a"]}-{m["b"]} {m["name"]}' for m in mem],
                             files=sorted({m["file"] for m in mem})))
    clusters.sort(key=lambda c: -c["removable"])
    return clusters, len(recs)


def classify(diffs):
    if not diffs:
        return "identical"
    kinds = set()
    for t in diffs:
        if t[0] in "\"'" or t.startswith("r#") or t.startswith('r"'):
            low = t.lower()
            kinds.add("engine" if any(e in re.split(r"[^a-z0-9]+", low) for e in ENGINES) else "literal")
        elif t[0].isdigit():
            kinds.add("literal")
        elif re.match(r"[A-Za-z_]", t):
            kinds.add("engine" if set(re.split(r"_+", t.lower())) & ENGINES else "ident")
        else:
            kinds.add("logic")
    if kinds <= {"engine"}:
        return "engine name only"
    if kinds <= {"engine", "literal"}:
        return "engine + data literals"
    if kinds <= {"literal"}:
        return "data only"
    if "logic" not in kinds:
        return "names/literals (no operator change)"
    return "logic differs"


units, files = collect()
fc, nf = run(files, "FILE")
uc, nu = run(units, "FN")
json.dump(dict(threshold=THRESH, k=K, mintok=MINTOK, nfiles=nf, nunits=nu, file_clusters=fc, fn_clusters=uc), open(OUT, "w"), indent=1)
print(nf, nu, len(fc), len(uc))
```

Reproduce: `python3 -I simil.py <repo> out.json 0.80`; census: `cargo test --test <bin> -- --list [--ignored]` per binary, junit/skip logs from `gh api repos/rivet-lab/rivet/actions/runs/<id>/artifacts`.
