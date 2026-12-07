# H0 duplicate-by-coverage files: killed-mutant measurement (partial)

Issue #1422. Measured on devbox at `05dd4427` (origin/main; H0 SHA 26fd1314 has no src or tests change).
Scope: the 33 `tests/` rows H0 graded "duplicates by coverage" (grades.json), 10,671 LOC.
The H0 doc says 31; grades.json has 33. Both are reported here, not reconciled.

## Method (as run)

- Mutants: `cargo mutants --list --json` (19,821 total), kept when the span overlaps a line H0 covered for the file.
- Per mutant: patch, `cargo nextest run` filtered to the union of H0 groups that cover that span (offline lane), junit parse, revert.
- Attribution: a kill is unique to file F when every failing test of the mutant is one of F's commands.
- Order: round-robin over the 10 largest files, so each file gets a sample.

## Result: run stopped, verdicts UNKNOWN

- Candidate set for the 10 largest files: 927 mutants. Measured: 9 (src/* mutants, killed 8, unviable 1) plus 3 from a probe on cdc.rs. Unique kills: 0 across all 10 files.
- Cost: 4 to 6 min per mutant on devbox (load average 8), so about 90 mutants per 8 h. The full top-10 set needs roughly 60 h. The run was stopped by pid at the budget.
- A sample of 1 to 4 mutants per file cannot grant DELETE or FOLD. Every file is UNKNOWN.
- Seeded catches: not run. `make seeded-recall` needs the live stacks (LIVE/GATE_ENV). Blocker: stand access from this session. Check: `make seeded-recall`.

## Per-file table

Columns: LOC from grades.json; "tried" = mutants run of the total H0-covered candidates; "unique kills" = mutants whose failing tests all belong to this file.
Files 11 to 33 were not run.

| file | LOC | mutants tried | unique kill ids | seeded catches | verdict | fold target |
|---|---|---|---|---|---|---|
| `tests/common/verify.rs` | 2213 | 1 of 40 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/common/refusal.rs` | 1578 | 2 of 28 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/offline/scheduler_contract.rs` | 1187 | 2 of 136 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/format_golden.rs` | 763 | 1 of 51 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/journal_invariants.rs` | 549 | 1 of 17 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/invariants.rs` | 424 | 3 of 136 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/offline/state_reset_family.rs` | 356 | 4 of 476 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/offline/schema_evolution.rs` | 314 | 3 of 58 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/offline/format_fuzz.rs` | 295 | 2 of 84 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/offline/config_secrets.rs` | 268 | 1 of 347 | 0 | not run (blocked) | UNKNOWN | - |
| `tests/parquet_bytes_golden.rs` | 261 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/retry_integration.rs` | 246 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/state_compat.rs` | 241 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/validate_regression.rs` | 225 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/live/sec_exit_codes.rs` | 200 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/type_roundtrip/contract.rs` | 177 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/run_summary_contract.rs` | 172 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/audit_validate_warning_label.rs` | 162 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/config_knob_counts.rs` | 119 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/init_snowflake_flags.rs` | 105 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/oneshot_budget.rs` | 105 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/load_allow_source_drift.rs` | 91 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/planner_fuzz.rs` | 88 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/config_fuzz.rs` | 67 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/schema_drift.rs` | 66 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/compat_gate.rs` | 65 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/extension_seam.rs` | 60 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/time_window.rs` | 58 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/chunked_sparse_ids.rs` | 49 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/jemalloc_decay_guard.rs` | 48 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/connect_error_hints.rs` | 43 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/examples_parse.rs` | 38 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |
| `tests/offline/resource_smoke.rs` | 38 | 0 (not run) | - | not run (blocked) | UNKNOWN | - |

Totals: 33 files, 10,671 LOC. DELETE 0, FOLD 0, KEEP 0, UNKNOWN 33.
LOC removable with evidence: 0.

## Blocked or open

- Remaining 917 top-10 mutants and all of files 11 to 33: not run; about 60 h more at the measured rate (estimate).
- `tests/common/verify.rs` and `tests/common/refusal.rs` are helper modules; their tests run in the live binaries. Their offline share is measurable but was not finished; helper role must be kept in any verdict.
- Seeded recall per file: blocked on live stacks. Check: `make seeded-recall`.
