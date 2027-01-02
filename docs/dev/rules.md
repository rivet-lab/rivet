# Rules

Ids are stable: D = design rule and R = Rust rule (full text in docs/dev/design-rules.md), P = process rule (docs/dev/process-rules.md, in file order), E = evidence rule and G = git rule (full text in docs/dev/agents-base.md). PRs, ADRs and code cite them, so an id is never reused.

## Rules a reader must hold (no tool checks these yet)

| Id | Rule | Why |
|---|---|---|
| D2 | One decision, one place: type class, error code, exit, refusal, remedy. check, plan, doctor, repair and resume call run's decision. | Two sites drift on the code. |
| D4 D7 | Modules are deep; decisions are pure functions, I/O is a thin shell. No pass-through layer. | A decision behind I/O has no offline test. |
| D8 D9 | An enum instead of bool + Option; a newtype for a domain value; parse at the boundary. | A raw string that travels is re-parsed differently. |
| D13 D16 | A fix stays in its class. If it needs a copy, a text match, an engine branch or a hand list, stop and report a candidate that names the matrix axis it breaks. | A patch on one engine hides the class. |
| D14 | A persisted format is versioned and its migration keeps a way back. A change to a seam amends its ADR in the same PR. | State written by a release must stay readable. |
| D22 | New or loosened debt needs the owner: pin, ceiling, floor, ledger row, exclusion, known-red, `#[ignore]`, lint config, what a counter scans. Otherwise rewrite so the count does not move. | A ratchet that moves freely measures nothing. |
| D23 | An architecture PR changes no output, exit code, persisted value or source statement. Proof: `make split-parity-pr` old against new, quoted in the PR. A behaviour change is its own PR with a changelog fragment and owner review. | A move and a change in one diff cannot be reviewed. |
| D24 | A guard counts what it claims in every workspace member and every non-Rust root; moving code changes no count. | A count that drops on a move is a false win. |
| R1 | No unchecked arithmetic on source or operator values: a number that reaches data, a position, a count or a bound uses `checked_*` with a coded error. A dependency's panic is prevented before the call. (P4 P6 P25) | The product aborts on panic: exit 101, run left `running`. Release arithmetic wraps in silence. |
| R6 | The per-value hot path allocates nothing and clones no value; a change there carries a benchmark against the previous release. | |
| R8 | No blocking call inside async code. | |
| E1 | A defect on one engine is a class: run the same input on every engine, target and state backend where the path exists; report a per-engine table. (P13 P21) | Reading the other engines' code has missed it before. |
| E2 | RED before GREEN: a new test or guard is shown failing on the mutant it exists to catch. A race fix ships a cell that forces the losing order. (P8) | Green by timing is not proof. |
| E3 | A claim cites a file:line you opened or a command with its output line. What was not run is listed as not verified. | |
| E4 | Values are graded by a second client, never by rivet's own verdict, a row count or the loader's exit. (P7 P29) | |
| E5 | A refusal is built by one function; its cell asserts the code, then runs the printed remedy without a reset. A guard that reads its own history gets a two-cycle test. (P3 P12 P19 P20 P26) | A refusal must not lift itself on the retry. |
| G1 | Branches reach main only through a PR. Merge main in; no rebase of a pushed branch, no force-push, no `--admin`, no `--no-verify`. | |
| G2 | One docstring line per function, no prose comments; `// SAFETY:` above `unsafe`. Text that `--help` or `rivet schema config` prints keeps its length. | |
| D21 | A rule a tool can check moves to the tool, in this order: type system, clippy, guard, review. This table only shrinks. | |

## Rules the code holds (do not memorise; the check names the fix)

| Id | Rule | Held by |
|---|---|---|
| D1 D5 D19 | An engine branch lives only in an interface home | `tests/offline/engine_interface_ratchets.rs` for a `match` or `==` on the engine enum under `src/` and `crates/`; `make lint-ast` `no-engine-term-in-shared-name` for a shared name that holds one engine's log position or type, `no-engine-name-in-shared-crate` for a function, constant, type or module of a shared crate named after an engine or a warehouse; `dev/pytools/engine_branches.py` for a Python branch or table on a source or warehouse name; an engine's knowledge under a neutral name or as a bare number, names in `rivet-config`, `rivet-state` and the dialect homes of `rivet-core`, a branch on an engine's name as text in Rust, and any branch in `tests/`, are yours to hold |
| D3 R4 P24 | No error without a code | type `rivet_error::Error` (`anyhow` in every crate), `clippy.toml` disallowed macros, `make lint-ast` `no-uncoded-anyhow-macro` |
| D3 R4 P24 | Classify by type, not by text | `make lint-ast` `no-decision-on-error-text` for a search in a rendered error or a message in product code; `tests/offline/invariant_ratchets.rs` in `redact.rs`, `error.rs` and `error/retry.rs`; words that reach a helper under another name, and the one reader of a third party that gives words only, are yours to hold |
| D6 | Layers point one way; engines do not import each other; a shared crate holds no database driver, in its tests either | the crate graph, cargo-deny bans generated from `workspace.metadata.layers` and `workspace.metadata.drivers`, `tests/offline/module_layer_guard.rs` |
| D10 D12 D18 | Lists and test matrices are derived from code | `enum_with_all!`, the `*_matrix_guard.rs` tests, `scenario_matrix_guard.rs` |
| D11 P30 | A function does one thing and stays short | `tests/offline/sprawl_ratchets.rs` |
| D15 D20 | One test body for all engines, no per-engine fn | `tests/offline/harness_census_ratchet.rs` |
| D17 | Use the seam the map names | `seam_map_guard.rs`, `seam_bypass_guard.rs`, pr-ready row `seam map declared` |
| R1 | No `unwrap`, `expect`, `todo!`, `unimplemented!` | clippy deny |
| R1 | No `panic!`, `unreachable!`, slice index, byte-offset string cut or `saturating_*` call | clippy deny, `panic` in every package, `unreachable`, `indexing_slicing` and `string_slice` at every crate root outside `cfg(test)`; `disallowed_methods` for the `saturating_*` family |
| R1 | No dropped error in product code: handle it, return it, or give it to `error::best_effort` | clippy `let_underscore_must_use`, `unused_result_ok` |
| R2 | No numeric `as` | clippy `as_conversions` |
| R3 | No wildcard arm over an enum | clippy `wildcard_enum_match_arm` |
| R5 | `pub(crate)` by default | rustc `unreachable_pub` in every library, the root package's included |
| R7 | `unsafe` is denied and documented | rustc `unsafe_code`, clippy `undocumented_unsafe_blocks` |
| R9 | No new `#[allow]` or `#[expect]` of a denied clippy lint | pr-ready row `added lines`, `make lint-ast` `no-disallowed-lint-escape`; an `#[allow]` of a rustc lint such as `dead_code` is yours to hold |
| | A credential is a `Secret` | `make lint-ast` `credential-field-is-secret` (config types) and `secret-named-field-is-secret` (fields with a plain secret name in every other product file), `secret_expose_ratchet.rs`; a credential outside the config under another name is yours to hold |
| | The product does not write its environment | `clippy.toml`, `make lint-ast` `no-process-env-write` |
| | A test that did not run is a skip | `skip_is_not_a_pass_guard.rs`, `live_skip_policy_guard.rs`, `test_checks_guard.rs` |
| | Live tests use the Rig and the stand registry | `rig_adoption_guard.rs`, `stand_registry_guard.rs`, `stand_census_ratchet.rs` |
| | English only; no closing keyword before `#N` | CI job `PR rules`; the commit-msg hook only where hooks are installed |
| | A raised pin and a lint-config edit are declared | pr-ready rows `ratchets raised` (the declared step equals the measured one), `pins carry a marker`, `lint config declared`; whether the reason is true and the owner approved is yours to hold |
| | A `src/` change has a changelog entry or declares `No user-visible change` | pr-ready row `CHANGELOG`; row `no user-visible change` refuses the declaration when the diff changes a generated reference page, a message, an error code or a constant; changed control flow, a changed statement and a word moved into a placeholder are yours to hold |
| | Every new branch has a test | CI `mutants-in-diff` |

Before a PR: the tests your change affects; CI runs the full suite. Seams: find your concern in the Seam map table of docs/dev/design-rules.md. Machines: docs/dev/devbox.md.
