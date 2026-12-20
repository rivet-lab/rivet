# ADR-0044: Layered Crates in One Workspace

- **Status:** Accepted (owner 2026-12-12). Amended 2026-12-13 (owner): goals, no go/no-go measure, tests per crate, targets per crate, CI by affected crate. Nothing in this ADR is implemented at its date; the steps in *Steps* are the target state. Owner decision 2026-12-13: ADR-0044 work starts in parallel with the remaining ADR-0042 steps, product architecture first. Amended 2026-12-19 (owner): crate facades (*Crate facades*).
- **Date:** 2026-12-12
- **Context:** Facts at `origin/main` 3e47008e, each re-measured at that commit unless marked **(reported)**.
  - **One crate holds the product.** `rivet-cli` is one package. `src/**/*.rs` holds 287,932 lines (`find src -name '*.rs' | xargs cat | wc -l`). Module sizes in lines (`cat src/<m>/*.rs` per directory): pipeline 68,966; source 68,124; load 35,910; state 17,742; config 16,643; preflight 12,490; init 11,734; plan 11,269; types 9,786; destination 4,306; cli 4,170; tuning 2,220; format 1,914; error 1,629; connect 1,380; manifest 1,122; sql 271.
  - **Layer direction and engine isolation are held by review and by cargo-deny `[bans]` in `deny.toml`, plus the compiler's E0433 for a reference with no manifest edge.** Any module reaches any other through `crate::`, so the rule of design rule 6 (config -> plan -> source -> format -> destination/load -> state; shared code imports no engine module; engines do not import each other) is checked by cargo-deny `[bans]` in `deny.toml` (plus the compiler's E0433 for a reference with no manifest edge) and by the rows of `tests/offline/ledgers/engine-branches.txt`. The compiler checks neither.
  - **Cyclic module pairs, two measures.** For each ordered pair (a, b), the count is the number of `.rs` files under `src/<a>/` that contain the path `crate::<b>` (a `use` or an inline path). Command, run from the repo root:

    ```
    /usr/bin/grep -rlE "crate::<b>\b" src/<a> | wc -l
    ```

    Measure 1, all lines: 20 cyclic pairs. It counts doc links (`//!`, `///`) as edges, so it overstates the code.

    Measure 2, code only: the same count over the lines that are not doc comments (`^\s*(//!|///)` removed), done with a script (`python3 -I`, one pass per file). 15 pairs by the path form, 8 by the use-statement form. The step work is sized from this measure. The doc-link-only pairs (5 of the 20) are listed after the table.

    The pairs of the owner's first count (pipeline <-> plan 43/1, pipeline <-> source 34/1, error <-> source 1/36, source <-> types 27/1, config <-> source 2/37) reproduce on measure 1. Top-level files (`src/error.rs`, `src/engine.rs`, `src/scalar.rs`, `src/secret.rs`, ...) are outside the directory count.

    Code-only path form (measure 2). Rank of the layer order (Decision): core 0, config and state 1, source and engine crates 2, load 3, plan 4, pipeline 5, bin 6. The last column is the edge that goes against that order, which is the edge to cut:

    | Pair | a -> b (files) | b -> a (files) | Edge against the order | Kind (`CYCLES`) |
    |---|---|---|---|---|
    | pipeline <-> plan | pipeline -> plan 43 | plan -> pipeline 1 | plan -> pipeline | TestOnly |
    | pipeline <-> source | pipeline -> source 34 | source -> pipeline 1 | source -> pipeline | TestOnly |
    | error <-> source | error -> source 1 | source -> error 36 | error -> source | TestOnly |
    | config <-> source | config -> source 2 | source -> config 37 | config -> source | TestOnly |
    | connect <-> error | connect -> error 3 | error -> connect 1 | error -> connect | TestOnly (`src/error/retry.rs` tests) |
    | connect <-> pipeline | connect -> pipeline 1 | pipeline -> connect 3 | connect -> pipeline | TestOnly (`src/connect/mod.rs` test blocks) |
    | pipeline <-> destination | pipeline -> destination 28 | destination -> pipeline 1 | destination -> pipeline | TestOnly |
    | config <-> load | config -> load 2 | load -> config 13 | config -> load | TestOnly |
    | init <-> load | init -> load 1 | load -> init 1 | load -> init | TestOnly |
    | load <-> pipeline | load -> pipeline 2 | pipeline -> load 4 | load -> pipeline | TestOnly |
    | load <-> preflight | load -> preflight 1 | preflight -> load 1 | load -> preflight | TestOnly |
    | pipeline <-> preflight | pipeline -> preflight 7 | preflight -> pipeline 1 | preflight -> pipeline | Code |
    | plan <-> preflight | plan -> preflight 1 | preflight -> plan 6 | plan -> preflight | Code |
    | plan <-> source | plan -> source 3 | source -> plan 5 | source -> plan | Code |
    | preflight <-> source | preflight -> source 9 | source -> preflight 2 | source -> preflight | Code |

    The last column is the kind that `tests/offline/module_layer_guard.rs` pins in `CYCLES`, which is the single source for which pairs exist and of which kind. `Code` means product code references the other module in both directions; `TestOnly` means at least one direction exists only through `#[cfg(test)]` code. The file counts above include test code (this measure keeps `#[cfg(test)]` blocks), so the `Code` pairs of this table are `pipeline <-> preflight`, `plan <-> preflight`, `plan <-> source` and `preflight <-> source`, and the other rows are `TestOnly`. `CYCLES` also pins the pairs this directory-only grep does not see because one side is a top-level file: `notify <-> pipeline` and `error <-> seeded` are `Code`, and the file-module pairs are `TestOnly`.

    Code-only use-statement form (measure 2, `use crate::<b>` lines, grouped `use` included): 8 pairs, `pipeline -> plan` 33 / `plan -> pipeline` 1; `config -> source` 1 / `source -> config` 27; `destination -> pipeline` 1 / `pipeline -> destination` 16; `error -> source` 1 / `source -> error` 32; `config -> load` 2 / `load -> config` 6; `plan -> preflight` 1 / `preflight -> plan` 3; `plan -> source` 2 / `source -> plan` 2; `preflight -> source` 1 / `source -> preflight` 4. Command: `/usr/bin/grep -rlE "use crate::<b>\b|use crate::\{[^}]*\b<b>\b" src/<a> | wc -l`, checked against the script on the pairs above.

    Doc-link-only pairs (on measure 1, gone on measure 2): `source <-> types` (`types -> source` 1, a doc link), `config <-> plan` (`config -> plan` 1), `pipeline <-> tuning` (`tuning -> pipeline` 1), `plan <-> tuning` (`tuning -> plan` 1), `source <-> tuning` (`tuning -> source` 1). The tuning edges are the four doc links listed under *Left to the owner*.

  - **Engine identity is spelled per site.** Four enums name the engines: `SourceType` (`src/config/source.rs:558`), `CdcEngine` (`src/source/cdc/mod.rs:765`), `types::override_table::Engine` (`src/types/override_table.rs:9`) and `load::cdc::SourceEngine` (`src/load/cdc.rs:34`). ADR-0042 D3 derives the views from one type. A crate split makes each view's owner explicit: the engine identity has to sit in the lowest crate that names it.
  - **Persisted keys are built from the engine's `Debug` text.** `source_state_key` (`src/config/source.rs:611-619`). A crate move changes no key by itself, but a rename does; ADR-0042 D3 pins the key bytes before any move.
  - **Compile time is measured only as a whole.** The package is one Rust crate, so an edit in any module recompiles that whole crate. The incremental `cargo check` and `cargo test` times per edit are not measured yet; every step records them (*Steps*, timing rule).
  - **The release profile is whole-program.** `[profile.release]` sets `lto = "fat"` and `codegen-units = 1` (`Cargo.toml:242-245`). Codegen already crosses module boundaries; a crate boundary changes the inlining only where the crate is compiled separately, which fat LTO removes.
  - **The workspace already has two members.** `Cargo.toml:170-172`: `members = [".", "tests/scenarios"]`, `default-members` the same.
  - **Edit census (owner 2026-12-13).** Measured at `origin/main` ad419f19, commits since 2026-09-13, `--no-merges`, touching `src`, with `git log origin/main --since=2026-09-13 --no-merges`:
    - Commits touching `src`: `--format=%H -- src | sort -u | wc -l` gives 503.
    - Commits touching a future `rivet-core` module (`src/error*`, `src/types*`, `src/sql*`, `src/engine*`, `src/scalar*`, `src/secret*`, `src/redact*`): `--format=%H -- 'src/error*' 'src/types*' 'src/sql*' 'src/engine*' 'src/scalar*' 'src/secret*' 'src/redact*' | sort -u | wc -l` gives 188 (37%). Each of them rebuilds every dependent crate.
    - Commits touching more than one top-level `src` module: `--name-only --format=@@%H -- src` piped to `awk '/^@@/{if(n>1)c++; delete s; n=0; next} NF{split($0,p,"/"); m=p[2]; sub(/\.rs$/,"",m); if(!(m in s)){s[m]=1;n++}} END{if(n>1)c++; print c}'` gives 313.
    - File touches per module: `--name-only --format= -- src | grep -c "^src/<m>[/.]"` gives pipeline 1027, source 897, load 406.
    - Within `src/source`, commits touching exactly one engine directory (`mongo`, `mssql`, `mysql`, `oracle`, `postgres`) against two or more, by the same log with an `awk` over `^src/source/(mongo|mssql|mysql|oracle|postgres)/`: 122 against 80.
    - Tests: `find tests -name '*.rs' -print0 | xargs -0 cat | wc -l` gives 227,040 lines. The suite roots `tests/offline_suite.rs` and `tests/live_suite.rs` `#[path]`-include 317 files, 187,742 lines (`grep -ho '#\[path = "[^"]*"\]' tests/offline_suite.rs tests/live_suite.rs`, the path column sorted and unique, then `xargs cat | wc -l`).
    - Conclusion: the build gain is for leaf edits (one engine or one target). The CI gain needs tests per crate and affected-crate selection.

---

## Decision

The product is split into layered crates in the same repository, the same Cargo workspace and one `cargo build` that produces one `rivet` binary. No new repository and no separate build process. The crate graph is the layer guard for imports between crates: a backward crate import is a compile error, not a review item. What the crate graph does not hold is in ADR-0042, *What the crate graph does not hold*.

**Goals.** The split serves two goals: (a) the compiler holds layer direction and engine isolation between crates; (b) CI and local checks run per affected crate. Incremental build speed is a side effect, not a criterion.

Target crates, lowest first:

| Crate | Holds | Depends on |
|---|---|---|
| `rivet-env` | `EnvVar`, every environment variable the product reads, and `operator_var`: the one crate that reads the process environment (`host_env`; amended 2026-12-20, owner: #1621) | no internal crate |
| `rivet-core` | `error` (with its verdicts, including `categorize_source_error` and `source_error_hint` from preflight), `Secret`, `types` (without `ExportDiagnostic` and `HealthVerdict`, which go to `rivet-plan`), the SQL dialect (`sql`), `engine` (`SourceType` and its pure methods), `scalar`, and the pure enums `UnitPhase` and `BatchRunner`, moved from `rivet-pipeline` (amended 2026-12-13, owner: ADR-0042 D8 decision 11) | `rivet-env` |
| `rivet-config` | `config`, `tuning` (profiles and the resolved `SourceTuning`) | `rivet-core`, `rivet-env` |
| `rivet-state` | `state` | `rivet-core`, `rivet-env` |
| `rivet-source` | the `Source` trait and the shared source code (`source` without the engine modules), and `connect` | `rivet-core`, `rivet-config`, `rivet-env` |
| `rivet-source-pg`, `-mysql`, `-mssql`, `-oracle`, `-mongo` | one crate per engine: its driver, row loop, decoders, CDC reader and catalog SQL text (ADR-0042 D7), and its preflight probe (`mongo.rs`, `mssql.rs`, `mysql.rs`, `oracle.rs`, `postgres.rs`, answered through the ADR-0042 step 7 capabilities) | `rivet-source` only, never another engine crate |
| `rivet-load` | the shared load interface, `format`, `manifest` and the storage destinations local, GCS and S3 through opendal (`destination`) | `rivet-core`, `rivet-config`, `rivet-state` |
| `rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse` | one crate per warehouse target: its loader, its SQL dialect and its type and partition rules | `rivet-load` only, never another target crate |
| `rivet-plan` | `plan`, and the preflight pieces that belong to the column plan: `type_report` (`probe_mappings`, `capture_load_units`, `refuse_override_wire_mismatch_on`, `is_stream`, `finer_than_microsecond_of`), `chunk_sparsity_from_counts`, `overlay_measured_rows`, and the types `ExportDiagnostic` and `HealthVerdict` | `rivet-core`, `rivet-config`, `rivet-source`, `rivet-load` |
| `rivet-pipeline` | `pipeline` | `rivet-plan` and the crates below it |
| `rivet` (the bin) | `cli`, `init`, `main`, `doctor`, the check report assembly (what remains of `preflight` after the split), and the engine and target assembly (Rule 7) | every crate above |

Rules:

1. Dependencies point only downward in this table. A backward import fails to compile.
2. A seam's internals are closed by crate visibility: an item used across a crate boundary is `pub`, and everything else stays `pub(crate)` (Rust rule 5). `pub` is for a crate's real interface only.
3. An engine crate depends on `rivet-source` and on nothing else engine-specific, so the engine-isolation rule (design rule 6) is a property of the manifest.
4. The `rivet` binary is the only crate with `main`. `anyhow` stays at the CLI top (Rust rule 4).
5. Feature flags are declared per crate (`jemalloc`, `seeded`, the test hooks). The binary's features forward to the crates that own them, so `cargo build --no-default-features --features jemalloc` keeps its meaning.
6. A target crate (`rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse`) depends on `rivet-load` only, never on another target crate, mirroring the engine crates.
7. Engine and target assembly (`SourceType -> Box<dyn Source>`, and the choice of target) lives in the `rivet` bin, or in a thin registry crate the bin owns. `rivet-pipeline` receives the factories as values from the bin and names no engine or target crate, so an engine or target edit does not rebuild `rivet-pipeline`. Today the engine assembly is `src/engines.rs` (`of`, the one engine switch, which hands out each engine module's `EngineInterface`, and `create_source` and `connect` over it; moved there 2026-12-18 from `src/source/mod.rs`, with every other engine branch of shared source code that named an engine module behind `EngineInterface` in `crates/rivet-source/src/source/engine_interface.rs`), and the target choice at `src/load/assemble.rs` (`warehouse_of`, `build_loader`, `ask_warehouse`; moved there 2026-12-16 from `src/load/mod.rs:512` and `:570`, with every other target branch of shared load code behind the `Warehouse` interface in `src/load/target.rs`, which each target module implements).

Each crate is a separate delivery (Steps). The module boundary a crate creates is the one the design rules already name; this ADR adds no new seam.

**Why `preflight` is split, not made a crate.** A separate `rivet-preflight` crate would cycle with `rivet-plan` (`preflight -> plan` 6 files, `plan -> preflight` 1). ADR-0042 step 3 (one catalog read for check and run) already moves in this direction. Each piece goes to the owner of its concern.

---

## Consequences

**Gains**

- Goal (a): layer direction and engine isolation between crates are enforced by the compiler. The step that moves a module removes the manual checks its move makes impossible: only the engine-branches ledger rows in `tests/offline/ledgers/engine-branches.txt` for imports the crate graph now forbids, and design rule 6's review item for those imports. Rows for imports that stay possible inside a crate are kept.
- Goal (b): CI and local checks run per affected crate. `cargo test -p rivet-load` and `cargo mutants -p rivet-load` run on one crate; the CI selection is *Steps*, step 8.
- Incremental `cargo check` and `cargo test` time is a side effect, not a criterion. Every step records the timing table (*Steps*, timing rule); the check is "no worse" within run-to-run noise. **Not measured yet.** The gain is for leaf edits once the engine and target crates exist (*Context*, edit census).
- Tests and mutants per crate: `cargo test -p rivet-load` and `cargo mutants -p rivet-load` run on one layer. Mutant scope follows the crate in `.cargo/mutants.toml`.

**What the crate graph does not hold**

- See ADR-0042, *What the crate graph does not hold* (owner 2026-12-13): a branch on the engine in shared code still compiles, layering inside `pipeline` and `load` is not held, and cross-crate `pub` items are not reported dead.

**Runtime**

- No change expected. `lto = "fat"` and `codegen-units = 1` keep codegen across crates as it is today. Each crate PR is benchmarked against the downloaded previous-release binary (`docs/bench/`), per the rule that a hot-path change carries a benchmark (Rust rule 6).

**Release build time**

- About the same, because fat LTO and the single codegen unit dominate the release build. Not measured yet; each step records the release build time next to its benchmark.

**Costs**

- Break the cycles first. `CYCLES` in `tests/offline/module_layer_guard.rs` pins every cyclic pair and is the single source for the list, the count and each pair's kind; the `Code` pairs, which product code closes, are `notify <-> pipeline`, `pipeline <-> preflight`, `plan <-> preflight`, `plan <-> source`, `preflight <-> source` and `error <-> seeded`. Each step cuts the product edges against the order of its layer before the crate moves, so the move is a compile, not a rewrite. The `TestOnly` pairs close when the test stops naming the module or the crate boundary moves its helper. `error <-> seeded` matters for step 1: `error` and `seeded` move to `rivet-core` together, so this pair is a cycle inside one crate that does not block the step; it closes when the two uses of `error` in `seeded.rs` are cut.
- `pub(crate)` becomes `pub` on the interfaces that cross a crate boundary. Each crossing item is named in the step PR.
- Path updates in the ledgers that name file paths (`tests/offline/ledgers/*.txt`, `.cargo/mutants.toml`, the census in `tests/offline/stand_census_ratchet.rs`, and `dev/pytools/pr_ready.py`).
- Feature flags are declared per crate (see Decision 5).
- The orphan rule for trait impls: an impl of a `rivet-core` trait for a type in another crate needs the type or the trait local to the impl's crate. The `Source` trait lives in `rivet-source`, so each engine crate implements it locally, and no engine implements a foreign trait for a foreign type.

---

## Steps

Each step is one crate, or step 4's load crate with its three target crates, one PR, behaviour-preserving, and proven by an old-versus-new binary oracle: the built `rivet` binary of `origin/main` and the binary of the PR run the same config on every engine the step touches, and the manifest, the parts and the state are byte-identical. Every step also runs a perf check against the previous release, removes the manual guard rows the compiler now enforces, and adds a seam-map row in `docs/dev/design-rules.md` if a seam moves.

| Step | Scope | Cut before the move (code-only pairs) | Done check |
|---|---|---|---|
| 0 | Precondition, lifted 2026-12-13 (owner): ADR-0044 work starts in parallel with the remaining ADR-0042 steps, product architecture first (ADR-0042 *Migration order*). | none | The step-1 cut list is the gate: each cut is a guard entry that the module-layer guard removes. |
| 1 | Extract `rivet-core` (`error`, `Secret`, `types` minus the two plan types, `sql`, `engine`, `scalar`). Record the timing table (*Steps*, timing rule). Enable the `unreachable_pub` lint in `rivet-core`, and declare the cross-crate `pub` items in the crate facade (*Crate facades*, 2026-12-19) instead of a separate check; `dead_code` covers what is behind it. | Cycles cut by the step-1 cut PR (2026-12-13), each by moving a test to the module it exercises: `error -> source`; `error -> connect` (the connect tests moved to `connect`, retry receives the coded error, per the process rule "A store's typed verdict decides a retry before any word of its text"); `error -> quality` (the test moved to `quality` tests); `redact -> cli`; `redact -> pipeline` (the logger tests moved to `cli`); `gcp_auth -> destination` (the opendal tests moved to `load::bq_rest`). Cut by the step-1 edges PR (2026-12-14): `sql -> config` (`sql/dialect.rs` imports `SourceType` from `engine`); `sql -> tuning` (`PROBE_BATCH_SIZE` is defined once in `sql::dialect`, the batch controller imports it from there); `gcp_auth -> load` (the scripted HTTP stand and its token constants moved from `load::bq_rest::stand` to the testkit module `test_stub::http`; `load::bq_rest::stand` keeps only `Stand::api`); `url_text -> config` and `url_text -> redact` (the state-key tests moved to `config/tests/source_state_key_authority.rs`). At the `rivet-core` extraction the test-only items that tests above `rivet-core` use must still move behind the testkit seam. `tests/offline/module_layer_guard.rs` fails on a `#[cfg(test)]` item or module of a crate that a module outside the crate names, unless it is gated `#[cfg(any(test, feature = "testkit"))]`: the crate's `testkit` feature declares it, so no list pins it (at 2026-12-14 the fourteen were `error::assert_coded`, `gcp_auth::TEST_RSA_PKCS8_PEM`, `gcp_auth::isolated_loader_for_test`, `host_env::remove`, `host_env::set`, `redact::routed_logger_for_test`, `types::characterization`, `types::kind::assert_engine_only_rows_are_declared`, `url_text::corpus` and the testkit modules `skip_log`, `test_arrow`, `test_budget`, `test_num`, `test_stub`). The guard does not see a `#[cfg(test)]` method inside an `impl`, so two more are owed outside it: `AdcCredentials::user_at_for_test` (used by `load::bq_rest` tests), and the inherent `impl Stand { fn api }` in `load::bq_rest::stand`, which becomes a free function or a local trait once `Stand` is in another crate. Cut by #1524 (2026-12-14): `error -> load` and `error -> manifest` (their tests moved to `load` and `manifest` tests). `tests/offline/module_layer_guard.rs` no longer reads a reference from a `rivet-core` module to a module outside it (amended 2026-12-20, owner): rustc, `cargo deny check` and the `Check (macOS)` job of `ci.yml` hold the edge. Open for step 1: `error <-> seeded`. `error` and `seeded` both move to `rivet-core` at step 1 (the `seeded.rs` row), so that pair is a cycle inside one crate and does not block the extraction; it stays pinned as a `Code` cycle until `seeded.rs:39-40` (`codes::SOURCE_VALUE_UNREPRESENTABLE`) and the `error::names_unresolved_host` call at `seeded.rs:73` are both cut. | The timing table (*Steps*, timing rule) is in the PR body. It is a "no worse" check, not a go/no-go gate. |
| 2 | `rivet-config` (`config`, `tuning`) and `rivet-state`. The persisted state key is pinned first (ADR-0042 D3). | `config -> source`; `config -> load`; `config -> plan` (the doc links of `tuning` stay doc links). Cut by the step-2 edges PR (2026-12-15), with the golden test of the persisted state (`src/state/migrations/golden.rs`: the schema of every ladder version, the rows and lease file names one store writes) pinned in its first commit: `config -> source` (the URL round-trip tests moved to `source::mssql` and `source::oracle`, the drain-mode default test to `source::cdc`); `config -> load` (the `deleted_flag` test moved to `load::plan`; the Secret Manager tests take the stand from `test_stub::http`); `enrich -> load` (the tests name `enrich`'s own `DELETE_FLAG_COLUMN`); `state -> connect` (the dial moved to `config::dial`, corrections below); `state -> destination` (`literal_parts` and the placeholder list moved to `config::destination`); `state -> manifest` (`file_token` moved to `state`, `manifest` re-exports it). The module-layer guard orders `enrich`, `quality`, `journal` and `state` below `connect`, `format`, `sql`, `destination` and `manifest`, as the crates are. Extracted by the step-2 crate PR (2026-12-16): `crates/rivet-config` holds `config`, `tuning`, `enrich`, `quality` and `journal`, `crates/rivet-state` holds `state` and depends on `rivet-config` and `rivet-core`; the `rivet` root re-exports each module under its old path, the log calls of the moved modules name their old `rivet::<module>` target so no log line changes, and the `#[cfg(test)]` items that tests in `rivet` use sit behind each crate's `testkit` feature. | Golden key test; byte-identical state. |
| 3 | `rivet-source` (`source`, `connect`) and the five engine crates, with each engine's preflight probe. | `source -> pipeline`; `source -> plan`; `source -> preflight`; `connect -> pipeline` (test code moves with the test or is placed above the crate); the engine match at `src/source/mod.rs:487` moves to the bin (Rule 7), and the 22 `create_source` callers (`grep -rn "create_source(" src`) take the factory as a value. Extracted in part by the step-3 crate PR (2026-12-17): `crates/rivet-source` holds `source` and `connect`, the five engine modules still inside `source`; the `rivet` root re-exports both under their old paths, the log calls of the moved modules name their old `rivet::source::…` / `rivet::connect::…` target, and the `#[cfg(test)]` items that tests in `rivet` use sit behind the `testkit` feature (the module-layer guard reads the gate). Cut by the step-3 engine-edges PR (2026-12-18), the edges from shared source code to an engine module and from one engine to another: the change-stream open, the anchor (resume, pin) and the capture prerequisites (`source/cdc/mod.rs` `create_change_stream`, `CdcPrerequisites::refuse_unmet_prerequisites`, `ensure_anchor`), `columns_from_grants_boundary`, `resolve_column_grants` and the column-denial check of `source/column_grants.rs` are methods of `EngineInterface` (`source/engine_interface.rs`), one impl per engine module (`source/<engine>/interface.rs`), and shared code takes the engine as a value; `create_source` and `connect` moved to the engine assembly `src/engines.rs` (Rule 7); `mysql::{flag_bool, is_spatial_native, time_outside_day, wkb_hex_of_internal}` moved to the shared `source/mysql_wire.rs`, and `postgres::pg_interval_to_iso8601` to the shared `source/interval_iso.rs`. `tests/offline/module_layer_guard.rs` (`no_shared_source_code_or_other_engine_names_an_engine_module`) fails on any path, code or test, from a file of `crates/rivet-source/src/` outside an engine module into `source::<engine>`, or from one engine module into another; it pins nothing. Open before the engine crates: the callers of `src/engines.rs` in `pipeline`, `plan`, `preflight` and `init` call the assembly by path; they take the engine as a value from the bin before `rivet-pipeline` and `rivet-plan` are extracted (Rule 7). Open for the preflight probes: `preflight/{mongo,mssql,mysql,oracle,postgres}.rs` call `preflight::{analysis, collect_diagnostics, cursor_expr, schema_error, type_report}` (the bin) and `plan::parse_column_overrides_pub` (layer 4), so no probe can move into an engine crate before those move down or are passed in. | Byte-identical oracle per engine; no engine crate depends on another (manifest check). |
| 4 | `rivet-load` (shared load interface, `format`, `destination`, `manifest`) and the three target crates `rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse`, each on `rivet-load` only. | `destination -> pipeline`; `load -> pipeline`; `load -> init`; `load -> preflight`; target dispatch in shared load code moves behind the target crate interface: `src/load/cdc.rs:71-73` (the `Warehouse` enum) and its product matches, `src/load/plan.rs:1000`, `:1041`, `:1056`, `:1116-1122` (`partition_expr` per target) and `:1163`, `src/load/target_range.rs:17-18`, `src/load/mod.rs:29-30`, `:232`, `:512`, `:570-571`, `src/load/orchestrate.rs:385`. Cut by the step-4 test-cuts PR (2026-12-16), test code only, which closed the pins `destination <-> pipeline`, `init <-> load`, `load <-> pipeline`, `load <-> preflight` and `pipeline <-> plan`: `destination -> pipeline` and `plan -> pipeline` (the WARN log capture moved from `pipeline::run::run_tail_tests` to the testkit module `test_stub::warn_log`); `load -> pipeline` (the snapshot-leg family test moved to `pipeline::cdc_job` tests; the cleanup tests lay a committed run with the `manifest` names, as `load::tests::commit_canonical` does); `init -> load` (the scaffold tests name `plan::load_settings`, which `load::plan` re-exports); `preflight -> load` (the test names `error::Refused`, which `load` re-exports). Still open in product code: `load -> init` (`is_creation_stamp` in `load::plan`) and `load -> preflight` (`key_admission`, `type_report` and `load_type_reports` in `load::plan`). | Byte-identical oracle per target; `pipeline -> destination` goes through the crate interface; each target crate's manifest lists `rivet-load` only. |
| 5 | `rivet-plan`, with the preflight pieces that belong to it. | Cut by the step-5 edges PR (2026-12-16): `plan -> preflight` (`ExportDiagnostic`, `HealthVerdict` and the warning types `Severity` and `Warning` moved to `plan::diagnostic`; `preflight` re-exports them); `preflight -> pipeline` (`preflight::postgres` calls `sql::strip_select_star_from`, the item `pipeline::chunked` re-exported); `plan -> pipeline` (test only: the WARN log capture the `plan::build` test reads is the testkit module `test_stub::warn_log`, shared with the step-4 test cuts). | Byte-identical oracle; no `plan` module imports `pipeline` or the bin. |
| 6 | `rivet-pipeline`. | none left (checked by the manifest) | Byte-identical oracle on every runner; the `rivet` bin only depends on the crates it names. |
| 7 | Tests per crate, closing step. Each step already moved the tests of its crate in its PR. This step moves what remains in `tests/offline` and `tests/live` that exercises one crate to that crate (`<crate>/tests/` or in-crate `#[cfg(test)]`). `tests/offline` and `tests/live` keep only cross-crate cycle tests (built `rivet` binary, config to delivered data). Helpers go through the `rivet-core` `testkit` feature. | none | The nextest names of the moved tests keep their count (before: in the suite binary; after: in the crate binary, the union is equal); the suite binaries shrink by the moved count. |
| 8 | CI by affected crate. Starts after step 1; its done check needs an engine crate, so it closes after step 3. A `dev/pytools` script (name chosen in this step) maps changed files to crates, adds reverse dependencies from `cargo metadata`, and runs nextest with `-p` per crate and cargo-mutants scope only for those. The full suite still runs on main and in the release gate. | none | A PR touching one engine crate runs only that crate's tests and its dependents, shown by the CI job log; a seeded mutant in an untouched crate is not scheduled, one in the touched crate is. |

**Timing rule (owner 2026-12-13).** Every step records a table of incremental `cargo check` and `cargo test --no-run` times, measured with `dev/pytools/crate_timing.py`, for an edit in `rivet-core` and an edit in a leaf crate, before and after the step, on one quiet machine. The check is "no worse" within the run-to-run noise of that machine, not a gain threshold. Step 1 is not a go/no-go point: after step 1 only `core` is out, so an edit in `load` still lands in the remaining big crate and shows no gain. The gain appears when the engine and target crates exist.

Each step also moves the tests of the crate it extracts into that crate in the same PR (tests per crate); the done check names the moved tests' nextest count, which must be equal before and after.

Each step's PR states the crate's dependency list before and after, and names the `pub` items it added.

---

## Crate facades (owner 2026-12-19)

- **What the split lost.** Before the split `rustc` reported an unused `pub(crate)` item through `dead_code`. After it, an item that crosses a crate boundary is `pub`, and `rustc` reports no unused `pub` item. The textual guard `tests/offline/cross_crate_pub_guard.rs` (a floor and the `PUB_UNNAMED_OUTSIDE` list) was the stand-in. It is replaced by the facade (the next bullets say what the compiler then holds).
- **Decision.** Each extracted crate gets private modules, a facade (`pub mod facade`, one nested `pub mod <module>` per module with explicit `pub use` items, in `facade.rs`), and `unreachable_pub = "deny"` in its `[lints]`. An item that is `pub` in a private module and not named by the facade is `unreachable_pub`, an error. An item that is `pub(crate)` and unused is `dead_code`, as before the split. The testkit stays `#[cfg(any(test, feature = "testkit"))] pub mod testkit` items inside the facade, gated the same way.
- **Callers name items through the facade.** The `rivet` root no longer re-exports whole modules of an extracted crate; it names the facade path. A flat list in `lib.rs` was weighed and not taken for `rivet-core`: about 4000 call sites in 308 files would change, and flat `Result` and `Error` collide with std names. The namespaced form keeps every `module::Item` path a caller already writes. The layer guard reads `facade::<module>::Item` as `<module>::Item` and does not count `facade.rs` as a module.
- **Order.** One PR per crate: `rivet-core`, then `rivet-config`, then `rivet-state`, then `rivet-source`. Each removes that crate's rows from `PUB_UNNAMED_OUTSIDE`; the last deletes `cross_crate_pub_guard.rs`. Every later crate (engine crates, `load`, `plan`, `pipeline`) is born with a facade.
- **What the compiler holds and what it does not.** An item behind the facade is `pub(crate)` after `unreachable_pub = "deny"`, so `rustc` reports it through `dead_code` when nothing uses it, as before the split. The facade's `pub use` list is the crate's declared interface, reviewed in each PR: `rustc` never reports an item a library crate exports, so an unused facade entry is NOT caught by the compiler. An unused method or field of a reachable type is not caught either. No textual guard, pin or floor stands in for these.

## Decided 2026-12-12 (owner)

The owner decided the open placements. They are in the Decision table above; this section records what was checked.

- **`preflight`**: split across its owners, not made a crate (see *Decision*). Its pieces go to `rivet-plan`, `rivet-core` (`categorize_source_error`, `source_error_hint`), the engine crates (the five per-engine probes, through ADR-0042 step 7) and the bin (`doctor` and the check report assembly).
- **`tuning` -> `rivet-config`.** It holds the profiles and the resolved `SourceTuning`. Its upward references are doc links only; none is code. Verified by `grep -rn "crate::" src/tuning` with the doc lines included, and the non-doc result is 0 outside `tuning`:
  - `src/tuning/profile.rs:6` (`//!`): `[crate::plan::build]`;
  - `src/tuning/profile.rs:150` (`///`): `[crate::plan::build]`;
  - `src/tuning/adaptive.rs:302` (`///`): `Box<dyn crate::source::Source>`;
  - `src/tuning/adaptive.rs:322` (`///`): `[crate::pipeline::chunked::exec::run_chunked_parallel]`.
- **`connect` -> `rivet-source`.** Its product code uses `config`, `error`, `unreachable` and `url_text`. Its only upward edges are test code: `src/connect/mod.rs` `#[cfg(test)]` blocks (from line 102 and 516) call `crate::pipeline::retry` and `crate::test_stub`. The real cycle was `src/error/retry.rs` (in its `#[cfg(test)] mod tests`) calling `crate::connect::describe_connect_error`; it was cut on 2026-12-13 by moving those tests to `connect`. `src/connect/postgres.rs:34` mentions `crate::init::postgres::connect` in a doc line only.
- **`manifest` -> `rivet-load`.** Its product code uses `config`, `destination`, `enrich`, `error`, `manifest` (itself), `state`. Its one `crate::pipeline` reference is a doc link at `src/manifest.rs:605` (`///`, `[crate::pipeline::validate_manifest::read_capped]`), so no code edge goes up.

**Top-level modules that no decision names yet**: `unreachable.rs` and `url_text.rs` (used by `connect`), `enrich.rs` (used by `manifest`), `redact.rs`, `resource.rs`, `workers.rs`, `quality.rs`, `journal.rs`, `notify.rs`, `mcp.rs`, `gcp_auth.rs`, `seeded.rs`, `fuzz.rs` and the `test_*.rs` files. Each goes to the crate of its first user at the step that moves it; `unreachable.rs` and `url_text.rs` need a decision before step 3, and `enrich.rs` before step 4.

## Placements of the undecided modules (owner, 2026-12-12)

Each row is the lowest crate that holds the module's code dependencies and that its users reach without an upward edge, except `mcp.rs`, which the owner placed in the binary crate (its reason is in its row). Edges are code only (`//!` and `///` excluded); a test edge is listed where it changes the placement. The census was run on `origin/main` at 8394e6c8 with `crate::` paths and `crate::{...}` groups. Rows added 2026-12-14 place the modules the crate table decides, so the table places every top-level module of `src/` once; `tests/offline/module_layer_guard.rs` reads the `rivet-core` set from it and fails when a module of its `LAYERS` has no row or two rows.

| Module | Recommended crate | Split or condition | Evidence (decides the crate) | Moves at step |
|---|---|---|---|---|
| `unreachable.rs` | `rivet-core` | none | `unreachable.rs:3` (`error`), `:4` (`url_text`); user `config/gcp_secret.rs:122` is layer 2 | 1 |
| `url_text.rs` | `rivet-core` | done 2026-12-14: the tests that called `config` and `redact` moved to `config/tests/source_state_key_authority.rs`, and `corpus::SOURCES` names `engine::SourceType` | no code edge in `url_text.rs:1-172`; users `config/source.rs:10` (layer 2), `secret.rs:40` (core) | 1 |
| `redact.rs` | `rivet-core` | `logger_tests` used `cli` and `pipeline`: they moved to `cli::logger_tests` on 2026-12-13 and build the logger through `routed_logger_for_test`, which moves behind the testkit seam at extraction. Its `test_budget` uses go to the testkit | code edges `error` (`:626`), `url_text` (`:66`, `:116`, `:385`); `secret.rs:19`, `:42` (core) and `config/source.rs:313` (layer 2) need it below config | 1 (`Secret` needs it) |
| `seeded.rs` | `rivet-core` | the `seeded!` macro is `macro_rules!` without `#[macro_export]` (`seeded.rs:18`, `:29`): it needs the export to reach the engine crates | code edge `error` only (`seeded.rs:39-40`); users in every layer (`preflight/doctor.rs:519`, `source/mssql/arrow_convert.rs:1009`) | 1 |
| `gcp_auth.rs` | `rivet-core` | the opendal token-endpoint tests that used `destination` moved to `load::bq_rest` tests on 2026-12-13; they use `isolated_loader_for_test` and `AdcCredentials::user_at_for_test`, which move behind the testkit seam at extraction. The stand helpers the token-endpoint tests use moved to `test_stub::http` on 2026-12-14 | code edge `error` only (`gcp_auth.rs:44`); user `config/gcp_secret.rs:11` (layer 2) | 1 |
| `host_env.rs` | `rivet-env` (moved from `rivet-core` 2026-12-20, owner: #1621) | the `#[cfg(test)]` overlay writers `host_env::set` and `host_env::remove` are used by `config`, `notify`, `destination`, `source/cdc` and `load` tests; they move behind the testkit seam at extraction (the `testkit` gate declares them to the guard) | no code edge in `host_env.rs` (it uses `std::env` only); users `gcp_auth.rs:786`, `:822` (core), `config/resolve.rs` (layer 2), `load/mod.rs` (layer 5); added 2026-12-14 with the module, which #1494 created after the census | 1 |
| `workers.rs` | `rivet-core` | none | code edge `error` (`workers.rs:153-154`); users `load/pool.rs:3` (layer 5), `pipeline/run.rs:75` (layer 7) | 1 |
| `resource.rs` | `rivet-core` | none | no code edge in `resource.rs`; user `pipeline/job.rs:1409`; public path `rivet::resource` used by `tests/offline/resource_smoke.rs` | 1 |
| `test_hook.rs` | `rivet-core` | none. It is not `cfg(test)`: `lib.rs` declares `pub(crate) mod test_hook;` without a gate | code edge `error` (`test_hook.rs:54`, `:60`); product callers `pipeline/commit.rs:287`, `pipeline/keyset.rs:1266` | 1 |
| `skip_log.rs`, `object_name.rs`, `test_arrow.rs`, `test_budget.rs`, `test_num.rs`, `test_stub.rs` | `rivet-core`, through a `testkit` feature: `#[cfg(any(test, feature = "testkit"))] pub mod testkit` | a `cfg(test)` module is compiled only for its own crate's tests, and the users are in several crates: `enrich.rs:1175` (layer 2), `load/clickhouse.rs:1876` (layer 5), `pipeline/sink/tests.rs:915` (layer 7). Each crate's dev-dependencies enable `rivet-core/testkit`. `test_budget.rs:51` uses `test_num` | no code edge in any of the four (`test_num` and `test_stub` have none); the fifth, `test_env`, is gone: #1494 replaced it with `host_env.rs` (its own row); `lib.rs` declares each `#[cfg(test)]`; `skip_log.rs` (the live-test skip recorder, no `crate::` path) added 2026-12-14; `object_name.rs` (the test object name minter, no `crate::` path) added 2026-12-15 | 1 (the testkit seam) |
| `enrich.rs` | `rivet-config` | the tests at `enrich.rs:577` onward that call `load` (`:599`, `:636`) move to `rivet-load` tests | code edges `config` (`enrich.rs:7`, `MetaColumns` and `RowHash`) and `error` (`:8`); users `source/cdc/mod.rs:1280` (layer 4), `manifest.rs:335` (layer 5) | 2 (before step 4) |
| `quality.rs` | `rivet-config` | the core test that called `quality::failure_message` moved to the `quality` tests on 2026-12-13, so no core test names `quality` | code edges `config` (`quality.rs:11`), `enrich` (`:12`), `error` (`:13`); users `pipeline/commit.rs:51`, `pipeline/finalize.rs:77` (layer 7) | 2 |
| `journal.rs` | `rivet-config` | none | code edge `enrich` only (`journal.rs:67`); users `state/journal_store.rs:2` (layer 3), pipeline (layer 7) | 2 |
| `notify.rs` | `rivet-pipeline` | `RunSummary` (`pipeline/summary.rs:42`) stays in `rivet-pipeline`; it does not move down | `notify.rs:2` (`use crate::pipeline::RunSummary`), used in `notify.rs:70`, `:103`; users `cli/dispatch.rs:93` (bin), `pipeline/job.rs:1572` (layer 7) | 6 |
| `mcp.rs` | the `rivet` binary crate (not `rivet-pipeline`, the lowest crate that could hold it) | none | engine edges `mcp.rs:10` (`connect::postgres::read_pinned`, see the corrections below), `mcp.rs:249` (`source::postgres::connect_client`), `mcp.rs:435` (`source::mysql::connect_pool`); the owner keeps these engine connects out of `rivet-pipeline`; user `src/bin/rivet-mcp.rs` | 6 |
| `fuzz.rs` | `rivet-pipeline`, behind feature `fuzzing` | none | engine items `fuzz.rs:31` (`source::postgres::cdc`), `:39` (`source::mongo::cdc`), `:63` (`preflight::table_from_simple_query`, `preflight/postgres.rs:247`); `:76` (`pipeline::strip_chunked_recovery_hint`); `lib.rs` gates it with `#[cfg(feature = "fuzzing")]` | 6 |
| `error.rs` | `rivet-core` | `categorize_source_error` and `source_error_hint` move in from `preflight`; the `#[cfg(test)]` `error::assert_coded` moves behind the testkit seam | crate table (*Decision*) | 1 |
| `engine.rs` | `rivet-core` | none | crate table (`SourceType` and its pure methods) | 1 |
| `scalar.rs` | `rivet-core` | none | crate table | 1 |
| `secret.rs` | `rivet-core` | none | crate table (`Secret`); it uses `redact` and `url_text` (their rows) | 1 |
| `sql.rs` | `rivet-core` | none | crate table (the SQL dialect); `sql/dialect.rs` imports `SourceType` from `engine` | 1 |
| `types/` | `rivet-core` | `ExportDiagnostic` and `HealthVerdict` go to `rivet-plan`; the `#[cfg(test)]` `types::characterization` and `types::kind::assert_engine_only_rows_are_declared` move behind the testkit seam | crate table | 1 |
| `config/` | `rivet-config` | none | crate table | 2 |
| `tuning/` | `rivet-config` | none | crate table | 2 |
| `state/` | `rivet-state` | none | crate table; it depends on `rivet-config` (corrections below) | 2 |
| `source/` | `rivet-source` | the engine modules go to their engine crates | crate table | 3 |
| `connect/` | `rivet-source` | `connect/postgres.rs` goes to `rivet-source-pg` (corrections below) | crate table | 3 |
| `format/` | `rivet-load` | none | crate table | 4 |
| `destination/` | `rivet-load` | none | crate table | 4 |
| `manifest.rs` | `rivet-load` | none | crate table; `manifest` -> `rivet-load` above | 4 |
| `load/` | `rivet-load` | the BigQuery, Snowflake and ClickHouse targets go to their target crates | crate table | 4 |
| `plan/` | `rivet-plan` | none | crate table | 5 |
| `pipeline/` | `rivet-pipeline` | `UnitPhase` and `BatchRunner` go to `rivet-core` | crate table | 6 |
| `preflight/` | `rivet` (the bin) | the column-plan pieces go to `rivet-plan` (step 5), each engine probe to its engine crate (step 3); the check report assembly and `doctor` stay | crate table | stays |
| `init/` | `rivet` (the bin) | none | crate table | stays |
| `cli/` | `rivet` (the bin) | none | crate table | stays |
| `engines.rs` | `rivet` (the bin) | its callers in `pipeline`, `plan`, `preflight` and `init` take the engine as a value from the bin before `rivet-pipeline` and `rivet-plan` are extracted (Rule 7) | the engine assembly (Rule 7): `of` hands out each engine module's `EngineInterface`, `create_source` and `connect` | stays |
| `main.rs` | `rivet` (the bin) | none | crate table | stays |
| `lib.rs` | `rivet` (the bin) | each new crate gets its own root; this one keeps the re-exports of the `rivet` package | the root of today's one library crate | stays |
| `bin/` | `rivet` (the bin) | none | the side binaries `rivet-mcp` (the `mcp.rs` row) and `seed` | stays |

**Corrections found while placing (the ADR text above needs them).**

- **`rivet-state` depends on `rivet-config`.** `state/mod.rs:116` and `state/checkpoint.rs`, `state/cursor.rs`, `state/run_status_store.rs` use `crate::config`, so the crate table is wrong to list `rivet-core` alone. The layer order is unchanged.
- **The dial the state store uses moves to `rivet-config` (2026-12-15).** `rivet-state` dials its PostgreSQL backend with the same TLS gate and client as the source, but `connect` goes to `rivet-source`, above `rivet-state`. The shared dial (`describe_connect_error`, `require_url_has_host`, `TlsRequiredError`, `require_tls_or_loopback`, `driver_runtime`, the TLS connector and `connect_client`) is `config::dial`, the lowest crate both users reach; `connect` re-exports it, so its source callers are unchanged, and keeps the pinned PostgreSQL reads and the wire recorder.
- **`connect/postgres.rs` is engine code in the shared crate.** It uses the `postgres` driver directly (`connect/postgres.rs:3`), but the table puts `connect` into `rivet-source`. It belongs to `rivet-source-pg` (its `read_pinned` is the one `mcp.rs:10` calls).
- **Step 1 cut list grew.** The step-1 cut PR (2026-12-13) cut `error -> quality`, `redact -> cli/pipeline` and `gcp_auth -> destination` as the table's step 1 row lists; #1524 cut `error -> load` and `error -> manifest` by moving their tests to `load` and `manifest` tests; only `error <-> seeded` stays open (inside `rivet-core`, see the table). Step 2 adds `enrich -> load` (`enrich.rs:599`, `:636`); the `url_text -> config` tests moved on 2026-12-14.
- **Cross-crate macro and test helpers need a seam.** `seeded!` needs `#[macro_export]`, and the `testkit` feature needs a dev-dependency line in each crate. Both are per-crate feature declarations under ADR Decision 5.

## Open items (owner 2026-12-13)

- **`pipeline` stays one crate in this ADR.** Its internal split is out of scope. It has the largest churn (68,966 lines, *Context*; 1027 file touches since 2026-09-13, *Context*, edit census), and it holds the runners and the code they share. Its split needs its own decision.

## Relation to other ADRs

- **ADR-0042** (engine interface and derived matrices): this ADR's step 0 was lifted on 2026-12-13, so the two run in parallel. Its D3 pins the persisted key before the identity moves; its D5 dialect module is the `rivet-core` `sql` part; its D7 keeps the driver and decoders per engine, which is the content of each engine crate.
- **ADR-0043** (stand registry and derived harness): the crate split changes the paths of the harness's ledgers and mutant patterns, so each step updates them in the same PR. The harness steps H1-H13 do not depend on this ADR.
- **ADR-0040** (invariants by construction): the layer guard it relies on becomes the compiler for the crate edges.
- **ADR-0025** (CDC refill loop inlined per adapter): the CDC reader stays in its engine crate.
- **ADR-0026** (first-party extension seam): no external crate implements the `Source` trait, so moving it into `rivet-source` does not change a public seam.

## Consequences of not doing it

- The layer and isolation rules stay a review item, held by cargo-deny `[bans]` in `deny.toml` (plus the compiler's E0433 for a reference with no manifest edge). The cyclic module pairs pinned in `CYCLES` stay (`tests/offline/module_layer_guard.rs` is the single source of the list, the count and each pair's kind), and a new cycle between two modules is found by that guard, not by the build; a new import inside an already-pinned pair is not flagged, because the pin is per pair.
