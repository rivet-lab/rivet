# ADR-0044: Layered Crates in One Workspace

- **Status:** Implemented (2026-12-23). Accepted by the owner 2026-12-12. Amended 2026-12-13 (owner): goals, no go/no-go measure, tests per crate, targets per crate, CI by affected crate. Owner decision 2026-12-13: ADR-0044 work starts in parallel with the remaining ADR-0042 steps, product architecture first. Amended 2026-12-19 (owner): crate facades (*Crate facades*). Amended 2026-12-21: the crate layers are one table that generates the `deny.toml` bans (*Decision*, rule 8; see #1634). Amended 2026-12-22 (owner): every crate is published to crates.io as `rivet-cli-<x>` (*Decision*, rule 9). Amended 2026-12-27 (owner): no database driver in a shared crate, its tests included (*Decision*, rule 8). Amended 2027-01-02 (owner): *One owner for each fact*, twice the same day: seven steps, then four more parts (7 to 10).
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
| `rivet-error` | `Error`, the one error type of the product, with `Code`, `ErrorKind`, `Retry` and the traits `Coded` and `OrCode`; every crate imports it under the name `anyhow` (amended 2026-12-25, owner: no error without a code) | no internal crate |
| `rivet-core` | `error` (with its verdicts, including `categorize_source_error` and `source_error_hint` from preflight), `Secret`, `types` (without `ExportDiagnostic` and `HealthVerdict`, which go to `rivet-plan`), the SQL dialect (`sql`), `engine` (`SourceType` and its pure methods), `scalar`, and the pure enums `UnitPhase` and `BatchRunner`, moved from `rivet-pipeline` (amended 2026-12-13, owner: ADR-0042 D8 decision 11) | `rivet-env`, `rivet-error` |
| `rivet-config` | `config`, `tuning` (profiles and the resolved `SourceTuning`) | `rivet-core`, `rivet-env` |
| `rivet-state` | `state` | `rivet-core`, `rivet-env` |
| `rivet-source` | the `Source` trait and the shared source code (`source` without the engine modules), and `connect` | `rivet-core`, `rivet-config`, `rivet-env` |
| `rivet-source-pg`, `-mysql`, `-mssql`, `-oracle`, `-mongo` | one crate per engine: its driver, row loop, decoders, CDC reader and catalog SQL text (ADR-0042 D7), and its preflight probe (`mongo.rs`, `mssql.rs`, `mysql.rs`, `oracle.rs`, `postgres.rs`, answered through the ADR-0042 step 7 capabilities) | `rivet-source` only, never another engine crate |
| `rivet-delivery` | `format`, `manifest` and the storage destinations local, GCS, S3 and Azure through opendal (`destination`) | `rivet-core`, `rivet-config`, `rivet-env`, `rivet-state` |
| `rivet-load` | the shared warehouse load interface: `load/` minus the three targets, `Warehouse`, `Targets` (the target choice the bin hands in as a value), load planning, and the pieces of `plan` and `preflight` that load planning reads (`load_settings`, `rollover`, `key_admission`, `ExportTypeReport`, `report_from_mappings`, `load_type_reports`) | `rivet-delivery`, `rivet-core`, `rivet-config`, `rivet-state`, `rivet-source` |
| `rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse`, `rivet-load-iceberg` | one crate per warehouse target: its loader, its SQL dialect, its type and partition rules (BigQuery also its compaction SQL, `bigquery::compaction`) | `rivet-load`, and below it `rivet-core`, `rivet-config`, `rivet-env` and `rivet-source`; never another target crate |
| `rivet-access` | the one owner of a command's source connections (`sessions`: `RunSessions`), above the engine crates; `testkit` gives the owner of a unit test | `rivet-source`, `rivet-config`, `rivet-core` |
| `rivet-plan` | `plan`, and the preflight pieces that belong to the column plan: `type_report` (`probe_mappings`, `capture_load_units`, `refuse_override_wire_mismatch_on`, `is_stream`, `finer_than_microsecond_of`), `chunk_sparsity_from_counts`, `overlay_measured_rows`, and the types `ExportDiagnostic` and `HealthVerdict` | `rivet-core`, `rivet-config`, `rivet-source`, `rivet-load`, and (amended 2026-12-21) `rivet-state` (`RunShape`, `ProgressKey`) and `rivet-delivery` (`destination::placeholder`, `manifest::SplitWindow`), which the plan contract names |
| `rivet-pipeline` | `pipeline` | `rivet-plan` and the crates below it |
| `rivet` (the bin) | `cli`, `init`, `main`, `doctor`, the check report assembly (what remains of `preflight` after the split), and the engine and target assembly (Rule 7) | every crate above |

Rules:

1. Dependencies point only downward in this table. A backward import fails to compile.
2. A seam's internals are closed by crate visibility: an item used across a crate boundary is `pub`, and everything else stays `pub(crate)` (Rust rule 5). `pub` is for a crate's real interface only.
3. An engine crate depends on `rivet-source` and on nothing else engine-specific, so the engine-isolation rule (design rule 6) is a property of the manifest.
4. The `rivet` binary is the only crate with `main`. `anyhow` stays at the CLI top (Rust rule 4); amended 2026-12-25: every crate may use `rivet-error`, the bottom crate that wraps it, because its `Error` cannot be built without a registered code.
5. Feature flags are declared per crate (`jemalloc`, `seeded`, the test hooks). The binary's features forward to the crates that own them, so `cargo build --no-default-features --features jemalloc` keeps its meaning.
6. A target crate (`rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse`, `rivet-load-iceberg`) depends on `rivet-load` only, which sits on `rivet-delivery`, never on another target crate, mirroring the engine crates.
7. Engine and target assembly (`SourceType -> Box<dyn Source>`, and the choice of target) lives in the `rivet` bin, or in a thin registry crate the bin owns. `rivet-pipeline` receives the factories as values from the bin and names no engine or target crate, so an engine or target edit does not rebuild `rivet-pipeline`. Today the engine assembly is `src/engines.rs` (`of`, the one engine switch, which hands out each engine module's `EngineInterface`, and `create_source` and `connect` over it; moved there 2026-12-18 from `src/source/mod.rs`, with every other engine branch of shared source code that named an engine module behind `EngineInterface` in `crates/rivet-source/src/source/engine_interface.rs`), and the target choice at `src/targets.rs` (`warehouse_of`, `build_loader`, `ask_warehouse`; moved there 2026-12-16 from `src/load/mod.rs:512` and `:570`, with every other target branch of shared load code behind the `Warehouse` interface in `src/load/target.rs`, which each target module implements).
8. The crate layers are one table, `[workspace.metadata.layers]` in the root `Cargo.toml`: a layer is a crate name or a glob for a family of crates (`rivet-source-*`, `rivet-load-*`), with the layers its crates may depend on. `python3 -m dev.pytools.layer_bans --write` generates from it the `[bans] deny` rows of `deny.toml`, one per workspace member, and cargo-deny refuses every other edge, dev-dependencies included. A new engine or target crate gets the rules of its family with no edit to the table; a member in no layer, or in two, is refused by the generator, and CI (`Security audit`) fails when `deny.toml` is not what the table generates. CI runs `cargo deny --workspace check`, so a crate the binary does not reach yet is graded too. A second table, `[workspace.metadata.drivers]`, names each third-party crate that speaks to one database and who may depend on it: the engine's own crate, `rivet-cli`, whose tests seed the databases, and for PostgreSQL also `rivet-config` and `rivet-state`, which reach the state database. The same command writes its rows, so a shared crate cannot take a driver, in its tests either.
9. (Added 2026-12-22, owner.) Every crate of the product is published to crates.io with each release, so that `cargo install rivet-cli` keeps working: `rivet-cli` depends on the others, and crates.io refuses a package whose dependency it does not hold. The package of `crates/rivet-<x>` is named `rivet-cli-<x>` (`rivet-core` and `rivet-config` belong to another author there); the directory, the library name `rivet_<x>` and the dependency key `rivet-<x>` keep the names this ADR uses. The names and the one version stand in `[workspace.dependencies]` and `[workspace.package]` of the root `Cargo.toml`. These crates have no stable API: each pins the others to its own version. `dev/pytools/publish_crates.py` publishes them.

Each crate is a separate delivery (Steps). The module boundary a crate creates is the one the design rules already name; this ADR adds no new seam.

**Why `preflight` is split, not made a crate.** A separate `rivet-preflight` crate would cycle with `rivet-plan` (`preflight -> plan` 6 files, `plan -> preflight` 1). ADR-0042 step 3 (one catalog read for check and run) already moves in this direction. Each piece goes to the owner of its concern.

---

## Consequences

**Gains**

- Goal (a): layer direction and engine isolation between crates are enforced by the compiler. The step that moves a module removes the manual checks its move makes impossible: only the engine-branches ledger rows in `tests/offline/ledgers/engine-branches.txt` for imports the crate graph now forbids, and design rule 6's review item for those imports. Rows for imports that stay possible inside a crate are kept.
- Goal (b): CI and local checks run per affected crate. `cargo test -p rivet-delivery` and `cargo mutants -p rivet-delivery` run on one crate; the CI selection is *Steps*, step 8.
- Incremental `cargo check` and `cargo test` time is a side effect, not a criterion. Every step records the timing table (*Steps*, timing rule); the check is "no worse" within run-to-run noise. **Not measured yet.** The gain is for leaf edits once the engine and target crates exist (*Context*, edit census).
- Tests and mutants per crate: `cargo test -p rivet-delivery` and `cargo mutants -p rivet-delivery` run on one layer. Mutant scope follows the crate in `.cargo/mutants.toml`.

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
| 3 | `rivet-source` (`source`, `connect`) and the five engine crates, with each engine's preflight probe. | `source -> pipeline`; `source -> plan`; `source -> preflight`; `connect -> pipeline` (test code moves with the test or is placed above the crate); the engine match at `src/source/mod.rs:487` moves to the bin (Rule 7), and the 22 `create_source` callers (`grep -rn "create_source(" src`) take the factory as a value. Extracted in part by the step-3 crate PR (2026-12-17): `crates/rivet-source` holds `source` and `connect`, the five engine modules still inside `source`; the `rivet` root re-exports both under their old paths, the log calls of the moved modules name their old `rivet::source::…` / `rivet::connect::…` target, and the `#[cfg(test)]` items that tests in `rivet` use sit behind the `testkit` feature (the module-layer guard reads the gate). Cut by the step-3 engine-edges PR (2026-12-18), the edges from shared source code to an engine module and from one engine to another: the change-stream open, the anchor (resume, pin) and the capture prerequisites (`source/cdc/mod.rs` `create_change_stream`, `CdcPrerequisites::refuse_unmet_prerequisites`, `ensure_anchor`), `columns_from_grants_boundary`, `resolve_column_grants` and the column-denial check of `source/column_grants.rs` are methods of `EngineInterface` (`source/engine_interface.rs`), one impl per engine module (`source/<engine>/interface.rs`), and shared code takes the engine as a value; `create_source` and `connect` moved to the engine assembly `src/engines.rs` (Rule 7); `mysql::{flag_bool, is_spatial_native, time_outside_day, wkb_hex_of_internal}` moved to the shared `source/mysql_wire.rs` (deleted on 2026-12-27: `flag_bool` is in `source::cdc::value`, the others went back to `rivet-source-mysql`), and `postgres::pg_interval_to_iso8601` to the shared `source/interval_iso.rs`. `tests/offline/module_layer_guard.rs` (`no_shared_source_code_or_other_engine_names_an_engine_module`) fails on any path, code or test, from a file of `crates/rivet-source/src/` outside an engine module into `source::<engine>`, or from one engine module into another; it pins nothing. Cut by the step-3 MongoDB load-edge PR (2026-12-21), the last edge from a crate below the bin into an engine module: `load::orchestrate` asked `source::mongo::id_types` whether a keyed CDC load's checkpoint mixes `_id` types, behind a `SourceType::Mongo` compare; the question is `EngineInterface::refuse_unloadable_checkpoint_keys` (MongoDB answers from `id_types`, every other engine accepts), `LoadArgs` carries the engine assembly `engines::of` from the bin as a value (Rule 7), the compare and its engine-branches row are gone, and the two refusal tests moved to the bin's `load_tests`, which sees every engine. Open before the engine crates: the callers of `src/engines.rs` in `pipeline`, `plan`, `preflight` and `init` call the assembly by path; they take the engine as a value from the bin before `rivet-pipeline` and `rivet-plan` are extracted (Rule 7). Cut for `pipeline` by the pipeline engines PR (2026-12-21): `pipeline` product code names no `engines::` item; it receives the assembly as the value `Engines` (`crates/rivet-source/src/source/engine_interface.rs`, `of` and `all`), which the bin passes as `engines::ENGINES` and which travels in `RunOptions`, `MetaConn`, `IdleSources`, `RunHarmBracket` and `single::Reader` or as a parameter; the `#[cfg(test)]` code of `pipeline` still names `engines::ENGINES`, and moves to a value the tests own when `rivet-pipeline` is extracted. Extracted by the step-3 oracle crate PR (2026-12-19): `crates/rivet-source-oracle` holds `source::oracle` and depends on `rivet-source`, `rivet-config` and `rivet-core` only; `src/engines.rs` names it behind the bin's `oracle` feature, the `rivet` root re-exports it under its old path, and cargo-deny `[bans]` in `deny.toml` holds its edges (an entry with `wrappers = ["rivet-cli"]`, and the crate in the wrappers of `rivet-core`, `rivet-config` and `rivet-source`). Moved by the step-3 preflight PR (2026-12-22): each engine's probe is `preflight.rs` in its engine module, answers the measured facts (`source::preflight::ProbeFacts`) through `EngineInterface::open_export_probe`, and `plan::analysis::assemble_diagnostic` gives the one verdict; `preflight::{cursor_expr, schema_error}` and the target choice of `plan::analysis` moved down to `source::preflight`, and the match on the engine is gone: `plan::preflight` (`get_export_diagnostic` for `rivet plan`, `diagnose_exports` for `rivet check`) takes the engines as a value, so `pipeline::plan_cmd` no longer calls `preflight`. Extracted by the step-3 Mongo crate PR (2026-12-19): `crates/rivet-source-mongo` holds `source::mongo` (its placement row), depends on `rivet-source`, `rivet-config` and `rivet-core` only, and `src/engines.rs` names it; the `rivet` root re-exports it as `rivet::source::mongo`, and cargo-deny `[bans]` in `deny.toml` holds its edges (an entry with `wrappers = ["rivet-cli"]`, and the crate in the wrappers of `rivet-core`, `rivet-config` and `rivet-source`). | Byte-identical oracle per engine; no engine crate depends on another (manifest check). |
| 4 | `rivet-delivery` (`format`, `destination`, `manifest`), `rivet-load` (the shared warehouse load interface, `load/`) and the three target crates `rivet-load-bigquery`, `rivet-load-snowflake`, `rivet-load-clickhouse`, each on `rivet-load` only. | `destination -> pipeline`; `load -> pipeline`; `load -> init`; `load -> preflight`; target dispatch in shared load code moves behind the target crate interface: `src/load/cdc.rs:71-73` (the `Warehouse` enum) and its product matches, `src/load/plan.rs:1000`, `:1041`, `:1056`, `:1116-1122` (`partition_expr` per target) and `:1163`, `src/load/target_range.rs:17-18`, `src/load/mod.rs:29-30`, `:232`, `:512`, `:570-571`, `src/load/orchestrate.rs:385`. Cut by the step-4 test-cuts PR (2026-12-16), test code only, which closed the pins `destination <-> pipeline`, `init <-> load`, `load <-> pipeline`, `load <-> preflight` and `pipeline <-> plan`: `destination -> pipeline` and `plan -> pipeline` (the WARN log capture moved from `pipeline::run::run_tail_tests` to the testkit module `test_stub::warn_log`); `load -> pipeline` (the snapshot-leg family test moved to `pipeline::cdc_job` tests; the cleanup tests lay a committed run with the `manifest` names, as `load::tests::commit_canonical` does); `init -> load` (the scaffold tests name `plan::load_settings`, which `load::plan` re-exports); `preflight -> load` (the test names `error::Refused`, which `load` re-exports). Cut by the step-4 part-1 PR (2026-12-18): `load -> init` (`is_creation_stamp` and the `stamp_key` fold it shares with `init`'s other stamp predicates moved to `rivet-core` `types::ident`, the lowest crate both users reach). Extracted by the same PR: `crates/rivet-delivery` holds `format`, `destination` and `manifest`, depends on `rivet-core`, `rivet-config` and `rivet-state`; the `rivet` root re-exports each under its old path, and the log calls of the moved modules name their old `rivet::<module>` target; the five opendal token-endpoint tests that drove `destination::retry_layer` moved from `load::bq_rest` tests to `destination::gcs` tests, the module whose layer they exercise. Still open in product code, so `load` stays in the bin until each is cut (the `load/` placement row): `load -> preflight` (`key_admission::{ColumnLanding, admit_load_keys, landings}`, `type_report::{ExportTypeReport, report_from_mappings}` and `load_type_reports` in `load::plan`; `type_report` is placed in `rivet-plan`, above `rivet-load`, so the cut is not a move down: `plan_loads` and the report-to-`LoadPlan` mapping need an input type `rivet-load` owns, or move above it); `load -> plan` (`plan::load_settings` re-exported by `load::plan` and `load::mod`, `plan::rollover::{MAX_PARTITIONS_PER_JOB, PARTITION_BUCKETS_KEY}` in `load::partition_budget`, `plan::build::continued_key` in `load::plan`); `load -> source` (`source::cdc::order` in `load::cdc`, `load::bigquery`, `load::snowflake` and `load::clickhouse`; `source::cdc::ChangeOp` in `load::part_lists` and `load::clickhouse`; `source::cdc::checkpoint_identity::RECOVER` in `load::plan`, `load::part_lists`, `load::target_range` and `load::clickhouse`; `source::cdc::resolve_checkpoint` and the engine module `source::mongo::id_types` in `load::orchestrate` and `load::plan`). The crate table puts `rivet-delivery` on `rivet-core`, `rivet-config` and `rivet-state` only, so each of these needs a placement decision before `load` and the three target crates can move. Cut by the step-4 part-2 PR (2026-12-20): `load -> init` was already cut by part 1 (`is_creation_stamp` lives in `rivet-core` `types::ident`); `load -> preflight` (`key_admission` moved to `rivet-load`; `ExportTypeReport`, `TypeReportRow`, `report_from_mappings` and `load_type_reports` moved to `rivet-load` `type_report`, `preflight::type_report` re-exports them); `load -> plan` (`plan::load_settings` and `plan::rollover` moved to `rivet-load`, `plan::build::continued_key` moved to `load_settings`; `plan` re-exports them); the target dispatch the shared driver still made by path (`assemble::warehouse_of`, `assemble::build_loader`, `assemble::ask_warehouse`) is the `Targets` value `rivet-load` receives (`LoadArgs`, `CompactArgs`, `LoadPlan::targets`, `probe_load_target`), implemented by the bin in `src/targets.rs` (Rule 7); `snowflake_rest -> bq_rest` (`no_attempt_made` and `truncate` moved to `rivet-load` `load`); the BigQuery compaction builders `cdc.rs` held (`compact_*`, `plan_compact_merges`, `MergeFilter`, `CompactArm`, ...) moved to `rivet-load-bigquery` `bigquery::compaction`. Extracted by the same PR: `crates/rivet-load` (`load` minus the targets, `load_settings`, `rollover`, `key_admission`, `type_report`), `crates/rivet-load-bigquery` (`bigquery` with `bigquery::compaction`, `bq_rest`), `crates/rivet-load-snowflake` (`snowflake`, `snowflake_rest`), `crates/rivet-load-clickhouse` (`clickhouse`); `rivet::load` re-exports every shared module under its old path and the crate root holds a window for each target module (those modules were private to `load`, so no old public path exists), the log calls name their old `rivet::load::…` targets, the `#[cfg(test)]` items that tests in `rivet` use sit behind each crate's `testkit` feature, and the tests of the shared code that name a target (the driver over the fake loader, planning, the CDC builders, the orchestrator, compaction, the part range checks) moved to `src/load_tests/` in the bin, because only the bin sees every target (a test of `rivet-load` cannot name a target crate: a dev-dependency on it would link a second copy of `rivet-load`). | Byte-identical oracle per target; `pipeline -> destination` goes through the crate interface; each target crate's manifest lists `rivet-load` only. |
| 5 | `rivet-plan`, with the preflight pieces that belong to it. | Cut by the step-5 edges PR (2026-12-16): `plan -> preflight` (`ExportDiagnostic`, `HealthVerdict` and the warning types `Severity` and `Warning` moved to `plan::diagnostic`; `preflight` re-exports them); `preflight -> pipeline` (`preflight::postgres` calls `sql::strip_select_star_from`, the item `pipeline::chunked` re-exported); `plan -> pipeline` (test only: the WARN log capture the `plan::build` test reads is the testkit module `test_stub::warn_log`, shared with the step-4 test cuts). Extracted by the step-5 crate PR (2026-12-21): `crates/rivet-plan` holds `plan` behind its facade (`facade::plan`, `unreachable_pub = "deny"`); the `rivet` root names `rivet_plan::facade::plan` under the old path, the log calls of the moved modules name their old `rivet::plan::…` target, and `plan::test_support::test_plan`, which tests in `rivet` use, sits behind the `testkit` feature. Cut by the same PR: `plan -> engines` (the catalog probe of `build_plan`, `build_plan_on`, `project_table_read`, `connect_source` and the cursor admission connects through `engines: fn(SourceType) -> &'static dyn EngineInterface`, which the bin passes as `engines::of`, Rule 7). Moved by the step-5 preflight PR (2026-12-21): `preflight/analysis.rs` (with `chunk_sparsity_from_counts`, `overlay_measured_rows` and the verdicts they recompute) is `plan::analysis`; the probe half of `type_report` that reads an open source (`report_units`, `unit_overrides`, `is_stream`, `probe_mappings`, `refuse_override_wire_mismatch_on`, `finer_than_microsecond_of`) is `plan::type_probe`; `table_from_simple_query`, the pure SQL helper `analysis` reads, moved from `preflight/postgres.rs` to `rivet-core` `sql`; the callers in `pipeline` name `plan` directly, and the probes in `preflight` reach `analysis` through `rivet_plan::facade::plan::analysis`. Still in the bin: `capture_load_units` and `collect_reports` with `resolved_units` and `readable_by_table`, which name engine modules (`source::mysql`, `source::mssql`, `source::oracle`, `source::postgres`) and `engines::connect`; they move once those reads are `EngineInterface` methods (after the engine-crate PRs). | Byte-identical oracle; no `plan` module imports `pipeline` or the bin. |
| 6 | `rivet-pipeline`. | `pipeline -> engines` cut in product code by the pipeline engines PR (2026-12-21, see step 3). `pipeline -> source::<engine>` cut in product code by the pipeline engine-modules PR (2026-12-21): the CDC baseline reads (`cdc_job::snapshot_targets`: the SQL Server capture-instance object and its two refusals, the MySQL baseline reads), the resume slot probe and drop (`cdc_release`), the keyed tables and the mixed key-type refusal (`cdc_job::refuse_mixed_id_types`, `cdc_opts`), the collection incarnation (`incarnation::bound_to_collection`) and the parallel key-range split with its per-range reader (`mongo_parallel`, the `KeyRange` trait) are methods of `EngineInterface`, answered once per engine; the MySQL zero-date texts (`zero_date_counts`, `zero_date_warning`) moved to the shared `source/mysql_wire.rs`, and from there to `pipeline/nulled_dates.rs`, which names the engine by `SourceType::product_name` (2026-12-27). Cut in test code by the pipeline engine-tests PR: the 23 `pipeline` tests that read through an engine crate or name an engine module (`mysql::fake_server`, `connect::postgres::wire_recorder`) moved to `src/pipeline_tests/` in the bin, with the fixtures they share in a `test_support` module of their source module; the other `pipeline` tests take `pipeline::TEST_ENGINES`, engines that answer their identity and refuse every read. Extracted by the step-6 crate PR: `crates/rivet-pipeline` holds `pipeline` and `notify`, depends on `rivet-plan` and the crates below it and on no engine crate (manifest and the generated cargo-deny bans); the `rivet` root re-exports both under their old paths, the `#[cfg(test)]` fixtures that tests in `rivet` use sit behind the `testkit` feature, and log lines of the moved code carry the target `rivet_pipeline::…` (declared in its changelog fragment). | Byte-identical oracle on every runner; the `rivet` bin only depends on the crates it names. |
| 7 | Tests per crate, closing step. Each step already moved the tests of its crate in its PR. This step moves what remains in `tests/offline` and `tests/live` that exercises one crate to that crate (`<crate>/tests/` or in-crate `#[cfg(test)]`). `tests/offline` and `tests/live` keep only cross-crate cycle tests (built `rivet` binary, config to delivered data). Helpers go through the `rivet-core` `testkit` feature. | none | The nextest names of the moved tests keep their count (before: in the suite binary; after: in the crate binary, the union is equal); the suite binaries shrink by the moved count. |
| 8 | CI by affected crate. Starts after step 1; its done check needs an engine crate, so it closes after step 3. A `dev/pytools` script (name chosen in this step) maps changed files to crates, adds reverse dependencies from `cargo metadata`, and runs nextest with `-p` per crate and cargo-mutants scope only for those. The full suite still runs on main and in the release gate. The script is `dev/pytools/affected_crates.py` (part 1, 2026-12-16). Part 2 (2026-12-21): until then every `src/` or `crates/` edit selected the whole workspace, because `rivet-core` scanned `src/` and `crates/` in two tests and the script took any mention of the manifest dir for a read of the whole tree. The scans whose subject is several crates are in `tests/offline/cross_crate_source_scans.rs`, and the script reads the literal prefix of a path built from the manifest dir. A test that reads the source of a crate its own crate does not hold belongs in `tests/offline`: in a lower crate it selects that crate and all its dependents for every edit of what it reads. | none | A PR touching one engine crate runs only that crate's tests and its dependents, shown by the CI job log; a seeded mutant in an untouched crate is not scheduled, one in the touched crate is. |

**Final check (owner 2026-12-21).** No behaviour change lands until every crate is split and the behaviour before and after the whole split is compared. The comparison is `make split-parity` (`dev/pytools/split_parity.py`); the same command checks one split PR (before = a release build of `origin/main`, after = a release build of the PR head). The nextest suite, live cells included, runs three times with `RIVET_BIN_OVERRIDE` naming a recording shim: over the before binary (for the final check, a downloaded release asset or a release build of a named main commit), over a release build of the tree under test, and over that build again. Each `rivet` a test starts through `rivet_bin()` is recorded: argv, config, exit code or signal, stdout, stderr, and the local files under the directories the argv and the config name (text as lines; Parquet as schema, footer metadata, a row digest and per-column digests; the SQLite state as each table's rows), read by `dev/release_oracle/duck.py`. A cloud destination, a warehouse, a Postgres state DB and source statements are compared only through each test's own junit verdict. A rivet a test starts without `rivet_bin()` is compared only through its junit verdict. A leaf the two runs of the tree under test disagree on is masked only for itself. A difference masked only by what was learned on other leaves, or lying only in numbers, quantities, spacing, a cut word or line order, is `suspect` and is read; counts and values are the rig oracle's to grade, in junit. Every `unstable` test is read too, including the file and state differences of a run that ended by a signal. The split is done when the report lists no `differs` that the changelog between the two binaries does not name, and every `suspect` and `unstable` row is read.

**Timing rule (owner 2026-12-13).** Every step records a table of incremental `cargo check` and `cargo test --no-run` times, measured with `dev/pytools/crate_timing.py`, for an edit in `rivet-core` and an edit in a leaf crate, before and after the step, on one quiet machine. The check is "no worse" within the run-to-run noise of that machine, not a gain threshold. Step 1 is not a go/no-go point: after step 1 only `core` is out, so an edit in `load` still lands in the remaining big crate and shows no gain. The gain appears when the engine and target crates exist.

Each step also moves the tests of the crate it extracts into that crate in the same PR (tests per crate); the done check names the moved tests' nextest count, which must be equal before and after.

Each step's PR states the crate's dependency list before and after, and names the `pub` items it added.

---

## Crate facades (owner 2026-12-19)

- **What the split lost.** Before the split `rustc` reported an unused `pub(crate)` item through `dead_code`. After it, an item that crosses a crate boundary is `pub`, and `rustc` reports no unused `pub` item. The textual guard `tests/offline/cross_crate_pub_guard.rs` (a floor and the `PUB_UNNAMED_OUTSIDE` list) was the stand-in. It is replaced by the facade (the next bullets say what the compiler then holds).
- **Decision.** Each extracted crate gets private modules, a facade (`pub mod facade`, one nested `pub mod <module>` per module with explicit `pub use` items, in `facade.rs`), and `#![deny(unreachable_pub)]` in its `lib.rs` (its `[lints]` until 2026-12-26; one shared `[workspace.lints]` table holds the rest). An item that is `pub` in a private module and not named by the facade is `unreachable_pub`, an error. An item that is `pub(crate)` and unused is `dead_code`, as before the split. The testkit stays `#[cfg(any(test, feature = "testkit"))] pub mod testkit` items inside the facade, gated the same way.
- **Callers name items through the facade.** The `rivet` root no longer re-exports whole modules of an extracted crate; it names the facade path. A flat list in `lib.rs` was weighed and not taken for `rivet-core`: about 4000 call sites in 308 files would change, and flat `Result` and `Error` collide with std names. The namespaced form keeps every `module::Item` path a caller already writes. The layer guard reads `facade::<module>::Item` as `<module>::Item` and does not count `facade.rs` as a module.
- **Order.** One PR per crate: `rivet-core`, then `rivet-config`, then `rivet-state`, then `rivet-source`. Each removed that crate's rows from `PUB_UNNAMED_OUTSIDE`; the last, `rivet-source` (2026-12-22, after `rivet-delivery`), deleted `cross_crate_pub_guard.rs`. Every later crate (engine crates, `load`, `plan`, `pipeline`) is born with a facade.
- **What the compiler holds and what it does not.** An item behind the facade is `pub(crate)` after `unreachable_pub = "deny"`, so `rustc` reports it through `dead_code` when nothing uses it, as before the split. The facade's `pub use` list is the crate's declared interface, reviewed in each PR: `rustc` never reports an item a library crate exports, so an unused facade entry is NOT caught by the compiler. An unused method or field of a reachable type is not caught either. No textual guard, pin or floor stands in for these.

## Decided 2026-12-12 (owner)

The owner decided the open placements. They are in the Decision table above; this section records what was checked.

- **`preflight`**: split across its owners, not made a crate (see *Decision*). Its pieces go to `rivet-plan`, `rivet-core` (`categorize_source_error`, `source_error_hint`), the engine crates (the five per-engine probes, through ADR-0042 step 7) and the bin (`doctor` and the check report assembly).
- **`tuning` -> `rivet-config`.** It holds the profiles and the resolved `SourceTuning`. Its upward references are doc links only; none is code. Verified by `grep -rn "crate::" src/tuning` with the doc lines included, and the non-doc result is 0 outside `tuning`:
  - `src/tuning/profile.rs:6` (`//!`): `[crate::plan::build]`;
  - `src/tuning/profile.rs:150` (`///`): `[crate::plan::build]`;
  - `src/tuning/adaptive.rs:302` (`///`): `Box<dyn crate::source::Source>`;
  - `src/tuning/adaptive.rs:322` (`///`): `[crate::pipeline::chunked::exec::run_chunked_parallel]`.
- **`connect` -> `rivet-source`.** Its product code uses `config`, `error`, `unreachable` and `url_text`. Its only upward edges are test code: `src/connect/mod.rs` `#[cfg(test)]` blocks (from line 102 and 516) call `crate::pipeline::retry` and `crate::test_stub`. The real cycle was `src/error/retry.rs` (in its `#[cfg(test)] mod tests`) calling `crate::connect::describe_connect_error`; it was cut on 2026-12-13 by moving those tests to `connect`. `src/connect/postgres.rs:34` mentions `crate::init::postgres::connect` in a doc line only. On 2026-12-26 the module left `rivet-source`: why a connect failed is `ConnectFailed` in `rivet-core`, named by each engine's dial, and only the pinned PostgreSQL reads of `rivet-source-pg` keep the name.
- **`manifest` -> `rivet-delivery`.** Its product code uses `config`, `destination`, `enrich`, `error`, `manifest` (itself), `state`. Its one `crate::pipeline` reference is a doc link at `src/manifest.rs:605` (`///`, `[crate::pipeline::validate_manifest::read_capped]`), so no code edge goes up.
- **2026-12-18 (owner): delivery and warehouse load are separate crates.** `rivet-delivery` holds `format`, `destination` and `manifest`; `rivet-load` holds the shared warehouse load interface and sits on `rivet-delivery`.

**Top-level modules that no decision names yet**: `unreachable.rs` and `url_text.rs` (used by `connect`), `enrich.rs` (used by `manifest`), `redact.rs`, `resource.rs`, `workers.rs`, `quality.rs`, `journal.rs`, `notify.rs`, `mcp.rs`, `gcp_auth.rs`, `seeded.rs`, `fuzz.rs` and the `test_*.rs` files. Each goes to the crate of its first user at the step that moves it; `unreachable.rs` and `url_text.rs` need a decision before step 3, and `enrich.rs` before step 4.

## Placements of the undecided modules (owner, 2026-12-12)

Each row is the lowest crate that holds the module's code dependencies and that its users reach without an upward edge, except `mcp.rs`, which the owner placed in the binary crate (its reason is in its row). Edges are code only (`//!` and `///` excluded); a test edge is listed where it changes the placement. The census was run on `origin/main` at 8394e6c8 with `crate::` paths and `crate::{...}` groups. Rows added 2026-12-14 place the modules the crate table decides, so the table places every top-level module of `src/` once; `tests/offline/module_layer_guard.rs` reads the `rivet-core` set from it and fails when a module of its `LAYERS` has no row or two rows.

| Module | Recommended crate | Split or condition | Evidence (decides the crate) | Moves at step |
|---|---|---|---|---|
| `unreachable.rs` | `rivet-core` | none | `unreachable.rs:3` (`error`), `:4` (`url_text`); user `config/gcp_secret.rs:122` is layer 2 | 1 |
| `url_text.rs` | `rivet-core` | done 2026-12-14: the tests that called `config` and `redact` moved to `config/tests/source_state_key_authority.rs`, and `corpus::SOURCES` names `engine::SourceType` | no code edge in `url_text.rs:1-172`; users `config/source.rs:10` (layer 2), `secret.rs:40` (core) | 1 |
| `redact.rs` | `rivet-core` | `logger_tests` used `cli` and `pipeline`: they moved to `cli::logger_tests` on 2026-12-13 and build the logger through `routed_logger_for_test`, which moves behind the testkit seam at extraction. Its `test_budget` uses go to the testkit | code edges `error` (`:626`), `url_text` (`:66`, `:116`, `:385`); `secret.rs:19`, `:42` (core) and `config/source.rs:313` (layer 2) need it below config | 1 (`Secret` needs it) |
| `seeded.rs` | `rivet-core` | the `seeded!` macro is `macro_rules!` without `#[macro_export]` (`seeded.rs:18`, `:29`): it needs the export to reach the engine crates | code edge `error` only (`seeded.rs:39-40`); users in every layer (`preflight/doctor.rs:519`, `source/mssql/arrow_convert.rs:1009`) | 1 |
| `console.rs` | `rivet-core` | added 2026-12-24; its `print!` family is `#[macro_export]`, so `#[macro_use] extern crate rivet_core` shadows the macros of std in every crate | code edges `error`, `seeded`; users in every layer that prints (`src/preflight/mod.rs`, `pipeline/validate_cmd.rs`) | 1 |
| `gcp_auth.rs` | `rivet-core` | the opendal token-endpoint tests that used `destination` moved to `load::bq_rest` tests on 2026-12-13; they use `isolated_loader_for_test` and `AdcCredentials::user_at_for_test`, which move behind the testkit seam at extraction. The stand helpers the token-endpoint tests use moved to `test_stub::http` on 2026-12-14 | code edge `error` only (`gcp_auth.rs:44`); user `config/gcp_secret.rs:11` (layer 2) | 1 |
| `http.rs` | `rivet-core` | none | no code edge; users `gcp_auth.rs` (core), `config/gcp_secret.rs` (layer 2), `destination/transport.rs` and the warehouse REST clients (layer 5); added 2026-12-24 with the module | 1 |
| `ca_file.rs` | `rivet-core` | none | code edge `error` only; users `destination/transport.rs` (layer 5) and the ClickHouse HTTP client (layer 6); added 2026-12-30 with the module | 1 |
| `host_env.rs` | `rivet-env` (moved from `rivet-core` 2026-12-20, owner: #1621) | the `#[cfg(test)]` overlay writers `host_env::set` and `host_env::remove` are used by `config`, `notify`, `destination`, `source/cdc` and `load` tests; they move behind the testkit seam at extraction (the `testkit` gate declares them to the guard) | no code edge in `host_env.rs` (it uses `std::env` only); users `gcp_auth.rs:786`, `:822` (core), `config/resolve.rs` (layer 2), `load/mod.rs` (layer 5); added 2026-12-14 with the module, which #1494 created after the census | 1 |
| `workers.rs` | `rivet-core` | none | code edge `error` (`workers.rs:153-154`); users `load/pool.rs:3` (layer 5), `pipeline/run.rs:75` (layer 7) | 1 |
| `runner.rs` | `rivet-core` | split from `pipeline/unit_driver.rs` on 2026-12-22; what a runner needs of an engine is `RunnerCapabilities` in `config/capability.rs` (layer 2) | no code edge in `runner.rs`; users `config/capability.rs` (layer 2), `pipeline/unit_driver.rs` (layer 7) | 6 |
| `resource.rs` | `rivet-core` | none | no code edge in `resource.rs`; user `pipeline/job.rs:1409`; public path `rivet::resource` used by `crates/rivet-core/tests/resource_smoke.rs` | 1 |
| `test_hook.rs` | `rivet-core` | none. It is not `cfg(test)`: `lib.rs` declares `pub(crate) mod test_hook;` without a gate | code edge `error` (`test_hook.rs:54`, `:60`); product callers `pipeline/commit.rs:287`, `pipeline/keyset.rs:1266` | 1 |
| `skip_log.rs`, `object_name.rs`, `test_arrow.rs`, `test_budget.rs`, `test_num.rs`, `test_fail.rs`, `test_stub.rs` | `rivet-core`, through a `testkit` feature: `#[cfg(any(test, feature = "testkit"))] pub mod testkit` | a `cfg(test)` module is compiled only for its own crate's tests, and the users are in several crates: `enrich.rs:1175` (layer 2), `load/clickhouse.rs:1876` (layer 5), `pipeline/sink/tests.rs:915` (layer 7). Each crate's dev-dependencies enable `rivet-core/testkit`. `test_budget.rs:51` uses `test_num` | no code edge in any of the four (`test_num` and `test_stub` have none); the fifth, `test_env`, is gone: #1494 replaced it with `host_env.rs` (its own row); `lib.rs` declares each `#[cfg(test)]`; `skip_log.rs` (the live-test skip recorder, no `crate::` path) added 2026-12-14; `object_name.rs` (the test object name minter, no `crate::` path) added 2026-12-15 | 1 (the testkit seam) |
| `enrich.rs` | `rivet-config` | the tests at `enrich.rs:577` onward that call `load` (`:599`, `:636`) move to `rivet-delivery` tests | code edges `config` (`enrich.rs:7`, `MetaColumns` and `RowHash`) and `error` (`:8`); users `source/cdc/mod.rs:1280` (layer 4), `manifest.rs:335` (layer 5) | 2 (before step 4) |
| `quality.rs` | `rivet-config` | the core test that called `quality::failure_message` moved to the `quality` tests on 2026-12-13, so no core test names `quality` | code edges `config` (`quality.rs:11`), `enrich` (`:12`), `error` (`:13`); users `pipeline/commit.rs:51`, `pipeline/finalize.rs:77` (layer 7) | 2 |
| `journal.rs` | `rivet-config` | none | code edge `enrich` only (`journal.rs:67`); users `state/journal_store.rs:2` (layer 3), pipeline (layer 7) | 2 |
| `notify.rs` | `rivet-pipeline` | `RunSummary` (`pipeline/summary.rs:42`) stays in `rivet-pipeline`; it does not move down | `notify.rs:2` (`use crate::pipeline::RunSummary`), used in `notify.rs:70`, `:103`; users `cli/dispatch.rs:93` (bin), `pipeline/job.rs:1572` (layer 7) | 6 |
| `mcp.rs` | the `rivet` binary crate (not `rivet-pipeline`, the lowest crate that could hold it) | none | engine edges `mcp.rs:10` (`connect::postgres::read_pinned`, see the corrections below), `mcp.rs:249` (`source::postgres::connect_client`), `mcp.rs:435` (`source::mysql::connect_pool`); the owner keeps these engine connects out of `rivet-pipeline`; user `src/bin/rivet-mcp.rs` | 6 |
| `fuzz.rs` | the `rivet` binary crate, behind feature `fuzzing` (it names engine modules, which Rule 7 keeps out of `rivet-pipeline`) | none | engine items `fuzz.rs:31` (`source::postgres::cdc`), `:39` (`source::mongo::cdc`), `:63` (`preflight::table_from_simple_query`, `preflight/postgres.rs:247`); `:76` (`pipeline::strip_chunked_recovery_hint`); `lib.rs` gates it with `#[cfg(feature = "fuzzing")]` | 6 |
| `error.rs` | `rivet-core` | `categorize_source_error` and `source_error_hint` move in from `preflight`; the `#[cfg(test)]` `error::assert_coded` moves behind the testkit seam | crate table (*Decision*) | 1 |
| `lenient.rs` | `rivet-core` | none (added 2026-12-27: `best_effort`, the one place that lets a failure go to the debug log) | no code edge; `error` re-exports it | 1 |
| `engine.rs` | `rivet-core` | none | crate table (`SourceType` and its pure methods) | 1 |
| `answer.rs` | `rivet-core` | none (added 2027-01-01, ADR-0047: the answer of an engine with its evidence) | code edge `engine` (the `enum_with_all!` macro); read by `rivet-source` and by the engine crates (layer 4) | 1 |
| `change_order.rs` | `rivet-core` | moved from `source/cdc/order.rs` | code edges: none; read by `config/capability.rs` (layer 2) and by the target crates, which name no source module for it | ADR-0042 closing (2026-12-22) |
| `durable.rs` | `rivet-core` | none | code edge `seeded`; read by the local destination (layer 5) and by the CDC position in `source/cdc/mod.rs` (layer 4) | 1 |
| `private_file.rs` | `rivet-core` | none (added 2027-01-01, issue #1100: a new file of rivet's own is readable by its owner only) | code edge `seeded`; used by `rivet-state`, `rivet-source`, `rivet-load` and `rivet-pipeline` | 1 |
| `egress.rs` | `rivet-core` | moved from `config/url.rs` on 2027-01-01, so that `gcp_auth` can ask it about the endpoints of a Google key | code edges `error`, `seeded`, `url_text`; used by `gcp_auth` and `config` | 1 |
| `scalar.rs` | `rivet-core` | none | crate table | 1 |
| `secret.rs` | `rivet-core` | none | crate table (`Secret`); it uses `redact` and `url_text` (their rows) | 1 |
| `sql.rs` | `rivet-core` | none | crate table (the SQL dialect); `sql/dialect.rs` imports `SourceType` from `engine` | 1 |
| `types/` | `rivet-core` | `ExportDiagnostic` and `HealthVerdict` go to `rivet-plan`; the `#[cfg(test)]` `types::characterization` and `types::kind::assert_engine_only_rows_are_declared` move behind the testkit seam | crate table | 1 |
| `config/` | `rivet-config` | none | crate table | 2 |
| `tuning/` | `rivet-config` | none | crate table | 2 |
| `state/` | `rivet-state` | none | crate table; it depends on `rivet-config` (corrections below) | 2 |
| `source/` | `rivet-source` | the engine modules go to their engine crates | crate table | 3 |
| `mssql/` | `rivet-source-mssql` | extracted by the step-3 part-3 PR (2026-12-19): `crates/rivet-source/src/source/mssql/` moved to `crates/rivet-source-mssql/src/mssql/`, the `rivet` root re-exports it as `rivet::source::mssql` and `src/engines.rs` names the crate; `preflight/mssql.rs` stays in the bin (step 3, open for the preflight probes) | crate table (one crate per engine); its manifest names `rivet-source`, `rivet-config` and `rivet-core` only | 3 |
| `mysql/` | `rivet-source-mysql` | extracted by the step-3 part-3 PR (2026-12-19): `crates/rivet-source/src/source/mysql/` moved to `crates/rivet-source-mysql/src/mysql/`, the `rivet` root re-exports it as `rivet::source::mysql` through the crate facade and `src/engines.rs` names the crate; `source/mysql_wire.rs` stayed in `rivet-source` until 2026-12-27, when its last items left (`flag_bool` to `source::cdc::value`, the zero-date texts to `rivet-pipeline`); `preflight/mysql.rs` stays in the bin (step 3, open for the preflight probes) | crate table (one crate per engine); its manifest names `rivet-source`, `rivet-config` and `rivet-core` only | 3 |
| `source/oracle/` | `rivet-source-oracle` | extracted 2026-12-19: `crates/rivet-source-oracle/src/source/oracle/`; the bin's `oracle` feature enables it, the `rivet` root re-exports it as `source::oracle`; its preflight probe `preflight/oracle.rs` stays in the bin (step 3 row) | crate table (one crate per engine) | 3 |
| `connect/` | `rivet-source-pg` | the pinned PostgreSQL reads; the shared half left `rivet-source` on 2026-12-26 (corrections below) | crate table | 3 |
| `source/mongo/` | `rivet-source-mongo` | none; extracted 2026-12-19, its preflight probe stays in the bin (step 3 row) | crate table (rule 3): its manifest names `rivet-source`, `rivet-config` and `rivet-core`; the `rivet` root re-exports it as `source::mongo` | 3 |
| `source/postgres/`, `connect/postgres.rs` | `rivet-source-pg` | extracted 2026-12-19 by the step-3 PostgreSQL crate PR: the `rivet` root re-exports both under their old paths, `src/engines.rs` names the crate; the PostgreSQL wire server of the tests moved to the `rivet-core` testkit (`test_stub::pg_wire`), which the shared `source` tests also read; the probe `preflight/postgres.rs` stays in the bin (step 3, open for the preflight probes) | crate table (one crate per engine); `connect/postgres.rs` by the corrections below | 3 |
| `format/` | `rivet-delivery` | none | crate table | 4 |
| `destination/` | `rivet-delivery` | none | crate table | 4 |
| `manifest.rs` | `rivet-delivery` | none | crate table; `manifest` -> `rivet-delivery` above | 4 |
| `load/` | `rivet-load`, and the targets in their crates; `src/targets.rs` and the cross-target tests stay in the bin | the BigQuery, Snowflake and ClickHouse targets go to their target crates; the step-4 part-1 PR (2026-12-18) moved `format`, `destination` and `manifest`, the part-2 PR (2026-12-20) moved `load` (step 4 row) | crate table | 4 |
| `load_settings.rs`, `rollover.rs`, `key_admission.rs`, `type_report.rs` | `rivet-load` | `load_settings` and `rollover` came from `plan/` and `key_admission` and the data and report half of `type_report` from `preflight/`, because load planning reads them and `rivet-plan` sits above `rivet-load`; the `plan` and `preflight` modules re-export them under their old paths | step 4 row (2026-12-20): the product edges `load -> plan` and `load -> preflight` | 4 |
| `bigquery/`, `bq_rest.rs` | `rivet-load-bigquery` | `bigquery/compaction.rs` holds the MERGE and script builders that `load/cdc.rs` held | crate table | 4 |
| `snowflake.rs`, `snowflake_rest.rs` | `rivet-load-snowflake` | none | crate table | 4 |
| `clickhouse.rs` | `rivet-load-clickhouse` | none | crate table | 4 |
| `iceberg/` | `rivet-load-iceberg` | none; a new target, never in `src/` | crate table; ADR-0046 | new |
| `targets.rs` | `rivet` (the bin) | none | the target assembly (Rule 7): `Assembly` implements `Targets`, which `rivet-load` receives as a value | stays |
| `load_tests/` | `rivet` (the bin) | the tests of the shared load code that name a target: only the bin sees every target | step 4 row (2026-12-20) | stays |
| `pipeline_tests/` | `rivet` (the bin) | the tests of the pipeline that need an engine crate: only the bin sees every engine | step 6 | stays |
| `sessions.rs`, `testkit.rs` | `rivet-access` | none | the one owner of a command's connections | 5 |
| `plan/` | `rivet-plan` | none | crate table | 5 |
| `pipeline/` | `rivet-pipeline` | `UnitPhase`, `BatchRunner` and `for_each_unit_phase!` are in `rivet-core` (`runner`); what a runner needs of an engine is `RunnerCapabilities` in `rivet-config`; `runner_of(plan)` and the reach of a phase stay here | crate table | 6 |
| `preflight/` | `rivet` (the bin) | the column-plan pieces go to `rivet-plan` (step 5), each engine probe to its engine crate (step 3); the check report assembly and `doctor` stay | crate table | stays |
| `init/` | `rivet` (the bin) | the catalog reads and engine facts live in each engine crate's `init.rs`, their shared parts in `rivet-source` `source/init/` (ADR-0042) | crate table | stays |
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

## Closing (2026-12-23)

All eight steps hold on `main`.

- Steps 1 to 6 hold at 0952ff34: the engine crates, the PostgreSQL connect code, the preflight probes, `rivet-plan`, `rivet-pipeline` and the generated layer bans.
- Step 7 (tests per crate) closed with #1630, #1653 and #1752. The union of nextest names is unchanged.
- Step 8 (CI by affected crate) closed with #1543, #1629, #1661 and #1755. #1755 edits one file of `rivet-source-mysql`: its `Affected crates` job selected `rivet-cli`, `rivet-cli-source-mysql` and `rivet-scenarios` for nextest and for mutants, and all 16 mutants it scheduled are in that file.

**What step 8 narrows and what it does not.** `rivet-cli` is selected by every edit: it depends on every crate, and its offline suite grades the whole tree. An engine or target edit therefore skips the unit tests of the other library crates, not the offline suite. An edit of `rivet-core` selects every crate. A file under `docs/`, `changelog.d/` or a crate's `Cargo.toml` selects the whole workspace, so a PR with a changelog fragment is not narrow.

**Final before/after check (2026-12-23).** The release build of 0952ff34 (the end of step 6) was compared with that of efe40825 (the last commit before the split) by `dev/pytools/split_parity.py`, on PostgreSQL, MySQL, SQL Server, Oracle and MongoDB, batch and CDC, with load and compact into ClickHouse. The recorder keeps every rivet call's exit code, output and files.

- 3,660 live tests: 3,620 pass on both builds, 40 fail on both for want of a server, a credential, a fixture or a DuckDB extension, 0 differ in outcome.
- The live check-equals-run matrix (3,560 calls) and the ClickHouse set (629 calls): 0 differences in exit code, message, file set, schema or value.
- 255 tests whose output differed or was unstable were recorded three times on each build, and the six left after that up to 14 times more. Each remaining variant comes from both builds or varies within one: races, parallel workers, times, sizes, or the recorder reading a directory the test was deleting.
- Log targets differ only by the declared renames to `rivet_core::` and `rivet_pipeline::`.

33 tests ran on both builds apart from that set, and their result is in the PR that adds this section: the back-off under load, the PostgreSQL standby, the all-stops debris tables and the open defects.

The BigQuery cells ran against live BigQuery: 73 tests pass on both builds, and the exit codes of their 356 calls are equal. The tests check the loaded tables; the tables of the two builds were not compared with each other.

Not covered: the Snowflake cells, the checks that need the DuckDB extensions, the SQL Server availability group and readable secondary, the Oracle `latin1` name cell, the 1M-row pressure test, and two cells that need a Google credential. The comparison with release 0.34.0 is separate: it grades changes made before the split.

## One owner for each fact (amendment 2027-01-02)

**Status of this section: accepted by the owner 2027-01-02, not built yet. Parts 7 to 10 were added the same day on his yes; he sees each of them before its merge.** The sections above split the code into layers. They do not say who owns a fact that several layers use. Between 0.35.0 and main b5272a7f, 78 fixes landed. 34 of them, and about as many open pull requests, repair a fact that had no single owner (counted by main cause, from the descriptions). The eight weak places of the project's topology, and what closes each:

| # | Weak place | Owner | Crate | Held by | Part, step |
|---|---|---|---|---|---|
| 1 | progress is written in six places | `DeliveryRecord`; which table it is about, `SourceTable` | `rivet-state`; `rivet-core` | compiler: the write methods are `pub(crate)`; a cursor moves only on a published run, a stream's position only on a roll | 2 and 3, steps 4 and 5 |
| 2 | "not known" is read as "fine" | `Answer` | `rivet-core`, asked in `rivet-source` | compiler: no way to read it but `settle`; ast-grep for a new question and for a yes made in shared code | 4, step 6 |
| 3 | a run asks again what it knows | the run owner; for a load, `looks` of PR 2288 and `RunSpecs` of PR 2290 | `rivet-access`; `rivet-load` | compiler: a runner gets a `Reader` without a catalog; the counts for the rest | 1, steps 2 and 3 |
| 4 | the state store has no owner | `CommandState` | `rivet-state`, opened by `rivet-engines` | the crate graph (cargo-deny) | 1, step 3 |
| 5 | a change stream is opened twice | the run owner | `rivet-access` | the question carries no address; the counts | 1, step 2 |
| 6 | 21 places connect past `RunSessions` | the run owner | `rivet-access` | compiler: no dialer in reach; cargo-deny | 1, step 2 |
| 7 | `check`, `doctor` and `run` decide apart | `AdmittedExport`, `AdmittedStream` | `rivet-pipeline` | compiler: a run starts from nothing else | 5, step 7 |
| 8 | extra requests are seen only after the merge | the request count in CI | `dev/release_oracle` | a required CI job | 6, step 1 |

Four processes of a run have no owner either, found by going through the processes the topology does not show (main b5272a7f, runs on PostgreSQL only):

| # | Weak place | Owner | Crate | Held by | Part, step |
|---|---|---|---|---|---|
| 9 | nobody counts the connections and the memory of all exports together | the run owner | `rivet-access` | compiler: a connection is handed out with a permit; the counts | 7, step 2a |
| 10 | the cost of a run grows with the history of the state | `CommandState` | `rivet-state` | the state counts, taken at two lengths of history | 10, step 3a |
| 11 | retry, exit code and notification are decided per command | `CommandEnd` | `rivet-core`; sent by `rivet-cli` | compiler: a command returns nothing else; the crate graph | 8, step 8 |
| 12 | a batch export and a stream convert one value by two paths | the converter `source::declared`; the decoders of an engine | `rivet-source`; `rivet-source-*` | compiler for declared columns; a generated matrix for the rest | 9, step 9 |

Two patterns behind the fixes are not in the tables. Which column is which between two runs is part 3. The order a server sorts a key type in is an `Answer` of the engine (PR 2277).

**The rule of every part.** A fact has one type, in the lowest crate that all its readers reach. Its fields are private, one place builds it, and a reader gets the decision, not the parts to decide with. What closes the old way is, in this order: it does not compile; the crate graph refuses it; an existing linter refuses it at zero hits. "Only X builds it" is a promise of the compiler only inside one crate: what a higher crate may call is open to every crate that lists the lower one. So where the builder and the type are in two crates, cargo-deny holds the rule, not the compiler. No text guard, no pin and no exception list is added. A way around that none of these holds is written down as such.

### 1. The run owner

**Problem.** A step of a run asks the source, and the state, by itself. `RunSessions` owns the first connection of a batch export (ADR-0011, amendments of 2026-12-27 and 2026-12-29), and 21 call sites in shared code dial past it. Engine crates dial too, because a question reaches them with the address of the source in it. Measured on main b5272a7f: a range `plan` opens four connections on every SQL engine, the types of a range export are asked three times on PostgreSQL and SQL Server, and one incremental export of 100 rows sends 16 requests to its source and 81 to the state store, one of them ten times. Eight fixes after 0.35.0 repair a question that an earlier fix added.

**Decision.** One command has one owner of everything it asks a database. The owner is a crate of its own, `rivet-access`, above the engine crates: it alone opens connections, decides which one answers, and keeps what was answered.

1. **Two halves of a dial.** To connect takes a dialer and an address. An engine crate has the dialer and is handed no address outside its `Dial` implementation. `rivet-plan` and `rivet-pipeline` have the address (the config) and never see a dialer. Only the owner holds both.
   - `connect` leaves `EngineInterface` for the trait `Dial`. `Engines::create_source`, `ResolvedRunPlan::connect` and the fallbacks `asked`, `lent` and `session` of the engine crates are removed.
   - A question of `EngineInterface` takes a lent connection in place of `url` and `tls`.
   - The PostgreSQL dial leaves `rivet-config` for `rivet-source-pg` in step 3, not in step 2: until the state store has its opener (point 5), `rivet-state` dials through it and may not depend on `rivet-source-pg`. While it is public in `rivet-config`, a runner can call it, and nothing holds that between the two steps.
   - `rivet-engines` returns a built owner, never a dialer.
   - Streams too: the replication connection and the connection for questions during the read come from the owner.
2. **A connection has a purpose.** The owner hands one out for a named variant: questions and rows of an export, a parallel worker, the load sampler, a stream, a retry after a lost connection. Questions and rows share one. The other variants are the only reasons for another connection, and the owner closes what nobody waits for.
3. **A fact is asked once per read.** Types, keys, table identity, server settings and the capture facts are methods of the owner. A fact lives as long as one read of one table on one connection, and goes with that connection: a retry may reach another server, a stream runs for days, and a second export of the table starts hours later. The server's settings live as long as the connection. A runner gets a `Reader`, which reads rows and has no catalog.
4. **A fact that must be fresh has its own method, named for the moment**: the primary key after a table's read, the harm counters before and after, the log position around a baseline, and what a stream asks after it saw a change of the table.
5. **The state store has one owner too**, `CommandState` in `rivet-state`, because `rivet-load` and `rivet-delivery` need it and have no source. It opens the store at the first use, hands the same one to every step, and gives a worker thread its own handle for a named purpose. It does not know how a store is opened: the trait for that is in `rivet-state`, its one implementation is in `rivet-engines`, and the bin passes it in. `StateStore::open` and its variants (`open_if_present`, `open_beside_if_present`, `open_at_ref`, `open_at_path`, `probe`) go there. Two more places dial by themselves and take the opener too: the session that renews a load's lease, which is a named purpose, and `copy_sqlite_to_postgres`. `StateStore::open_in_memory`, a store that keeps nothing, goes behind the feature `testkit`. A row that this command has read or written under its lease is not read again; what another process may write is read again after the lease or the claim that protects it.

A command is one process: with `--parallel-export-processes` each child has an owner.

**What an engine crate may do:** dial when the owner asks, answer one question over the connection it was given, read rows or a stream over it. It does not decide when, how often or over which connection.

**What holds it.**

| Way around | Held by |
|---|---|
| a runner, a planner or a command connects by itself | compiler: no dialer is reachable from `rivet-plan` and `rivet-pipeline`, nor from the CLI, which gets a built owner |
| an engine connects for one more question | the question carries no address, so nothing invites it; held by the gate's count, because an engine's own session or pool may keep an address |
| a runner dials PostgreSQL through the shared dial code | from step 3 on, `layers` and cargo-deny: the dial is in an engine crate, which only `rivet-engines` lists |
| shared code imports an engine crate to reach its dialer | `layers` and cargo-deny: only the assembly crate `rivet-engines` may depend on an engine crate; `rivet-cli` loses its `*` for them |
| an engine crate imports the owner | `layers` and cargo-deny: `rivet-source-*` does not list it |
| a runner asks the catalog for a fact the owner has | compiler: `Reader` has no catalog method; true once the last runner takes `Reader` |
| a step opens the state store, or makes a second `CommandState` | the crate graph: the opener is in `rivet-engines`, which only `rivet-cli` lists. To write another one takes a driver, and `[workspace.metadata.drivers]` with cargo-deny keeps `postgres` and, with a new row, `rusqlite` out of every crate above `rivet-state` but for tests |
| a product crate makes a store that keeps nothing | compiler, in the build of the binary: `open_in_memory` is behind `testkit`, which only dev-dependencies turn on |
| one more statement inside the owner or an engine's answer | the gate: exact connections and requests per mode and engine in `docs/bench/perf-reference.json`, with new cells for incremental, range, parallel, partition, snapshot, `plan`, `check`, `doctor`, `repair`, `apply` and `load`, and the same counts for the state store (part 6); today it has four modes, none of the state, and passed the growth of MongoDB `doctor` |

The rows held by the compiler each get a `compile_fail` test (part 6). No text guard, no list of exceptions, no `allow`.

**What nothing holds absolutely.** An engine crate links its driver and can call it. It has no address to call it with, and clippy's `disallowed_methods` could ban the driver's connect function only with an exception for the one dial, so the lint is not used here. Tests of `rivet-cli` seed databases through the drivers and keep that right (`[workspace.metadata.drivers]`), so a driver moved from the dev-dependencies of a crate to its dependencies is for a reviewer to see: cargo-deny does not tell the two apart.

**Layers.** `rivet-access` depends on `rivet-source`, `rivet-config`, `rivet-core`, `rivet-error`, `rivet-env`; `rivet-plan` and `rivet-pipeline` depend on it. `rivet-engines` depends on `rivet-source`, `rivet-access`, `rivet-state` and the engine crates; only `rivet-cli` depends on it. `rivet-access` does not see the state store: what it needs of it comes in as a value. `rivet-cli` exports the engine modules today (`src/lib.rs`), and its tests, four files of `src/pipeline_tests` among them, name engine crates. cargo-deny counts dev-dependencies, so step 2 moves the tests of one engine to that engine's crate, and the rest reach the engine modules through `rivet-engines`, which gives them behind `testkit` only. Rule 7 (the assembly lives in the bin or in a registry crate) is settled as the registry crate. Both crates are published (rule 9).

**Relation to ADR-0011.** `Source: Send` without `Sync` stays: one user at a time owns a connection. Its amendments of 2026-12-27 and 2026-12-29 (sharing in turn, one connection per export, streams) move with `RunSessions` into the owner. The row "open a source connection for an export of a run" of the seam map in `docs/dev/design-rules.md` names the owner, and its forbidden column ends, because what it forbids no longer compiles.

**Done when.**
- Each way around that the compiler or `layers` holds fails to compile or fails cargo-deny, each shown by its test or a planted edge.
- On five engines, in every mode and command of the inventory, connections and requests are at most those of 0.35.0. Connections per command: a batch export 1, a parallel one its workers, and one for the sampler where there is one; `plan`, `check`, `doctor`, `repair`, `reconcile`, `apply` 1 plus their workers; a stream its log connection and one for questions, or 1 where the engine asks over the log connection. MongoDB counts clients, three sockets each.
- Each fact is asked once per read of a table, apart from those of point 4, and the gate has the new cells.
- Exit codes, messages, files and persisted values are equal before and after (`make split-parity-pr`).

### 2. The delivery record

**Problem.** What an export has delivered is written in six places: the state store, `manifest.json`, `_SUCCESS`, the CDC checkpoint file, the slot on a PostgreSQL server and the warehouse table. Inside the state store it is spread over sixteen tables. Twelve say what was delivered (`run_status`, `export_metrics`, `file_manifest`, `export_state`, `export_progression`, `keyset_range`, `chunk_run`, `chunk_task`, `cdc_snapshot`, `cdc_slot_position`, `load_run`, `loaded_source_run`), and four say what a later run or load goes on with (`run_shape`, `export_load_spec`, `export_load_spec_run`, `load_spec_version`). On main b5272a7f product code outside `rivet-state` writes the twelve from 28 files and reads them from 34, each with its own rule, so `--resume`, `validate` and `load` give different answers about one run. Twelve fixes after 0.35.0 repair such a disagreement, and eight pull requests are open for more.

**Decision.** One owner keeps the record of what was delivered and how far reading went: `DeliveryRecord` in `rivet-state`. Progress is written through it only. Everybody else asks it.

**Why `rivet-state` and not a crate of its own.** The writes can be closed by crate visibility only in the crate that owns the tables. A crate above it would need them `pub`, and then every crate could call them. `CommandState` opens the store (*The run owner*, point 5) and hands out the record of an export, so nobody opens a store to reach it.

#### The owner

1. **Write side: a run is a value that changes type.**
   - `DeliveryRecord::begin()` gives an `OpenRun`.
   - `OpenRun::part()` stores the part and the resume mark that depends on it (page key, key range, chunk task) in one transaction.
   - `OpenRun::publish(write)` calls `write` for the manifest and gives a `PublishedRun` only when it succeeded. A run with nothing to publish has its own method, which moves no cursor.
   - Only `PublishedRun` can move the cursor of a finished read. `end()` stores the status together with the range that was read. The shape of a run, its load specs and its row in `export_metrics` are written by `begin()`, `part()` and `end()` too.
   - **A stream is not one read, so it has a value of its own, `OpenStream`.** It rolls many times while its run is open, for days with `until_current: false`. `OpenStream::roll(write)` stores the parts, calls `write` for the running manifest, and moves the position only when that succeeded. `OpenStream::quiet(end)` moves the position with no part and no manifest, to the end that was read: without it a quiet stream would never move, and a PostgreSQL slot would keep WAL until the disk of the source is full. It takes the end of a drain that read everything, so a stream stopped by its event cap does not move past what it left.
   - The position is written by the record, not by the reader. `Drain` in `rivet-source` hands out how far it read, in the form the stream stores (`checkpoint_of`), and no longer saves. The engines also save a start position without a `Drain`, Oracle and MongoDB inside the open: they return it, and the record stores it. Only then the trait `PositionStore` of PR 2209 and its adapter go. `rivet cdc --checkpoint` has no export and keeps a writer for its file. The source is told (`ack`) after the record stored the position, as today.
   - `rivet load` stores what it took through `DeliveryRecord::loaded()`. `state reset`, `state accept` and `repair` use methods named for them.
2. **Read side: one answer.** `DeliveryRecord::promise()` gives a `Promise`: every run that delivered, each with its `Standing` (own, read again, replaced, before the window, not told). From it a reader asks what is due at a place, and for which target table. The rule is the one of PR 2255.
3. **No state is not an empty record.** The read answers `Read(Promise)`, `NoState` or an error. `NoState` is the one case where `load` goes by the manifests, as today. A failed read is never an empty list (the rule "a failed question is not an empty answer").

#### Which of the six places stay

| Place | Stays | Role |
|---|---|---|
| State store | yes | The record. Its tables stay as they are, with one writer. |
| `manifest.json` and its per-run copies | yes | Written from the record. Consumers and a load without the state read it. For rivet with a state it is evidence of what lies at the destination, compared with the record, never a second source of progress. |
| `_SUCCESS` | yes | A marker for other tools, a checksum of the manifest. Rivet reads it as part of the evidence of ADR-0041 only. |
| CDC checkpoint file | no | The position becomes a row of the record (PR 2209). `rivet cdc --checkpoint` has no export and keeps its file. |
| Slot on a PostgreSQL server | yes | It tells the server what it may delete. Confirmed after the position is stored. The table `cdc_slot_position`, a second copy of it, goes (PR 2209). |
| Warehouse table | yes | The result, not a record. A load compares it with what the record says the last load left (PR 2247). |

**Order of writes, unchanged** (ADR-0001, ADR-0008): part file, part row with its resume mark, manifest, cursor or position, confirmation to the source, end of the run. The manifest cannot share a transaction with the state, so the record does not promise one. A crash between two writes leaves the later one missing, and the next run reads again.

#### What holds it

| Way around | Held by |
|---|---|
| a runner, `load` or a command writes a cursor, part, range, run status, baseline, position or loaded run by itself | compiler: the write methods of `Cursors`, `PartLog`, `KeysetRanges`, `ChunkRuns`, `ChunkTasks`, `BaselineLog`, `Runs`, `Loads`, `Progression`, `Metrics`, `Progress`, the run shape, the load specs and the position become `pub(crate)` |
| the final cursor moves before the manifest is written | compiler: `OpenRun` has no such method but one, for the page mark of a resumable full read by key, which is kept in the same column. That method refuses, with a coded error, a read that goes on past its stored key |
| a stream's position moves before its parts and the running manifest | compiler: `OpenStream` has `roll` and `quiet` only, and the write is not public |
| a part is logged without its resume mark, or the other way round | compiler: one method takes both |
| a reader builds its own list of due runs | compiler: the read methods those lists are built from become `pub(crate)`; the fields of `Promise`, `PromisedRun` and `Due` are private. `state files`, `state runs` and the other listings get rows of a type of their own, with private fields and no `==`, which can only be printed |
| a new case of `Standing` is forgotten by a reader | compiler, and clippy `wildcard_enum_match_arm`, which is already denied |
| SQL on the state tables from another crate | compiler: the store's connection is not public. cargo-deny: the drivers table names who may depend on the PostgreSQL driver and gets a row for `rusqlite` (`rivet-state`, and the tests of `rivet-pipeline` and `rivet-cli`, which have it now). |

The first three rows and the one on due runs each get a `compile_fail` test. Tests of other crates that plant rows get functions under `for_tests`, with names of their own, so the closed methods stay closed for them too. `for_tests` is public with no condition today and goes behind `testkit`. No text guard, no list of exceptions, no `allow`.

**What nothing holds.**
- `publish(write)` and `roll(write)` trust their caller: a `write` that returns success and wrote nothing compiles. The crash and lost-manifest tests hold this.
- Between step 1 and the end of step 3 of this part the write of the position is public, because the code that calls it is outside `rivet-state` until `OpenStream` exists and the engines return their start position.
- The page mark of a resumable full read moves the cursor's column before the manifest. The check in its one method holds this, not the compiler.
- `quiet(end)` trusts the end it is given, so a call while changes are held moves past them, and `ack` can be called without the record. Two tests hold this, by name: `an_idle_drain_checkpoints_the_drained_frontier_but_a_max_events_stop_does_not`, in main, and a live one that step 4 adds, `a_quiet_stream_moves_its_position_and_its_slot_frees_wal`, for a stream that stays open.
- The printed form of a listing can be parsed back.
- Code that has a destination can read a manifest and decide by it. `ManifestDestination` cannot be closed, because `load` without a state needs it. Review and the seam map hold this.
- A reader may ignore the runs marked "not told". The type makes them visible, not handled.
- **A state store put back from an older copy.** The record is in that store, so it cannot tell that it is old: the next run writes the same rows again, with exit 0. It stays outside this amendment; a mark at the destination would have to tell it, and that is a decision of its own.
- How old a `Promise` is. It is true when it is read. `load` reads it before it lists the prefix, and a type does not say so.
- Inside `rivet-state` any module can write. Only the crate boundary is closed.
- A part with no resume mark (a plain full or incremental read) whose row the state did not take is only logged today, and the run goes on. This stays as it is.

#### Steps

After the run owner for the source and for the state store, which take in PR 2285 and PR 2290. Each step is one pull request on main. Builder: the thread of PR 2255, but for step 1.

| Step | What lands | Behaviour | Takes in |
|---|---|---|---|
| 1 | The CDC position as a row, as built and checked in PR 2209. Then a move with no behaviour: the rules of `StreamPosition` from `rivet-load` to `rivet-state`, next to the row. They are not about loading; they need the config, the change order and the row, which `rivet-state` can see. Reading an old checkpoint file goes to the run owner's crate; the rules take the position the file holds as an input. The record writes the position, so no adapter is left outside `rivet-state`. `never_back` stays above, as the file of `rivet cdc` needs it too. `checkpoint_invalid`, `RECOVER` and `canonical_place` move from `rivet-source` to a crate both see. Builder: the thread of PR 2209. | changes, as listed in PR 2209 | 2209; 2251 is then reworked or dropped |
| 2 | Write side, batch: `OpenRun`, `PublishedRun`; parts, ranges, cursors, run status | none, but that a kill can no longer fall between a part's row and its resume mark | the run-end statement of 2200 |
| 3 | Write side, the rest: CDC with `OpenStream` (first the save leaves `Drain`, then the engines return the start position, then the trait goes), baselines, split units, `rivet load`, `repair`, `state reset` and `accept`, run metrics, the run shape and the load specs. The write methods close. | none | |
| 4 | `Promise`, and `--resume` asks it | changes: `--resume` reads again what is missing | 2200 and the record part of 2255 |
| 5 | `validate` asks it | changes: it fails when a file of an earlier run that is still due is gone | 2212 |
| 6 | `rivet load` asks it, per target table. The read methods close. | changes: it stops when a run nobody loaded is gone | 2234 |
| 7 | What the last load left in the table | changes: one warning | 2247 |

Steps 2 and 3 carry the architecture and change nothing a user sees. Steps 4 to 6 cannot be made without a change, because the separate rules they remove are the defect. They are already written and checked; they are laid onto the record, not written again. PR 2255 closes when step 6 is in.

Not needed by, and not replaced by, this part: 2259, 2269, 2272 (which table and which column, part 3), 2281 to 2284, 2288 (questions to the source and the warehouse, the run owner).

**Put to the owner with the steps:** whether a stream stores the positions of each run in `cursor_min` and `cursor_max`, which are empty for CDC today. No step above needs it.

#### Persisted formats

- **State schema.** 0.35.0 is at v43, main at v44. Step 1 takes v45 (`cdc_position`). Steps 2 to 6 add no version. Step 7 takes the next free one (`load_run.held`), and the nullable `source_database` of `loaded_source_run` another; the two are numbered in the order they land.
- **Manifest and `_SUCCESS`.** Version 1, same fields, same bytes.
- **Upgrade from 0.35.0.** The first command that writes migrates the state and leaves a copy of it (`docs/reference/state.md`, "The copy a migration leaves behind"). `validate` reads an older state without migrating it. No row is filled in afterwards: where an old run does not tell its range, the record takes it from the runs beside it, and where that fails the run is "not told": a warning, not a refusal. An interrupted run of 0.35.0 is continued. An old checkpoint file is read once and renamed to `<file>.moved-to-state`.
- **Way back.** 0.35.0 refuses a newer state by code (`RIVET_STATE_SCHEMA_NEWER`, exit 5) and changes nothing. This is so on main already, before this part. The way back is the one documented under "Rolling back an upgrade": put the copy back, and give each checkpoint file its old name. The copy does not know the runs made after the upgrade, so 0.35.0 reads their rows again. Manifests written after the upgrade are readable by 0.35.0.
- Both directions are run for steps 1, 4 and 6 with the released 0.35.0 binary, on five engines and both state backends, also over a run killed half way.

#### Done when

- No crate but `rivet-state` has a method that writes progress, and each row of the table above fails to compile, shown by its test.
- `--resume`, `validate` and `load` name the same missing files for the same state and destination. One test walks random runs, kills and deletions on five engines and compares the three answers.
- After steps 2 and 3, exit codes, messages, files and state rows are equal before and after (`make split-parity-pr`).
- State requests and connections of every mode and command are at most those of 0.35.0, and step 1 is counted together with the state owner: PR 2209 alone is above it. **Not met yet in one case:** with PR 2285 joined, the first run of a one-table stream on a new PostgreSQL state sends 1 to 6 requests more than 0.35.0 (PostgreSQL 100 for 99, MySQL 95 for 91, Oracle 91 for 87, SQL Server 101 for 96, MongoDB 97 for 91; counted by the thread of PR 2209 before its last change, which takes one read off). Two of them are the migrations v44 and v45, made once per state. Step 1 cuts the rest or the owner is asked before it merges. Idle and saving runs are at or below.
- The seam map names the record for "tell which delivered runs have to be at a destination" and for "read or write the state of a run".

### 3. The identity of a table and of a column

**Problem.** A load compares `engine:schema.table`. When the URL of an export is changed to another database that has the same table, and the prefix is new, `check`, `run` and `load` exit 0 and the rows of the second database overwrite those of the first (run on main with PostgreSQL and ClickHouse: 4 of 10 rows). A column is compared by name, and its type is taken from the newest run.

**Decision for a table.** `SourceTable` in `rivet-core` holds the engine, the database, the schema and the table. The manifest and the load ledger store it; the state's record of a found table moves to it after them.

1. The fields are private and there is no `==`. Two tables are compared by one function, which returns an `Answer`: the same, another one (by name, or by database), or not known because one side did not record a part.
2. Not known does not refuse: manifests and ledger rows of 0.35.0 have no database.
3. The host is not part of it. After a failover the same database has another address.
4. The database is the name the server gives, where a run asks for it already, and the name in the URL only on engines where the two cannot differ. On PostgreSQL a pooler can rename a database, and on Oracle the URL names a service, so there the URL is not used.
5. No new request. Where a run does not learn the database, it is not known.

**Decision for a column.** `RunColumns` in `rivet-state` holds the columns of one run with the marks the source's catalog gives them. It is read from the store only, and one function compares two of them and answers for each column: the same, renamed, made again under its name, new, gone, or not known. `key_change`, `type_change`, `one_column`, `lost_column` and `pin` of `rivet-load` and `changed_columns`, `cdc_added` and `column_replay` of `rivet-pipeline` take that answer. `Moves` of `rivet-pipeline` is where its rules come from.

**What holds it.**

| Way around | Held by |
|---|---|
| two tables are taken for one although a side did not record the database | compiler: no `==`, private fields, one comparing function that can say "not known" |
| a manifest or a ledger row is written without saying what is known of the database | compiler: the one constructor asks for it |
| a crate makes its own `RunColumns` and compares that | compiler: only the store builds it |

**What nothing holds.** A load needs the names and types of the columns to write its statements, so code can still compare them by hand. The text a message shows can be compared as text. A caller can give a wrong database. Two databases of one name on two servers are one database to this rule.

**Done when** (identity)**.**
- `identity_source` and `conflicting_source_ident` are gone.
- An append from another database stops on every engine and mode where the database is known; where it is not is listed for the owner. A manifest and a ledger of 0.35.0 still load.
- No module of `rivet-load` or `rivet-pipeline` but the one comparing function decides whether a column is the one it was.

### 4. The answers of an engine

**Problem.** The run owner decides who asks and how often. It does not decide what an answer means. `Ok(())`, `Ok(None)` and an empty list each say "checked, all is well", "not checked" and "does not apply", and shared code reads all three as permission. On main b5272a7f the traits `Catalog`, `EngineInterface` and `ChangeStream` have 51 methods, about 33 of them questions about an object of the user, and one of these (`column_nullable`) returns an answer that can say "not known". 72 implementations give a constant without asking anything.

**Decision.** A question about a user's object returns `rivet_core::answer::Answer`. ADR-0047 holds the rules, the shapes and the step order; this section says only where they sit among the owners.

1. **The type is in `rivet-core`, the question in `rivet-source`, the answer in the engine crate.** Shared code reads it in one way, `settle`, which makes it write the error for a no and for "not known".
2. **A list question gives one answer per element.** `ForEach<K, A>` (not in main yet) is built only from the whole list that was asked about, so an engine cannot leave an element out in silence.
3. **An answer that is a constant names its ground.** `Evidence::Fact` for what holds of every object on that engine, `Evidence::Asked` for the other question that refuses such an object. Both are enums; neither variant is in main yet.
4. **The run owner keeps answers, it does not interpret them.** A method of `rivet-access` gives the `Answer` of the engine on, with its evidence, and keeps it as long as the owner keeps that fact. It never turns one into a `bool`, an `Option` or a default. A failed question is an `Err` and is not kept as an answer.
5. **No answer outlives the command.** An answer is not written to the state store. What a later run needs of an earlier one is the delivery record's.

**What holds it.**

| Way around | Held by |
|---|---|
| shared code reads an answer and does not see that it was "not known" | compiler: `Answer` is opaque, with no `==`, no `{:?}` and no default; `settle` makes the caller name both |
| shared code answers "not known" with a yes of its own, as in `or_ask(\|_\| Ok(Answer::proven(..)))` | ast-grep: no `Answer::proven` in `rivet-plan`, `rivet-pipeline`, `rivet-load` and `rivet-cli`. At zero hits once the two in `cursor_admission.rs` move to `rivet-source`, in step 6. The compiler cannot hold it: the engine crates build answers too, so the constructor is public |
| an engine says yes and gives no ground | compiler: `Answer::proven` takes an `Evidence` |
| an engine leaves out an element of a list question | compiler: `ForEach` is private and made only from what was asked |
| a new question goes back to `Result<()>`, `Result<Option<_>>` or `Result<Vec<_>>` | ast-grep (`make lint-ast`), one rule per finished trait, no exceptions; to be written with the last step of that trait |
| a default method answers for an engine that said nothing | ast-grep: `no-trait-default-body`, in main |
| an answer is dropped | `clippy::let_underscore_must_use`, in main |
| a failed question becomes an empty answer | the rule "a failed question is not an empty answer" (clippy `disallowed-methods`), cited here, not repeated |

**What nothing holds.** An engine can be sure and wrong: nothing stops it from writing `Evidence::Catalog` without asking the catalog, or `Evidence::Fact` for something that is not one. Only the live test of the question finds that, one per question, on every engine, against the rows the server holds. A caller can also write a `refuse` that treats "not known" as fine, or reach `Answer::proven` under another name, which ast-grep does not see; each is one visible line in a review. The rule leaves out `rivet-source`, which is shared code too, because it makes answers for the engines (`catalog.rs`).

**Cost.** A question moves without a new request: what an engine can say is read by the statement it already sends. Requests and connections stay at or below those of 0.35.0, by the gate's exact counts. No question reads the rows of a table to answer about the table. Two places do so now: the NULL search of `column_nullable`, which PR 2284 removes, and `held_in_rows` of PR 2252 (PostgreSQL CDC, only for a table that was rewritten after a column was added), which has to be settled before step 1 lands.

**Order inside this part**, silent loss first. The owner changes what a question takes (a lent connection in place of an address), this part changes what it returns, so each signature changes once in each part.

1. What rows older than an added column hold, and whether it is the same column.
2. Which table a name stands for (built on `SourceTable`, part 3).
3. Which columns the login can read.
4. Keys that become equal in text, and times finer than a microsecond.
5. The remaining `refuse_*` and lists. Then the lint rule of each trait.

**Done when.**
- No question of the three traits returns `Result<()>`, `Result<Option<_>>` or `Result<Vec<_>>`, and the lint rule refuses a planted one.
- Each question has its live test on the five engines.
- Each refusal that 0.35.0 did not have is listed for the owner, one by one. This section approves none.

### 5. One decision for check, doctor and run

**Problem.** `check` exits 0 and the run of the night refuses, or the other way round. PRs 2240, 2244 and 2264 each repair one such rule. Most of the answer is in main: `plan_and_admit()` makes an `AdmittedExport` and `AdmittedStream::of()` an `AdmittedStream`, and `check` and `run` of a stream call the same one. Two gaps are left. A batch run does not take an `AdmittedExport`, it goes through its own steps, and `doctor` has admissions of its own (`admit_exports`).

**Decision.** An export is admitted in one place, and the value that says so is the only thing a run starts from. `check`, `plan` and `doctor` call the same function and print what it said. What can only be known once rows are read, is named as such by `check`, not left out. A refusal of `load` that the plan can tell already is asked through `Warehouse` by the same function.

**What holds it.** Compiler: the fields of `AdmittedExport` and `AdmittedStream` are private (the one of a batch export is public today), and the entry of each runner takes one of them. **What nothing holds:** a new refusal written inside a runner, past the admission. The live matrix `check_equals_run` finds it where it has a row.

**Done when** (decision)**.** A batch run starts from an `AdmittedExport` only, `doctor` has no admission of its own, and `check_equals_run` has a row for each refusal a run can raise before its first row.

### 6. What counts and what proves

**Counts before the merge.** What the compiler cannot hold here is one more request. Exact numbers exist for four modes, for the source only, and in the release gate only. PR 1991 counts a plain export's requests to the source in CI. The same proxy is put before a PostgreSQL state store, and the cells grow to the modes of part 1 and to `load`. The limit of each cell is the lower of two numbers: what main sends and what 0.35.0 sends, where main meets the second. Where main is above 0.35.0, the cell starts at the number of main, so that step 1 is green and nothing grows further, and the step that repairs it lowers the limit to that of 0.35.0 in its own PR. A new cell is shown to the owner with its number. The cells known to start above:

| Cell | main | 0.35.0 | Lowered by |
|---|---|---|---|
| MongoDB `doctor`, sockets; requests | 9; 25 | 6; 16 | step 2 |
| MySQL `plan`, requests | 28 | 24 | step 2 |
| MySQL range and `partition_by`, requests | 2 above 0.35.0 | | step 2 |
| SQL Server `partition_by`, requests | 36 | 33 | step 2 |
| SQL Server, every other export, requests | 1 above 0.35.0 | | step 2 |
| MongoDB CDC, five tables, requests | 40 | 31 | step 2 |
| 20 full exports on a PostgreSQL state, state requests | 1,103 | 983 | step 3 (PR 2285) |
| a second load, requests to ClickHouse | 23 | 22 | step 3 (PR 2288) |
| a second incremental load, statements to a PostgreSQL state | 38 | 28 | step 3 (PR 2290: 28) |
| a second CDC load with `initial: snapshot`, statements to a PostgreSQL state | 41 | 28 | step 3 (PR 2290: 30, so step 3 takes two more off) |

**Tests that must not compile.** A ban that the compiler holds is proven by a `compile_fail` doc-test. No required CI job runs doc-tests today: nextest skips them, and `nightly-live.yml` runs the ignored ones only. So step 1 adds `cargo test --doc --workspace` to the required CI. A `compile_fail` test passes for any error, a typing mistake included, so each has a twin beside it that differs in the banned call alone and compiles.

**Lints.** One rule is added for all parts: **a failed question is not an empty answer.** Clippy `disallowed-methods` refuses, at zero hits, the methods of `Result` that turn a failure into a default: `Result::unwrap_or_default` first, then `unwrap_or`, `is_ok_and`, `map_or`, and last `ok`. Clippy does not see `let Ok(x) = .. else { return Ok(()) }`, which hid one of the fixed defects, and `rivet-env` allows `disallowed_methods`; both are open. The first hit to repair makes a run stop when its destination does not answer. A user sees that, so this rule lands in step 6, shown to the owner, and not with an earlier step.

### 7. One limit of connections and memory

**Problem.** Each export counts its own `parallel`. Nobody adds them up. Twelve tables with `parallel: 16` under `--parallel-exports`, on a server with the default of 100 connections, took 96 of them: the server refused 402 of 926 logins of another application, and one export failed. With `parallel: 8` the server refused 1 login of 222, but memory rose to 580 MB, against 132 MB for one table. `check` compares the `parallel` of one export with the server's limit (`check_connection_limit`) and said nothing.

**Decision.** The run owner (part 1) holds one limit for all exports of a command.

1. **A connection comes with a permit.** The owner hands out a connection for a purpose and counts it until it is closed. The purposes of part 1 stay the only reasons for one.
2. **An export takes what it cannot do without in one step**: one permit for a batch export, one or two for a stream, by engine (its log and its questions). It waits for all of them and holds none while it waits, so two exports cannot block each other. A stream lends its permit to its baselines before they start, as `lend_to_baselines` does today.
3. **The limit takes workers away, never an export.** A parallel worker is asked for and may be refused: the export reads with the workers it has, and with none it reads over the connection it holds. The range and key runners cannot do the last yet.
4. **A lost connection keeps its permit**, so a retry does not wait for one.
5. **A stream without an end** (`until_current: false`) never gives its permits back. Its permits are taken off the limit at the start, and where such streams alone reach the limit, the command refuses at the start, and `check` says it.
6. **Memory is the second limit of the same permit.** A new worker starts only while the memory that the running workers hold is below the limit. It is not the memory of the process, which does not go down after a large export. A worker that runs is not stopped.
7. **Child processes share the limit.** With `--parallel-export-processes` the parent keeps the permits, gives a child its part when it starts, and hands the part on when it ends. It starts no child without one.
8. **`check` and `plan` tell the sum.** They ask the same function what the command would open, and name the exports that would get fewer workers.

The limit comes from what the run knows without a new request. Its default, and what happens on a server whose limit a run does not learn, are measured on five engines and put to the owner with the step. So is a setting for it: no flag and no key is added without his word.

**What holds it.** Compiler: a runner gets a connection only from the owner (part 1), and the permit is a private field of it, given back when it is closed. The limit's own numbers are held by a live cell: many wide exports beside another application, which must be able to log in.

**What nothing holds.** Two `rivet` commands started at the same time do not know of each other. Another application may take the connections that the limit left free. An engine's own pool counts as what it is told to hold (MongoDB opens three sockets for a client). The connections of the state store are not counted, and it may be on the same server.

**Done when** (limit)**.** On five engines the case above refuses no login of the other application and no export fails. One export alone opens as many connections and takes as long as on 0.35.0. The twelve exports together take no longer than on 0.35.0; if fewer workers make them slower, the step is reworked. All of it is measured before the merge, and the default is put to the owner with these numbers.

### 8. The end of a run

**Problem.** Each command decides by itself what its end is. When `rivet run` fails, a notification is sent; when `rivet load` fails, none is, so a nightly `run` and `load` can fail with nobody told. After a lost connection a batch export reads again and succeeds, and a stream stops with exit 2 until somebody starts it again. Ten fixes after 0.35.0 repair one such decision, and PR 2191 made them read the type or the code of an error, not its words.

**Decision.** An export or a table ends with one value, `CommandEnd` in `rivet-core`, next to the error codes and `classify_error`. It holds the run id, the status (with `degraded`), the rows, the duration, whether the schema changed, the error with the exit code that follows from its code, and whether a retry may help. The end of a command is the list of them.

1. **One function decides the retry.** It takes the class of the error, the attempts left and what is known of the delivery: nothing delivered, something delivered, or **not known**. It answers: again, stop, or stop because doing it again would deliver rows twice. The rule of a batch export comes from `decide_export_retry`. That rule does not know the third case, so it is not enough for a load: a connection lost after an `INSERT` or a job was sent may have delivered. There the rule is the one of `Repeat::Undelivered` of the ClickHouse loader: a request whose result is not known is not repeated. What may be repeated is the whole load, under the same lease, as a second `rivet load` is today.
2. **A stream goes on from its stored position.** After a lost connection it is opened again through the run owner, at the position the delivery record holds (`OpenStream`, part 2). So this step needs steps 2 and 4. Its attempts are counted from the last stored position, or a stream that runs for months would end at its fourth cut. On PostgreSQL the server may still hold the slot for the old reader (55006): the stream waits for it.
3. **One place notifies.** `rivet-cli` takes the ends of every command that reads a config and delivers (`run`, `apply`, `repair`, `load`), prints them, sends the notification and exits with the code. `rivet cdc` reads no config and has no webhook, so it takes only the exit code. `notify` is called from there only, and a run of many exports sends what it sends today, `schema_change` and `degraded` of a run that succeeded included. With `--parallel-export-processes` each child tells its own export, as today, and the parent tells only a child that ended without telling.
4. **The retry of one request stays where it is:** the object store's retry layer and the warehouse's poll loop repeat a request, not a run. They use the same classes.

**What holds it.** Compiler: the entry of each such command returns the list, and the fields of `CommandEnd` are private. The crate graph: `notify` leaves `rivet-pipeline` for `rivet-cli`, which no library crate may depend on, so a runner cannot call it. An export that ends early in a long run is told through a callback that `rivet-cli` passes in.

**What nothing holds.** The HTTP client is in `rivet-core`, so a runner could send a message by itself, and any crate could build a `CommandEnd`. A process killed from outside tells nobody. Code can loop over a failing call by itself; review and the gate's counts see it.

**Done when** (end)**.** On five engines, for each command: a failure sends a notification where one is configured; a connection cut once during a read is passed without a stop, with every row once in the warehouse, and a load cut after its request was sent does not write twice; the exit code is the one of the error's code. The number of requests of a run with no failure does not change.

### 9. One conversion of a value

**Problem.** A batch export and a stream convert a value by different code. With `columns: string` on one table, the stream wrote `double`, `real` and `bytea`, and the batch export refused them. Seven fixes after 0.35.0 repair a value that came out in two forms. ADR-0038 (CP12) already gives both modes one planner and one set of text renderers, and rejected routing every batch value through `RivetValue`, because the batch path must stay free of an allocation per cell.

**Decision.**

1. **A column named in `columns:` has one path**: the value of the source, then the converter `source::declared` in `rivet-source`. Batch, stream and `check` call it, so a pair of types is accepted or refused in one place. This amends the rejection in ADR-0038 for declared columns only.
2. **A column that is not declared keeps its decoder in each mode**, because a query result and a log carry it in different forms. Both decoders are in the crate of the engine. They share the planner, the number and date parsers and the text renderers (CP12); batch writes straight into the Arrow builder, and only the stream goes through `RivetValue`.
3. Nothing is converted after the file is written.

The converter is written and measured on a local branch: batch, `check` and stream give one answer for 924 pairs of ordinary and 1,946 pairs of edge values. The step lays it onto the new main.

**What holds it.** Compiler: a declared column is a type of its own, which only `source::declared` turns into a value. For the other columns no compiler can compare two decoders: a generated matrix reads each type of each engine through both modes and compares the files and the refusals. That one mode refuses what the other refuses is held by this matrix only.

**What nothing holds.** A type the matrix has no row for. A server that sends a value in a new form.

**Done when** (conversion)**.** The matrix has no difference on five engines, and each difference from 0.35.0 is listed for the owner. No export is slower than on 0.35.0, with a declared column or without. The local branch is not there yet: a few declared pairs cost 0.1 to 0.2 s more CPU for a million rows, and they are reworked before the merge.

### 10. The cost of a run does not grow with the history

**Problem.** After 100,000 runs (one export every five minutes for a year) the state store had 224 MB, and a run with nothing to read took 0.4 s instead of 0.05 s.

**Decision.** The whole history is kept (owner, 2027-01-02): nothing is deleted or thinned out by itself. What changes is how it is asked. A question of a run reads the rows it needs and not the history: it goes through an index to the newest run, to one export, or to the runs still open. What needs more than that is kept in a row that a statement the run already sends updates with it. `CommandState` owns these questions, so they are repaired in one place, after step 3. `DeliveryRecord::promise()` (part 2) lands later and names every run that delivered: the store answers it with what is still due, not with the whole history, and the two lengths are measured again after each of the steps 4 to 6.

Which questions grow, and the repair of each, comes from a measurement of every state statement and its plan on SQLite and PostgreSQL, with 1,000 to 1,000,000 runs. It is not finished; its result is written here before the step starts. A new index or table is a migration of the state, and the time it takes on a long history is part of that measurement.

**What holds it.** The state counts of part 6 get a second number and are taken at two lengths of history: on SQLite the steps of a full scan and of the virtual machine (`sqlite3_stmt_status`), on PostgreSQL the rows read from `pg_stat_user_tables`. No full scan of a table that grows with the history is allowed, and the second number must not grow with it for `run`, `cdc` and `load`.

**What nothing holds.** Commands that list the history (`state runs`, `state files`) read what they print. The store itself grows, and so does a backup of it.

**Done when** (history)**.** A run, a stream and a load over 1,000,000 runs of history take as long as over 1,000, on both stores, within the noise of the measurement. No statement is added to a run, and the upgrade of a long history is measured.

### Order of the steps

A step is one or more small PRs, each green by itself, and architecture lands before every other PR, which is then brought onto the new main. No step raises requests or connections, and after step 3 none is above 0.35.0 but for a run that fails and, with step 8, goes on. A step keeps exit codes, messages and files as they are, or lists for the owner what it changes.

| Step | What lands | Changes what a user sees | Takes in |
|---|---|---|---|
| 1 | this text; counts and doc-tests in CI (part 6) | no | 1991 |
| 2 | the run owner for the source (part 1, points 1 to 4, without the PostgreSQL dial) | two things: a run whose busy connection was taken for dead goes on (PR 2282), and MySQL CDC asks about the columns when the stream opens, not at the first change (PR 2242). As built, 2242 sends 2 to 4 requests more in a run that finds no change over a table with text in another character set than UTF-8; it is brought to 0.35.0 before it lands | 2281, 2282, 2283, 2242 |
| 2a | one limit of connections and memory for all exports of a command (part 7), a pull request of its own | yes: wide exports side by side get fewer workers, and `check` says so | |
| 3 | the owner of the state store (part 1, point 5), and the PostgreSQL dial moves to `rivet-source-pg` | no | 2285, 2290, 2288 |
| 3a | the cost of a run does not grow with the history (part 10) | the time of a run, and the format of the state | |
| 4 | the delivery record (part 2, its steps 1 to 7) | yes, in its steps 1 and 4 to 7 | 2209, 2200, 2212, 2234, 2255, 2247; 2251 is reworked or dropped |
| 5 | `SourceTable`, then `RunColumns` (part 3) | yes: a load from another database stops, and what the five PRs list | 2259, 2275; 2205, 2265, 2269, 2272 |
| 6 | the answers (part 4), and the lint "a failed question is not an empty answer" (part 6) | yes, each new refusal is listed; a run stops when the destination does not answer | 2284, 2277, 2279, 2239, 2248, 2252, 2260 |
| 7 | one decision for check, doctor and run (part 5) | yes: `check` and `doctor` refuse what the run refuses | 2240, 2244, 2264 |
| 8 | the end of a run (part 8) | yes: a failed `load` notifies, a stream goes on after a lost connection | |
| 9 | one conversion of a value (part 9) | yes: each value or refusal that differs from 0.35.0 is listed | the local branch of the converter |
| with each | the `compile_fail` tests, the cargo-deny rows and the lint rows of that step that change no behaviour | no | |

The steps are built at the same time on local branches and land in this order. Steps 2a, 3a, 8 and 9 change behaviour or a format, so the owner sees each before its merge.

**Tests go to their crates** (owner, 2027-01-02), in every step: a test lives in the crate that owns the code it tests, and when code moves, its tests move in the same PR. Only tests of the whole binary, such as the live cells, stay in the root `tests/`.

**Looked at and left as it is.** Locks and leases, temporary files, and the wait for a server that does not answer have one owner each.

## Relation to other ADRs

- **ADR-0042** (engine interface and derived matrices): this ADR's step 0 was lifted on 2026-12-13, so the two run in parallel. Its D3 pins the persisted key before the identity moves; its D5 dialect module is the `rivet-core` `sql` part; its D7 keeps the driver and decoders per engine, which is the content of each engine crate.
- **ADR-0043** (stand registry and derived harness): the crate split changes the paths of the harness's ledgers and mutant patterns, so each step updates them in the same PR. The harness steps H1-H13 do not depend on this ADR.
- **ADR-0040** (invariants by construction): the layer guard it relies on becomes the compiler for the crate edges.
- **ADR-0025** (CDC refill loop inlined per adapter): the CDC reader stays in its engine crate.
- **ADR-0026** (first-party extension seam): no external crate implements the `Source` trait, so moving it into `rivet-source` does not change a public seam.

## Consequences of not doing it

- The layer and isolation rules stay a review item, held by cargo-deny `[bans]` in `deny.toml` (plus the compiler's E0433 for a reference with no manifest edge). The cyclic module pairs pinned in `CYCLES` stay (`tests/offline/module_layer_guard.rs` is the single source of the list, the count and each pair's kind), and a new cycle between two modules is found by that guard, not by the build; a new import inside an already-pinned pair is not flagged, because the pin is per pair.
