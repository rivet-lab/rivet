# ADR-0044: Layered Crates in One Workspace

- **Status:** Accepted (owner 2026-12-12). Nothing in this ADR is implemented at its date; the steps in *Steps* are the target state, and step 0 waits for the ADR-0042 steps.
- **Date:** 2026-12-12
- **Context:** Facts at `origin/main` 3e47008e, each re-measured at that commit unless marked **(reported)**.
  - **One crate holds the product.** `rivet-cli` is one package. `src/**/*.rs` holds 287,932 lines (`find src -name '*.rs' | xargs cat | wc -l`). Module sizes in lines (`cat src/<m>/*.rs` per directory, re-measured at this commit): pipeline 68,966; source 68,124; load 35,910; state 17,742; config 16,643; preflight 12,490; init 11,734; plan 11,269; types 9,786; destination 4,306; cli 4,170; tuning 2,220; format 1,914; error 1,629; connect 1,380; manifest 1,122; sql 271.
  - **Layer direction and engine isolation are held by review and by a source-text guard.** Any module reaches any other through `crate::`, so the rule of design rule 6 (config -> plan -> source -> format -> destination/load -> state; shared code imports no engine module; engines do not import each other) is checked by the text guard `tests/offline/module_layer_guard.rs` and by the rows of `tests/offline/ledgers/engine-branches.txt`. The compiler checks neither.
  - **Cyclic module pairs, re-measured.** For each ordered pair (a, b), the count is the number of `.rs` files under `src/<a>/` that contain the path `crate::<b>` (a `use` or an inline path). Command, run from the repo root:

    ```
    /usr/bin/grep -rlE "crate::<b>\b" src/<a> | wc -l
    ```

    A pair is cyclic when both directions are above zero. The measured result is 20 cyclic pairs. The last column is the edge that goes against the layer order of the Decision (rank: core 0, config and state 1, source and engine crates 2, load 3, plan 4, pipeline 5, bin 6). An edge from a lower rank to a higher one is the one to cut; `connect`, `manifest` and `tuning` have no placement yet (see *Left to the owner*):

    | Pair | a -> b (files) | b -> a (files) | Edge against the order |
    |---|---|---|---|
    | pipeline <-> plan | pipeline -> plan 43 | plan -> pipeline 1 | plan -> pipeline |
    | pipeline <-> source | pipeline -> source 34 | source -> pipeline 1 | source -> pipeline |
    | error <-> source | error -> source 1 | source -> error 36 | error -> source |
    | config <-> source | config -> source 2 | source -> config 37 | config -> source |
    | source <-> types | source -> types 27 | types -> source 1 | types -> source |
    | pipeline <-> destination | pipeline -> destination 28 | destination -> pipeline 1 | destination -> pipeline |
    | config <-> load | config -> load 2 | load -> config 13 | config -> load |
    | config <-> plan | config -> plan 1 | plan -> config 14 | config -> plan |
    | connect <-> error | connect -> error 3 | error -> connect 1 | open (connect unplaced) |
    | connect <-> pipeline | connect -> pipeline 1 | pipeline -> connect 3 | open (connect unplaced) |
    | init <-> load | init -> load 1 | load -> init 1 | load -> init |
    | load <-> pipeline | load -> pipeline 2 | pipeline -> load 4 | load -> pipeline |
    | load <-> preflight | load -> preflight 1 | preflight -> load 1 | load -> preflight |
    | pipeline <-> preflight | pipeline -> preflight 7 | preflight -> pipeline 1 | pipeline -> preflight and preflight -> pipeline (preflight is in the bin: see *Left to the owner*) |
    | pipeline <-> tuning | pipeline -> tuning 5 | tuning -> pipeline 1 | open (tuning unplaced) |
    | plan <-> preflight | plan -> preflight 1 | preflight -> plan 6 | plan -> preflight |
    | plan <-> source | plan -> source 3 | source -> plan 5 | source -> plan |
    | plan <-> tuning | plan -> tuning 4 | tuning -> plan 1 | open (tuning unplaced) |
    | preflight <-> source | preflight -> source 9 | source -> preflight 2 | source -> preflight |
    | source <-> tuning | source -> tuning 7 | tuning -> source 1 | open (tuning unplaced) |

    The table is the path form. A `use`-statement-only count (the files whose `use crate::<b>` names `<b>`, grouped `use` included) finds 8 cyclic pairs; the path form finds 20. The pairs of the owner's previous count (pipeline <-> plan 43/1, pipeline <-> source 34/1, error <-> source 1/36, source <-> types 27/1, config <-> source 2/37) reproduce exactly. The count is over directories only: top-level files (`src/error.rs`, `src/engine.rs`, `src/scalar.rs`, `src/secret.rs`, ...) are not counted. Note that the count of `plan -> source` is 3 and of `source -> plan` is 5, so the cut is not the smaller count: it is the edge against the order.
  - **Engine identity is spelled per site.** Four enums name the engines: `SourceType` (`src/config/source.rs:558`), `CdcEngine` (`src/source/cdc/mod.rs:765`), `types::override_table::Engine` (`src/types/override_table.rs:9`) and `load::cdc::SourceEngine` (`src/load/cdc.rs:34`). ADR-0042 D3 derives the views from one type. A crate split makes each view's owner explicit: the engine identity has to sit in the lowest crate that names it.
  - **Persisted keys are built from the engine's `Debug` text.** `source_state_key` (`src/config/source.rs:611-619`). A crate move changes no key by itself, but a rename does; ADR-0042 D3 pins the key bytes before any move.
  - **Compile time is measured only as a whole.** The package is one Rust crate, so an edit in any module recompiles that whole crate. The incremental `cargo check` and `cargo test` times per edit are not measured yet; step 1 measures them.
  - **The release profile is whole-program.** `[profile.release]` sets `lto = "fat"` and `codegen-units = 1` (`Cargo.toml:242-245`). Codegen already crosses module boundaries; a crate boundary changes the inlining only where the crate is compiled separately, which fat LTO removes.
  - **The workspace already has two members.** `Cargo.toml:170-172`: `members = [".", "tests/scenarios"]`, `default-members` the same.

---

## Decision

The product is split into layered crates in the same repository, the same Cargo workspace and one `cargo build` that produces one `rivet` binary. No new repository and no separate build process. The crate graph is the layer guard: a backward import is a compile error, not a review item.

Target crates, lowest first:

| Crate | Holds | Depends on |
|---|---|---|
| `rivet-core` | `error`, `Secret`, `types`, the SQL dialect (`sql`), `engine` (`SourceType` and its pure methods), `scalar` | no internal crate |
| `rivet-config` | `config` | `rivet-core` |
| `rivet-state` | `state` | `rivet-core` |
| `rivet-source` | the `Source` trait and the shared source code (`source` without the engine modules) | `rivet-core`, `rivet-config` |
| `rivet-source-pg`, `-mysql`, `-mssql`, `-oracle`, `-mongo` | one crate per engine: its driver, row loop, decoders, CDC reader and catalog SQL text (ADR-0042 D7) | `rivet-source` only, never another engine crate |
| `rivet-load` | `format` and `destination` | `rivet-core`, `rivet-config`, `rivet-state` |
| `rivet-plan` | `plan` | `rivet-core`, `rivet-config`, `rivet-source`, `rivet-load` |
| `rivet-pipeline` | `pipeline` | `rivet-plan` and the crates below it |
| `rivet` (the bin) | `cli`, `preflight`, `init` and `main` | every crate above |

Rules:

1. Dependencies point only downward in this table. A backward import fails to compile.
2. A seam's internals are closed by crate visibility: an item used across a crate boundary is `pub`, and everything else stays `pub(crate)` (Rust rule 5). `pub` is for a crate's real interface only.
3. An engine crate depends on `rivet-source` and on nothing else engine-specific, so the engine-isolation rule (design rule 6) is a property of the manifest.
4. The `rivet` binary is the only crate with `main`. `anyhow` stays at the CLI top (Rust rule 4).
5. Feature flags are declared per crate (`jemalloc`, `seeded`, the test hooks). The binary's features forward to the crates that own them, so `cargo build --no-default-features --features jemalloc` keeps its meaning.

Each crate is a separate delivery (Steps). The module boundary a crate creates is the one the design rules already name; this ADR adds no new seam.

---

## Consequences

**Gains**

- Layer direction and engine isolation are enforced by the compiler. These manual checks are removed by the step that moves their module: the engine-branches ledger rows in `tests/offline/ledgers/engine-branches.txt` that the move makes impossible, and design rule 6's review item.
- Faster incremental `cargo check` and `cargo test` after an edit in a lower crate. **Not measured yet**; step 1 measures it and decides whether to continue.
- Tests and mutants per crate: `cargo test -p rivet-load` and `cargo mutants -p rivet-load` run on one layer. Mutant scope follows the crate in `.cargo/mutants.toml`.

**Runtime**

- No change expected. `lto = "fat"` and `codegen-units = 1` keep codegen across crates as it is today. Each crate PR is benchmarked against the downloaded previous-release binary (`docs/bench/`), per the rule that a hot-path change carries a benchmark (Rust rule 6).

**Release build time**

- About the same, because fat LTO and the single codegen unit dominate the release build. Not measured yet; each step records the release build time next to its benchmark.

**Costs**

- Break the cycles first. The table in Context lists 20 pairs; each step cuts the edges against the order of its layer before the crate moves, so the move is a compile, not a rewrite.
- `pub(crate)` becomes `pub` on the interfaces that cross a crate boundary. Each crossing item is named in the step PR.
- Path updates in the ledgers that name file paths (`tests/offline/ledgers/*.txt`, `.cargo/mutants.toml`, the census in `tests/offline/stand_census_ratchet.rs`, and `dev/pytools/pr_ready.py`).
- Feature flags are declared per crate (see Decision 5).
- The orphan rule for trait impls: an impl of a `rivet-core` trait for a type in another crate needs the type or the trait local to the impl's crate. The `Source` trait lives in `rivet-source`, so each engine crate implements it locally, and no engine implements a foreign trait for a foreign type.

---

## Steps

Each step is one crate, one PR, behaviour-preserving, and proven by an old-versus-new binary oracle: the built `rivet` binary of `origin/main` and the binary of the PR run the same config on every engine the step touches, and the manifest, the parts and the state are byte-identical. Every step also runs a perf check against the previous release, removes the manual guard rows the compiler now enforces, and adds a seam-map row in `docs/dev/design-rules.md` if a seam moves.

| Step | Scope | Done check |
|---|---|---|
| 0 | Precondition: the ADR-0042 steps are done (ADR-0042 *Migration order*). | Step 0 is not started before the ADR-0042 steps are done. |
| 1 | Extract `rivet-core` (`error`, `Secret`, `types`, `sql`, `engine`, `scalar`). Measure `cargo check` and `cargo test` after an edit in `load`, before and after the extraction. | The measurement decides whether to continue. The table of times is in the PR body. If the incremental gain is not material, the series stops after step 1 and this ADR is amended. |
| 2 | `rivet-config` and `rivet-state`. The persisted state key is pinned first (ADR-0042 D3). | Golden key test; byte-identical state. |
| 3 | `rivet-source` and the five engine crates. Cut `error -> source`, `config -> source` and `types -> source` (the edges against the order) before the move. | Byte-identical oracle per engine; no engine crate depends on another (manifest check). |
| 4 | `rivet-load` (`format` and `destination`). Cut `destination -> pipeline`, `config -> load` and `load -> pipeline`. | Byte-identical oracle per target; `pipeline -> destination` goes through the crate interface. |
| 5 | `rivet-plan`. Cut `plan -> pipeline`, `config -> plan`, `source -> plan` and `plan -> tuning` or the `tuning` placement. | Byte-identical oracle; no `plan` module imports `pipeline`, and `plan` imports no `bin` module. |
| 6 | `rivet-pipeline`. Cut `source -> pipeline`, `load -> init`, `load -> preflight` and the other edges against the order, after the placement of `preflight` and `tuning` is decided (*Left to the owner*). | Byte-identical oracle on every runner; the `rivet` bin only depends on the crates it names. |

Each step's PR states the crate's dependency list before and after, and names the `pub` items it added.

---

## Left to the owner

Not decided by this ADR; each is decided before the step that moves the module.

- **`preflight` placement.** The Decision puts it in the `rivet` bin. `pipeline -> preflight` (7 files) and `plan -> preflight` (1 file) reach it from below the bin, so either `preflight` moves down (its own crate above `plan`) or those 8 uses move out of the lower layers. Its edges to `source` (9 files, down, allowed) and from `plan` (6 files) show it sits between plan and the bin.
- **`tuning` placement** (2,220 lines). Edges: `pipeline -> tuning` 5, `tuning -> pipeline` 1, `plan -> tuning` 4, `tuning -> plan` 1, `source -> tuning` 7, `tuning -> source` 1. It is not in the table.
- **`connect` placement** (1,380 lines). Edges: `connect -> error` 3, `error -> connect` 1, `connect -> pipeline` 1, `pipeline -> connect` 3. It is not in the table.
- **`manifest` placement** (1,122 lines). No cyclic pair. It is not in the table.

## Relation to other ADRs

- **ADR-0042** (engine interface and derived matrices): this ADR starts after its steps (step 0). Its D3 pins the persisted key before the identity moves; its D5 dialect module is the `rivet-core` `sql` part; its D7 keeps the driver and decoders per engine, which is the content of each engine crate.
- **ADR-0043** (stand registry and derived harness): the crate split changes the paths of the harness's ledgers and mutant patterns, so each step updates them in the same PR. The harness steps H1-H13 do not depend on this ADR.
- **ADR-0040** (invariants by construction): the layer guard it relies on becomes the compiler for the crate edges.
- **ADR-0025** (CDC refill loop inlined per adapter): the CDC reader stays in its engine crate.
- **ADR-0026** (first-party extension seam): no external crate implements the `Source` trait, so moving it into `rivet-source` does not change a public seam.

## Consequences of not doing it

- The layer and isolation rules stay a review item. The 20 cyclic module pairs stay, and a new `crate::` import between them is found in review, not by the build.
