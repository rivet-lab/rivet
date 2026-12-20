# ADR-0045: Batch and CDC Runners Share One Runner Type, One Phase Vocabulary and the Engine Interface

- **Status:** Proposed (2026-12-20). Nothing in this ADR is implemented at its date; the steps in *Steps* are the target state. Owner review is needed before the first step.
- **Date:** 2026-12-20
- **Context:** Facts at `origin/main` ce637ba3, each re-checked at that commit. Line numbers are that commit's. The request named five gaps; each is checked below against the code, and the list is corrected where the code says otherwise.

  1. **No product type names batch-or-CDC.** Confirmed, and wider than the matrices.
     - The runner axis of both runner ledgers is `BatchRunner::ALL` plus a hand `cdc` column: `runner_columns()` (`tests/offline/chunking_matrix_guard.rs:1554-1560`) chains `"cdc"` after the labels, and `runner_matrix_columns_are_derived_from_the_batch_runners` (`:1574-1586`) has to prove by a text needle (`CDC_DRAIN`, `:1406`) that the hand column still names a live drain (`roll_all`). `docs/runner-coverage-matrix.yaml:9` and `docs/durability-ordering-matrix.yaml:10` declare the nine columns. ADR-0042 records it (`docs/adr/0042-engine-interface-and-derived-matrices.md:228`: "batch-or-CDC is no product enum yet").
     - The cells, parsed from the YAML (a cell is the value under a declared column): runner-coverage 42 rows x 9 columns = 378 cells (165 test, 213 na; the `cdc` column 26 test, 16 na); durability-ordering 20 rows x 9 columns = 180 cells (44 test, 134 na, 2 guarantee; the `cdc` column 13 test, 7 na).
     - The product spells the batch-or-CDC shape as a string where it persists it. `RunManifest.mode` (`src/manifest.rs:259-265`, "`batch` or `cdc`") is written from literals at `src/pipeline/manifest_writer.rs:170`, `src/pipeline/finalize.rs:817` and `src/pipeline/cdc/sink.rs:1103`, and compared from literals at `src/pipeline/frame.rs:17`, `:37`, `src/pipeline/cdc_job.rs:926` and `src/pipeline/prefix_gate.rs:66-70`, through `guard_manifest_mode` (`src/manifest.rs:974`, refusal `DEST_PREFIX_MODE_MISMATCH`). The run dispatch decides it a second way, `dispatches_to_cdc_runner` (`src/pipeline/job.rs:1278`), beside `BatchRunner::of` (`src/pipeline/job.rs:1355`).
     - `ProgressKey.mode` (`crates/rivet-state/src/state/cursor.rs:238-240`, `:319`) persists a third vocabulary (`chunked`, `keyset`, `cdc`). It is a progress shape, not the runner; this ADR does not change it (*Left to the owner*).
  2. **CDC does not run on the `UnitPhase` driver template, and its commit order has no phase enum.** Confirmed; the order has four steps, not three, and one boundary has no crash point.
     - The CDC roll, `roll_all` (`src/pipeline/cdc/sink.rs:327`), commits in this order: parts recorded (`:372`), the run-copy manifest written (`:401`), the checkpoint saved (`:410`), the source acked (`:413`). The final manifest is written after the drain (`:606-617`).
     - Its crash points are seven string hooks: `cdc_after_open` (`src/pipeline/cdc/mod.rs:95`, also a pause at `:96`), `cdc_before_resolve` (`:100`), `cdc_after_flush_before_ack` (`src/pipeline/cdc/sink.rs:388`, with the pause `cdc_after_parts_before_ack` at `:390` when the roll wrote a part), `cdc_after_checkpoint_before_ack` (`:412`), `cdc_after_ack` (`:414`), `cdc_after_ack_of_parts` (`:416`, when the roll wrote a part) and `cdc_before_manifest` (`:606`).
     - **No hook sits between the manifest write and the checkpoint save** (`:401` to `:410`). The batch boundary of the same meaning, `UnitPhase::ManifestUpdate` (`src/pipeline/unit_driver.rs:34`), has one.
     - The batch crash points are one table (`for_each_unit_phase!`, `src/pipeline/unit_driver.rs:25-38`) that unfolds the enum, its `ALL`, its hooks and the cells; `cells!` (`tests/common/cells.rs:100-205`) generates 4 phases x 16 runner rows = 64 crash cells in `tests/live/resilience_batch_crash.rs:752-760` (52 without the `oracle` feature). CDC has no such table: 0 generated CDC crash cells. The hooks are named by hand in 41 string literals across 14 files of `tests/live` (`grep -rhoE '"cdc_(after|before)_[a-z_]+"' tests/live | wc -l`), and `cdc_crash_hooks()` (`tests/offline/cdc_axis_matrix_guard.rs:126-146`) finds them by scanning the source text for `maybe_panic_at("cdc_`.
     - Running CDC through `drive_unit` itself does not fit the code: `drive_unit` (`src/pipeline/unit_driver.rs:248`) reads one unit through `Source::export` into one sink and commits one unit; a CDC roll commits every table sink of a multi-table stream at once and then acks the source, and its read loop stays per adapter (ADR-0025, ADR-0042 D7).
  3. **Engine-keyed CDC job steps in shared code.** Confirmed for the three named, and the list is short by six. Ledger rows from `cut -f1 tests/offline/ledgers/engine-branches.txt | sed 's/: .*//' | sort | uniq -c` (310 rows in all):
     - Named in the request: `snapshot_targets` (`src/pipeline/cdc_job.rs:450`; the SQL Server capture-instance fork at `:461`, the MySQL baseline-read fork at `:499`; 5 rows), `refuse_mixed_id_types` (`:291`, `!= Mongo` at `:297`; 1 row), `validate_cdc_resource_conflicts` (`crates/rivet-config/src/config/cdc.rs:544`, the match at `:579-625`; 4 rows).
     - Not named, same class: `file_anchor_of` (`src/pipeline/cdc_job.rs:266`, `== Postgres` at `:271`; 1 row), `continuous_shape` (`:373`; 3 rows), `FirstRun::of` and `FirstRun::release_after` (`src/pipeline/cdc_release.rs:59`, Postgres slot; 4 rows), `cdc_engine_opts` and `mongo_engine_opts` (`src/pipeline/cdc_job.rs:838`, `:819`; 10 rows), and the options enum they build, `CdcEngineOpts` (`crates/rivet-source/src/source/cdc/mod.rs:625-664`; `CdcEngineOpts::engine` 10 rows, `dispatch_cdc` in `src/cli/dispatch.rs` 10 rows). `CdcEngineOpts` is a fifth engine-variant enum: each engine's `open_change_stream` matches it and refuses the other four variants (`opts_of_another_engine`, for example `crates/rivet-source/src/source/postgres/interface.rs:113-118`), an invalid state the type allows (design rule 8).
     - The CDC job files name engine modules by path 12 times (`grep -noE 'crate::source::(postgres|mysql|mssql|oracle|mongo)::' src/pipeline/cdc_job.rs src/pipeline/cdc_release.rs src/pipeline/cdc/*.rs`): `cdc_job.rs` 8 (`:296`, `:305`, `:309`, `:313`, `:314`, `:463`, `:501`, `:832`), `cdc_release.rs` 2 (`:38`, `:44`), `cdc/sink.rs` 2 (`zero_date_warning`, `:906`, `:2292`). All of `src/pipeline` holds 22. ADR-0044 Rule 7 needs `rivet-pipeline` to name no engine crate.
     - `validate_cdc_resource_conflicts` cannot move behind `EngineInterface`: it runs at config load (`crates/rivet-config/src/config/mod.rs:500`), in `rivet-config`, and `EngineInterface` lives in `rivet-source`, which depends on `rivet-config` (ADR-0044 crate table). The call would be a backward crate edge.
     - `file_anchor_of` cannot read the existing `CdcResumeWithoutCheckpoint` answer: that answer is Supported for PostgreSQL and SQL Server (`crates/rivet-config/src/config/capability.rs:247-259`), while `file_anchor_of` excludes PostgreSQL alone. Reading it would change SQL Server's lost-anchor refusal.
     - The load-side twin of the Mongo check, `refuse_mixed_mongo_ids` (`src/load/orchestrate.rs:543-566`, 1 row), reads the same persisted record through `crate::source::mongo::id_types` (`:565`): a `load -> source::<engine>` edge that ADR-0044 step 4 part 2 owns.
  4. **`load::cdc::SourceEngine` is a fourth engine enum.** Partly corrected: it is derived from `SourceType` already. `TryFrom<SourceType>` (`src/load/cdc.rs:48-67`) asks the `CdcLoad` answer first and is called once (`src/load/plan.rs:1240-1244`). What remains:
     - an Oracle arm that raises `INTERNAL_LOAD_INVARIANT` (`src/load/cdc.rs:61-64`), unreachable behind the `CdcLoad` refusal;
     - the agreement of the four-variant layout with the `CdcLoad` answer is held by a test (`:735-760`), not by the type;
     - the engine branches `order_row` (`:108-115`) and `trusts_buffer_days` (`:316-318`): 14 ledger rows with the derivation's 9;
     - the layout it selects is already one row per engine in shared source code, `source/cdc/order.rs` (`crates/rivet-source/src/source/cdc/order.rs:134-191`, `ROWS` holds all five, Oracle's at `:145` with no ClickHouse arm), which imports `serde_json` only (`:3`). `src/load` reaches it by `crate::source::cdc::order` (`src/load/cdc.rs:30`, `src/load/bigquery/mod.rs:1062`, `src/load/snowflake.rs:918`), an edge `rivet-load` cannot keep: its manifest lists `rivet-core`, `rivet-config` and `rivet-state` only (ADR-0044 crate table; `crates/rivet-delivery/Cargo.toml` on #1589 has the same three).
  5. **`rivet-pipeline` stays one crate (ADR-0044 *Open items*); its batch/CDC split needs its own decision.** Measured here. Batch files are `unit_driver`, `single`, `keyset`, `mongo_parallel`, `fan_in`, `key_space`, `split`, `partition_expand`, `parallel_children`, `governor`, `chunked/`, `sink/`; CDC files are `cdc_job.rs`, `cdc_release.rs`, `cdc/`; the rest of `src/pipeline` is shared.
     - Size: `cat src/pipeline/cdc_job.rs src/pipeline/cdc_release.rs src/pipeline/cdc/*.rs | wc -l` gives 8,132 of the 70,727 lines of `src/pipeline` (`find src/pipeline -name '*.rs' | xargs cat | wc -l`), 11.5%.
     - Batch <-> CDC imports: 0 in each direction, test code included (`grep -lE '(super|crate::pipeline)::(cdc_job|cdc_release|cdc)::'` over the batch files, and `grep -lE '(super|crate::pipeline)::(unit_driver|single|keyset|mongo_parallel|fan_in|key_space|split|partition_expand|parallel_children|governor|chunked|sink)::'` over the CDC files, both empty).
     - CDC -> shared: 14 items from 8 shared modules (`grep -ohE '(super|crate::pipeline)::(job|run|summary|finalize|planning|schema_drift|commit|manifest_writer)::[A-Za-z_]+'` over the CDC files): `job` 5 (`HarmBracket`, `classify_error_message`, `ledger_begin_run`, `peak_rss_mb`, `run_diagnosis`), `finalize` 2, `summary` 2, `planning` 1, `run` 1, `schema_drift` 1, `commit` (`PartRecord`, `write_part_file`) and `manifest_writer` (`Commit`, `write_manifest`, `write_manifest_as`).
     - Shared -> CDC: `job.rs`, `planning.rs` and `validate_cmd.rs` (`grep -rlE '(super|crate::pipeline)::(cdc_job|cdc_release|cdc)::' src/pipeline`), so `job <-> cdc_job` and `planning <-> cdc_job` are cycles. Outside `src/pipeline`, `src/cli/dispatch.rs:403-426` calls `pipeline::cdc` for `rivet cdc`.
     - Edit census, commits since 2026-09-13 touching `src/pipeline` (`git log origin/main --since=2026-09-13 --no-merges --name-only --format=@@%H -- src/pipeline`, after `git fetch --shallow-since=2026-09-13 origin main` on a shallow clone, classified per commit with `awk`): 227 commits; 87 touch a CDC file, of which 31 touch only CDC files and 56 also touch another pipeline file; 140 touch no CDC file.

---

## Decision

Batch and CDC are two shapes of one runner axis. The runner is a product type, the crash points of both shapes are declared by tables of one form, and every engine question either shape asks is answered behind the engine interface or the capability seam. `rivet-pipeline` stays one crate.

### D1 - One runner type, declared with the batch runners

`Runner` names what the dispatch runs: `Runner::Batch(BatchRunner)` or `Runner::Cdc`. Its `ALL` is every batch runner, in table order, then `Cdc`.

- **The declaration.** `enum_with_all!` cannot declare it: the macro takes unit variants only (`crates/rivet-core/src/engine.rs:8-19`). The one runner table that declares `BatchRunner` today (`define_batch_runner!`, `src/pipeline/unit_driver.rs:72-128`) also declares `Runner`, `Runner::ALL` and `Runner::label()` (`cdc` for `Cdc`, the batch label otherwise) from the same rows, as `for_each_unit_phase!` unfolds `UnitPhase`. A batch runner added to the table is in both lists; a variant added to `Runner` fails every exhaustive match. Rejected: a flat `Runner` enum that repeats the batch variants and adds `Cdc` (a second list of the same runners, design rule 10).
- **The crate.** The pure parts move to `rivet-core`, as ADR-0042 decision 11 and the ADR-0044 placement row decided: the runner table, `BatchRunner`, `Runner`, `UnitPhase`, `CdcPhase` (D2), their `ALL`, labels and hooks, named in the `rivet-core` facade. The parts that read a higher crate do not move with them, because `rivet-core` depends on no internal crate:
  - `needs`, `runs_on`, `reaches` and `runner_cells` read `Capability`, `ExportMode` and `SourceType::refusal` (`src/pipeline/unit_driver.rs:173-225`, `:93`), all in `rivet-config`. They become a `RunnerCapabilities` impl in `crates/rivet-config/src/config/capability.rs` and `capability_cells.rs`, the pattern `EngineCapabilities` already uses for `SourceType` (`capability.rs:159`). `capability.rs` is an interface home, so the two `is_sql()` branches of `runs_on` (`unit_driver.rs:189-190`) end there, if ADR-0042 step 6 (#1523) has not deleted them first.
  - `BatchRunner::of` reads `ResolvedRunPlan` (`rivet-plan`). It stays in `rivet-pipeline` as the one dispatch, now returning a `Runner`; `dispatches_to_cdc_runner` (`src/pipeline/job.rs:1278`) is deleted.
- **The axis.** Every runner matrix axis reads `Runner::ALL`: `runner_columns()` returns the `Runner` labels. The ledgers keep their nine (after #1523, eight) columns and every cell.
- **The persisted shape.** `Runner::manifest_mode()` answers `batch` or `cdc`, the bytes `RunManifest.mode` holds today. The seven literal sites of Context 1 call it. The field stays a `String` on read, so a manifest written before 0.16.6 still reads as `batch` (`src/manifest.rs:263-265`, `:984-990`).

### D2 - CDC crash points are a phase table of the same form

`for_each_cdc_phase!` declares `CdcPhase`, its `ALL`, its hooks and its cells, as `for_each_unit_phase!` does for `UnitPhase`. Each crash site in `src/pipeline/cdc/` makes one call, `CdcPhase::X.reach()`, as `UnitPhase::reach` (`src/pipeline/unit_driver.rs:232-240`).

- **Rows, in commit order:** `Open`, `Resolve`, `PartsWritten`, `CheckpointSaved`, `Acked`, `FinalManifest`. Each row carries the hook names its site calls today, byte for byte, so `RIVET_TEST_PANIC_AT` and `RIVET_TEST_PAUSE_AT` values in tests, `dev/pytools/cdc_sweep.py`, `dev/release_oracle/cdc.py` and `dev/release-oracle/matrix.yaml` keep working. It also carries whether the site pauses (`Open`, and `PartsWritten` with `cdc_after_parts_before_ack`) and whether its second hook fires only when the roll wrote a part (`cdc_after_ack_of_parts`).
- **The missing boundary.** A `ManifestUpdate` row is added between the run-copy manifest write and the checkpoint save (`src/pipeline/cdc/sink.rs:401` to `:410`), hook `cdc_after_manifest_before_checkpoint`. It is its own step (C2), so the move (C1) stays byte-identical.
- **One guarantee list.** `CdcPhase::unit_phase()` is one exhaustive match: `PartsWritten` is `UnitPhase::FileWrite`, `ManifestUpdate` is `UnitPhase::ManifestUpdate`, `CheckpointSaved` is `UnitPhase::CursorCommit`, the others are `None`. The CDC cells grade `guarantees(phase)` (`tests/scenarios/src/lib.rs:131`) for the batch phase they map to. A CDC-only phase (`Open`, `Resolve`, `Acked`, `FinalManifest`) adds its own guarantee rows only where a body grades one.
- **The cells.** `cells!` gains the CDC phase axis, unfolded from `for_each_cdc_phase!`, one cell per phase per engine whose `Mode(Cdc)` answer is Supported. A phase a configuration cannot reach is answered by `CdcPhase::reaches`, as `BatchRunner::reaches` answers a batch phase, never by a hand `na:`. The rows `cdc_crash_<hook>` of `docs/resilience-matrix.yaml` follow from `CdcPhase::ALL`, as `batch_crash_<hook>` follow from `UnitPhase::ALL` (`tests/offline/guarantee_cells.rs:48-51`).
- **Not done:** CDC is not run through `drive_unit` (Context 2). The shared part is the phase vocabulary, the guarantee list and the cell generator, not the read loop.

### D3 - The CDC job's engine questions are answered behind the engine interface

The questions shared CDC job code asks of one engine become `EngineInterface` methods (`crates/rivet-source/src/source/engine_interface.rs:18`), each with no default body, one impl per engine in `source/<engine>/interface.rs`. Shared code takes the engine as a value from `engines::of`:

| Question | Today | Method |
|---|---|---|
| the relation each baseline leg reads | `snapshot_targets` forks: SQL Server resolves the capture instance (`src/pipeline/cdc_job.rs:461-490`), MySQL asks its baseline reads (`:499-505`) | `baseline_reads(url, tls, tables, capture_instance)` |
| refuse a baseline the engine cannot key safely | `refuse_mixed_id_types` (`:291-319`, Mongo `_id` types) | `refuse_unsafe_baseline(...)` |
| where the resume anchor lives: a server object or the checkpoint file | `file_anchor_of` (`:271`), `FirstRun::of` and `release_after` (`src/pipeline/cdc_release.rs:59-85`, the PostgreSQL slot probe and drop at `:38`, `:44`) | `server_anchor()` |
| what `until_current: false` means on this engine | `continuous_shape` (`src/pipeline/cdc_job.rs:373-389`) | `continuous_shape()`, a `&'static str` like `columns_from_grants_boundary` |
| the engine's capture options | `cdc_engine_opts` and `mongo_engine_opts` build `CdcEngineOpts` (`:819-874`); `dispatch_cdc` builds it from flags | deleted: the open receives the export's CDC block, the run's tables and grants, and each engine reads the fields it owns in its own `open_change_stream` |

`CdcEngineOpts`, `CdcEngineOpts::engine` and `opts_of_another_engine` are deleted with the last row: "options of another engine" can no longer be built.

The texts of the refusals, warnings and the slot-release log lines do not change; each moves with its code.

### D4 - The CDC resource conflicts are answered by the capability seam

The PostgreSQL slot and publication and the MySQL `server_id` conflicts stay a config-load check in `rivet-config`; `EngineInterface` is not reachable from there (Context 3).

- `capability.rs` answers the CDC resources an export holds on its engine: `SourceType::cdc_resources(&CdcExportConfig) -> Vec<CdcResource>`, one exhaustive match in the home.
- `CdcResource` is an enum of resource kinds (`Slot`, `Publication`, `ServerId`), not of engines. Each kind carries its default and its conflict sentence, which stays byte-identical.
- The conflict loop in `crates/rivet-config/src/config/cdc.rs:544-648` keeps one map per kind and names no engine. The checkpoint-path conflict (`:626-645`) is engine-free already and stays.

### D5 - The CDC load layout is the engine's position-order row; `SourceEngine` is deleted

- `source/cdc/order.rs` moves to `rivet-core`: it is pure data over `serde_json`, and both `rivet-source` (the Mongo reader, `crates/rivet-source/src/source/mongo/cdc.rs:167`) and `rivet-load` read it.
- `capability.rs` answers `SourceType::position_order() -> &'static order::Row` for every engine; the Oracle row already exists.
- `CompactOrder::Cdc` holds the `&'static Row`, and `Warehouse::position_order` takes the row.
- `trusts_buffer_days` reads a field of the row instead of matching `MySql`.
- The `CdcLoad` answer stays the one gate a load asks (`src/load/plan.rs:1240-1244`). With every engine holding a row, the layout and the answer cannot disagree, so the agreement test and the unreachable Oracle arm go.
- This also cuts the `load -> source::cdc::order` edge before ADR-0044 step 4 part 2. The Mongo `_id` check on the load side (`src/load/orchestrate.rs:543-566`) stays with that step: it reads persisted state through an engine module, and where `load`'s source reads go is that step's decision.

### D6 - `rivet-pipeline` is not split into batch and CDC crates

The census of Context 5 argues against a split now:

- **Goal (a), the compiler holds an edge:** a split forbids no edge that exists. Batch and CDC files import each other 0 times in each direction.
- **The cost:** a CDC crate needs 14 items from 8 shared modules below it. Two of those, `job` and `planning`, import CDC back, so a split is three crates (batch, CDC, and a shared run frame holding `job`, `run`, `summary`, `finalize`, `planning`, `schema_drift`, `commit`, `manifest_writer`), after cutting two cycles and splitting the 4,658-line `job.rs`.
- **Goal (b), CI per affected crate:** 31 of the 87 commits that touched CDC files touched only CDC files, so about a third of CDC edits would run a smaller crate. 56 also touched shared pipeline files and would rebuild both.

What D1 to D3 give instead: the runner axis, the crash points and the engine questions of CDC go through the same seams as batch. When D3 lands, the CDC files name no engine module.

Reopen when either holds, re-measured with the commands of Context 5:

- the CDC files' imports of shared pipeline code are only the run frame (the `job` items above), with no cycle;
- CDC-only commits are the majority of commits touching CDC files.

The split then is CDC above a shared run frame; the batch runners stay with the frame.

---

## Consequences

- One runner axis read by every runner matrix, generated crash cells for CDC, and one crash point added where CDC had none.
- The persisted manifest `mode` bytes come from one function. A rename of a runner label does not reach them, because `manifest_mode()` answers the shape, not the label.
- `rivet-pipeline` loses its last engine-module paths in the CDC files (12 of its 22), which ADR-0044 Rule 7 needs before step 6.
- Cost: `EngineInterface` grows by four methods (each engine answers each), `capability.rs` by two answers and the runner capabilities, `rivet-core` by `order.rs` and the runner and phase tables.
- Not covered: `ProgressKey.mode` (Context 1); the `zero_date_warning` calls in `src/pipeline/cdc/sink.rs:906`, `:2292` and `src/pipeline/job.rs`, a MySQL text shared by batch and CDC; the per-engine rows of `docs/durability-ordering-matrix.yaml` (`gc_spares_a_rolling_cdc_run_mysql` and `_postgres`, `:181-228`), which a CDC engine axis would generate; the CDC engine-keyed sites under `crates/rivet-source/src/source/cdc/` (`partition_guard`, `value`, `tx_buffer`), which ADR-0042 lists as adapter data.

### What each step deletes

No step adds a text guard, pin, ledger, exception list, `ENGINE_INTERFACE_HOMES` entry or `na:`. Each deletes:

| Step | Hand lists, columns and guards deleted | `engine-branches.txt` rows deleted |
|---|---|---|
| R1 | `.chain(["cdc"])` in `runner_columns()` (`tests/offline/chunking_matrix_guard.rs:1558`); the drain witness in `runner_matrix_columns_are_derived_from_the_batch_runners` (`:1576-1586`; `CDC_DRAIN` and `CDC_ROOT` stay, `commit_loops` reads them at `:1569`); `dispatches_to_cdc_runner` and its test (`src/pipeline/job.rs:1278`, `:3142`) | 0 (`is_sql()` is not ledgered; the two sites end in the home) |
| R2 | the seven `"batch"` / `"cdc"` manifest-mode literals (Context 1) | 0 |
| C1 | `cdc_crash_hooks()`, the text scan for `maybe_panic_at("cdc_` (`tests/offline/cdc_axis_matrix_guard.rs:126-146`); the hand CDC crash bodies the generated cells replace (the PR names each). The nine CDC rows of `PRODUCT_ENV_SURFACE` (`tests/offline/harness_env_hygiene_guard.rs:390-398`) move to the phase table's file, count unchanged | 0 |
| C2 | none (adds a crash point and its cells) | 0 |
| E1 | the engine forks of `snapshot_targets`, `refuse_mixed_id_types`, `file_anchor_of`, `continuous_shape`, `FirstRun::of`, `FirstRun::release_after` | 14 |
| E2 | `CdcEngineOpts`, `CdcEngineOpts::engine`, `opts_of_another_engine`, `cdc_engine_opts`, `mongo_engine_opts`, the per-engine arms of `dispatch_cdc` | 30 |
| E3 | the engine match of `validate_cdc_resource_conflicts` | 4 (the home gains one five-arm match) |
| L1 | `SourceEngine`, its `TryFrom` with the `INTERNAL_LOAD_INVARIANT` arm, `order_row`, the `MySql` test of `trusts_buffer_days`, the layout-agreement test (`src/load/cdc.rs:735-760`) | 14 |

The rows fall from 310 to 248. Under design rule 24, each PR quotes the honest count: ledger rows plus the lines the step adds in homes (`capability.rs`, the engines' `interface.rs`).

---

## Steps

Each step is one PR, behaviour-preserving, proven by an old-versus-new run of the built binary: the same config on every engine the step touches, and the manifest, the parts, the state, the exit code and stderr byte-identical (design rule 23). The exception is C2, which adds a test hook and its cells and changes no output. Every step that changes an axis shows the generated cell counts before and after, and a variant added with no cell going RED (design rule 12).

| Step | Scope | Lands after | Done check |
|---|---|---|---|
| R1 | D1: the runner table declares `BatchRunner` and `Runner`; the pure enums and the `UnitPhase` table move to `rivet-core` (facade); `needs`, `runs_on`, `reaches`, `runner_cells` become `RunnerCapabilities` in `rivet-config`; the dispatch returns a `Runner`; the runner ledgers read `Runner::ALL`. Adds the seam-map rows and amends the `unit_driver.rs` row. | #1613 (crates are born with a facade); #1523 (deletes `MongoParallel` from the same table and both ledgers) | runner-coverage 42 rows x `Runner::ALL` and durability-ordering 20 rows x `Runner::ALL` cells equal before and after (378 and 180 at ce637ba3; 336 and 160 once #1523 drops `mongo_parallel`); the 64 batch crash cells unchanged; a batch runner added to the table with no ledger cell goes RED. Byte-identical oracle on every engine x runner. |
| R2 | D1 persisted shape: `Runner::manifest_mode()` replaces the seven literals | #1589 (moves `src/manifest.rs` into `rivet-delivery`, `guard_manifest_mode` with it) and R1 | Byte-identical manifest and state for one batch and one CDC run per engine; the `DEST_PREFIX_MODE_MISMATCH` refusal (a batch prefix reused by CDC and the reverse) byte-identical old and new. |
| C1 | D2 without `ManifestUpdate`: `for_each_cdc_phase!` in `rivet-core`, the eight hook calls become `reach()`, `cells!` gains the CDC axis, the `cdc_crash_<hook>` rows follow from `CdcPhase::ALL` | R1 | Generated CDC crash cells 0 -> 6 phases x 5 engines = 30 (24 without the `oracle` feature), minus the cells `CdcPhase::reaches` refuses, counted by an offline test against the product of the axes; a `CdcPhase` row with no body fails to compile; the hand bodies deleted are listed. Byte-identical oracle on all five engines. |
| C2 | D2 `ManifestUpdate`: the hook between `sink.rs:401` and `:410`, its cells | C1 | Cells 30 -> 35 (24 -> 28); the new cell goes RED on a mutant that saves the checkpoint before the run-copy manifest, GREEN on the branch. |
| E1 | D3 rows 1-4: `baseline_reads`, `refuse_unsafe_baseline`, `server_anchor`, `continuous_shape` on `EngineInterface` | #1600-#1603 (they move `interface.rs` into the engine crates; MySQL's `interface.rs` has no open PR at this date) | 14 ledger rows deleted; `src/pipeline/cdc_job.rs` and `cdc_release.rs` name no `crate::source::<engine>`. Byte-identical oracle per engine for a CDC run with a baseline, a first run (slot create and release on PostgreSQL) and a resumed run; the capture-instance refusal and the mixed `_id` refusal byte-identical. |
| E2 | D3 row 5: `CdcEngineOpts` deleted | E1 | 30 ledger rows deleted; the open of each engine for `rivet run` and for `rivet cdc` byte-identical per engine (parts, checkpoint, stderr). |
| E3 | D4 | none (independent of the crate work) | 4 ledger rows deleted; every `CONFIG_CDC_RESOURCE_CONFLICT` row of the config-validation and refusal-rule matrices unchanged, texts byte-identical. |
| L1 | D5 | #1589; before ADR-0044 step 4 part 2 | 14 ledger rows deleted; the compaction, view and ClickHouse version SQL byte-identical per warehouse x engine (the existing SQL snapshot tests of `src/load`); the load oracle per warehouse on PostgreSQL, MySQL, SQL Server and MongoDB. |

R1 and E3 have no dependency on each other; E1, E2 and L1 have none on R1. C2 is the only step whose done check includes a RED-from-mutant proof of new coverage.

Relative to ADR-0044: R1 lands before step 6 (`rivet-pipeline`), so the crate is extracted with its runner types already in `rivet-core`. E1 and E2 land before step 6, which they unblock (Rule 7). L1 lands before step 4 part 2, which it shortens. No step here waits on step 7 (tests per crate) or step 8 (CI by affected crate).

---

## Alternatives

- **CDC as a `BatchRunner` variant.** Rejected: CDC has no unit, no `Source::export` and an ack step. `BatchRunner::reaches` and `commits_cursor` would answer for a runner that has none of their phases.
- **`ExportMode` as the runner axis.** Rejected: the batch modes map to runners by strategy (`Chunked` is four runners, `BatchRunner::of`, `src/pipeline/unit_driver.rs:132-154`), so the mode cannot name the column.
- **CDC on `drive_unit`.** Rejected (Context 2): a multi-table roll and the source ack do not fit the one-unit driver, and the read loop stays per adapter (ADR-0025).
- **One `Phase` enum for both shapes.** Rejected: every batch runner would carry four CDC-only phases its `reaches` answers false for, and the hook names of the shared phases differ per shape (`after_file_write` against `cdc_after_flush_before_ack`). The guarantee list is shared through `CdcPhase::unit_phase()` instead.
- **`validate_cdc_resource_conflicts` behind `EngineInterface`.** Rejected (Context 3): a backward crate edge from `rivet-config` to `rivet-source`.
- **`file_anchor_of` on `CdcResumeWithoutCheckpoint`.** Rejected (Context 3): the answer covers SQL Server too.
- **Keep `SourceEngine` and pin it with the existing test.** Rejected: the test holds an agreement the type can hold by having one row per engine; the enum is a view of `SourceType` with an unreachable arm.
- **Split `rivet-pipeline` now.** Rejected (D6).

## Left to the owner

- **`ProgressKey.mode`** (`crates/rivet-state/src/state/cursor.rs:238-240`, `:319`): a persisted progress shape (`chunked`, `keyset`, `cdc`). Should it be answered by `Runner` in a later step, pinned by the golden state test (`crates/rivet-state/src/state/migrations/golden.rs`) first?
- **`trusts_buffer_days`** (D5): it is true for MySQL alone. Is it a fact of the position order (a field of the row), or a capability of its own?
- **The `RunnerCapabilities` placement** (D1): the runner enums go to `rivet-core` as decided on 2026-12-13, and their answers that read config go to `rivet-config`. The other option is to place the whole runner module in `rivet-config`, which changes the ADR-0044 placement row.
- **E2 scope:** deleting `CdcEngineOpts` also changes how `rivet cdc` builds its open from flags. Is it in this ADR, or a step of its own after E1?

## Relation to other ADRs

- **ADR-0042** (engine interface and derived matrices): this ADR makes "batch-or-CDC" a product type (its D8 runner axis, amendment of 2026-12-14), extends D1's phase table to CDC, and places three of the "not yet placed" CDC job steps of D4. It keeps D7: the CDC reader and refill loop stay per engine.
- **ADR-0044** (layered crates): its *Open items* leave the `pipeline` split open; D6 decides it for now. R1 follows its placement of `UnitPhase` and `BatchRunner`; E1 and E2 remove engine paths that its Rule 7 forbids `rivet-pipeline` to keep; L1 cuts an edge of its step 4.
- **ADR-0025** (CDC refill loop inlined per adapter): unchanged; D2 shares the phase vocabulary, not the loop.
- **ADR-0040** (invariants by construction): D5 makes the layout-answer agreement a property of the type (its D1); I5 (`no_debris_after_stop`) gains the CDC crash cells of C1 and C2.
- **ADR-0017** (per-runner durability ordering): the durability-ordering ledger keeps its rows; its runner columns become `Runner::ALL`.
- **ADR-0043** (stand registry and derived harness): `cells!` is its one generator (H9); C1 adds an axis to it, not a second generator.
