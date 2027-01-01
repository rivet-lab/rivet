# Testing matrix

Rivet's test suite is organised into two tiers, selected by the standard
`#[ignore]` convention.  No test runner beyond `cargo test` is required.

## Tiers

| Tier | Selection | Infrastructure required | What it covers |
|------|-----------|-------------------------|----------------|
| **Offline** | `cargo test` | none | Unit tests, pure-function property/fuzz smoke, state-layer contracts, format round-trip, CLI help snapshots, invariants I1–I7, F1–F5 crash-boundary F-matrix, validation regressions |
| **Live** | `cargo test -- --ignored` | `docker compose up -d` | Full rivet binary against real Postgres/MySQL/SQL Server/MongoDB, MinIO (S3), fake-gcs, Toxiproxy; Parquet round-trip E2E; **type/trust golden** DB → rivet → Parquet → Arrow read-back (postgres + mysql); cross-database parity; destination parity; resume; retry and mid-stream faults; schema drift; performance smoke; crash-point recovery matrix |

The offline tier runs in CI (`.github/workflows/ci.yml`) in the `test` job on every PR and merge queue entry; a push to main runs it only when no green queue run tested the same tree. The live tier does not run per PR: it runs nightly (`.github/workflows/nightly-live.yml`, 03:30 UTC, or by manual dispatch), and a red nightly names the merges since the last green one in its job summary:

- Live suite runs in the nightly workflow:
  - **`e2e`** — four legs (`pre`, then three count partitions of the live sweep) on the full stack (Postgres, MySQL, SQL Server, MinIO, fake-gcs, Azurite, Toxiproxy, plus DuckDB/ClickHouse targets and the `cdc` / `replica` / `pool` compose profiles); seeds databases, builds a **debug** binary (deliberately — the e2e layer checks correctness, not throughput; the release profile is exercised by the separate release-build job), runs `python3 -m dev.pytools.e2e`, then runs all remaining `--ignored` tests **except the MongoDB suites** (`live_mongo*` / `live_cdc_mongo`), which run in the dedicated nightly `mongo-versions` matrix (4.4 → 8.0, `nightly-live.yml`).

## Offline suite

Covers the full public API and every pure function in the crate.  Runs in
under two seconds on a developer laptop.

```bash
cargo test
# → example: cargo test: ~1360 passed, ~60 ignored (~32 suites, ~3s) — counts drift; check your local footer
```

Each integration file under `tests/` or `crates/*/tests/` maps to one domain:

| File | Domain | QA backlog task |
|------|--------|-----------------|
| `invariants.rs` | ADR-0001 state invariants I1–I7 | – |
| `journal_invariants.rs` | Journal event ordering and PlanSnapshot contract | – |
| `recovery.rs` | F1–F5 crash-boundary state expectations | – |
| `state_compat.rs` | Corrupted DB handling + cross-version migration | Task 1.3, 1.4 |
| `schema_evolution.rs` | Schema drift detection algorithm | – |
| `chunked_sparse_ids.rs` | Sparse-ID chunk planner edge cases | – |
| `format_golden.rs` | CSV + Parquet writer goldens including extreme values | Task 2.4 |
| `parquet_bytes_golden.rs` | Parquet file bytes of ten writer shapes pinned to the digests of the v0.32.2 tag (`tests/fixtures/parquet_bytes_0_32_2.txt`, regenerated only by `dev/pytools/parquet_golden.py` as a deliberate byte change) | – |
| `format_fuzz.rs` | Deterministic fuzz-smoke for format serialization | Task 4A.3 |
| `validate_regression.rs` | Validate-output contract (row count, empty, corrupt) | Task 2.1 |
| `config_fuzz.rs` | YAML + placeholder fuzz-smoke | Task 4A.1 |
| `config_secrets.rs` | Error-message secret-redaction contract | Task 5.4 |
| `planner_fuzz.rs` | SQL-shaping and planner fuzz-smoke | Task 4A.2 |
| `cli_contract.rs` | `--help` structure and exit-code contract | Task 5.3 |
| `run_summary_contract.rs` | Structured `RunSummary` and journal contract | Task 8.1 |
| `time_window.rs` | Time-window SQL builder goldens | – |
| `resource_smoke.rs` | RSS sampler, memory threshold module | – |

Inline `#[cfg(test)] mod tests` blocks in `src/` cover pure-function unit
tests (config parsing, chunk math, cursor round-trip, format writers,
destination capabilities, Slack payload formation) and benefit from
`pub(crate)` access.  `cargo test --all-targets` runs them automatically.

## Live suite

Runs the full pipeline against the docker-compose stack.  Every test carries
`#[ignore = "live: ..."]` so the default offline run ignores them; invoking
with `--ignored` activates them.  If any service is unreachable, live tests
fail with an actionable message naming the missing container and port
(the `needs` declaration of `tests/common/need.rs`).

```bash
docker compose up -d
cargo test -- --ignored
# → counts vary (~50+ ignored live tests). Check the cargo footer after `cargo test -- --ignored`.
```

| File | Domain | QA backlog task |
|------|--------|-----------------|
| `live_harness_canary.rs` | Reachability probe for every service (Postgres primary + via Toxiproxy, MySQL primary + via Toxiproxy, MinIO, fake-gcs, Toxiproxy admin); harness sanity (`PgTable`/`MysqlTable` RAII guards, `unique_name` no-collision, `CARGO_BIN_EXE_rivet` visibility) | Phase A |
| [`type_roundtrip`](https://github.com/rivet-lab/rivet/tree/main/tests/type_roundtrip) (`make test-types` / `make test-types-live`) | 0.18.0 type matrix: offline YAML contracts + live PG/MySQL × Parquet/CSV | [`docs/type-mapping.md`](../type-mapping.md) |
| [`live_type_golden.rs`](#trust-milestone-type-golden-round-trip) | Trust & reproducibility: **paired** Postgres *and* MySQL golden pipelines | Trust milestone §1 (“Golden E2E for type safety”); complements `live_parquet_roundtrip.rs` |
| `iceberg_readers.rs` | One PostgreSQL change stream into an Iceberg table on MinIO; Trino and Spark read every version of it (first load, deletion vectors, two compactions) and every value equals the source. Own stack (`python3 -m dev.release_oracle.stand_stacks up lakehouse`) and own nightly job, `lakehouse-readers` | – |
| `live_parquet_roundtrip.rs` | Postgres → rivet → Parquet → reader; schema/row-count/nullability/unicode/empty-dataset contracts; `--validate` flag | Task 2.2 |
| `live_cross_db_parity.rs` | One seed via PostgreSQL, MySQL, SQL Server and Oracle under full and chunked modes; every engine delivers the same rows | Task 3.3 |
| `live_destination_parity.rs` | Local vs S3 (MinIO) vs GCS (fake-gcs); per-backend file materialisation + parity row-count | Task 6.3 |
| `live_resume.rs` | Full-mode file accumulation across runs; incremental cursor round-trip; `--resume` gate message | Task 1.2 |
| `live_retry_and_faults.rs` | Baseline via Toxiproxy; latency toxic tolerated; proxy disable → clean non-zero exit; mid-stream proxy disable/enable → recovery via retries; permanent-error short-circuit | Task 4.1, 4.2 |
| `live_chaos.rs` | High-latency false-positive guard; chunked export survives mid-stream outage; S3 missing bucket fails cleanly; S3 recovery after transient-outage simulation | Task 4A.4, 6.2 |
| `live_check_warehouse_target.rs` | `rivet check` over a `load:` block: a BigQuery dataset against a loopback warehouse (404 refuses `RIVET_LOAD_WAREHOUSE_REJECTED`, 200 passes, 403 warns and exits 0, no `load:` block asks nothing); a ClickHouse database and a Snowflake database or schema on the stand (missing refuses with the code `rivet load` stops with, held passes, unreachable warns); a ClickHouse database a created user holds no grant on refuses with the code the server's answer to a load statement gets and a grant remedy, and the grant it prints, run verbatim, makes `check` pass and a `rivet load` deliver the rows and sum read back (the cell needs `access_management` from `dev/clickhouse/rivet_user.xml`) | – |
| `live_schema_drift.rs` | Added column / removed column / stable schema — detection flag in `export_metrics.schema_changed` | Task 7.1, 7.2 |
| `live_performance_smoke.rs` | 5 000-row + 200B payload finishes within 30 s; split-by-size produces multiple files with no row loss; parallel-4 chunked export materialises every id exactly once | Task 9.1, 9.2 |
| `resilience_batch_crash.rs` | Every `UnitPhase` fault point (`after_source_read`, `after_file_write`, `after_manifest_update`, `after_cursor_commit`) × every runner (single, chunked sequential, chunked parallel, per engine) × expected post-crash state × recovery run | Task 1.1 |
| `live_mongo*.rs` | MongoDB batch (JSON-blob `_id` + `document`): distinct-`_id` set vs source, verbatim document round-trip, crash recovery, retry/faults, permission-harm | – |
| `live_mssql_*.rs` | SQL Server batch: chunked (range + keyset), resume, crash recovery, reconcile/repair — twins of the Postgres/MySQL suites | – |
| `live_cdc*.rs` | CDC capture/resume for all five engines (`live_cdc.rs`, `live_cdc_mongo.rs`, `live_cdc_mssql.rs`, `live_cdc_oracledb.rs`, plus golden/oracle/property/MBT) — at-least-once, no gap/dup | – |

### Trust milestone: type golden round-trip

[`tests/live_type_golden.rs`](https://github.com/rivet-lab/rivet/blob/main/tests/live_type_golden.rs) implements the roadmap contract **database → Rivet (`rivet run`) → Parquet → Arrow read-back → exact assertions** so type handling stays provable end-to-end, not only in unit tests (`format_golden.rs` covers writers in isolation).

Each test targets **both engines** where the contract applies:

| Scenario | Postgres | MySQL |
|----------|----------|--------|
| Decimal exact sums + `Decimal128(p,s)` in Parquet | `NUMERIC(18,2/6)`, YAML `columns: decimal(...)` | `DECIMAL(18,2/6)`, same YAML overrides |
| Timestamp semantics (`tz=None` vs `UTC` tag + µs parity) | `TIMESTAMP` / `TIMESTAMPTZ` with offset row | `DATETIME(6)` / `TIMESTAMP(6)` (Rivet sets `SET time_zone = '+00:00'` on the MySQL session) |
| Binary round-trip | `BYTEA` | `BLOB` (avoid reserved identifiers like `blob` as column SQL names) |
| Canonical UUID-ish text (`Utf8`) | native `UUID` | `VARCHAR(36)` with hyphenated lowercase literal |
| INTERVAL → ISO 8601 `Utf8` | `INTERVAL '1 year 2 months 3 days'` → `"P1Y2M3D"`, `INTERVAL '-1 year'` → `"P-1Y"`, `INTERVAL '0'` → `"PT0S"` | — (no MySQL INTERVAL type) |

CI runs these in the nightly `e2e` job (`cargo test --test live_type_golden -- --ignored`). Local:

```bash
docker compose up -d
cargo test --test live_type_golden -- --ignored
```

**Not yet in this matrix** (future roadmap items): JSON logical metadata parity, unsupported-type strict failures, classified schema-drift variants as dedicated goldens (`live_schema_drift.rs` already covers drift telemetry for Postgres).

## Test-only fault injection

A small env-var-driven hook in `crates/rivet-core/src/test_hook.rs` lets the crash-matrix tests
panic at precise pipeline boundaries without any cargo feature flag:

```bash
RIVET_TEST_PANIC_AT=after_file_write rivet run --config ... --export ...
# → process panics between dest.write() and record_file()
```

Valid point names are listed in `crates/rivet-pipeline/src/pipeline/single.rs` inline comments;
see also `dev/CRASH_MATRIX.md` and [ADR-0001](../adr/0001-state-update-invariants.md).
Cost when the env var is unset: one relaxed atomic load per call, roughly
a nanosecond.

## Live-test harness (`tests/common/mod.rs`)

| Helper | Purpose |
|--------|---------|
| `needs::<(A, B)>()` / `needs_source::<N>(engine)` / `needs_stream::<N>(engine)` | The cell's one declaration of the stand entries it reaches; returns their handles, or a clear message when one is down |
| `unique_name(prefix)` | PID + atomic counter → race-free table / export / prefix names for parallel test-threads |
| `pg_connect` / `seed_pg_numeric_table` / `PgTable` | Postgres client + seeded table + RAII `DROP TABLE` on scope exit |
| `mysql_connect` / `seed_mysql_numeric_table` / `MysqlTable` | MySQL analogue |
| `write_config` / `run_rivet` / `run_rivet_export` | Spawn the freshly-built `rivet` binary (`CARGO_BIN_EXE_rivet`) with a temp YAML config |
| `ensure_toxi_front` / `toxi_add_latency` / `toxi_disable` / `toxi_enable` / `toxi_reset_toxics` | Minimal Toxiproxy admin client over raw `TcpStream` (no `reqwest` blocking runtime) |
| `Alone<Toxiproxy>` | A cell declares it in `needs`; no other cell uses Toxiproxy until it ends, and `ensure_toxi_front` takes only its handle, so a toxic cannot be added without it |
| `ensure_minio_bucket` / `ensure_gcs_bucket` | Idempotent bucket creation via `docker compose exec minio mc` and fake-gcs HTTP API |
| `files_with_extension` | Enumerate files produced by rivet under a test's tempdir |

## Running from scratch

```bash
# Offline (default — used by PR-gate jobs):
cargo test

# Live (requires docker compose):
docker compose up -d
cargo test -- --ignored
docker compose down
```

Both command lines are what the corresponding CI jobs execute.  If your
`cargo test` diverges from the CI matrix, something is out of sync —
check `.github/workflows/ci.yml` for the exact invocation.

## Shell regression matrices

Binary-level regression guards under [`dev/matrices/`](https://github.com/rivet-lab/rivet/blob/main/dev/matrices/README.md)
complement the Rust integration tests above. They drive the release `rivet`
binary through fixture scenarios and diff stdout/stderr/exit codes, file
layouts, EXPLAIN plans, and perf thresholds against committed baselines.

```bash
python3 -m dev.pytools.matrix_common setup-links   # one-time
python3 -m dev.pytools.matrices --tier=pr      # cli + cfg + path (PR CI)
```

See [`dev/matrices/README.md`](https://github.com/rivet-lab/rivet/blob/main/dev/matrices/README.md) for the full taxonomy
and tier map.

## QA / roadmap alignment

Task IDs in tables above are historical QA labels. **Trust & reproducibility**
(golden DB → Rivet → Parquet → Arrow read-back, Postgres *and* MySQL) lives in
[`tests/live_type_golden.rs`](https://github.com/rivet-lab/rivet/blob/main/tests/live_type_golden.rs) and is described
above. Strategic tracking: [`rivet_roadmap.md`](https://github.com/rivet-lab/rivet/blob/main/rivet_roadmap.md) §Phase 1
(Epic 14 / execution status).

## CDC conformance gate

`tests/cdc_conformance_gate.rs` runs in plain `cargo test` and enforces two
hard rules over the live CDC suite's SOURCES:

1. **Every engine × every conformance case** (resume, idle-first-run,
   crash-before-ack, full type matrix, update/delete, initial snapshot,
   vanished anchor, mixed-transaction boundary, schema-qualified routing,
   non-UTC session, …) must have a live test — or an explicit `NA("reason")`
   in the matrix. A new engine cannot merge with a coverage hole; a new case
   must decide for all engines. Motivation: per-engine coverage drifts
   silently, and each engine's missing case is exactly where a real bug lived
   (mixed-transaction existed only for MySQL, qualified-name only for
   PostgreSQL — ultrareview found the two matching bugs).
2. **Every live CDC test that runs a capture must read back an outcome**
   (manifest rows, a batch comparison, a destination listing, the state DB) —
   a bare exit-0 assertion would wave a 0-row silent success through, which
   is how three of the campaign's worst bugs hid.

## Mutation testing (per PR)

`mutants.yml` runs `cargo-mutants` on the lines a PR changes: `mutants-plan` lists the
mutants of the diff, `mutants-shard` runs them against the offline suite, and
`mutants-in-diff` (`Mutants (grade)`) grades their outcomes. A surviving mutant is a named test blind
spot — the meta-gate that finds holes in the gates above.

The shards run once per PR, on the final head, not on every push:

1. Push freely. An unlabeled push runs the cheap jobs and the plan; `Mutants (changed lines)` is red while the diff touches Rust, tests, Cargo files or `mutants.toml` and has no verdict.
2. Add the `ready` label on the final head. The shards run on it, and on every later push while the label stays. The same label starts the Recall of the seeds the PR touches (docs/seeded-recall.md).
3. Read the verdict from `Mutants (grade)`; `Mutants (coverage verdict)` only warns about a missed mutant and does not fail on it. A clean grade is recorded on the head as the `mutants/graded` commit status and turns `Mutants (changed lines)` green. A diff already graded for the same code replays from the outcome cache without the shards.

`Mutants (changed lines)` (`mutants-required`) always runs, so it cannot be skipped into a pass. In the merge queue it passes only when the PR head carries a recorded verdict for the same diff. A diff over the budget is accepted as ungraded only with the label.

A missed mutant, a grade that did not finish, a timeout and a tool error all leave `Mutants (changed lines)` red: the refusal is `mutants-required`, not the coverage verdict. The grade step publishes its `result` only after the labelled-class loop and the P2 audit, so a crash in either leaves no result and the check red.

Moving a PR to this flow:

- A check that was green before the change still lets a PR into the merge queue, but `merge_group` refuses it with `no mutants verdict is recorded on the PR head` until the head has a verdict. Add the `ready` label and let a fresh run grade it.
- "Re-run failed jobs" replays the original event, so it does not see a label added after that run started. Re-run after labelling is not enough; push, or remove the label and add it again.
- Any `labeled` event, whatever the label, cancels the in-flight `Mutants` run, shards included, and starts a new one; the tests in `ci.yml` keep running. Add `ready` last, when no other label is about to change. Removing a label starts no run.
- The key of the recorded verdict is the diff of Rust, tests, Cargo files and `mutants.toml` against the base, binary files included.

The nightly rotation
(`mutants-nightly`) was removed on 2026-08-17 (see the note in
`nightly-live.yml`).

## Config-key composition gate (per PR)

`config-key-composition` in `ci.yml` diffs `schemas/rivet.schema.json` against
the PR base: a NEW config key must be named by at least one test. The
campaign's worst bugs lived at the intersection of two individually-correct
knobs (`initial` × vanished-slot, `initial` × `skip_empty`) — a new knob
enters review with its interaction tests or not at all.

## Module layers (offline guard)

`tests/offline/module_layer_guard.rs` holds the top-level modules of `src/` and of every `crates/*/src/` (one module tree: the `rivet` root re-exports each module of `rivet-core`, `rivet-config`, `rivet-state` and `rivet-source` under its own name) in one
bottom-to-top order (`LAYERS`, one line per module saying what the layer is for). A
module may reference only the modules below it:

`engine < host_env < test_fail < lenient < error < seeded < console < test_hook < skip_log < object_name < test_num < test_budget < test_arrow < test_stub < scalar < private_file < durable < workers < resource < runner < url_text < unreachable < egress < redact < secret < change_order < sql < tuning < types < ca_file < http < gcp_auth < config < enrich < quality < journal < state < connect < source < mssql < mysql < engines < format < destination < manifest < load_settings < rollover < type_report < key_admission < plan < preflight < load < init < bq_rest < bigquery < snowflake_rest < snowflake < clickhouse < iceberg < notify < pipeline < targets < load_tests < pipeline_tests < cli < mcp < fuzz < lib < main < bin`

A reference is a path written in product code that resolves to another top-level
module: `crate::m::…` anywhere (a type, a call, an attribute argument, a serde
`"crate::…"` string), every leaf of a `use` tree (grouped and nested trees, `self`,
`as`, `*`), a `super::` chain that leaves the module, a path through a name that a
`use` bound to a module (`use crate::m;` then `m::x`), a name re-exported at the crate
root, and a `#[macro_export]` macro. Code under `#[cfg(test)]` — an item, or the files
of a `#[cfg(test)] mod x;` — is not product code. A reference belongs to the module
its path names, so a `pub use` counts where it is written and a glob import is the
single item `m::*`.

Today's upward references are the `EXCEPTIONS` list in that file (`from -> to::item`,
no line numbers), under the shrink-only pin `module-layer-exceptions`. The guard
fails on an upward reference that is not listed, on a listed one that is gone, on a
top-level module that `LAYERS` does not place, and on a `use` tree or a `cfg` shape it
cannot read.

Inside `crates/rivet-source/src/`, the same scan grades the engine modules
(`source::<engine>`, one per `SourceType` variant): a path, code or test, from shared
source code into an engine module, or from one engine module into another, fails
`no_shared_source_code_or_other_engine_names_an_engine_module`, with no pin list.
Shared code asks the engine through `source::engine_interface::EngineInterface`, which
the engine assembly `src/engines.rs` hands out; a path written with a leading `::`
names an external crate, not a module of the tree.

To remove an exception, move the item below its user or pass it in from above, then
delete its line: the stale-entry check makes both one change. A new module goes into
`LAYERS` above everything it references. `LAYERS` may be reordered only when the
exception list does not grow; the test prints the reference count of every module
pair (`--no-capture`) for that.

### The rivet-core boundary

`module_layer_guard.rs` reads the modules ADR-0044 step 1 moves into the `rivet-core`
crate from the ADR-0044 placement table, which must place every module of `LAYERS`
exactly once. That a crate names no crate above it is not a test of this guard: rustc
refuses a path to a crate with no manifest edge, `cargo deny check` refuses a manifest
edge the `[bans]` wrappers do not list, and the `Check (macOS)` job of `ci.yml`
(`cargo check --workspace --all-targets --locked`) compiles the `cfg(target_os = "macos")`
code that the Linux jobs never build.
A module outside a crate (`rivet-core` and every crate above it)
that names a test-gated item or module of it fails unless that item is gated
`#[cfg(any(test, feature = "testkit"))]`: the crate's `testkit` feature declares it, so no
list pins it. The names read are the item's own path, the path a `pub use` (named or
glob) of it gives, and a method that takes `self` (a `.name(` call, unless the crate
also declares a function of that name outside a gate). A method gated on its own inside
a testkit-gated `impl` counts as `#[cfg(test)]`. That gate is the only shape read:
a `cfg` that names `testkit` in any other form (`all(test, feature = "testkit")`,
`feature = "testkit"` alone) is an unread shape and fails. No `testkit` feature is on
in any build of a product dependency (see *The release build never turns `testkit` on*
below).

### The crates above rivet-core

Each crate under `crates/` holds exactly the modules the ADR-0044 placement table puts
in it, and `src/` holds none of them. A module of `rivet-config`, `rivet-state` or
`rivet-source` may reference only its own crate's modules and those of the crates its
manifest's `[dependencies]` name (code and test alike); the compiler and `cargo deny
check` hold that, not this guard. A crate with a facade (`unreachable_pub = "deny"` in its manifest and a `lib.rs` whose
only `pub mod` is `facade`, ADR-0044 *Crate facades*) holds its modules private and lists what other crates and tests name in
its `facade` module; the compiler rejects an unlisted `pub` item, and the layer guard reads
`facade::<module>::Item` as `<module>::Item`.

### The release build never turns `testkit` on

The `testkit` feature of a crate gates the `#[cfg(test)]` items that tests of a crate above it use. It is
enabled only through `features = ["testkit"]` on a `[dev-dependencies]` line and through
`"<crate>/testkit"` in another crate's own `testkit` feature. `tests/offline/testkit_release_guard.rs`
reads `cargo tree --offline --locked -e no-dev` (the whole workspace, and the `rivet-cli` package with
`--all-features`) and fails, with the chain of packages and the `file:line` of each manifest line
that names `testkit` outside a `[dev-dependencies]` table and outside the crate's own `testkit`
feature, when any `rivet-*` package has `testkit` among its resolved features. Another test reads
the manifests alone and fails on any such line, even one no resolved build reaches. A test reads the
same listing with dev-dependencies and fails when it shows no `testkit`, so the reader cannot go blind.

### Module cycles

Two top-level modules that reference each other form a cycle. The same scan finds them,
and `CYCLES` in that file pins the exact set under the shrink-only pin `module-cycles` (three strings a row):
one row per pair (`a` sorts before `b`) with its kind and a dated reason. A `Code` pair
has a reference in each direction from product code; a `TestOnly` pair needs a
reference from `#[cfg(test)]` code to close it, and the verdict marks that reference
`(test)`. The guard fails on a pair that is not pinned (naming one `file:line` per
direction), on a pinned pair that is gone, and on a pair whose kind changed: a `Code`
pair that became `TestOnly` is lowered in the same diff, and a `TestOnly` pair that
became `Code` is a new product cycle. The count of cyclic pairs is the measure
ADR-0044 sizes its steps with. A macro defined in a `#[macro_use] mod` belongs to that module, like an
`#[macro_export]` one; a `#[path]` on a `mod`, a `cfg`, `cfg_attr`, `macro_use` or `macro_export` inside `cfg_attr`, an inline `#[macro_use] mod`, an attribute inside a generic parameter list (read whole, over balanced `<>`, `()`, `[]` and `{}`) and any attribute not in the `KNOWN_ATTRIBUTES` list of `module_layer_guard.rs` are shapes the scan cannot place, so each is an error. A raw identifier (`r#let`) is a name, never a keyword, and an attribute name reads the same raw or plain; `spelling_every_name_raw_changes_no_verdict_on_the_tree` re-reads `src/` with every name written raw and requires the same verdict.

Trust boundary. The guard reads Rust text with its own lexer and scanner, not the compiler, so it reads only the positions it can bound and refuses the rest. A `#![cfg(test)]` counts as the first thing in a file; a `#[cfg(test)]` counts directly before an item, statement, field or variant that follows `{`, `;`, `}` or the start of the tokens, and the decision is the token before the first attribute of the chain. Anywhere else (inside a macro call or a `macro_rules!` body, after `,`, `(` or `|` as on a field, variant, element or parameter that is not first, after an expression, an inner `#![cfg(test)]` that is not first) it is an error, as is an attribute that is a macro variable (`#[$m]`) and a `$` path segment after `crate::`, `super::` or `self::`. The guard never decides what a `|` means. Paths are followed through `use`, `use crate as x` and `extern crate self as x`, through any length of `use a as b` chain, and a name bound to two different modules in one file is an error. Every string value in an attribute other than `doc` is lexed as Rust and every path in it is read like a path in code (`default = "super::f"`, `with = "Option<crate::t::T>"`, `bound = "T: crate::t::Tr"`); a `doc` string is prose and names no path, but prose in another attribute string (`note = "see crate::a::b"`) reads as a path and can show an edge that is not there, which fails loud and is fixed by rewording. `include!` is an error, also through a `use` that names the std macro (`use std::include as inc;`): the guard does not follow it; a name `include` that is not called as a macro is no error. The guard is for honest code: it stops a path or a gate that an honest change leaves in a shape the scan misreads, and does not claim to stop code written to fool it (a path rebuilt in a macro that the scan cannot expand, a module placed by a build script, a string path that a derive macro builds from pieces).

## CDC gremlins (real faults)

`tests/live/gremlin_cdc.rs` (+ the capture-job stall in `live_cdc_mssql.rs`)
injects REAL fault classes — SIGKILL, a TCP cut mid-binlog-stream, a hard
destination outage, a failed checkpoint write, a stalled capture job — and
asserts the at-least-once contract from the outside: the failure is loud, and
after healing the union of all parts holds every source row (overlap fine,
gap never). Panic-hook tests cannot cover these: a panic unwinds and runs
`Drop` guards; none of the above do. Requires toxiproxy + fake-gcs from the
compose stack; each case is a row in the conformance matrix.

### Known-equivalent mutants (decimal canon)

The six surviving mutants in `crates/rivet-core/src/types/decimal.rs` are all `<` → `<=` on
branch guards where BOTH branches compute identical values at the boundary
(e.g. `scale < 0` vs `scale <= 0`: at scale 0 the negative-scale arm divides
by 10⁰ = 1 — the same result as the plain path; `frac.len() < scale` vs `<=`:
at equality the pad loop pads zero characters). They are mathematically
unkillable; do not write pseudo-tests for them. Everything else in the file
is caught (92) or timeouts-as-caught (4).
