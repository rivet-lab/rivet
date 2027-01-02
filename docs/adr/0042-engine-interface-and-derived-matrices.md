# ADR-0042: Engine Interface and Matrices Derived from Code

- **Status:** Implemented (2026-12-23): the four conditions of *Done when* hold on main. Step 6 (Mongo parallel export) is outside the closing condition and stays a separate task.
- Amended 2026-12-10 (owner)
- Amended 2026-12-13 (owner): section "What the crate graph does not hold" added.
- Amended 2026-12-13 (owner): D8, the coverage matrices move to generated or semi-generated form.
- Amended 2026-12-21 (owner): D8 plan replaced; every matrix is derived from a product type, a scenario attribute or a generated report. No matrix stays hand or semi-generated.
- Amended 2026-12-22 (owner): section "Done when" added; step 6 is out of the closing condition.
- **Date:** 2026-12-08
- **Context:** Facts at `origin/main` c1982074, each re-checked at that commit. Line numbers are that commit's.
  - **Engine identity is spelled per site.** Product code outside `src/source/{postgres,mysql,mssql,oracle,mongo}/` names a variant `SourceType::<Engine>` 242 times, in 87 functions. Scope: comments, string literals, `#[cfg(test)]` items and files declared through `#[cfg(test)] mod x;` (`config/tests/*`, `pipeline/sink/tests.rs`, `plan/test_support.rs`) are excluded. The count is verified by two independent counts. The syn-based step-0 ledger (PR #1438) is wider: it also resolves aliases, glob imports, `Self::` and the other engine enums, and holds 422 sites in 126 functions. `SourceType` is the enum at `src/config/source.rs:558`. Engine variants also arrive through `use SourceType::*` glob imports in product files (`src/config/source.rs:636`, `src/url_text.rs:206`, `src/pipeline/keyset.rs:223`) and through `&str` engine branches in `src/init/yaml_scaffold.rs`.
  - **Four enums name the engines.** `SourceType` (`src/config/source.rs:558`), `CdcEngine` (`src/source/cdc/mod.rs:765`), `types::override_table::Engine` (`src/types/override_table.rs:9`) and `load::cdc::SourceEngine` (`src/load/cdc.rs:34`). `SourceEngine` has no Oracle variant; the Oracle arm is refused with a coded error at `src/load/plan.rs:1250`.
  - **A persisted key is built from `Debug`.** `source_state_key` (`src/config/source.rs:611-619`) formats `{source_type:?}://…` and lowercases it at `:617`. Renaming a variant or changing its `Debug` output changes the key of every existing state.
  - **The `Source` trait has 18 methods** (`src/source/mod.rs:303-398`). Three are required: `export` (`:310`), `query_scalar` (`:315`) and `type_mappings` (`:353`). Fifteen have a default body. Twelve of the defaults answer "nothing" (`None`, `Ok(())`, `Ok(None)` or `Ok(Vec::new())`): `source_type`, `pin_incarnation`, `refuse_unstreamable`, `readable_columns`, `column_nullable`, `sample_governor_pressure`, `harm_counters`, `server_context`, `finer_than_microsecond_columns`, `finer_than_microsecond_in_query`, `primary_key`, `native_column_types`. The other three are not "nothing": `query_scalar_within` delegates and ignores its timeout argument, `replication_slot_exists` and `introspect_for_chunking` refuse. Five defaults are overridden by all five engines (`source_type`, `readable_columns`, `harm_counters`, `server_context`, `primary_key`). `native_column_types` is overridden only by MySQL; `refuse_unstreamable` only by Oracle.
  - **The read sequence is repeated per runner.** `Source::export` is called at 7 sites: `src/pipeline/single.rs:379` and `:385`, `src/pipeline/keyset.rs:165`, `src/pipeline/chunked/exec.rs:77` and `:237`, `src/pipeline/chunked/parallel_checkpoint.rs:178`, `src/pipeline/chunked/sequential_checkpoint.rs:48`. The schema fingerprint is recorded three ways: in `finalize.rs:17-18` (the drift schema, also `:117`), by a direct `record_run_schema_fingerprint` call at `src/pipeline/chunked/exec.rs:89` and `sequential_checkpoint.rs:60`, and through a `OnceLock` at `exec.rs:172/251/291` and `parallel_checkpoint.rs:76/191/326`. Each runner names its crash points differently (`src/test_hook.rs:22-26`). This is duplication with no demonstrated wrong answer.
  - **Identifier quoting is spelled at four sites:** `src/sql.rs:28-44`, `src/init/mod.rs:1806-1811`, `src/init/yaml_scaffold.rs:630-636` and `src/load/plan.rs:838-842`. The `load/plan.rs` one does not escape the quote character; no input reaches it today.
  - **Shared SQL functions carry `Mongo => unreachable!` arms.** Ten such arms sit in shared code outside `src/source/mongo/` (three in `src/sql.rs:40`, `:275`, `:311`). The count is by grep and includes a few arms inside test modules.
  - **Over `SourceType`, 20 matches use a `_` arm.** The count is verified. A 21st match has a binding arm `other =>` at `src/source/query.rs:435`.
  - **Real behaviour drifts that come from this shape:**
    - The memory-cap batch floor differs per engine: Oracle `.max(1)`, MSSQL and MySQL `.max(PROBE_BATCH_SIZE)`, which is 500, and Postgres `.max(100)` in `work_mem_fetch_cap` (each in the engine's own export loop on main 687c3d56, before step 5). Each floor was written in the engine's own cap formula, not in the shared pacer; step 5 moves the formula into the pacer and leaves each floor as the engine's input to it.
    - Mongo with `columns_from: grants`: check answers empty (`src/preflight/type_report.rs:320`, `_ => Ok(HashMap::new())`), while run resolves the grants through `resolve_column_grants` (`src/source/mod.rs:487-508`).
    - MySQL row count: the row-estimate SQL returns `None` for MySQL (`row_estimate_sql`, `src/sql.rs:265`), while the keyset sampler reads `information_schema.TABLES.TABLE_ROWS` directly (`src/pipeline/keyset.rs:379`).
    - The first two drifts are tracked. The MySQL row-count drift is decided on 2026-12-11 (step 3): MySQL keeps the estimate in the keyset sampler, a chunking heuristic only, so it is a documented difference, not a drift to close.
  - **Found while writing this ADR:**
    - Mongo `columns_from: grants` makes `check --strict` exit 1, because the type report probes the base collection through the `_` arm at `src/preflight/type_report.rs:320`, while `run --strict` exits 0. Verified live on devbox by the coordinator; not re-run for this ADR (offline scope).
    - The memory budget is exceeded on wide rows by the first 500-row probe batch on MySQL, MSSQL and Postgres. Verified live by the coordinator on devbox: about 1 GB peak against a 32 MB budget. Oracle stays at about 125 MB because its LOB probe is 16 rows. The owner decided on 2026-12-08 to keep the probe and the floors; the bound this leaves is documented and graded (D6).
  - **Earlier spot fixes of the same class:** #186 (keyset did not record what chunked recorded), #419 (one home for the quality gate, at the finalize seam) and #424 (one home for committing a unit, for every runner).
  - **Load side already has the target shape:** a warehouse-neutral driver over a coarse adapter, `TargetLoader` (`src/load/mod.rs:109`; `CONTEXT.md:76-95`).
  - **A shared pacer already exists.** `AdaptiveBatchController` (`src/source/batch_controller.rs`) holds the batch-size state machine for the engine export loops. Before step 5 the memory-cap rule was not in it: each engine computed its own `safe` value before calling `apply_memory_cap`, and the first probe is fixed at `PROBE_BATCH_SIZE` rather than sized from the row width (it still is).
  - **Wildcard-enum linting is off** at the crate level (`Cargo.toml:229`, `wildcard_enum_match_arm = "allow"`).

---

## Decision

The product gets one template for reading a unit of data, one engine identity, one SQL dialect, one batch pacer and one capability answer. Each engine keeps its driver, its row loop, its decoders, its CDC reader and its catalog SQL text. Matrices take their axes from these types, not from hand lists.

Rejected for this class: per-site spot fixes (the class recurs at the next runner or engine), a full rewrite (the engine code is correct where it is exercised, and the change is in its seams), and keeping the defaults with a review checklist (prompt trust, not structure).

### D1 - One source driver owns the per-unit order

A single pipeline module owns the order in which one unit is read: plan the unit, make the request, open the sink, read through the engine, finish the writer, record the fingerprint under one rule, handle the empty result, reach the hook point, emit the parts, commit, and advance the cursor. Each runner (single, keyset, chunked sequential, chunked parallel, sequential checkpoint, parallel checkpoint) becomes a unit planner: it says which units there are and what each one's request is. It does not repeat the order.

The fingerprint is recorded in one place, by one rule, for every runner. The crash points are named by the driver's phase (for example `after_unit_read` and `after_unit_commit`), not by the runner, so one hook list covers every runner.

### D2 - Required engine steps are small and typed; nothing is silent

The engine implements these steps. None has a default body.

| Step | Answer | Replaces |
|---|---|---|
| connect and session | the connection and its session settings | `export` setup inside each engine |
| read one unit into `BatchSink` | the rows of one request, streamed | `Source::export` |
| catalog | an answer, no answer (`None`), or a stop (the error, a coded refusal keeping its code), read by check and by run | `type_mappings`, `primary_key`, `readable_columns`, `column_nullable`, `finer_than_microsecond_*`, `native_column_types` |
| sample key ranges | the key range sample for chunking | `introspect_for_chunking` |
| typed error verdict | the error's exit class, decided by its type | message-text classification (see ADR-0040 D1, I4) |
| harm counters and server context | a snapshot the engine can give or refuses to give | `harm_counters`, `server_context`, `sample_governor_pressure` |

"Nothing" is said by the engine, as `None` or as a stop with its code. A default in the trait cannot say it, so the trait has none. `query_scalar_within` becomes a required method that honours its timeout on every engine.

The catalog step is one read: check and run both take the answer from it, so an answer is read once and judged the same way by both (ADR-0040 I3).

Step 3 built it as `source::catalog`. `Source::catalog()` lends a `Catalog` whose seven questions (`type_mappings`, `primary_key`, `readable_columns`, `column_nullable`, `finer_than_microsecond_columns`, `finer_than_microsecond_in_query`, `native_column_types`) have no default body on any engine. `primary_key`, `readable_columns` and `column_nullable` may find nothing and return `Result<Option<T>>`: `Ok(Some(value))` is an answer, `Ok(None)` is an engine that does not say. The three list questions return `Result<Vec<_>>`, an empty list when there is nothing, because every caller reads no answer as an empty list. In both shapes an `Err` is a stop, a coded refusal keeping its code and text or a failed read. No product caller tells the two kinds of stop apart, so the type does not. The answer is not cached on the source: the CDC resolver asks again after a DDL, and a cache would hand it the old answer. `source_type`, `readable_columns`, `harm_counters`, `server_context` and `primary_key` are required. The offline fakes are one `ScriptedSource` over one `ScriptedCatalog`.

`primary_key_of` is the one judge of a missing or unreadable key for the record of a run: `check`'s type report and the run's open record call it, and it warns and continues on a failed read. `primary_key_or_empty` is the one judge of a key read that stops: an empty key for a table with none or an engine that does not say, and a failed read stays the read's own error. The CDC resolver (`pipeline/cdc/mod.rs`), `read_composite_key` (`source/mod.rs`) and the SQL Server and Oracle column-grant key checks (`mssql/column_grants.rs`, `oracle/column_grants.rs`) call it. The two `init` reads (`init/mod.rs`) keep the bare `Catalog::primary_key` answer: each tells a table with no key (nothing to record) from a failed read (collected into a warning), and either judge would fold one into the other. The PostgreSQL column-grant key check (`PgKeys`) runs the same statement, `postgres::primary_key_sql`, on the grants client rather than on the source's pinned scalar read. MySQL keeps a second judge: `MysqlKeys` reads `information_schema.STATISTICS`, which shows a key column the account has no grant on, while the catalog's `MysqlSource::primary_key` reads `KEY_COLUMN_USAGE`, which hides it; routing the grants check through the catalog would let a keyless-looking table through, so it stays a separate reader until the owner decides to move `check` and `run` to `STATISTICS`.

The table a question is about is a `sql::TableName`, not a text: a bare name answers with no schema, so an engine asks its server which schema the session reads and cannot assume `public` or `dbo`. `ExportConfig::table_name()` gives the one value of `table:`, and both the key check and the read (`TableName::select_all()`) take it.

### D3 - One engine identity, with derived views

`SourceType` is the one engine identity. `CdcEngine`, `types::override_table::Engine` and `load::cdc::SourceEngine` become exhaustive views derived from it, with no reverse conversion. The view of an engine that does not exist for a leg (Oracle in `load::cdc`) is a coded refusal produced where the view is derived, not a `_` arm.

The persisted key bytes are pinned before any move off `Debug`. A golden test holds the current key for every engine and URL shape, and the key is produced by an explicit function (`SourceType::key_name`), so renaming a variant cannot change a key. This is step 2 and is owner-reviewed (the persisted state key, in the blast-radius order below).

Amendment 2026-12-10 (step 2 follow-up): `CdcEngine` and `types::override_table::Engine` are exact one-to-one copies of `SourceType`, so they are deleted rather than derived: CDC code and the override table take `SourceType` itself, and the CDC-only methods are an `impl SourceType` block inside `src/source/cdc/mod.rs`. `SourceType` and its pure methods live in `src/engine.rs`, a leaf module below `types` in the layer guard, so the `types` layer can name it. `load::cdc::SourceEngine` stays: it is a real subset (no Oracle), its `TryFrom<SourceType>` is exhaustive, and the Oracle refusal is the coded error raised in that one conversion.

Amendment 2026-12-22: `load::cdc::SourceEngine` is deleted. `CompactOrder::Cdc` holds a `SourceType`; `load::cdc::loadable_engine` raises the `CdcLoad` refusal (Oracle); the position order an engine's log has is `SourceType::change_order()`, a row of `rivet-core` `change_order` (moved from `source/cdc/order.rs`, so the target crates read it without `rivet-source`). A compaction reads its partitions from the buffer alone where `SourceType::partition_move_without_old_value()` refuses, the answer `rivet run` gives.

Amendment 2026-12-23: `Capability::CdcLoad` holds the `LoadTargetKind` it asks about, so an engine answers per warehouse: Oracle loads into ClickHouse and BigQuery and refuses Snowflake. The config read raises the refusal; `load::cdc::loadable_engine`, a second raise of the same answer, is deleted.

### D4 - Capabilities are an exhaustive answer

Each capability (for example CDC, chunked mode, grants, replication slots, a trait method the engine refuses) is answered by a `match` over `SourceType` with no `_` arm, returning `Supported` or `Refused(code, remedy)`. Check and run read the same answer. A new engine fails to compile until every capability is answered for it.

Amendment 2026-12-12 (step 7, first slice): the seam is `src/config/capability.rs`. `Capability` names what an engine can be asked (each `ExportMode`, the range split, a CDC load into a warehouse, a continuous CDC stream, a CDC export or baseline without `cdc.checkpoint:`, `cdc.publication`, several `tables:` in one CDC export). `SourceType::answer` is one total `match` per capability and returns `Answer::Supported` or `Answer::Refused(Refusal { code, why })`; the config check, `init --mode`, the chunked planner, the batch runner's `runs_on`, the range split, the CDC source and the load all read it. `SourceType::supports_mode`, `mode_refusal`, `cdc_refusal_into`, `source_type_supports_split` and the two Oracle refusal constants are deleted. The module is listed with the dialect module as an engine-interface home in `tests/offline/engine_interface_ratchets.rs`, so its matches are the interface and not ledgered sites. `Capability::STANDALONE` is read from the `capabilities!` declaration of the enum, `ExportMode::ALL` and `SourceType::ALL` from `engine::enum_with_all!` declarations, so a variant cannot be left out of a list: an added capability with no config probe fails the generated test's cell count. No caller raises a capability its engine supports: the one conversion that has a per-engine layout (`load::cdc::SourceEngine`) asks the `CdcLoad` answer first and a test pins that its layout and the answer name the same engines. The config check test generates the engine x capability matrix from `SourceType::ALL` and `Capability::every`.

Amendment 2026-12-21 (URL form): how an engine's connection URL is spelled is one answer of the capability home, `url_form()` in `crates/rivet-config/src/config/capability.rs`: the scheme rivet writes, the other schemes it reads and the port a URL that names none means. `SourceType::from_url_scheme` (moved there from `crates/rivet-core/src/engine.rs`), the structured-fields URL in `SourceConfig::build_url_from_fields` and the source-key port in `canonical_source_key` read it, so the three per-engine tables they kept (15 rows of `tests/offline/ledgers/engine-branches.txt`) are one exhaustive match.

Amendment 2026-12-23 (connect hints and `search_path`): what the operator is told when a connect fails on TLS or on the login is one answer of the capability home, `connect_hints()`. `source_error_hint` in `crates/rivet-core/src/error/source_verdict.rs` takes the engine's `ConnectHints` and names no engine; `rivet doctor` and the run's connect failure pass the same answer. The texts live in the capability home, not in the engine crates, because they need no driver and no connection: both readers hold only the source type. Whether a URL's `options` can set a `search_path` is a field of `UrlForm`, read by `SourceConfig::search_path`. 12 rows of `tests/offline/ledgers/engine-branches.txt` are gone.

Amendment 2026-12-26 (failed connects): why a connect failed was decided in four places: the socket reader in `unreachable.rs`, the text reader `source_verdict.rs`, the retry classifier, and a hint the pipeline attached after the fact, which `rivet check` and change capture never reached. Now an engine only opens the connection and returns one cause of the closed list `ConnectCause` (`crates/rivet-core/src/error/connect.rs`): login refused, database unknown, host unknown, port closed, no answer, TLS failed, server busy, other. The code, the retry, the advice, the label of `rivet doctor` and the class in the run history are functions of the cause alone, matched without a wildcard, so a cause without an answer does not compile. `connect_hints()` stays the engine's advice on TLS, the login and the database, and is read in that one place. `source_verdict.rs`, `source_error_hint`, `UnreachableTarget`, `TlsHandshakeFailed` and `attach_connect_hint` are gone. A cause is read by type or number; the PostgreSQL driver hides two of its kinds, so its TLS handshake and a login it cannot begin are read by the driver's own fixed words inside `config::dial::postgres`.

Left for the next slices, each a per-engine decision still taken outside the seam (file:line at this commit):

- Source-trait methods an engine refuses: `replication_slot_exists`, `introspect_for_chunking`, `refuse_unstreamable`; the trait carries no default body, so each engine impl answers them and a missing one is E0046. `lint/ast-grep/rules/no-trait-default-body.yml` (`make lint-ast`) refuses a default body in any trait under `src/` and `crates/`, and a method an impl on a trait object or a bounded type parameter adds; `no-trait-object-alias.yml` refuses a type alias or associated type of a non-`Fn*` trait object, which would hide such an impl.
- Delivered 2026-12-22 (the Mongo-only config rules): `partition_by` is `Capability::PartitionBy`; the `resume` and `page_size` rules read the options `honoured_mongo_options()` returns, which is `None` on an engine that ignores the `source.mongo:` block; `BatchRunner::of` and `runs_on` read `keyset_fan_out()` (deleted 2026-12-29 with the MongoDB runner, step 6). `SourceType::label` answers from the `key_name` table.
- Delivered 2026-12-22 (`is_sql()` as a stand-in): deleted. A collection name being literal is `table_names()`, read by the overlap check of `tables:`, the backfill pairing and the table-shortcut check in `crates/rivet-config/src/config/cdc.rs`.
- Delivered 2026-12-23 (engine tests outside `validate_source_modes`): the override's first-row probe is skipped when `SqlEngine::try_from` answers `NotSql`.
- Planner and runner choices keyed on Mongo: `src/plan/build.rs:393` (`continued_key`), `:417` (`full_strategy` keyset paging), `:430` (parallel needs `page_size`), `src/plan/cursor_admission.rs:98` (text-declared temporal cursor probe is a Postgres fact) and `:127` (no cursor probe on Mongo).
- Implicit auto keyset key: `src/plan/build.rs` `implicit_key` (MySQL, ADR-0020).
- Engine-keyed CDC and load steps: `src/pipeline/cdc_job.rs:297` (mixed `_id` types), `src/load/orchestrate.rs:550` (the same `_id` check before a load append), `src/preflight/doctor.rs:459` (SQL Server `VIEW SERVER STATE` note) and `:483` (Oracle harm views note).
- Target-side refusals, keyed on the warehouse and not the source: the field-per-target table `src/config/load.rs:165-216`, `LOAD_COLUMN_TYPE_UNSUPPORTED` (`src/load/mod.rs:899`), `LOAD_DESTINATION_TYPE_UNSUPPORTED` (`src/load/plan.rs:557`), `LOAD_EMPTY_RUN_UNSUPPORTED` (`src/load/snowflake.rs:225`).
- The grants `columns_from` dispatch. (Delivered 2026-12-22: the PostgreSQL slot and publication and MySQL `server_id` conflicts read `cdc_resources()`, the resources a CDC export holds alone; `CdcResource` names resource kinds, not engines, and carries the conflict sentence.)

Sweep of every `SourceType::` match outside `src/config/capability.rs` (1056 occurrences, 117 functions outside test modules; file:line at this commit), grouped by the seam each belongs to. "Capability" means the engine fork answers a question `SourceType::answer` can be asked; "type seam" means the answer depends on a column's native type and belongs to `src/types` (ADR-0038); "adapter" means the engine name selects which engine adapter runs, which is dispatch and not a decision; "not yet placed" means a per-engine decision with no seam yet.

- Keyset key admission, type seam (`src/source/keyset_key.rs`): `keyset_key_refusal` (`src/source/keyset_key.rs:30`) is the table; `refuse_mysql_uuid_keyset_key` (`src/plan/build.rs:874`) and the `pages_by_key` MySQL fork inside `introspect_table` (`src/plan/build.rs:512`) are two more per-engine, per-column refusals outside it and are the next fold-in.
- CDC text declaration, type seam (`src/types/override_table.rs`): `refuse_cdc_text_declaration` (`src/types/override_table.rs:526`) is the table; its callers `refuse_mssql_datetime_text_declared` (`src/pipeline/planning.rs:136`), `refuse_text_the_stream_renders_otherwise` (`src/pipeline/planning.rs:154`, a Postgres-only fork) and `refuse_stream_text_declaration` (`src/source/cdc/mod.rs:1365`, a `Postgres | Mssql` fork) repeat the engine list, so they are the capability candidate `CdcStreamRendersText`. `override_is_read` and `refusal_message` (`src/types/override_table.rs:348`, `:642`) and `check_engine` (`src/types/kind_doc.rs:120`) are the type seam itself.
- Cursor admission, capability candidate: `refuse_text_declared_temporal` (`src/plan/cursor_admission.rs:82`, Postgres) and `admission` (`src/plan/cursor_admission.rs:120`, Mongo has no probe).
- SQL Server column and load facts: `resolved_units` names no engine since #1707. Delivered 2026-12-23: `warehouse_keeps_column_type` and `refuse_unchecked_microseconds` (`crates/rivet-pipeline/src/pipeline/load_spec.rs`) read `SourceType::gained_nanoseconds()`. It is a capability answer and not a type fact: it says what an earlier release loaded, and no column type is read to answer it.
- Delivered 2026-12-23 (the CDC options): `CdcEngineOpts` is deleted. `CdcOpts` is one struct every engine is handed, `create_change_stream` refuses the options of another engine, and the anchor in the slot and the meaning of a continuous run are `SourceType::pins_log_for_reader()` and `SourceType::continuous_shape()`; 38 ledger rows deleted.
- CDC event shape, adapter data: `stamp_text` (`src/source/cdc/value.rs:1357`) forks over how each engine renders a value; not yet placed. (Delivered 2026-12-23, slice D part 2.) (Delivered 2026-12-22: an UPDATE without its previous partition value is refused through `SourceType::partition_move_without_old_value()`, and `split_move` names no engine.)
- CDC job steps keyed on the engine: `snapshot_targets` (`src/pipeline/cdc_job.rs:450`, `Mssql` and `Mysql` forks), `refuse_mixed_id_types` (`src/pipeline/cdc_job.rs:291`, Mongo); not yet placed.
- Delivered 2026-12-22 (20 ledger rows of `src/pipeline`): a collection name being literal is `table_names()`, read by `source_identity`; progress bound to a collection's incarnation is `progress_identity()`, read by `collection_to_bind`; no SQL to recount with is `recount_gap()`, read by `not_applicable`; the text join of counts, the sampler's row estimate, the uuid order and the era suffix are dialect functions (D5).
- Adapter dispatch, not decisions: `collect` (`src/preflight/cdc_health.rs:61`), `introspect` of each engine (`src/init/postgres.rs:46`, `src/init/mysql.rs:63`, `src/init/mssql.rs:47`, `src/init/oracle.rs:57`), `introspect_table` (`src/plan/build.rs:492`), `build_url_from_fields` (`src/config/source.rs:339`), `require_url_scheme_matches_type` (`src/config/source.rs:437`), `resolve_load_prefix` (`src/load/plan.rs:367`, identifier quoting that belongs to the dialect module), `try_from` (`src/sql/dialect.rs:31`), and the `SourceType::<Engine>` tags inside each engine's own adapter under `src/source/<engine>/`.

A matrix, seed or known-red text that names a symbol defined nowhere in `src`, `tests` or `dev`, or a `src/..rs::name` that does not resolve, fails `tests/offline/doc_symbol_guard.rs`.

### D5 - One SQL dialect module, keyed by a SQL-only engine type

One module holds the dialect facts shared by SQL engines: identifier quoting, the "first N rows" spelling, row-estimate shape, and the placeholder style. It is keyed by a four-variant type (`SqlEngine`: Postgres, Mysql, Mssql, Oracle), so the Mongo arms are not in it and the `unreachable!` arms go away. Catalog SQL text stays per engine, because the catalogs differ.

The four quoting sites (`src/sql.rs:28-44`, `src/init/mod.rs:1806-1811`, `src/init/yaml_scaffold.rs:630-636` and `src/load/plan.rs:838-842`) become one function. The `src/load/plan.rs` site does not escape the quote character; it gets the escape in its own PR, since no input reaches it today.

Amendment 2026-12-22 (temporal literals): how an engine spells a date or a timestamp literal so it parses whatever the session's date settings are (SQL Server `YYYYMMDD` and ISO `T`, Oracle `DATE` / `TIMESTAMP`) is one match of the dialect module, `temporal_form` behind `date_format()`, `date_literal()` and `timestamp_literal()`. The tables in `crates/rivet-plan/src/plan/partition.rs` (`date_literal`, `date_literal_format`) and `crates/rivet-plan/src/plan/contract.rs` (`time_window_query`) are gone: 7 rows of `tests/offline/ledgers/engine-branches.txt`.

Amendment 2027-01-01 (a day is one literal): a time window, a day chunk and a calendar partition compare a column with a day, so the dialect module holds the whole condition, `from_day()`, `before_day()` and `since_day()`, and no caller spells a date. SQL Server reads the day through the type of the key itself, so a text column is compared with the ISO text and not with the digits; Oracle opens a window with a `TIMESTAMP` literal, which reads a text column as an instant.

Amendment 2026-12-23 (value literals and probe shapes): the SQL that `crates/rivet-core/src/sql.rs` and `crates/rivet-source/src/source/query.rs` still spelled per engine is answered by the dialect module: `SqlEngine::select_first()` (an unordered first `n` rows: `TOP` on SQL Server, `page_limit()` elsewhere; the bounded count, the NULL-key probe and the first-row probe are built from it), `SqlEngine::key_literal()` (the inline key literal, with the SQL Server typing by value and key), `SqlEngine::seconds_ago()` (the source clock of a settle window), the `COUNT` spelling `count_expr()` is built from, `row_estimate_sql()` (the row-estimate shape D5 names; `engine_interface.rs` is not used, since the text needs no source connection and the planner reads it from the dialect alone), and the `OFFSET 0 ROWS` a SQL Server derived table needs after a bare `ORDER BY`. The statements are byte for byte unchanged. 26 rows of `tests/offline/ledgers/engine-branches.txt` are gone and the dialect module's own engine sites grew by 20, so 6 engine decisions fewer are spelled.

Amendment 2027-01-01 (the statement type): a source is asked with a `sql::Statement`, not with a text. `Source::query_scalar()`, every question of `Catalog` that carries a query, `ExportRequest` and the plan take one, and only the dialect (`crates/rivet-core/src/sql`) can make one from parts, so SQL put together in the planner, the pipeline, `init` or the CLI does not compile. The pages, windows, counts, projections and key seeks those crates spelled are dialect functions now, and the clause helpers they were built from (`alias()`, `derived()`, `first_rows()`, `row_at()`, `page_limit()`, `bind_marker()`) left the facade. Two owners hold a text of their own and say so with `Statement::spelled_by_owner()`: the config, for the operator's `query:`, and an engine crate, for its own statement; the ast-grep rule `no-statement-spelled-outside-engine` refuses the name elsewhere. A plan artifact reads its statements back through `Deserialize`. An engine crate asks its own catalog through its driver and needs no `Statement` there. The statements are byte for byte unchanged.

Amendment 2026-12-23 (keyset rules): what keyset paging asks of a key on each engine is one answer of the capability home, `SourceType::keyset_rules()` returning `KeysetRules` in `crates/rivet-config/src/config/capability.rs`: whether the catalog's wider-than-delivered fact binds whatever `columns:` delivers, whether exact decimal text and a whole-number decimal key a seek, the refusal cause of a binary float, a zoned timestamp and an enum, whether JSON keys a seek, the refusal cause of a `uuid` override, whether chunked mode pages by a unique key when there is no single-integer primary key (ADR-0020), and the key-type list and remedy the refusal prints. `keyset_key_refusal` stays the type table and reads those facts; `implicit_key`, `introspect_table`, `refuse_mysql_uuid_keyset_key` and the keyset refusal in `crates/rivet-plan/src/plan/build.rs` read the same answer. Two planner forks on MongoDB read answers that already existed: `full_strategy` reads `honoured_mongo_options()`, and the cursor admission asks the `mode: incremental` capability, so an engine with no incremental mode has no cursor to probe. 18 rows of `tests/offline/ledgers/engine-branches.txt` are gone; no output, refusal or plan changes. `refuse_text_declared_temporal` (`crates/rivet-plan/src/plan/cursor_admission.rs`) is still decided on the engine.

### D6 - One batch pacer; the probe and the floors stay, and their bound is documented

`AdaptiveBatchController` (`src/source/batch_controller.rs`) stays the one place of the batch-size state machine. The first read call is `PROBE_BATCH_SIZE` (500) rows, and the per-engine floors stay as they are: Oracle `.max(1)`, MySQL and MSSQL `.max(PROBE_BATCH_SIZE)`, Postgres `.max(100)`. The owner decided this on 2026-12-08, and step 5 does not change it.

The memory-cap rule is one function in the pacer. An engine hands `AdaptiveBatchController::cap_from_first_batch` the first batch it emitted (`FirstBatch`: arrow bytes and rows) and a `CapRule` holding its inputs, built by one engine-keyed function, `CapRule::for_engine(SqlEngine, budget)`, whose floors come from `cap_floors` in the dialect module, an exhaustive match over `SqlEngine` (an offline test pins each engine's floors, and another pins that each engine module calls it for its own engine): the row floor, the narrowest row width the cap divides by (64 bytes) and the `batch_size_memory_mb` budget (32 MB when unset). Until 2026-12-25 Postgres also had a limit read from `work_mem`, because a `FETCH` holds its rows there; it reads through a protocol portal now, which holds none, and asks the rule again after every portion (`refit`). The rule fits the budget at the measured row width, applies the floor and calls the one-shot cap; the controller's own flag makes it one-shot, so no engine keeps a shadow flag. Mongo is not on the pacer. What a batch is built from is one function beside it: since 2026-12-28 every engine turns the rows it holds into a batch as soon as they are one megabyte (`fill_a_batch`, and `Held` around it for the engines that hold driver rows), whatever the budget, so the budget sizes the portion a PostgreSQL request asks for and bounds the rows of a batch on every engine, never its bytes.

What this leaves is a bound, not a defect to close. On wide rows the peak RSS of MySQL, MSSQL and Postgres is about `min(batch_size, 500) x row width + overhead`, whatever `batch_size_memory_mb` is: the budget cannot hold rows wider than about budget / 500. Oracle (LOB probe of 16 rows) and MongoDB honour the budget. The operator remedy is an explicit `tuning.batch_size`, which switches adaptive sizing off (`docs/reference/tuning.md`, "Wide rows and the memory budget"). The `memory_within_budget` cell grades the bound for every engine as the engine's flat-memory ceiling plus three copies of the rows one batch holds (`min(table rows, PROBE_BATCH_SIZE)` on the three SQL engines' budget leg, the rows the budget holds on Oracle and MongoDB), computed from the seed's row width and `PROBE_BATCH_SIZE` read from the source. It requires a run at four times the budget to peak between one and three copies of the extra rows above the budget run on Oracle and MongoDB, so a budget they ignore or overshoot fails, and grades the remedy on the three SQL engines with `batch_size: 16`.

### D7 - What stays per engine

- the driver and the session (connection, TLS, statement timeouts);
- the row loop and the value decoders (ADR-0038: decoders stay per engine, and no cell is routed through a shared enum);
- the CDC reader and its refill loop (ADR-0025: the paged refill loop is inlined per adapter);
- engine-only type tables (`CommonKind` in ADR-0038 decides the common types; the engine-only types stay in that engine's own table);
- the catalog SQL text.

Amendment 2026-12-22 (type step T1): what the override table asks of an engine is `EngineTypes` (`crates/rivet-core/src/types/engine_types.rs`): which pairs it reads, whether an unmapped column passes and a time over a time is refused, its decimal ceiling, its never-JSON bytes, its XML document types, its own refusal text and the label of a native type. Each engine implements it in its own crate beside its read table; `EngineInterface::types()` and `Source::types()` hand it out, and `override_is_read`, `resolve_column`, `refusal_message`, `is_never_json_mapping` and `refuse_cdc_text_declaration` take it instead of a `SourceType`. `UnreadTypes` answers for an engine whose reader the build does not hold (`source.type: oracle` without the `oracle` feature) and reads no pair. The CDC text questions (T2) still branch in `rivet-core`: 27 rows of `tests/offline/ledgers/engine-branches.txt` are gone, the decisions moved into the engines rather than removed.

Amendment 2026-12-23 (type step T3): `NanosSource` is deleted; each engine converter passes `timestamp_nanos_or_refuse` its own label and text-scope clause, and 5 rows of `tests/offline/ledgers/engine-branches.txt` are gone.

Amendment 2026-12-23 (slice D, transaction terms): the words an engine names its transaction buffer by (log tag, refusal subject, unit, spill-file label, repeat note) are a `TxTerms` value each engine states in its own crate and hands to `TxBuffer` and `check_tx_buffer_caps`; the Mongo arm had no caller and is gone: 7 rows of `tests/offline/ledgers/engine-branches.txt`. `stamp_text`, `prints_stamp_text`, `mysql_cell_fix` and `table_matches` in `crates/rivet-source/src/source/cdc/` still branch.

Amendment 2026-12-23 (type step T2): the CDC text questions of the type step are `EngineTypes` answers too: `cdc_text` (`CdcText`: the two legs write a declared text alike, differently, differently and refused on both legs, or a stream refuses a pair the table does not read), `guards_cdc_baseline_text` (whether a baseline leg with these declarations reads the catalog before it runs), `full_range_declaration` (the microsecond type a SQL Server refusal names) and `unordered_text_cursor` (the PostgreSQL columns whose declared text does not sort in time order). `first_declared_text` is the one search for a column declared text. The two planning guards of a baseline leg are one, `refuse_stream_text_declaration` no longer lists engines, and `EngineTypes::source_type` is replaced by `engine_name`, which a caller can only print. `UnreadTypes` writes every text alike and guards nothing. `NanosSource` (T3) still branches in `rivet-core`; 17 more rows of `tests/offline/ledgers/engine-branches.txt` are gone.

Amendment 2026-12-23 (slice D part 2, CDC value text and identity): what one engine's change stream does to a captured cell is a `CellRules` value (`crates/rivet-source/src/source/cdc/value.rs`): the wire fix of a native type, whether a text column of a native type is reprinted, and the reprinted cell. The MySQL, PostgreSQL and Oracle crates each state theirs beside their reader; the SQL Server and MongoDB engines answer `CellRules::AS_READ`, and so does a build without the `oracle` feature, which opens no Oracle stream. `EngineInterface::cdc_cell_rules()` hands it out; the file sink and the partition guard take it instead of asking which engine it is, and `stamp_text`, `prints_stamp_text` and `mysql_cell_fix` name no engine. `table_matches` reads `table_names()`: a literal name is the whole collection name. 9 rows of `tests/offline/ledgers/engine-branches.txt` are gone.

Amendment 2026-12-24 (one text on every CDC leg): the change stream reads a column declared `text` as the batch export delivers it, so the two legs have no spelling to tell apart. `CdcText`, `cdc_text`, `guards_cdc_baseline_text` and `full_range_declaration` are gone from `EngineTypes`; `stream_refuses_unread_text` stays for the pairs the override table does not read (a SQL Server date or uniqueidentifier). The columns a run declares `text` reach a stream as `DeclaredText` in `CdcOpts`, and each engine's stream reads them through its own text in its own crate.

### D8 - Matrices are derived from the code, and a refactor step pairs with its axis

Every matrix axis comes from a type in the code, never from a hand list (ADR-0040 D2). Three axes are derived:

- guarantee × crash point × runner × engine: from the driver (D1), its phases and the runner list;
- engine × capability: from `SourceType` (D3) and the capability answers (D4);
- type matrix: from the classification of ADR-0038.

A refactor step and the generation of the axis it gives are one delivery: the step lands with the axis that reads it, and the axis fails when the step is undone. An axis without a code type waits for its step; a hand list does not stand in for it.

Generation catches a forgotten engine, a forgotten boundary or a forgotten type pair, because the type is exhaustive. It does not catch an unstated property, nor a scenario missing from the enum. Those stay review items, and no matrix claims them.

#### Amendment 2026-12-13 (owner) - Generated matrices

Superseded 2026-12-21: the *Target* column, *The row type*, *Order* and the list of matrices with no plan are replaced by the amendment *Every matrix derived from a product type* below. The facts and counts stay as measured.

Decision: the coverage matrices move to generated or semi-generated form. Today every cell is typed by hand and none is generated.

Facts at `origin/main` 2e48728. 35 files `docs/*-matrix.yaml` plus `docs/bench/matrix.yaml`. Counts are from parsing the YAML: a cell is the value under a declared column of a row, graded `test`, `gap`, `na` or other (`guarantee`, `sound`, `measured`, `gate`, `partial`). The 31 grid files hold 4926 cells: 2935 test, 137 gap, 1698 na, 156 other. Four files have no grid and are counted in rows.

"Text" means the guard parses the enum body as text (`enum_variants`, `tests/offline/chunking_matrix_guard.rs`); "ALL" means it reads the compiler-checked list. "Hand" means typed in the YAML and checked by nothing but review. Unless named, the guard is `tests/offline/chunking_matrix_guard.rs`.

| Matrix | Rows: how obtained | Columns: how obtained | test / gap / na / other | Target | Reason |
|---|---|---|---|---|---|
| attestation | hand (published claims) | none; `independence` per row | 17 rows | stays hand | a row is a published number and who checks it; no code type lists them |
| behaviour | hand | `SourceType`, text | 25 / 0 / 15 / 0 | semi-generated | rows are product behaviours; cells are one body per engine |
| cdc-axis | `CdcExportConfig` fields and `maybe_panic_at("cdc_…")` sites, text (`cdc_axis_matrix_guard.rs`) | none; `coverage` per row | 29 rows (4 test, 2 gap, 23 swept) | fully generated | the rows are the fields and the crash points (delivered 2026-12-25); the 23 swept rows were run by a script no job started, now by live cells |
| cdc-cli-surface | `rivet cdc` flags from `docs/reference/cli-reference.md`, generated from clap (`cdc_cli_surface_guard.rs`) | `SourceType`, text | 53 / 0 / 12 / 0 | fully generated | both axes come from code |
| cdc-evidence | hand (mutation shapes) | engines with a `src/source/<engine>/cdc.rs` (`cdc_evidence_matrix_guard.rs`) | 0 / 0 / 19 / 66 sound | stays hand | a cell grades whether a mutant is caught; that is a review verdict |
| cdc | hand | `SourceType`, text | 152 / 3 / 145 / 0 | semi-generated | some `na` are CDC capabilities |
| cdc-type-fidelity | `RivetType`, text, through the hand map `RIVET_TYPE_ROWS` | `SourceType`, text | 63 / 1 / 61 / 0 | fully generated | rows are `CommonKind` (delivered 2026-12-24) |
| chunking | hand | `SourceType`, text | 152 / 0 / 83 / 0 | semi-generated | some `na` are chunking capabilities |
| cli-flag | hand | `SourceType`, text | 37 / 0 / 23 / 0 | semi-generated | rows are strategy cases, not flags of one command |
| cli-surface | hand | hand (the `state` subcommands) | 10 / 0 / 4 / 0 | semi-generated | columns can be read from clap |
| config-validation | hand | hand (`rejected_wrong_mode`, `valid_form_accepted`) | 53 / 0 / 5 / 0 | semi-generated | the two columns are fixed outcomes; rows need a type |
| cross-config | hand | `SourceType`, text | 61 / 0 / 9 / 0 | semi-generated | rows are config knobs |
| csv-fidelity | hand | hand (`no_silent_loss`, `no_corruption_on_escape`) | 17 / 0 / 19 / 0 | semi-generated | value rows are `CommonKind`, columns `CsvPromise` (delivered 2026-12-24) |
| cycle | `ExportMode` x `ExportTarget`, text | `SourceType`, text | 72 / 0 / 28 / 0 | fully generated | every axis is an enum already; test names follow `<mode>_into_<target>_three_cycles_<engine>` |
| destination | hand | `DestinationType`, text | 15 / 0 / 15 / 0 | semi-generated | rows are destination properties |
| durability-ordering | hand | `BatchRunner::ALL` plus `cdc` | 44 / 0 / 134 / 2 | generated | delivered 2026-12-24 from `tests/scenarios/src/runner.rs`; no `na` is left |
| fail-loud | hand | `SourceType`, text | 82 / 0 / 88 / 0 | semi-generated | rows need a type |
| fuzz | hand (fuzz entry fns in `src/fuzz.rs`) | `SourceType`, text | 19 / 2 / 14 / 0 | semi-generated | rows can be the fuzz targets |
| guarantee | hand (sentences of the docs) | hand `held_by` keys (`guarantee_matrix_guard.rs`); the four phase rows from `UnitPhase::ALL` (`tests/offline/guarantee_cells.rs`) | 268 / 15 / 0 / 35 | stays hand | a row is a sentence the docs state; only the phase guarantees are typed |
| load-mode | hand | hand (`full`, `incremental`, `cdc`; `LoadMode` is not compared) | 42 / 0 / 42 / 0 | semi-generated | columns become `LoadMode` |
| load-spec | hand | `LoadTargetKind`, text, set equality | 116 / 0 / 28 / 0 | semi-generated | rows are partition forms over `CommonKind` (delivered 2026-12-24) |
| mode-transition | hand (mode pairs and steps) | `SourceType`, text | 227 / 0 / 63 / 0 | semi-generated | many rows are `ExportMode` pairs; Mongo `na` are a capability |
| operator-contract | hand (numbered contract clauses) | `SourceType`, text | 263 / 3 / 189 / 0 | semi-generated | test names end in `_<engine>`; Mongo `na` cite the mode refusal, a capability |
| perf | hand | hand `ENGINES` compared with `SourceType`, text (`perf_matrix_guard.rs`) | 0 / 0 / 5 / 30 measured | stays hand | cells are measurements, not tests |
| pool-split | hand | `SourceType`, text | 16 / 0 / 44 / 0 | semi-generated | most `na` say the property does not depend on the engine |
| release-gate | gate checks (`sc_*`, `verify_*` in `dev/release_oracle`) and hand preflights and infra (`release_gate_matrix_guard.rs`) | hand `ENGINES` compared with `SourceType`, text | 116 / 0 / 20 / 4 partial | stays hand | the gate is Python; its rows wait for typed gate ids (ADR-0043 H10) |
| resilience | 4 of 14 from `UnitPhase::ALL` (`guarantee_cells.rs`), 10 hand | `SourceType`, text; `runners:` keys from `BatchRunner::ALL` | 32 / 3 / 16 / 19 guarantee | fully generated for the crash rows, semi for the rest | the crash rows are guarantee x phase x runner x engine (D8) |
| runner-coverage | hand | `BatchRunner::ALL` plus `cdc` | 165 / 0 / 213 / 0 | generated | delivered 2026-12-24 from `tests/scenarios/src/runner.rs`; no `na` is left |
| sabotage | 71 `refusal_*` rows equal the refusal codes of `docs/reference/errors.md` (generated from `Code::ALL`); 144 hand | `SourceType`, text | 611 / 109 / 355 / 0 | semi-generated; refusal rows fully generated | 74 Mongo `na` cite the mode refusal, a capability; others say the fault does not depend on the engine |
| scenario-artifact | hand scenarios; artifact classes hand | `SourceType`, text (`scenario_artifact_matrix_guard.rs`) | 14 rows | semi-generated | artifact classes become `ArtifactClass::ALL` |
| source-conformance | hand (methods of `Source`) | `SourceType`, text | 63 / 1 / 1 / 0 | fully generated | rows are the methods of `Source` and `Catalog` (delivered 2026-12-25) |
| type-capability | hand native types per engine; forms from `TextForm`, text (`type_capability_matrix_guard.rs`) | `SourceType` and `ExportTarget`, text | 320 rows | stays hand, complete from code | the samples and expected deliveries are the oracle; that no native type lacks a row is derived (delivered 2026-12-24); ADR-0043 H12 generates the seed from it |
| type-fidelity | hand (type families) | `SourceType`, text | 40 / 0 / 15 / 0 | fully generated | rows are `CommonKind` (delivered 2026-12-24) |
| url-safety | hand | `SourceType`, text | 57 / 0 / 33 / 0 | semi-generated | `na` say the driver owns the parse, not a capability |
| warehouse-load | hand (type families) | `ExportTarget`, text | 64 / 0 / 0 / 0 | semi-generated | rows are `CommonKind` (delivered 2026-12-24) |
| bench/matrix.yaml | none (benchmark set-up and results) | none | no cells | stays hand | no guard reads it; ADR-0043 H11 adds one |

**The row type.** The rows of a matrix become a test-side enum declared with a compiler-checked `ALL` (`engine::enum_with_all!`). Each row has one test body. The single cell generator of ADR-0043 H9, which folds `runner_cells!`, `phase_cells!` and `state_cells!` into one, generates that body per engine (and per runner or phase where the matrix has the axis). An `na` cell whose reason is a capability is read from `SourceType::answer` (`src/config/capability.rs`), never typed. Then one of two:

- the YAML is emitted by a generator, and a guard fails when the committed file differs from its output (fully generated);
- the YAML keeps only the rows and the `na` reasons that are not a capability, and the cells are generated (semi-generated).

A guard that parses an enum body as text reads the `ALL` instead, as `BatchRunner::ALL` and `UnitPhase::ALL` are read today.

**Order.**

1. H9 PR 1 (the one generator).
2. Compiler-checked `ALL` for `ExportTarget`, `DestinationType`, `LoadTargetKind`, `RivetType`, `SqlEngine` and `CommonKind` (in flight).
3. Pilot: `operator-contract-matrix`.
4. `sabotage`, `mode-transition`, `cdc`.
5. The rest.

**Matrices with no derivation plan in any ADR, and the axis type each lacks:**

- attestation: a published-claim type (the fields rivet writes about its own work).
- guarantee: a guarantee enum for all stated guarantees; only the phase guarantees are typed.
- config-validation: a config-rule enum for its rows.
- csv-fidelity: delivered 2026-12-24 with `CommonKind::ALL` for its value rows and `CsvPromise` (`tests/scenarios/src/csv.rs`) for its columns.
- fail-loud: a failure-class enum for its rows.
- operator-contract: a contract-clause enum for its rows.
- behaviour: a behaviour enum for its rows.
- cross-config: a config-knob enum for its rows.
- pool-split: a split-property enum for its rows.
- url-safety: a URL-shape or sink enum for its rows.
- fuzz: a fuzz-target enum for its rows (the entry fns of `src/fuzz.rs`).
- source-conformance: a `Source` method enum for its rows (`SourceMethod::ALL`, `tests/scenarios/src/source_method.rs`).
- release-gate: a typed gate-check id for its rows.
- scenario-artifact: a scenario registry for its rows and an artifact-class enum (`ArtifactClass::ALL`, `tests/scenarios/src/artifact.rs`) for its expectations. Not `Leftover::ALL`: that enum names what the rig oracle may find after a failed run, and the matrix counts the state rows, files and markers every scenario leaves.
- cdc-evidence: a mutation-shape enum for its rows, and `SourceType` (with a CDC capability) for its columns instead of file presence.

#### Amendment 2026-12-13 (owner) - Duplicates, vacuous tests, typed outcome, candidates, decisions

Long form: the rivet-architect design of 2026-12-13, kept outside the repository. Facts at `origin/main` 2e487284.

- **Duplicates and vacuous tests.** 4795 tests in 556 families: 391 thin-wrapper (1558 members), 165 copied-body (516 members, 8734 lines beyond the longest copy), 29 drifted (members assert different things for one property). Each family becomes one parametrised body; the strongest member keeps every assert that reads through a second client and drops every self-oracle assert. Vacuous classes: 74 `NO_CHECK` entries (`dev/pytools/test_checks.py`; the pin reads 148 strings, two per entry), 186 weak-only, 11 `SELF_ONLY` and 55 `BLIND_PREFLIGHT` (`dev/pytools/self_oracle_lint.py`, which misses `StateStore` round trips), 14 bare `#[ignore]`.
- **Typed delivery outcome.** Per (`SourceType`, native type, `ExportTarget`) one product answer returns `Exact`, `LosslessAsText(TextForm)`, `DeclaredLossy(kind)` or `Refused(Code)`. The answer picks the comparison and never supplies the expected value: the source does, and DuckDB or the warehouse reads the actual value back. The 951 hand leg fields (317 rows × 3 legs) are deleted; a reviewed pin in `src/types/delivery.rs` holds the 91 non-Exact outcomes.
- **Candidates (Strong), each with its RED done check.**
  1. *Per-phase reach of an accepted runner.* KEY CLAIM: for a runner × engine pair that `runs_on` accepts (`tests/live/resilience_batch_crash.rs:836`), `cell()` picks silence or grading only from hand `na:` text read by `ledger_na` (:617). RED: a chunked runner that skips its `ManifestUpdate` note turns the reach-versus-trace unit test RED; a re-added hand `na:` turns the census ratchet RED.
  2. *A matrix row declares its axis.* KEY CLAIM: `docs/pool-split-matrix.yaml:71-72` lay out an "engine-agnostic" property as `na` cells per engine. RED: a row declared "no engine axis" whose body branches on the engine turns the `ENGINE_LIST` census RED.
     Delivered 2026-12-14: a ledger row may declare `varies: none` and carry one `cell:`; the guard (`resolved_cells`, `tests/offline/chunking_matrix_guard.rs`) and the Python readers (`dev/pytools/ledger_cells.py`) emit that one cell, and a row's stated axis must be its ledger's column axis or none. 82 rows of sabotage and operator-contract declare it, each a row whose `na` reason is the same for every engine; a row whose `na` cells name an engine-specific reason keeps its per-engine cells. 328 per-column `na` cells are deleted (the two all-`na` rows keep one `na` cell each) and no graded cell is lost. `ledger_cells.py` refuses an unknown axis, another ledger's axis, a lone `cell:` without `varies: none` and a `varies: none` row that keeps column cells. `dev/pytools/harness_census.py` counts a `varies: none` row whose cited body names two or more engines in `engine_lists`, and the `na` cells of a row over three or more columns that holds at most one other cell in `prose_na_cells` (1043 -> 713, shrink-only). The hand-kept list of `pool_split_shared_seam_scenarios_name_existing_regression_tests` is deleted: the cells name the tests, and the pool-split `what` fields name the others in backticks, which `doc_symbol_guard` reads. Rows with a batch cell and a `cdc` cell in runner-coverage keep their runner cells: batch-or-CDC is no product enum yet. The pool-split rows and `throughput_self_check` keep their per-column cells: their `na` reasons differ by engine or runner.
  3. *`codes::ALL` from one declaration.* KEY CLAIM: `src/error.rs:2601` counts only `pub const` lines, so a `pub(crate) const … : Code` left out of `ALL` passes every `error::tests` check (27 passed). RED: that mutant turns the census of every `: Code` constant outside the declaration RED. Done check: constants stay `pub`, in the same order, and `docs/reference/errors.md` stays byte-identical (:2470).
  4. *Typed delivery outcome.* KEY CLAIM: `leg_violations` (`tests/offline/type_capability_matrix_guard.rs:437-470`) compares each leg with a hand `type` that `expected_leg` (:380-400) already derives. RED: a pg type flipped from TextForm to native turns the reviewed pin RED offline and the body RED live on the second client.
- **Owner decisions, 2026-12-13 (owner), all accepted as recommended.**
  1. Rows are product enums (`SourceType`, `StateRef`, `ExportTarget`, `codes`); test enums only for harness axes.
  2. attestation, guarantee, perf, bench, cdc-evidence and release-gate become generated reports from tests, and their duplicates are deleted. guarantee stays the owner's list, each row linking its test. Changed 2026-12-30 (owner): attestation, perf and bench stay hand.
  3. No hand cell count: the generator emits it, shrink-only.
  4. Three shrink-only pins: no-check, weak-only, self-oracle. The no-check pin counts tests (74), not strings (148).
  5. A plan line for each of the 15 matrices above that had none; the seam per matrix is section 1 of the long form.
  6. `StateBackend` moves into the product with `ALL`, derived from `StateRef`.
  7. The reviewed type pin holds only the 91 non-Exact outcomes.
  8. #1513's 73-entry `EXEMPT` stays as a stopgap until "graded where" is derived (candidate 3).
  9. The 331 store unit tests get ignored live Postgres cells (662 cells), run nightly on the stand.
  10. One ladder spec emits both migration ladders.
  11. `UnitPhase` and `BatchRunner` move into `rivet-core` beside `SourceType` (ADR-0044 row). Delivered in `crates/rivet-core/src/runner.rs`; the answers that need the config model are `RunnerCapabilities` beside `EngineCapabilities`.
  12. No codegen-count tool: per-PR `crate_timing` quotes plus the axis-generic pin.
  13. The BIGINT migration of `run_status.stops_on_lost_lease` (`src/state/migrations.rs:929`) is deferred to the bug phase and needs owner review, as a persisted-format change. Until then the state catalog census carries one dated exemption.

#### Amendment 2026-12-21 (owner) - Every matrix derived from a product type

Decision: every `docs/*-matrix.yaml` and `docs/bench/matrix.yaml` is formed from code (design rule 18). No row stays hand and no row stays semi-generated, except in attestation, perf and bench (changed 2026-12-30, owner; source H below). This replaces the plan of the 2026-12-13 amendment *Generated matrices*. The 13 owner decisions of 2026-12-13 stand; this section cites them by number and reopens none.

Facts at `origin/main` 350576ff5. Every type cited as existing was found at that commit by `grep`; a type not found is listed under *Types to add*, never cited as existing. Done already: `cycle` (#1579, `dev/pytools/cycle_matrix.py`, `tests/offline/cycle_matrix_guard.rs`) and `config-validation` (#1619, `dev/pytools/rule_matrix.py`, `tests/offline/rule_matrix_guard.rs`).

**Five sources of rows.**

| Source | Meaning | Matrices |
|---|---|---|
| P, product type | rows are the values of a product enum or a product schema that exists today (decision 1) | 8 |
| A, product type to add | rows are the values of a product enum not yet written; the type is listed below | 9 |
| S, scenario attribute | no product enum lists the rows; each row is a test body that declares itself through a scenario attribute in `tests/scenarios` (rule 18, second source). The attribute is to add | 13 |
| R, generated report | not a coverage grid; a generator writes it from its source of truth (decision 2) | 3 |
| H, hand | not a coverage grid; the rows are published claims or measurements a person writes down, and no product type or test lists them. Each file keeps its guard (`attestation_matrix_guard.rs`, `perf_matrix_guard.rs`, `bench_matrix_guard.rs`) | 3 |

**Absent cells.** A cell is absent only because a product answer refuses it: `SourceType::answer` (`crates/rivet-config/src/config/capability.rs`) over `Capability`, listed by `capability_cells()` (`crates/rivet-config/src/config/capability_cells.rs`); for a runner, `RunnerCapabilities::runs_on` and `needs()` (`crates/rivet-config/src/config/capability.rs`). No hand `na`, no `varies:` (rule 18). A row whose property has no engine axis says so in its scenario attribute and runs once (2026-12-13 candidate 2).

**Per matrix.**

| Matrix | Src | Rows derived from | Columns derived from | Absent cells from | ADR-0044 |
|---|---|---|---|---|---|
| attestation | H | published claims, and who checks each one | none | none | none |
| behaviour | P | deleted as a matrix: `mode_*` rows fold into cycle (`ExportMode`, `crates/rivet-config/src/config/export.rs:864`); `config_*` rows into cross-config; `incremental_settle` and `query_text_non_ascii` become scenario rows of cross-config. Done 2026-12-23: the tests of the `mode_*` rows were already rows of chunking and cli-flag, so nothing moved to cycle | - | - | none |
| cdc-axis | A | `CdcField::ALL`, `CdcHook::ALL` and `CdcPromise::ALL` (`tests/scenarios/src/cdc_axis.rs`), harness axes (decision 1); `the_cdc_axis_rows_are_the_fields_and_the_crash_points_of_a_stream` holds the fields equal to `CdcExportConfig` in the published schema and the points equal to the `cdc_…` points of the product | `SourceType::ALL` | `CdcField::engines`: a field of one engine's stream has that engine's cell only (`only:`) | none |
| cdc-cli-surface | A | `CdcFlag::ALL` (`tests/scenarios/src/cdc_flag.rs`), a harness axis (decision 1): one variant per flag of `rivet cdc`; `the_cdc_flag_rows_are_the_flags_of_the_command` holds it equal to the clap tree through the generated reference | `SourceType::ALL` (`crates/rivet-core/src/engine.rs:39`) | `CdcFlag::engines`: an option of one engine's stream has that engine's cell only (`only:`); the command accepts it on every other engine and does not read it | none |
| cdc-evidence | R | seeded recall over `dev/seeded`, done 2026-12-30: a row per seed whose defect stands in a change stream (`tests/offline/cdc_evidence_matrix_guard.rs`); the 17 hand rows are seeds now, and `skip_is_not_a_pass` is held by its guard alone | engines from `SourceType::answer(Capability::Mode(Cdc))`, not file presence | capability answer | none |
| cdc | S | scenario attribute; op rows from `ChangeOp::ALL` (to add on `crates/rivet-source/src/source/cdc/mod.rs:123`) | `SourceType::ALL` | `Capability::Mode(Cdc)`, `CdcMultiTable`, `CdcPublication`, `ContinuousCdc` | none |
| cdc-type-fidelity | A | `CommonKind::ALL`, derived in `tests/scenarios/src/kind.rs`; a `RivetType` that is no common kind and the hand value tests as scenario rows | `SourceType::ALL` | no column of that kind the change stream captures: `EngineTypes::cdc_common_kinds` does not list it | none |
| chunking | S | scenario attribute | `SourceType::ALL` | `Capability::RangeSplit` and `Mode(Chunked)` | none |
| cli-flag | S | scenario attribute; its flags are compared with the clap tree, one `--mode` row per `ExportMode` | `SourceType::ALL` | `Capability::Mode(_)`, `RangeSplit` | none |
| cli-surface | S | scenario attribute; the `--export` and `--last` rows are each one test over the leaves whose clap arguments hold the flag | `Leaf::ALL` (`src/cli/roles.rs:97`), replacing the hand `state` subcommand columns | none | none |
| config-validation | P | `ConfigRule::ALL` (`crates/rivet-config/src/config/rule.rs:9`), done | the two rule properties | none | none |
| cross-config | P | leaf fields of `schema_for!(Config)` (`crates/rivet-config/src/config/mod.rs:52`, the `rivet schema config` source). 2026-12-23: the hand rows moved first, as scenario rows; 2026-12-30: a row per leaf property of the schema, each held by a test that fails without the field (`tests/scenarios/src/config_field.rs`) | `SourceType::ALL` | capability answer of the field's capability | none |
| csv-fidelity | A | `CommonKind::ALL` for value rows, both columns graded by `crates/rivet-delivery/src/format/csv_kinds.rs`, a leading `=` included; the hand tests as scenario rows | `CsvPromise::ALL`, a harness enum of the two CSV properties (decision 1 allows a test enum for a harness axis) | none | none |
| cycle | P | `ExportMode::ALL` x `ExportTarget::ALL` (`crates/rivet-core/src/types/target.rs:40`), done | `SourceType::ALL` | capability answer | none |
| destination | S | scenario attribute | `DestinationType::ALL` (`crates/rivet-config/src/config/destination.rs:71`) | none | none |
| durability-ordering | S | the rows of `tests/scenarios/src/runner.rs`; the crash-order rows by phase are the resilience matrix's | `Runner::all()`: `BatchRunner::ALL`, then the change stream; a harness axis (decision 1) | `Reach`, derived from what a runner is (how it cuts the source, parallel, resumes); a runner carried by a `Seam` has no cell of its own | none |
| fail-loud | S | scenario rows, each a condition its body triggers through the product and declares the codes it must raise; completeness is read from `codes::ALL` (`crates/rivet-core/src/error.rs:762`): every code whose `ErrorKind` (`error.rs:459`) is Refusal, Integrity or Internal has at least one row, else the guard is RED | `SourceType::ALL` for a body that takes a `SourceType`; a row whose bodies live in other crates or on a stand lists them as external cells | capability answer; a code no engine can reach is a finding, not a cell | none |
| fuzz | A | `FuzzTarget::ALL` (`tests/scenarios/src/fuzz.rs`), a harness axis (decision 1): one variant per entry fn of `src/fuzz.rs`; `every_fuzz_matrix_target_is_fully_wired` holds it equal to the entry fns, the binaries of the fuzz crate and the nightly jobs. A parser no target feeds is a row with a gap; `fuzz_outbound_url_gate` had no entry fn and is deleted | none: a target reads bytes, so every row runs once and names its engines in its text | none | none |
| guarantee | R | the owner's sentence list (done 2026-12-30: the engines of a row come from the product, see the reports table) | `SourceType::ALL` where a row has a column of an engine | `on_engines_with:`, a capability id or a kind of `EngineTypes::common_kinds`; `engines:` where the sentence itself speaks of some engines | none |
| load-mode | S | scenario attribute; every row names one test and says which load modes it is about, because most modes have their own write contract | `LoadMode::ALL` (`crates/rivet-load/src/load_settings.rs:11`) | none: every row runs once; the old `na` cells said that a mode has another contract or passes the same shared seam, which is now the row's text | none |
| load-spec | A | `PartitionBy::ALL` (`tests/scenarios/src/partition.rs`, held to `PartitionForm::VARIANT_NAMES`), the column form over `CommonKind::ALL`; `Granularity::ALL` and `LoadMode::ALL` swept in the body; the hand tests as scenario rows | `LoadTargetKind::ALL` | none: a form a warehouse lacks is a cell that asserts its coded refusal | none |
| mode-transition | P | `ModeClass::ALL` pairs and `VerdictKind::ALL` (`crates/rivet-pipeline/src/pipeline/prefix_verdict.rs`); edit rows (cursor, query, repoint) as scenario rows. 2026-12-23: the 58 hand rows moved first, as scenario rows. Done 2026-12-30: a row per ordered pair of two classes a config can name (20: 17 derived, 3 held by a scenario row) and a row per verdict, whose cell runs `--resume` for every class of its engine (`tests/scenarios/src/transition.rs`); a unit of a split plan is no class a config names | `SourceType::ALL` | `Capability::Mode(_)` for each side of the pair | none |
| operator-contract | S | scenario attribute replaces the hand `body:` rows (#1550); exit rows from `Leaf::ALL` x `ExitClass` (`crates/rivet-core/src/error.rs:39`) | `SourceType::ALL` | capability answer; an engine whose test or stand is missing is not absent, its row names it under `gaps:` with the reason and it is a counted gap | none |
| perf | H | measurements | engines from `SourceType::ALL` | none | none |
| pool-split | S | scenario attribute; a row with no engine axis declares it there | `SourceType::ALL` | `Capability::RangeSplit` | none |
| release-gate | R | typed gate-check ids (ADR-0043 H10) | engines from `SourceType::ALL` | capability answer | none |
| resilience | P | crash rows `UnitPhase::ALL` x `BatchRunner::ALL` (`crates/rivet-core/src/runner.rs`), derived in `tests/scenarios/src/crash.rs`; outage rows as scenario rows | `SourceType::ALL` | `runs_on`, `needs()` | none |
| runner-coverage | S | the rows of `tests/scenarios/src/runner.rs` | `Runner::all()`: `BatchRunner::ALL`, then the change stream; a harness axis (decision 1) | `Reach`, derived from what a runner is (how it cuts the source, parallel, resumes); a runner carried by a `Seam` has no cell of its own | none |
| sabotage | P | refusal rows `codes::ALL` with `ErrorKind::Refusal`; kill rows `UnitPhase::ALL` x `BatchRunner::ALL`; corrupt and edit rows by state table role (`TableRole`, `crates/rivet-state/src/state/migrations.rs:935`) and `Leftover::ALL`; beside rows by `Leaf` pairs; ddl and hostile rows as scenario rows. 2026-12-23: the hand rows moved first, as scenario rows; every code of `codes::ALL` whose kind is Refusal or Busy has a row, else the guard is RED; done 2026-12-30 (`tests/scenarios/src/sabotage.rs`): a row per state table of `TABLE_ROLES` whose rows are lost between two runs and a row per command of `Leaf::ALL` beside a live run, each derived or held by a scenario row; every pair of a phase and a runner is a `batch_crash_*` row of the resilience matrix | `SourceType::ALL` | capability answer | none |
| scenario-artifact | S | scenario registry | `ArtifactClass::ALL` (`tests/scenarios/src/artifact.rs`), a harness axis (decision 1) | capability answer; an engine missing from the runner's tables of stands (`driver_gap`) is not absent, it is a counted gap | none |
| source-conformance | A | `SourceMethod::ALL` (`tests/scenarios/src/source_method.rs`), a harness axis (decision 1): the methods of `Source` and `Catalog`, in the one list the recording source of the live cells is written from; neither trait has a default body, so a method outside the list does not compile there | `SourceType::ALL` | none: every method is required (D2) | none |
| type-capability | A | the rows stay hand, as the oracle; `EngineTypes::native_types`, read off each engine's type mapping, names the types that must have one, and `the_type_ledger_holds_every_native_type_<engine>` compares it with the seeded golden table | `SourceType::ALL` x `ExportTarget::ALL` | outcome from `Delivery` and `TargetOutcome::of`; the pin holds the non-Exact outcomes only (decision 7) | none |
| type-fidelity | A | `CommonKind::ALL`, derived in `tests/scenarios/src/kind.rs`; the hand value tests and the MongoDB document tests as scenario rows | `SourceType::ALL` | no native type of that kind on the engine: `EngineTypes::common_kinds` does not list it | none |
| url-safety | S | scenario attribute; every row names one test, and a test that covers every engine reads `SourceType::ALL` | `SourceType::ALL` | none: the "driver owns the parse" `na` cells are deleted, not moved to a capability | none |
| warehouse-load | A | `CommonKind::ALL`, derived in `tests/scenarios/src/kind.rs`; the hand resolver tests as scenario rows | `ExportTarget::ALL` | `TargetOutcome::of`, `Refused` | none |
| bench | H | benchmark set-up and results | none | none | none |

**Types to add.**

| Type | Crate (ADR-0044) | Replaces | Matrices |
|---|---|---|---|
| `CommonKind::ALL` through `enum_with_all!` on `CommonKind` (`crates/rivet-core/src/types/kind.rs:7`), done 2026-12-24, with `EngineTypes::common_kinds`, each engine's own answer read off its type mapping | `rivet-core` | the test-local `const ALL: [CommonKind; 16]` (`crates/rivet-core/src/types/kind_doc.rs:10`) and the hand map `RIVET_TYPE_ROWS`, both deleted | type-fidelity, cdc-type-fidelity, warehouse-load, csv-fidelity |
| `EngineTypes::native_types`, done 2026-12-24: the names of the native types the engine's own mapping delivers, enumerated from the wire types it reads | each engine crate | the review that a new native type has a type-capability row | type-capability |
| `PartitionForm::VARIANT_NAMES` and `Granularity::ALL`, done 2026-12-24; no `PartitionKind`, which only a test would read | `rivet-config` | the hand load-spec rows | load-spec |
| `CdcHook` with `ALL`, one variant per crash point, done 2026-12-25 in the harness; no product `CdcPhase`, which only a test would read | `tests/scenarios` | the seven `maybe_panic_at("cdc_…")` strings | cdc-axis |
| `Runner` {batch runner, CDC}, done 2026-12-24 in the harness over the product's `BatchRunner::ALL`; no product enum, which only a test would read | `tests/scenarios` | the hand `cdc` column beside `BatchRunner::ALL` | durability-ordering, runner-coverage |
| `ChangeOp::ALL` through `enum_with_all!` | `rivet-source` | hand op rows | cdc |
| `CdcFlag` with `ALL` and `engines()`, done 2026-12-25 in the harness; no product `CdcOption`, which only a test would read | `tests/scenarios` | the hand engine column of engine-owned `cdc` flags (`--slot`, `--server-id`, `--capture-instance`) | cdc-cli-surface |
| `SourceMethod` with `ALL`, done 2026-12-25 in the harness; no product `EngineStep`, which only a test would read | `tests/scenarios` | the hand method rows | source-conformance |
| `FuzzTarget` with `ALL`, done 2026-12-25 in the harness; no product enum, which only a test would read | `tests/scenarios` | the hand fuzz rows | fuzz |
| a connection-URL capability | `rivet-config`, `Capability` | hand "driver owns the parse" `na` | none yet: the url-safety rows need no engine column (2026-12-22); it is added with its first product reader (decision 2) |
| `StateBackend` with `ALL`, from `StateRef` (`crates/rivet-state/src/state/mod.rs:157`) | `rivet-state` (decision 6) | `tests/common/state_db.rs:26` | the state cells of every matrix with a backend axis |
| scenario attribute: each body declares its matrix, row id and axis; the registry has `ALL` | `tests/scenarios` (harness, rule 18) | every hand row of the S matrices | the 13 S matrices and the scenario rows of behaviour, cdc-axis, csv-fidelity, mode-transition, resilience, sabotage |
| typed gate-check id | `dev/release_oracle` (ADR-0043 H10) | the `sc_*` and `verify_*` name scan | release-gate |

**Reports and their source of truth (decision 2).**

| Report | Source of truth | Generator reads |
|---|---|---|
| guarantee | the owner's sentence list, the one hand input left; each row links its test | `every_engine` spelled out over `SourceType::ALL` less the engines that do not answer its `on_engines_with:`; the four phase rows from `UnitPhase::ALL`. Changed 2026-12-30: the link stays in the row and not in a scenario attribute, because 100 of the 276 linked tests have no scenario, and the row also quotes the assertion the test must keep, which an id on the test does not hold |
| cdc-evidence | seeded recall: `dev/seeded` seeds caught or missed | `dev/seeded/seeds.yaml`: the tests that catch each seed per engine; the recall fails on a seed no test catches |
| release-gate | the gate `Ledger` (`dev/release_oracle/core.py`) per typed gate id | the ledger of the gate run |

A report has no hand cell and no hand count (decision 3). Its duplicates are deleted.

**Guard per generated matrix.** One guard per matrix, in the shape of `tests/offline/rule_matrix_guard.rs`:

1. The committed YAML and cells equal the generator's output; `RIVET_<MATRIX>_MATRIX_WRITE=1` rewrites them.
2. Every value of the row type has a row, and every row names a value (owner 2026-12-17). For an S matrix: every scenario body has a row and every row a body.
3. A cell is absent only where a product answer refuses it.
4. RED proof in the PR: a variant added to the row type without regenerating turns the guard RED; the PR quotes the run. The non-vacuity floor never goes down (rule 18).

A report's guard checks that the file equals its generator's output and that every linked test exists.

**Order and PR slicing.** One PR per matrix. A type lands in its own PR before the matrices that read it.

| Group | First lands | Matrices, one PR each | Waits for ADR-0044 |
|---|---|---|---|
| 0 | nothing; types exist | mode-transition (pair rows), resilience (crash rows), sabotage (refusal and kill rows), cross-config with behaviour, cdc-cli-surface over `CdcFlag` | no |
| 1 | scenario attribute in `tests/scenarios` | cdc (with `ChangeOp::ALL`), chunking, cli-flag, cli-surface, destination, load-mode, operator-contract, pool-split, scenario-artifact, url-safety; then the scenario rows of the group 0 and 2 matrices; fail-loud landed in this group on 2026-12-21 | no |
| 2 | `CommonKind::ALL` | type-fidelity, warehouse-load, cdc-type-fidelity, csv-fidelity | no |
| 3 | `EngineTypes::native_types` | type-capability | no |
| 4 | `PartitionForm::VARIANT_NAMES`, `Granularity::ALL` | load-spec | no |
| 5 | `CdcField` and `CdcHook`, in `tests/scenarios` | cdc-axis | no |
| 6 | `SourceMethod`, in `tests/scenarios` | source-conformance | no |
| 7 | `Runner`, in `tests/scenarios` | durability-ordering, runner-coverage | no |
| 8 | `FuzzTarget`, in `tests/scenarios` | fuzz | no |
| 9 | typed gate-check id (ADR-0043 H10) | release-gate | no |
| 10 | none | guarantee, cdc-evidence | no |

Groups 0 to 6 may run in parallel within the WIP cap.

**Rows with no product enum.** The 13 S matrices and the scenario rows of six P and A matrices have no product type that lists them. Their rows are test bodies, declared once by the scenario attribute. Owner decision 1 allows this only as a harness axis; rule 18 names it as the second source.

**Owner decisions, 2026-12-21.**

1. The 13 S matrices and the scenario rows are accepted as harness axes. No product enum is added only for a test to read.
2. `EngineStep`, the connection-URL capability and `CdcOption::owner` are accepted. Each is read by product code, not only by a test. (2026-12-25: `EngineStep` found no product reader, so by this rule it is not added; source-conformance derives its rows from the traits instead.) (2026-12-25: `CdcOption::owner` is not added either: no product code asks which engine owns a `rivet cdc` option; the command passes every option to every engine.)
3. (2026-12-21, after the first fail-loud generator was found vacuous) fail-loud moves from P to S: its rows are the conditions, each a scenario body that triggers the condition through the product and declares the code it must raise, and a body never constructs the error it grades. Completeness comes from `codes::ALL`: a code whose `ErrorKind` is Refusal, Integrity or Internal with no row turns the guard RED, and no exception list stands in for a missing condition test.

### D9 - Enforcement

- The two default-hiding ledgers are shrink-only through the existing `hold` (`tests/offline/site_ledger.rs:119`), as the ADR-0040 D5 ledgers are. They are `tests/offline/ledgers/engine-branches.txt` (422 lines) and `tests/offline/ledgers/source-trait-defaults.txt` (17 lines: 15 `Source` defaults and 2 `BatchSink` defaults). Both come from the step-0 PR #1438 (`harness/engine-interface-ledgers`), which holds them in `tests/offline/engine_interface_ratchets.rs`.
- Clippy's `wildcard_enum_match_arm` is enabled per shared module once that module's matches are exhaustive (`Cargo.toml:229` keeps it `allow` until then).

### Amendment 2026-12-10 - Axis enums, one runner vocabulary, no test-side capability tables

Owned by ADR-0043 (the harness ADR) from 2026-12-11: the items below are test-side work and are delivered by its steps H8-H11. ADR-0042 keeps the product seams and, of D8, the rule that a refactor step lands with the axis that grades it.

Facts at `origin/main` 944b680c. Line numbers are that commit's unless marked.

1. **Every matrix axis enum carries a compiler-checked `ALL`.** The `ALL` is declared with the enum by `engine::enum_with_all!`, as `SourceType::ALL` and `ExportMode::ALL` are since step 7: the list is the declaration, so a variant cannot be missing from it (a hand array beside an exhaustive `slot` match did not catch an unlisted variant). The enums are `SourceType` (PR #1455), `ExportTarget` (`src/types/target.rs:39`), `DestinationType` (`src/config/destination.rs:70`), `ExportMode` (`src/config/export.rs:856`), `RivetType` (`src/types/rivet_type.rs:73`), `LoadTargetKind` (`src/config/load.rs:143`), `UnitPhase` (`src/pipeline/unit_driver.rs:13`) and `BatchRunner` (PR #1459).
   - `SqlEngine::all()` (`src/sql/dialect.rs:43`) is a hand-written `[SqlEngine; 4]` today. It becomes compiler-checked.
   - `CommonKind`'s `ALL` (`src/types/kind_doc.rs:9`) is a hand-written `[CommonKind; 16]` today. It becomes compiler-checked. Delivered 2026-12-24 with the type-fidelity matrix.
   - `tests/offline/chunking_matrix_guard.rs` stops parsing enum bodies as text (`enum_variants`, `:892`). It stops checking a one-way superset (`:955` onward). It compares the matrix columns for set equality with the `ALL` it reads from the code, as the `load_targets` branch already does at `:991-997`.
   - Each enum's `ALL` lands with the step that reads its axis. `ExportMode`, `ExportTarget`, `DestinationType` and `RivetType` have no step yet, so they get one harness step after step 4.
   - Delivered 2026-12-13 (PR #1515): `ExportTarget`, `DestinationType`, `LoadTargetKind`, `SqlEngine`, `LoadMode` (the axis of `docs/load-mode-matrix.yaml`) and `TextForm` are declared through `enum_with_all!`; `RivetType` carries data, so `enum_with_variant_names!` gives it `VARIANT_NAMES`. The hand `SqlEngine::all()` is deleted; `CommonKind` keeps its test-local hand `ALL` (`src/types/kind_doc.rs`) because no product code iterates it and `enum_with_all!` would leave an `ALL` only tests read (dead code, and no `allow` or `expect` may be added), the guard's text parsers are deleted, and `matrix_columns_equal_the_axis_enum_they_are_keyed_on`, `matrix_cycle_rows_cover_every_mode_and_target` and `matrix_cdc_type_rows_cover_every_rivet_type` compare for set equality with the `ALL` read from code. No matrix failed the stricter check.
2. **One runner vocabulary.** `BatchRunner::ALL`, plus CDC, is the only runner axis. The hand runner columns of `docs/runner-coverage-matrix.yaml` (single, chunked, chunked_checkpoint, keyset, mongo_parallel, cdc) and of `docs/durability-ordering-matrix.yaml` (incremental, chunked, keyset, cdc) become that axis. The guard's `COMMIT_LOOP_COLUMN` (`tests/offline/chunking_matrix_guard.rs:1322`) and `RUNNER_CELL_CLAIMS` (`:1676`) are deleted. This lands with the step-4 keyset PR, the last runner. `time_window` runs through the single runner (`run_export`, `src/pipeline/single.rs:186`, reaches `run_single_export` at `:230`) and needs no column. Delivered 2026-12-12 with the step-4 keyset PR: both ledgers declare `BatchRunner::ALL` plus `cdc` (nine columns), `BatchRunner` gained `KeysetSequential`, `KeysetParallel` and `MongoParallel`, `runner_matrix_columns_are_derived_from_the_batch_runners` compares the declared columns with them, and `COMMIT_LOOP_COLUMN`, `RUNNER_CELL_CLAIMS` and the test that read it are deleted.
3. **No test-side capability table.** Whether an engine has a runner or a capability is read from the product's own answer, such as the refusal in `validate_non_sql_source_modes` (`src/config/mod.rs:672`), never from a hand table in a test. PR #1459 applies this to `engine_has_runner`. Step 7 extends it to every `na:` cell whose reason is a capability. Delivered 2026-12-13 with PR #1503: `capability_cells()` and `probe()` (`src/config/capability_cells.rs`) generate one cell per `SourceType::ALL` x `Capability::every()` and `runner_cells()` (`src/pipeline/unit_driver.rs`, from `BatchRunner::needs()`) one per engine x runner; a matrix row names its capabilities in `needs:`, and a column or `runners:` cell the seam refuses is absent, with no hand text. `tests/offline/capability_matrix_guard.rs` reads every row of every top-level list of every `docs/*-matrix.yaml`, refuses a `needs:` key it cannot reach, a present refused cell, an absent supported one and an `na` that names a seam code; the 175 hand capability `na` cells (152 that restated a seam code, 23 in prose) are deleted.
4. **Measured basis** (measured at 4f3d3849 (coordinator inventory, 2026-12-10)):
   - Step 4 grows src: #1445 net +195 lines, #1459 net +370 lines. #1444 removed 1266 lines of per-engine crash tests.
   - Copied per-engine test bodies: 2,538 lines beyond one copy at ≥0.8 token similarity, 1,022 of them crash/resume. By test-name sibling alone the count is 7,127.
   - 26 guarded matrices hold 4032 cells: 2426 test, 122 gap, 1484 na.
   - No axis enum on main has a compiler-checked `ALL`. `UnitPhase` (`src/pipeline/unit_driver.rs:13`) has none. `SourceType` (PR #1455) and `BatchRunner` (PR #1459) are not on main at 944b680c.
5. **Queued after step 4, outside the original steps.** Each item names the axis it derives.
   - init and yaml_scaffold dispatch on engine strings: 20 arms in `src/init/mod.rs`, 23 sites in `src/init/yaml_scaffold.rs`, and 0 rows in `tests/offline/ledgers/engine-branches.txt`. Axis: `SourceType`. `tests/offline/engine_interface_ratchets.rs` also counts engine string literals in product match arms. Delivered 2026-12-13: `init` reads the URL scheme once (`SourceType::from_url_scheme`) and passes `SourceType` down; every per-engine answer of init and the scaffold (the introspection adapter of each engine, the scope labels, how a relation, header and path name a schema, unquoted-name folding, the CDC baseline and stream object, the `table:`-only form, the standby drain, the wide-row worker count) is a field of `InitEngine` in `src/init/engine.rs`, filled by one exhaustive match over `SourceType`, so a new engine fails to compile there. The 42 engine-name string literals and 7 `_` arms of the two files are gone; the reader in `tests/offline/engine_interface_ratchets.rs` counts `SourceType` variants, not string literals, so the ledger rises from 0 to 5 init rows (the five arms of the one match). `SqlEngine::from_label` and `quote_for_label` are replaced by `quote_for_source`.
   - One harness engine list read from the binary, with one spelling. Axis: `SourceType`.
   - Generated CDC and type test bodies. Axis: CDC engine × property, and `SourceType` × `CommonKind`.
   - An offline server fake behind live-only adapters. Axis: engine × driver call.
   - A `LONG_FUNCTIONS` sum pin (`tests/offline/sprawl_ratchets.rs:58`).
   - A guard for `docs/bench/matrix.yaml`.
   - `KNOWN_RED` keyed by a typed tuple (`dev/release_oracle/known_red.py:111`).

---

## Migration order

Steps are numbered as first written and **delivered in the order 0, 1, 4, 2, 3, 5, 6, 7** (amended 2026-12-08, owner). Step 4 comes before steps 2 and 3 because D8's crash-point axis is the phase type that step 4 introduces: a refactor step lands with the axis that reads it, and the crash-point axis has no code type to read until the driver exists. The first step-4 PR migrates `single` and keeps today's four point names (`after_source_read`, `after_file_write`, `after_manifest_update`, `after_cursor_commit`) as the hooks of the four `UnitPhase` variants (`SourceRead`, `FileWrite`, `ManifestUpdate`, `CursorCommit`; hook `after_<variant>`) in `src/pipeline/unit_driver.rs`; the later runners join the same enum.

Each step is one PR. A step is behaviour-preserving and proven by a byte-identical old-versus-new oracle unless it is marked as a behaviour PR. The oracle compares what the product writes: the manifest, the parts and the state, for every engine the step touches.

| Step | Scope | Proof | Review |
|---|---|---|---|
| 0 | ledgers from PR #1438: `engine-branches.txt` (422 lines) and `source-trait-defaults.txt` (17 lines; 9 after step 3), shrink-only through `hold` | the ledgers hold the current sites | rivet-verifier |
| 1 | dialect (D5). The `load/plan.rs` quote escape goes in its own PR; it is not reachable today | byte-identical oracle per SQL engine | rivet-verifier |
| 2 | identity (D3), with the golden key pinned first | golden key test; byte-identical state | owner review |
| 3 | catalog step (D2): the test fakes move onto one scriptable fake; the five universally overridden defaults become required; one catalog read for check and run | check-equals-run per engine | rivet-verifier. MySQL row-estimate decided 2026-12-11 (owner): MySQL keeps the estimate in the keyset sampler |
| 4 | read-unit template (D1), one PR per runner | manifest byte-identical oracle per runner | owner review |
| 5 | pacer, probe and floors kept, bound graded (D6). Done: the cap rule moved into `AdaptiveBatchController`, and each engine's floors are named once, in `cap_floors` of the dialect module | byte-identical manifest; the probe and the floors unchanged; the `memory_within_budget` cell holds its documented bound and its `batch_size` leg on MySQL, MSSQL and PG | rivet-verifier |
| 6 | Mongo parallel onto `run_keyset_parallel`. Mongo resume is accepted (2026-12-11) | this is a **behaviour change** and is not byte-identical; it is proven by the Mongo cells RED before and GREEN after | owner review. Mongo resume accepted 2026-12-11 (owner). Delivered 2026-12-29: `BatchRunner::MongoParallel`, `mongo_parallel.rs`, `split_key_ranges` and `keyset_fan_out()` are deleted; `run_keyset_parallel` asks `Source::key_sampler()` for the ceiling and the cuts, and every session of a process on one server shares one driver client |
| 7 | capability answers (D4) | engine × capability matrix generated from the answers | rivet-verifier |

Blast-radius order, as the owner ranked the steps (highest first): Mongo parallel resume (step 6) > persisted state key (step 2) > check/run catalog (step 3) > read-unit template (step 4) > SQL dialect (step 1) > pacer (step 5).

## What the crate graph does not hold (owner 2026-12-13)

The crate split of ADR-0044 makes crate-level imports a compile error. It does not hold the following; each has a named owner.

- **A branch on the engine in shared code compiles in any crate.** `source_type == SourceType::Mongo` in shared code builds in `rivet-core`, `rivet-source` or any other crate, because `SourceType` lives in `rivet-core` (ADR-0044 Decision). This rule stays with the capability seam (`src/config/capability.rs`, D4) and the engine-branches ledger (`tests/offline/ledgers/engine-branches.txt`). Neither is removed by ADR-0044; only the ledger rows for imports the crate graph forbids are removed.
- **Layering inside one crate is not held.** `pipeline` and `load` stay single crates in ADR-0044, so a `pipeline` module importing a `load` module compiles. It stays with `tests/offline/module_layer_guard.rs`.
- **Cross-crate `pub` items are not reported dead.** An item that crosses a crate boundary becomes `pub`, and rustc does not report an unused `pub` item. Each crate gets a facade and `unreachable_pub = "deny"` (ADR-0044, *Crate facades*, 2026-12-19), so an item the facade does not name is a compile error. A facade line that nothing outside uses is not caught.

## Relation to other ADRs

- **ADR-0040** (invariants by construction): this ADR extends it. D1 is the seam where I3 (check equals run) is held for the unit read; D3 and D4 give the enum-driven axes of its D2; D9 uses its D5 ledgers.
- **ADR-0038** (column plan): the decoders stay per engine (ADR-0038 *Decoders per engine*), and ADR-0038 lines 74-75 reject a capability predicate beside the decoders and routing batch through `RivetValue`. D2's catalog answers and D4's capabilities are not such predicates: they answer per engine and decide nothing about a cell. The type matrix of D8 is ADR-0038's classification.
- **ADR-0025** (CDC refill loop inlined per adapter): the CDC reader and refill loop stay per engine (D7).
- **ADR-0011** (`Source: Send`): the trait keeps `Send`; the template takes `&mut self` as now.
- **ADR-0026** (first-party extension seam): the `Source` trait is not a public extension seam, so it may change shape; no external crate implements it.
- **Load side:** the load driver over `TargetLoader` (`CONTEXT.md:76-95`) is the precedent for a driver over a coarse adapter.

## Done when (owner 2026-12-22)

ADR-0042 is closed when all of these hold on main:

1. `tests/offline/ledgers/engine-branches.txt` has zero rows. `tests/offline/engine_interface_ratchets.rs` then asserts zero sites directly and the ledger file is deleted.
2. A decision on an engine is taken only in these places: `crates/rivet-core/src/engine.rs` (the engine identity), `crates/rivet-core/src/sql/dialect.rs` (SQL spelling), `crates/rivet-config/src/config/capability.rs` (capability answers, the URL form), `src/engines.rs` (the engine choice) and `tests/common/readiness.rs` (stand readiness), or in the engine's own directory or crate. `ENGINE_INTERFACE_HOMES` lists exactly these files; it gains no other.
3. Inside each of those places a question is one exhaustive `match` that names every variant: no `matches!`, `==` or catch-all.
4. `SourceEngine`, `CdcEngineOpts` and `NanosSource` are deleted. `SourceType` and `SqlEngine`, derived from it, are the only engine enums.

Held on main since 2026-12-23: items 1 to 3 by `shared_code_branches_on_no_engine` in `tests/offline/engine_interface_ratchets.rs` (zero engine branches outside the homes and the engines' own code, no `==`, `matches!` or catch-all on an engine enum inside them, and the reader proven to see the homes' branches); item 4 by `the_engine_enums_are_the_listed_ones_and_their_names_are_unique`.

The owner's choices for the remaining rows:

- Per-engine type facts (`crates/rivet-core/src/types/override_table.rs`, `NanosSource`) move to the engines, behind the engine interface; the type module does not become a home.
- `src/init/engine.rs` and `src/init/<engine>.rs` move to the engine choice and the engines' own crates. Delivered 2026-12-22: `EngineInterface::init` returns the engine's `InitEngine`, each engine crate's `init.rs` reads its catalog, `crates/rivet-source/src/source/init/` holds the table facts and the steps every introspection shares, and the scaffold choices (`TableStrategy`) stay in `src/init/mod.rs`; 13 ledger rows deleted.
- The per-engine preflight probes (`src/preflight/`) move into the engine crates after ADR-0044 extracts them.
- Amendment 2026-12-23 (doctor): source auth, the harm-metrics advisory and the CDC health checks of `rivet doctor` are answered by each engine crate's `doctor.rs` through `EngineDoctor` (`crates/rivet-source/src/source/preflight.rs`), chosen by `doctor_of()` in `src/engines.rs`; 13 ledger rows deleted. It is a second trait beside `EngineInterface` so that the test `EngineInterface` implementor in `crates/rivet-pipeline/src/pipeline/job.rs` does not change.
- Step 6 (Mongo parallel onto `run_keyset_parallel`) is a behaviour change, frozen until the ADR-0044 split is done; it is tracked on its own and is not part of this closing condition.

## Left to the owner

Both items were decided on 2026-12-11 (owner).

- **The MySQL row-count decision** (step 3): decided. MySQL keeps the estimate in the keyset sampler (`src/pipeline/keyset.rs:379` reads `TABLE_ROWS`). It is a chunking heuristic only. The `row_estimate_sql` refusal for MySQL (`src/sql.rs:265`) stays for every other use.
- **Mongo resume acceptance** (step 6): accepted. Mongo parallel moves onto `run_keyset_parallel`. It lands as its own PR after #1459, with owner review, proven by the Mongo cells RED before and GREEN after. Delivered 2026-12-29.

## Consequences

- One template means a change to the order of a unit is made once; the matrix for the crash points is generated from the same phases.
- The persisted key is pinned before it moves; a key written before the change still resolves after it.
- The `columns_from: grants` drift on Mongo closes by construction when its step lands, not by a spot fix at each site. The memory-cap floors and the probe size stay by the owner's decision of 2026-12-08 (D6).
- Cost: a template change touches every runner once. The alternative, per-site fixes, costs one new instance per audit per class.
- Not covered: state, lease and checkpoint identity, which ADR-0040 lists as its own candidate.
