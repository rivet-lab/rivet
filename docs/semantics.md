# Execution Semantics

How Rivet behaves under normal execution, retries, crashes, resume, repair, and reconcile. This is the contract a downstream pipeline can build on.

This page is a user-facing summary. The binding contracts live in the [ADRs](adr/), which this document links into.

---

## Scope

This document describes guarantees and known non-guarantees for:

- single-table exports (full, incremental, chunked, time-window, cdc),
- destination writes (local, S3, GCS, Azure Blob Storage, stdout),
- state and journal updates,
- automatic retries and `--resume` after crashes,
- `rivet reconcile` and `rivet repair`,
- in-process and subprocess parallelism.

It does not cover database / network / disk failures whose mode is external to Rivet (e.g. a corrupted Parquet file caused by a bad disk).

---

## Core concepts

| Term | Meaning |
|---|---|
| **Run** | One invocation of `rivet run`. Has a unique `run_id`. Produces zero or more output files. |
| **Export** | A named entry in `rivet.yaml` — a query + cursor + destination triple. One run executes one or many exports. |
| **Mode** | `full`, `incremental`, `chunked`, `time_window`, `cdc`. See [docs/modes/](modes/). |
| **Batch** | One `FETCH` worth of rows materialized as an Arrow `RecordBatch`. Streamed; never accumulated in memory. |
| **Chunk** | A row range (chunked mode) processed as one unit. Produces one output file. Has a checkpoint row in the state DB. |
| **Cursor** | The last extracted value for incremental exports. Stored in `export_state.last_cursor_value`. |
| **File log** | The per-export ledger of files written to the destination (`file_log` table, renamed from `file_manifest` in schema v8). |
| **Journal** | A per-run event log, persisted as a single JSON document in the state DB (`run_journal` table); inspect with `rivet journal`. Authoritative for "what happened when" during one run. |
| **Progression** | The committed / verified boundary per export (`export_progression` table). Advisory only. |

---

## Normal execution

The pipeline is one straight line per export (see [architecture.md § Data flow](architecture.md#data-flow)):

```
begin_query → read batch  → write batch to temp file
                          → next batch
                          → ...
            → finalize writer
            → destination.write(temp_file)
            → record manifest entry
            → advance cursor (incremental) / record chunk completion (chunked)
            → record metric (at end of run)
```

The exact state-write ordering is defined by **[ADR-0001 — State Update Invariants](adr/0001-state-update-invariants.md)** (I1–I7). The pipeline source code references these IDs at the call sites.

---

## Retry semantics

Retries are decided by the type of the error, never by its words: a server's own error number or SQLSTATE, the kind of a socket error, or the verdict of the client that failed. The one classifier is [crates/rivet-core/src/error/retry.rs](https://github.com/rivet-lab/rivet/blob/main/crates/rivet-core/src/error/retry.rs):

The classifier (`RetryClass`) has two outcomes — `Transient` (retry) and `Permanent` (propagate):

| Class | Examples | Retried? |
|---|---|---|
| `Transient` | connection reset, "server has gone away", lock-wait timeout, deadlock / serialization failure, "too many connections", cloud `(temporary)` writes (S3 / GCS) | Yes — exponential backoff up to `tuning.max_retries`. The variant carries `needs_reconnect` (reopen the source connection first — e.g. a network reset or `08xxx` SQLSTATE) and `extra_delay_ms` (an added settling delay for capacity errors like "too many connections" / "database system is starting up") |
| `Permanent` | syntax error, auth failure, missing table / column, a statement-*duration* timeout (`statement_timeout` / `max_execution_time`) | No — propagates immediately. **Uncategorized errors default to `Permanent`** (they are *not* retried) |

A retried batch starts from the **same cursor position** as the failed attempt — see ADR-0001 I3 (Write Before Cursor). At-least-once delivery to the destination is therefore possible: on retry after a destination write succeeded but the cursor failed to advance, the same rows are written again, producing a duplicate file.

**Retry-safety per destination** is declared by `capabilities().retry_safe` — see **[ADR-0004 — Destination Write Contracts](adr/0004-destination-write-contracts.md)**:

| Destination | `retry_safe` |
|---|---|
| S3, GCS, Azure | `true` (no partial visible objects; safe to retry) |
| Local filesystem | `true` (staged temp file + atomic `rename`; a failure leaves nothing at the final path) |
| stdout | `false` (no commit boundary; retry produces duplicate/corrupt output) |

When retries occur against a non-retry-safe destination, the pipeline logs a `WARN` so operators see the mismatch.

---

## Crash semantics

If the process is killed (SIGKILL, OOM, host reboot), the next state depends on **where** the crash landed. The full failure-point map is in [ADR-0001 § Failure Point Map](adr/0001-state-update-invariants.md#failure-point-map). Summarised:

| Crash point | Files at destination | Manifest | Cursor | Next run does |
|---|---|---|---|---|
| Mid-extraction (before `dest.write`) | none | no entry | not advanced | re-extract from last cursor |
| After `dest.write`, before manifest | file present | no entry | not advanced | remove the dead run's file, re-extract |
| After manifest, before cursor | file present | entry | not advanced | remove the dead run's file, re-extract → second manifest entry |
| After cursor update | file present | entry | advanced | next run starts from new cursor; metric may be missing |
| Clean error (`Err` return) | none | no entry | not advanced | normal retry |

Two strong invariants hold across every crash point:

- **No row is silently skipped.** The cursor only advances after the corresponding write succeeds (I3).
- **No file at the destination is incomplete.** Writers are finalized before destination upload (I1).

The trade-off is **at-least-once at the destination**: a crash after a run's manifest is published and before the cursor advances delivers its rows again in the next run, and a run of a `time_window` export that died or failed leaves its files beside the next run's when that run starts on a later UTC day, and a `cdc` run that died or failed always does. Downstream consumers must tolerate this — see [Known non-guarantees](#known-non-guarantees) below.

---

## Resume semantics

`rivet run --resume` consults the state DB to decide what work is outstanding. A
**plain** `rivet run` (no `--resume`) never skips the chunks of a run that
FINISHED — it does a fresh full pass. Every run holds its export's run
lease (an `flock` beside a SQLite state DB, a session advisory lock on a Postgres
one) for as long as the process lives, and the OS releases it when the process
dies, `kill -9` included. A second run of the same export while the first is alive
is refused (`RIVET_STATE_RUN_IN_PROGRESS`, exit 2: retry once the first ends), whatever the mode, and so are
`rivet repair --execute`, `rivet state reset` and `rivet state reset-chunks` for that export.
So when a plain run finds a chunk-checkpoint run still in progress:

- **its process is gone** (the lease is free): the run resumes it, exactly as
  `--resume` would. A `chunk_dense` plan cannot be resumed, so it starts over.
- **its process is alive** (the lease is held): the run is refused, and so is
  `--resume` — wait for the live run to finish.

What `--resume` does:

- **Incremental exports** resume from `export_state.last_cursor_value`.
- **Chunked exports** consult the `chunk_task` table: tasks in `completed` are skipped; tasks in `pending`, `running` and `failed` are re-issued (`running` and `failed` reset to `pending` on resume, their attempts to zero). Within one run a failed task is re-claimed while `attempts < max_chunk_attempts`; a cause the retry classifier calls permanent uses them all at once.
- **A chunk that stops by code stops the run by that code.** When a chunk meets a coded stop (a refusal such as `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, an integrity or internal stop), the run prints that code and exits by its class, with one worker or several, and lists every failed chunk under the resume remedy; only chunk failures that carry no code end as `RIVET_RUN_UNITS_FAILED`. The `--resume` re-issues the failed chunk, so a refusal nothing was done about is met again and refuses again by the same code: it is never an incomplete run to resume once more.
- **A resumed chunked run reads the source's key span again** (`rivet run`; `rivet apply` replays the ranges its plan sealed). Keys the source holds outside the span the stopped run planned get new tasks, and a run that committed no part before it stopped is planned again whole, so rows that arrived past the old plan are delivered. The windows the stopped run committed are not read again: a row written into one of them since is not in this run's output, as with a window an uninterrupted run has already read.
- **A resumed chunked run checks what it continues.** A committed part that is gone from the destination, or is not the size the state DB logged when its chunk completed, has its chunk read again, and so does a chunk marked `completed` that names no part and no row count of zero. Keys that fall between the stored windows are planned again. Stored windows that share keys are refused (`RIVET_STATE_CHUNK_WINDOWS_BROKEN`, exit 5), and so is a run planned under another query or other chunk settings (`RIVET_STATE_CHUNK_PLAN_CHANGED`, exit 5); `rivet state reset-chunks` abandons the run. A run continues under the byte-shaping settings it was opened with: `query`, `format`, `compression`, `compression_level`, `max_file_size`, `skip_empty`, `meta_columns`, `columns` and `parquet` edited between the crash and `--resume` are refused (`RIVET_STATE_RUN_SHAPE_CHANGED`, exit 5), on range-chunk, keyset and parallel-keyset runs, and by `reconcile` and `repair`; one manifest never describes parts of two shapes. Under `verify: content` each committed part is also read back: a row count other than the logged one, or a key outside its chunk's window, has the chunk read again.
- **A resumed parallel keyset run** (`chunk_by_key` with `parallel` and `chunk_checkpoint`) whose last, open-ended key range was committed reads the keys past the highest one that range delivered. A range committed by rivet 0.31 or earlier recorded no such key and is read again whole; none of its parts is declared twice.
- **An unfinished run is not continued in another format.** If `format` was edited while a checkpointed run was unfinished, the run is refused (`RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH`, exit 5) until the format is restored or the run is abandoned (`rivet state reset-chunks` for a range-chunk run, `rivet state reset` for a keyset run).
- **Full and time-window** modes do not resume — they restart from the beginning. The previous run's output files remain at the destination unless cleaned manually.

Chunk task transitions are **strictly forward** (`pending → running → {completed | failed}`). A `completed` chunk is never re-claimed, even after a crash — see ADR-0001 I5 (Chunk Task Acyclicity).

---

## Repair semantics

`rivet repair` re-exports specific chunks identified as `mismatch` or `unknown` by a prior `rivet reconcile`. The full contract is **[ADR-0009 — Reconcile and Targeted Repair](adr/0009-reconcile-and-repair-contracts.md)**.

Key properties:

- **Repair derives only from a reconcile report** (RR1). There is no operator-typed chunk range.
- **Dry-run by default** (RR2). `--execute` is required to perform writes.
- **Repair writes new files alongside originals** (RR5). Rivet does **not** delete or overwrite prior destination files. Downstream dedup is the operator's responsibility.
- **Repair settles a failed `run --reconcile`** when the manifest's rows then equal the count that run failed on: the run becomes a `success` that `rivet load` reads. Otherwise it stays `failed`, and repair says so.
- **Repair does not advance the committed boundary** (RR4). Run `rivet reconcile` again afterwards to advance `last_verified_*`.

---

## Reconcile semantics

`rivet reconcile` compares the source's per-chunk `COUNT(*)` with the per-chunk row counts rivet recorded in the state DB for the latest chunked run. It does not read the parts; `rivet validate --depth full` does:

| Per-partition outcome | Meaning |
|---|---|
| `match` | Counts equal |
| `mismatch` | Both counts known and different |
| `unknown` | Either count missing (e.g. chunk never completed) |

Scope and limits:

- **Chunked mode only in v1.** `time_window` and `incremental` exports surface a clear "not supported" error.
- **`COUNT(*)` based.** No hash-based partition verification yet.
- **Parts are not read.** A removed, renamed or altered part is invisible to reconcile while the state still records the chunk's count.
- **Verified boundary advances only on a fully clean report** — zero mismatches and zero unknowns ([ADR-0008 § PG5](adr/0008-export-progression.md)).
- **Exit code gates on mismatch.** `rivet reconcile` exits **non-zero** when any partition is a `mismatch`, so `rivet reconcile && <next step>` does not proceed on disagreeing data (mirrors `rivet validate`). `unknown` partitions (an incomplete chunk, or a non-integer keyset key with no source re-count) are surfaced as a **warning** but do **not** fail the command — "could not verify" is not "verified wrong", and a keyset export is structurally all-`unknown`. The mismatch detail is always in the printed report regardless of exit code.

Reconcile reads from the same source and never writes files itself.

---

## Parallel execution semantics

Rivet runs two distinct parallel engines — see **[ADR-0010 — Two Parallel Engines](adr/0010-two-parallel-engines.md)**:

| Engine | Use case | Crash isolation |
|---|---|---|
| In-process scoped threads | Chunked export of a single table, split into N concurrent chunks | None — a panicking worker can fail the run |
| Subprocess fan-out (`--parallel-export-processes`) | Many independent exports concurrently, one child per export | OS-level — a failing child exits non-zero; the parent aggregates and returns non-zero |

Both engines honour the same state invariants. Chunk checkpoints serialise the parallel threads' state writes; subprocess children share one state DB — the parent migrates it once before spawning, and SQLite WAL (or the PostgreSQL state backend) handles the children's concurrent writes.

---

## Quality gates

When `quality:` is configured, the pipeline evaluates row-count, null-ratio, and uniqueness checks **before** advancing committed progression. A failing gate aborts the run with a non-zero exit code; the destination files remain (manual cleanup or replacement is the operator's call). See [docs/best-practices/quality-checks.md](best-practices/quality-checks.md).

---

## Destination commit boundaries

| Destination | Commit protocol | What "Ok" means |
|---|---|---|
| S3 / GCS / Azure | `FinalizeOnClose` | Object is committed only after writer close; a mid-upload failure leaves nothing visible |
| Local filesystem | `Atomic` | `Ok` means the full file is present; staged temp file + atomic `rename`, so a failure leaves nothing at the final path (`retry_safe: true`, `partial_write_risk: false`) |
| stdout | `Streaming` | No atomic commit boundary; partial output may be observable before `write()` returns |

Full per-backend table and rationale: **[ADR-0004 — Destination Write Contracts](adr/0004-destination-write-contracts.md)**.

---

## Known non-guarantees

Rivet does **not** currently guarantee:

- **Re-delivery of a removed part by incremental exports.** An `incremental` or `keyset_incremental` run reads only rows past the stored cursor and does not read the destination. After a part from an earlier run is removed, the next run exits 0 and does not write it again, so its rows stay missing. Detect it with `rivet validate --depth full`; the recovery is a state reset and a full pass (hand-verified on 0.33.0: 20000 rows missing, exit 0).
- **Exactly-once delivery to the destination.** A crash between a published manifest and the cursor's advance, a `time_window` run that died or failed on an earlier UTC day, a `cdc` run killed between its manifest and its position, a second state database and a run of an older release can leave the same rows twice. Plan downstream dedup or idempotent ingestion — the manifest's per-part `content_fingerprint` (an xxh3 over the part's bytes) names a part's exact bytes: two parts with one fingerprint are the same file, so either is safely droppable. With `meta_columns.exported_at` off, identical rows give parts of the same content across rivet releases: the same schema and the same rows. The bytes, and so the fingerprint, can still differ (the size of the portions read from the source and the release decide where Parquet pages are cut), so different fingerprints do not mean different rows: dedup on the key. `_rivet_exported_at` is a technical column holding the time of the write, and `rivet init` turns it on: with it on, two extractions of the same rows differ in that column by design, and are identical in every other column. See [recipes/idempotent-warehouse-load.md](recipes/idempotent-warehouse-load.md).
- **Continuous / near-real-time replication.** Rivet *does* capture CDC to files (`mode: cdc` — inserts/updates/deletes via a Postgres logical replication slot / MySQL binlog / SQL Server CDC change tables / MongoDB change streams, into typed Parquet/CSV — or the JSON-blob document image for MongoDB — resuming from the last committed log position each run), but it is not a continuously-running stream — changes are captured per invocation, not delivered live. For always-on near-real-time replication use Debezium or Estuary.
- **Completeness of incremental cursors that can tie.** Incremental resume uses a strict `WHERE cursor > last_value`. If two rows share the high-watermark value and the second becomes visible only *after* the run that advanced the watermark past it — e.g. a low-resolution `updated_at` (second granularity) or rows committed at the same timestamp after the read snapshot — the next run skips them and they are never exported. (Keyset pagination is unaffected: its key is planner-enforced unique + NOT NULL.) Use a **strictly per-row-distinct, monotonic** cursor (a sequence/identity id, or a timestamp with sub-value uniqueness); when the cursor can tie, re-snapshot the affected window with `full`/`chunked` mode. With a date/time cursor and no `settle`, a row re-updated within the same timestamp as the stored high-water mark, and a row committed late with a stamp at or below it, are lost: the next run exits 0 and does not export them. `settle: { after: <longer than your longest write transaction> }` is the remedy (see [modes/incremental.md § Settle window](modes/incremental.md#settle-window)), and `rivet check` and `rivet run` print a warning for a date/time cursor without it.
- **Cleanup of a stopped run's files outside what the next run writes into.** The local destination removes the dot-prefixed `.lk.tmp` temp files of writers that are gone, in a directory, before the next run's first write into it (a file a live writer holds is never touched, and a `.tmp` an older release staged, which held no lock, is left). A `mode: full`, `incremental` or `chunked` run (a range or a keyset one) removes the parts of every earlier run of the same export and source that the state still records as `running`, or that a run which can keep parts (`time_window`, `cdc`, a run into another destination) or `rivet state finish-run` closed as `interrupted` in this destination, that was written by a release that stops on a lost lease (its row carries the mark `run_status.stops_on_lost_lease`), and that no published manifest names, before it reads; the parts of the checkpointed run it continues stay, and `--resume` moves the part of a chunk it reads again to `_quarantine/<run_id>/`: a part named by a `manifest.json` or a run's own `manifest-<run>.json` whose status is `success`, a part of a run that published such a manifest, and every part when a manifest or `_SUCCESS` cannot be read, stay (a WARN names each). A run that failed is treated as one that stopped, whether or not it wrote a manifest with the status `failed`: its parts stay until the next such run, which removes them before it reads. A run of an older release (no mark on its row) keeps its parts, and a WARN names them and says to finish or stop its runs: they stay outside every manifest, so a reader that follows `manifest.json` is whole and a reader that globs the directory sees their rows twice, and running the export again publishes a whole manifest. A row recorded before runs carried a source has no mark and keeps its parts with the same WARN. Files are removed before the run opens its own row, so a run refused afterwards has already removed them and the dead run is closed only after. A list that fails, or a part that cannot be removed, stops the run with `RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE` (naming each file left) and the dead run stays recorded as unfinished (`running` or `interrupted`), so the next run looks again. A run whose export lease was taken over while it was stalled stops with `RIVET_STATE_RUN_LEASE_LOST`, publishes no manifest and no `_SUCCESS`, and removes the parts it wrote (those it names itself are deleted by hand if removal fails); the lease is checked again immediately before the manifest is written, and a stall past the TTL between that check and the write is not caught. The files a run holds in `TMPDIR` while it works (`.rivet-scratch.*`) are removed by the next run that uses that directory, once the process that held them is gone. A directory the next run does not write into keeps its stray temp file, and a `time_window` run removes only the parts of a dead or failed `time_window` run of the same UTC day, whose window it reads again, also when `days_window` or the query was edited in between, because a run that did not succeed delivered nothing (a run killed between writing its first file and recording it does not say its mode, so that file stays): on a later day the window has moved on, so it does not read all of their rows, and the next run of another mode there removes them. Every query of one run counts `days_window` back from the day the run started. A `cdc` run removes the parts of every earlier `cdc` run of the same export, source and destination that died or failed and that no manifest with the status `success` names, in the folder of each table it still reads: the position never moved past their changes, so it reads them again. It does so once it has read the source and before it writes its first part (at its end, when there is nothing to write), so a stream that is refused at its start removes nothing. Parts a `success` manifest names stay, so a run killed between that manifest and the move of its position leaves changes that are delivered twice: read change files by key, operation and position, as `rivet load` does. What a `cdc` run cannot list or remove it names in a WARN and goes on, because a stream that stops here can lose changes its source does not keep; the parts of a run of 0.35.0 or older that was killed stay too, with the same WARN. A `cdc` run asks for its export lease before every manifest, every move of its position and the end of the run; once the lease is gone it stops with `RIVET_STATE_RUN_LEASE_LOST` and removes the parts it had not published. A crash never leaves a partial *final* file: the commit is an atomic `rename`.
- **Schema migration handling.** If the source schema changes between runs, Rivet does not migrate the destination; it surfaces a schema-drift error (see [tests/live/live_schema_drift.rs](https://github.com/rivet-lab/rivet/blob/main/tests/live/live_schema_drift.rs)).
- **Correctness of user-authored SQL.** Rivet executes `query:` verbatim. A query that omits a `WHERE` clause or selects from the wrong table will export the wrong data — there is no semantic validation.
- **Protection from poorly indexed source queries.** Preflight (`rivet doctor`, `rivet check`) warns about missing cursor indexes and unbounded `ORDER BY`, but it does not refuse to run. The operator decides.
- **Stdout state safety.** Using stdout with cursor or manifest state is technically allowed but not meaningful; plan validation rejects `stdout + chunked` and `stdout + max_file_size` before execution (ADR-0004 Known Gap).
- **Atomicity across exports in one run.** If a run has three exports and the second fails, the first export's writes are already committed — the run does not roll back.
- **Cross-run ordering when running in parallel from multiple machines** against the same state DB. The default state DB is a local SQLite file; concurrent processes on one machine are handled via WAL, but multi-machine deployments should point `RIVET_STATE_URL` at a shared PostgreSQL state backend — cross-run ordering across machines is still not guaranteed.

---

## Test coverage

The invariants on this page are exercised by:

- [crates/rivet-state/tests/invariants.rs](https://github.com/rivet-lab/rivet/blob/main/crates/rivet-state/tests/invariants.rs) — ADR-0001 I1–I7 structural contracts.
- [crates/rivet-config/tests/journal_invariants.rs](https://github.com/rivet-lab/rivet/blob/main/crates/rivet-config/tests/journal_invariants.rs) — RunJournal event ordering.
- [crates/rivet-state/tests/recovery.rs](https://github.com/rivet-lab/rivet/blob/main/crates/rivet-state/tests/recovery.rs) — chunk checkpoint resume semantics (I5, I6).
- [tests/live/live_crash_recovery.rs](https://github.com/rivet-lab/rivet/blob/main/tests/live/live_crash_recovery.rs) — crash-and-resume against a live database.
- [tests/live/live_chunked_recovery.rs](https://github.com/rivet-lab/rivet/blob/main/tests/live/live_chunked_recovery.rs) — chunked resume after partial completion.
- [tests/live/live_retry_and_faults.rs](https://github.com/rivet-lab/rivet/blob/main/tests/live/live_retry_and_faults.rs) — retry classification under injected faults.
- [tests/live/live_reconcile_repair.rs](https://github.com/rivet-lab/rivet/blob/main/tests/live/live_reconcile_repair.rs) — reconcile / repair end-to-end.

Invariants and recovery suites run in the `Tests` check ([.github/workflows/ci.yml](https://github.com/rivet-lab/rivet/blob/main/.github/workflows/ci.yml)): a pull request runs the crates it affects, the merge queue runs every one. Branch protection blocks merges on regression. See [reliability-matrix.md](reliability-matrix.md) for the full coverage matrix.
