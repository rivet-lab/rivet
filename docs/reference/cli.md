# CLI Guide

> **📌 The exhaustive command/flag reference is generated from the code:
> [cli-reference.md](cli-reference.md)** — rendered from the clap definitions (the
> same source as `--help`), so it cannot drift and needs no manual verification.
> **This page is the guide**: the same commands with worked examples, output
> samples, and the *why*. For the guaranteed-current flag list of any command,
> trust the generated reference (or run `rivet <command> --help`).

> **Machine-readable output.** Most commands emit JSON via a boolean `--json`
> flag (`run`, `check`, `doctor`, `metrics`, `state …`); `validate` (and the
> `reconcile` / `plan` report writers) instead take `--format json`. This split
> is a known inconsistency to be unified in a future release — until then, pass
> `--help` to confirm which idiom a given command uses.

## Global

```
rivet [--json-errors] [--no-notify] [--lock-wait <SECONDS>] [COMMAND] [OPTIONS]
```

```bash
rivet --version       # print version
rivet --help          # show help
```

| Flag | Description |
|------|-------------|
| `--json-errors` | Output errors as `{"error":"..."}` JSON to stderr instead of plain text. Applies to all subcommands. Useful for machine-readable orchestration and CI pipelines. |
| `--no-notify` | Send no notification (`notifications:`) from this process or the processes it starts; a scheduler alerts from the error object instead. |
| `--lock-wait <SECONDS>` | Wait up to SECONDS for an export's run lease or a table's load lease another live rivet process holds, then stop with `RIVET_STATE_LOCK_TIMEOUT` (exit 2); `0` stops at once. On a PostgreSQL state the lease of a process that died is free at once in the same container (or on the same host, outside containers), and up to 30 seconds later anywhere else. Default `600`; env `RIVET_LOCK_WAIT`. |

```bash
rivet --json-errors run --config rivet.yaml
rivet run --config rivet.yaml --json-errors   # global flag accepted in any position
```

---

## `rivet run`

Run export jobs defined in a config file.

```bash
rivet run --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--export` | `-e` | string | Run only a specific export by name |
| `--validate` | | bool | Validate output file row count after writing, then verify the manifest and every part at the destination. A failed verification fails the run's exit as `rivet validate` would on that prefix: `RIVET_VALIDATE_FAILED` (exit 3) when a check found the destination wrong, `RIVET_VALIDATE_UNVERIFIED` (exit 1, or 2 when the store may answer on a retry) when it could not be read back; the card, `--summary-output` and the notification say failed, while `rivet metrics` keeps the delivery as a success with the reason. Unlike `rivet validate`, it does not judge the manifest copies of earlier runs (`manifest-<run_id>.json`) that the store does not return. The export's parts and manifest stay, but `_SUCCESS` is written only after the verification passes: a run that does not pass leaves none, an earlier run's included, so `--resume` does not refuse the prefix as complete (what `--resume` then does follows the prefix verdict, see `--resume`; a run without `--validate` writes `_SUCCESS` with nothing verified), and a CDC table's snapshot is not recorded as done and the next run takes it again. A run that does not pass leaves the incremental, `keyset_incremental` or MongoDB resume cursor where it was, so the next run reads the same window again. An export with `verify: content` on a local or S3 destination is refused before anything is extracted (`RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE`, exit 1); `--reconcile` implies `--validate` and is refused the same way |
| `--reconcile` | | bool | Run `COUNT(*)` on source query and compare with exported rows. Implies `--validate`. A count that does not match (`reconcile MISMATCH`, exit 3) or could not be taken (`RIVET_RUN_RECONCILE_UNVERIFIED`, exit 1) fails the run: a run that does not pass `--reconcile` is recorded failed and leaves no `_SUCCESS`, an earlier run's included (a run that wrote no part leaves the prefix as it was, as any failed run does). Its parts stay, `rivet load` does not read them, and `rivet validate` does not pass the prefix until a run succeeds or `rivet repair --execute` brings the rows to the count the run failed on. Not counted, and never failed by it: an `incremental`, `keyset_incremental` or `time_window` export, and the snapshot of a CDC export, whose table is written while it is read |
| `--resume` | | bool | Resume an in-progress range-chunked export with `chunk_checkpoint: true`. Such an export with no in-progress checkpoint exits non-zero with an actionable message — run without `--resume` to start fresh, or `rivet state reset-chunks` to clear a stuck run. A `mode: chunked` export without `chunk_checkpoint` (range or keyset) is refused with `RIVET_CLI_OPTION_UNSUPPORTED` (exit 1): it has nothing to continue. Over a prefix a finished run left, what `--resume` does follows the prefix verdict (ADR-0041), which reads the run history of this export on this source only, so another source's run under the same export name does not count: a cursor export (`incremental`, `keyset_incremental`, Mongo `resume: true`) delivers its delta; a finished export with a part gone (of its last delivery; for a cursor export of any run since the last read from the first key that `rivet load` has not loaded) reads the rows of that part again where the run's records tell which they were, and is refused with `RIVET_DEST_COMMITTED_PART_GONE` where they do not ([a removed part](../best-practices/recovery-and-resume.md#a-delivered-file-was-removed)); one whose delivery the state records but whose manifest the prefix no longer holds is refused with the same code, except a cursor export, which reads what is missing again and writes the manifest; a prefix holding another export's manifest is refused with `RIVET_DEST_PREFIX_FOREIGN_EXPORT`; a prefix that cannot be read is refused with `RIVET_DEST_PREFIX_UNLISTABLE` |
| `--force` | | bool | Override safety gates that would otherwise refuse the run. Today: with `--resume`, goes past the refusal to resume into a destination prefix whose `_SUCCESS` marker is already present (`RIVET_DEST_ALREADY_COMPLETE`, exit 5, ADR-0012 M8): the run continues an interrupted run of the export if one is recorded, else it runs as a plain run does. New parts land beside the old ones, nothing is overwritten, and `manifest.json` then describes only the new run. `--force` never goes past a gone part that cannot be read again, a lost delivery, another export's prefix or an unreadable prefix |
| `--parallel-exports` | | bool | Run the config's exports concurrently, at most 16 at once; a CDC export run alone also takes its pending baseline snapshots at most 16 at once |
| `--parallel-export-processes` | | bool | Run each export as a separate child process, at most 16 at once; the next starts when one ends |
| `--summary-output` | | PATH | Write run aggregate to this file as JSON |
| `--json` | | bool | Print run aggregate to stdout as JSON after the run |
| `--param` | `-p` | KEY=VALUE | Query parameter (repeatable). Substitutes `${key}` in queries |
| `--strict` | | bool | Refuse the run before any data is read if a column's type mapping is lossy or unsupported (default: warn and continue) — the verdict `rivet check --type-report --strict` gives |

### Examples

```bash
# Basic run
rivet run -c my_export.yaml

# Run with validation and reconciliation
rivet run -c my_export.yaml --validate --reconcile

# Run a single export
rivet run -c my_export.yaml -e orders_daily

# Resume interrupted chunked export
rivet run -c my_export.yaml -e big_table --resume

# Export again into a prefix that holds a complete export, beside its parts
rivet run -c my_export.yaml -e big_table --resume --force

# Wait at most 60 seconds for another run of the same export
rivet --lock-wait 60 run -c my_export.yaml

# Parameterized query
rivet run -c my_export.yaml -p region=us-east -p year=2026

# Parallel exports (all at once)
rivet run -c my_export.yaml --parallel-exports

# Parallel exports — one OS process per export, parent-side cards UI
rivet run -c my_export.yaml --parallel-export-processes
```

### `--parallel-export-processes` — one card per export

`--parallel-exports` runs the exports in the same Rivet process on up to 16
worker threads. That keeps logs simple, but every export shares the same source
connection pool / global allocator. A panic in one export is caught and reported
as that export's failure while the others finish (release builds unwind; the
`release-min` profile aborts instead).

`--parallel-export-processes` instead spawns one `rivet` *child process* per
export — full memory and connection isolation, no shared allocator. At most 16
run at once, and the next one starts when any of them ends, so a large table
does not hold the small ones back. A CDC export with `until_current: false` does
not count towards the 16: it may run until it is stopped. The parent
process owns the screen and renders one **card** per export with a live
progress bar, ETA, row count, and elapsed time. When a child finishes, the
progress bar is replaced *in place* with the export's final metrics, so the
on-screen card becomes a self-contained per-export summary; below the cards a
single aggregated `Run summary` block prints once for the whole run.

![Parallel cards UI](../gifs/parallel-cards.gif)

```text
▸ orders            chunked   11/20 chunks   1.1M rows  8.7K r/s   2m 06.0s  ETA 1m 43.1s
```

One card line per export (`▸` running, `✓` finished), redrawn in place; the
children's verbose per-export output goes to a timestamped log file beside the
config.

Children emit structured NDJSON events (`Started`, `ProgressInit`,
`Progress`, `Finished`) on stdout via the `RIVET_IPC_EVENTS=1` env var; the
parent multiplexes them into the cards UI. If a child crashes without a
`Finished` event, its card is marked `failed` with a synthetic warning so a
silent crash never leaves the run looking healthy.

---

## `rivet cdc`

Stream log-based change data capture directly (without a config). The engine is
chosen from the URL scheme — `mysql://` (binlog) / `postgresql://` (logical slot) /
`sqlserver://` (change tables) / `mongodb://` (change stream). Emits NDJSON to
stdout by default, or typed Parquet/CSV with `--output` (`--output` requires
exactly one `--table` — the schema is resolved from the source); `--checkpoint`
persists a resume position.

```bash
rivet cdc --source-env DATABASE_URL --table orders                 # NDJSON to stdout
rivet cdc --source-env DATABASE_URL --table orders --output ./cdc --format parquet --checkpoint ./o.ckpt
rivet cdc --source-env DATABASE_URL --table dbo.orders --capture-instance dbo_orders   # SQL Server: the capture instance is required
```

The full reference — per-engine prerequisites, `--slot` / `--capture-instance` /
`--server-id`, `--stream` (opt into continuous; bounded is the default), the config-driven `rivet run` + `mode: cdc` path
(the fuller path, all four engines incl. MongoDB), and the failure/recovery
playbook — is in [cdc.md](cdc.md).

---

## `rivet plan`

![Plan / apply walkthrough](../gifs/plan-apply.gif)

Generate a sealed execution plan artifact — no data is exported.

`rivet plan` runs preflight analysis (row estimate, index check, sparsity), computes chunk boundaries for chunked exports, snapshots the current cursor for incremental exports, and writes everything to a `PlanArtifact` JSON file. The artifact can be reviewed, committed, stored as a CI artifact, or passed to `rivet apply`.

`rivet plan` also stops with the stored-progress refusals `rivet run` meets (`RIVET_STATE_CURSOR_OWNER_MISMATCH`, `RIVET_STATE_CURSOR_DESTINATION_MISMATCH`, exit 5) and writes no plan file for any export.

`rivet plan` writes a plan only for a source it could read. When the preflight fails (no connection, a login the source rejects), the command ends with `RIVET_PLAN_SOURCE_UNREADABLE` and writes no plan file for any export: exit 1, or exit 2 when the cause is transient (a dropped or refused connection). A fault of the config itself, such as a URL that names no database or a secret that cannot be read, ends `plan` and `doctor` with the `RIVET_CONFIG_...` code `rivet run` ends with. An export whose table does not exist ends with `RIVET_SOURCE_TABLE_NOT_FOUND` (exit 1) and writes no plan file, as `rivet run`, `reconcile` and `state accept` do.

```bash
rivet plan --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Default | Description |
|------|-------|------|---------|-------------|
| `--config` | `-c` | string | — | Path to YAML config file **(required)** |
| `--export` | `-e` | string | all | Plan only a specific export |
| `--param` | `-p` | KEY=VALUE | — | Query parameter (repeatable) |
| `--output` | `-o` | string | stdout | Write plan JSON to this file |
| `--format` | | `pretty`\|`json` | `pretty` | `pretty` prints a human summary; `json` writes the full artifact |
| `--annotate-waves` | | bool | off | Write the schedule's `wave:` / `parallel_safe:` into the config, overwriting every export. Without it `rivet plan` never touches the config — see [Wave-ordered execution](#wave-ordered-execution-yaml-config) |
| `--date` | | YYYY-MM-DD | — | Freeze `{date}` in the destination to this day. Without it the sealed plan keeps `{date}` as written and `rivet apply` resolves it to the UTC day it runs on, as `rivet run` does |

### Examples

```bash
# Human-readable summary (no file written)
rivet plan -c rivet.yaml

# Write full JSON artifact to a file
rivet plan -c rivet.yaml --format json --output plan.json

# Plan a single export
rivet plan -c rivet.yaml -e orders --format json -o orders_plan.json
```

### Pretty output (example)

```
  Plan ID  : a1b2c3d4e5f6...
  Created  : 2026-04-14 10:00:00 UTC
  Expires  : 2026-04-15 10:00:00 UTC
  Export   : orders
  Strategy : chunked
  Chunks   : 42
  Row est. : ~2,100,000
  Verdict  : Acceptable
  Warnings :
    • sparse id range: ~12% fill
  Resources:
    Batch size   : sized from the first rows (32 MB)
    Throttle     : 50 ms between batches
  Output   : local → ./out
  Format   : parquet + zstd
```

The **Resources** section shows:

| Line | Meaning |
|---|---|
| `Batch size` | The most rows of one batch, or the budget it is sized from (`batch_size_memory_mb`). A batch also ends at 1 MB of rows, so neither decides memory. |
| `Throttle` | Pause between chunks or pages to reduce source load (omitted when 0). |

`rivet plan` does not predict memory. Run `rivet run` once against a representative sample and read `RSS` in its summary
or in `rivet metrics`; what it is made of: [Peak RSS formula](tuning.md#peak-rss-formula).

### Plan artifact structure

The JSON artifact (`--format json`) contains:

```json
{
  "rivet_version": "0.18.0",
  "plan_id": "a1b2c3d4...",
  "created_at": "2026-04-14T10:00:00Z",
  "expires_at": "2026-04-15T10:00:00Z",
  "export_name": "orders",
  "strategy": "chunked",
  "plan_fingerprint": "0123456789abcdef",
  "resolved_plan": { ... },
  "computed": {
    "chunk_ranges": [[1, 50000], [50001, 100000], "..."],
    "chunk_count": 42,
    "cursor_snapshot": null,
    "row_estimate": 2100000
  },
  "diagnostics": {
    "verdict": "Acceptable",
    "warnings": ["sparse id range: ~12% fill"]
  }
}
```

> **Security note**: `resolved_plan` embeds the full source connection config including credentials. Treat plan files with the same care as your rivet config file.

---

## `rivet apply`

Execute a sealed plan artifact, **or** run a config's exports wave-by-wave. The mode is chosen by the path's extension:

- **`.json`** → a sealed [`PlanArtifact`](#rivet-plan): deserialize, validate staleness + cursor integrity, then execute the single export using the artifact's pre-computed chunk boundaries — no `SELECT min/max` queries against the source.
- **`.yaml` / `.yml`** → a config: run every export **wave by wave** in ascending `wave:` order (the wave each export was assigned by `rivet plan`). See [Wave-ordered execution](#wave-ordered-execution-yaml-config) below.

```bash
rivet apply <PLAN_FILE | CONFIG> [OPTIONS]
```

| Argument/Flag | Type | Description |
|---|---|---|
| `PLAN_FILE` / `CONFIG` | string | Path to a plan JSON artifact, or a YAML config for wave-ordered execution **(required)** |
| `--force` | bool | Overrides whichever safety gate refuses the run (ADR-0013). JSON-artifact mode: bypasses the staleness check of a full, chunked or keyset plan (> 24 h), extracts such a plan again after it already applied, **and** bypasses the incremental cursor-drift check (each logged and recorded in the run's `apply_context`). YAML config mode: meaningful only with `--resume`, where it goes past the refusal to resume into a destination whose `_SUCCESS` marker is already present (the export then continues an interrupted run, else runs as a plain run does, beside the complete one), and never past a gone part, a lost delivery, another export's prefix or an unreadable prefix; without `--resume` it is a warned no-op |
| `--summary-output` | PATH | Write the run summary as JSON to this file (the document `rivet run --summary-output` writes); a replay of a sealed plan that already applied writes the answering run's entry (see below) |
| `--json` | bool | Print the run summary as JSON to stdout at the end of the run |
| `--pool <N>` | integer | Config mode only: run the whole config as one bounded work-stealing pool of N export slots, longest export first, with no wave barriers (`wave:` tiers are not honored). Exports that are not `parallel_safe` never run concurrently with each other |
| `--split` | bool | With `--pool`: when one export dominates the pool floor, split it into N range sub-exports over its key span so the giant stops being the makespan floor. Only full, chunked and keyset exports with a `chunk_by_key:` / `chunk_column:` are split; ignored without `--pool` |

### Staleness rules

A full, chunked or keyset plan is a point-in-time snapshot and ages; an incremental plan (`mode: incremental`, `keyset_incremental`) is a reusable description with no age limit ([ADR-0005](../adr/0005-plan-apply-contracts.md)).

| Plan age (full, chunked, keyset) | Behavior |
|----------|----------|
| < 1 hour | Proceeds silently |
| 1–24 hours | Warns and proceeds |
| > 24 hours | Rejects — use `--force` to override |

### Cursor drift (Incremental exports)

Every apply of an incremental plan reads the cursor from state and delivers what arrived since; a cursor moved by an earlier apply of the same plan is its own progress. If another `rivet run` moved the cursor after the plan was generated, `rivet apply` rejects the artifact (`RIVET_PLAN_ARTIFACT_STALE`): the plan was reviewed for a window another run took. Regenerate with `rivet plan`.

### Replay of an applied plan

A full, chunked or keyset plan that already applied to exit 0 is not run again: a replay of the same artifact (a scheduler retry) exits 0, prints `apply: plan <plan_id> of export '<export>' was already applied by run <run_id> (...)` on stderr and writes nothing. `--force` extracts it again.

The answer is machine-readable through the same channels a run uses: `--summary-output` and `--json` carry the run that applied the plan, read from its `export_metrics` row, with `status: "already_applied"` and `answered_by_run` naming it (`per_export[].answered_by_run` is `null` on every other entry; the aggregate counts the entry as skipped). No run, manifest or metrics row is written for the replay.

```json
{
  "run_aggregate_id": "agg_20261017T130551070",
  "started_at": "2026-10-17T13:05:51.070310+00:00",
  "finished_at": "2026-10-17T13:05:51.072442+00:00",
  "duration_ms": 2,
  "config_path": "/srv/rivet/rivet.yaml",
  "parallel_mode": "sequential",
  "total_exports": 1,
  "success_count": 0,
  "failed_count": 0,
  "skipped_count": 1,
  "total_rows": 30,
  "total_files": 1,
  "total_bytes": 1225,
  "total_bytes_read": 1420,
  "per_export": [
    {
      "export_name": "pa_audit",
      "status": "already_applied",
      "run_id": "pa_audit_20261017T130550.929_55700",
      "answered_by_run": "pa_audit_20261017T130550.929_55700",
      "rows": 30,
      "files": 1,
      "bytes": 1225,
      "bytes_read": 1420,
      "duration_ms": 120,
      "mode": "full",
      "error_message": null,
      "skip_reason": null
    }
  ]
}
```

A scheduler tells the answer from a run by `status`, never by the stderr line.

### Examples

```bash
# Apply the plan
rivet apply plan.json

# Apply an old plan (override staleness check)
rivet apply plan.json --force
```

### What apply does NOT do

- Does not re-read the config file
- Does not re-run preflight queries
- Does not recompute chunk boundaries (uses pre-computed ranges from the artifact)
- Does not read the clock, except once for `{date}`: the sealed plan keeps the placeholder as written and apply resolves it to its own UTC day, through the same resolver `rivet run` uses, so a plan made before midnight and applied after it writes under the apply day. A plan made with `rivet plan --date` holds that day already ([ADR-0005](../adr/0005-plan-apply-contracts.md), amendment 2026-10-17)
- Does not enforce preflight verdict (diagnostics are advisory — see ADR-0005)

### State location

`rivet apply` opens `.rivet_state.db` next to the config file recorded inside the plan artifact (`artifact.config_path`), so apply shares the same state (cursors, manifests, schema history) as `rivet run`. It falls back to the plan file's own directory — with a warning — only when the recorded config directory no longer exists or the artifact was generated before 0.7.5. Plan files do not need to sit beside the config.

### Wave-ordered execution (YAML config)

`rivet apply <config>.yaml` runs every export in the config **wave by wave**, lowest `wave:` first, with a barrier between waves — every export in wave 1 finishes before wave 2 starts. Exports with no `wave:` run last. `rivet plan --annotate-waves` writes the `wave:` and `parallel_safe:` fields onto each export (you can hand-edit them; apply respects your order). Plain `rivet plan` is read-only and leaves the config untouched.

**Within-wave parallelism.** With `parallel_export_processes: true` in the config (or `rivet apply --parallel-export-processes`), the **cheap** exports within a wave — those `rivet plan` marked `parallel_safe: true` (cost class `Low`, < ~100K rows) — run concurrently as separate processes, at most 16 at once. A heavier export already chunk-parallelizes its own ranges internally, so it runs **alone** in its wave; two large tables at once would multiply load on the source. Each child still self-throttles via the adaptive governor. Without the flag, every export runs sequentially. `parallel_safe` also respects the campaign's `isolate_on_source` — a cheap export on a contended shared source still runs alone.

```bash
# plan assigns waves → you review/edit → apply executes them, lowest wave first
rivet plan  -c rivet.yaml                   # review the schedule (read-only)
rivet plan  -c rivet.yaml --annotate-waves  # write wave:/parallel_safe: into the config
rivet apply rivet.yaml
```

A failing export does not stop its wave-mates: failures are collected and the run exits non-zero with the most stop-worthy error (data-integrity > internal > refusal > schema-drift > retryable > generic).

**Resuming after a partial failure.** Re-run with `rivet apply <config>.yaml --resume`: snapshot and checkpointed exports a prior run already completed (their destination carries `_SUCCESS` and a success `manifest.json` whose every part is in place, and their last journaled run on this source did not fail) are **skipped**, cursor and CDC exports run and deliver their delta, a finished export with a gone part reads the rows of that part again, or is refused (`RIVET_DEST_COMMITTED_PART_GONE`) where no record tells them, and an incomplete chunked export continues from its checkpoint — so recovering a run that failed mid-way does not redo the tables that already succeeded. Without `--resume`, a re-run re-exports everything.

`partition_by` exports are not expanded in this path yet — use `rivet run` for those.

---

## `rivet validate`

Re-run manifest-aware verification against an existing destination — **no extraction**.

```bash
rivet validate --config <PATH> [OPTIONS]
```

The same M5/M6 checks `rivet run --validate` performs at end-of-run, exposed as a standalone command for between-run polling and triage. Reads `manifest.json` + `_SUCCESS` at the destination and head-checks every committed part for presence and recorded `size_bytes`. Without `partition_by` the **source is not queried**; with `partition_by` it is read once for the partition list (use `rivet reconcile` for that). See [ADR-0013](../adr/0013-trust-flag-contract.md) §"Subcommand carveouts" and [ADR-0012](../adr/0012-cloud-manifest-contract.md) M5/M6.

By default `validate` resolves the destination prefix the same way `run` does (`{date}` becomes today's UTC date). Use `--date`, `--run-id`, or `--prefix` to point at a prior run instead.

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--export` | `-e` | string | Validate only a specific export by name |
| `--format` | | `pretty`\|`json` | Output format: `pretty` (human summary) or `json` (machine-readable) |
| `--depth` | | `light`\|`sample`\|`full`\|`source` | Verification depth: `light` (manifest + `_SUCCESS`), `sample` (+ part reconcile + untracked surplus), `full` (+ a re-read of the parts: each part's bytes against the fingerprint its run recorded, `RIVET_VERIFY_PART_CHECKSUM_MISMATCH`, then the value checksums; **default**). CSV parts carry no value checksum: at `full` each CSV part's rows are re-counted against the manifest and a `RIVET_VERIFY_VALUE_CHECK_NOT_AVAILABLE` warning says no cell values were re-read. `source` (opt-in, not the default) is `full` plus a read-back of the delivered Parquet against counts the source server computes over the export's query: the row count and each column's non-NULL count, up to 100 counts in one statement; a disagreement is `RIVET_VERIFY_SOURCE_READBACK` (exit 3), and cells the run recorded as written NULL are subtracted. It runs for a SQL source's `mode: full` export in Parquet without `partition_by`; any other export (a partition directory named by `--prefix` included), or one with no passing delivery to read, gets a `RIVET_VERIFY_SOURCE_READBACK_NOT_AVAILABLE` failure naming why and the run exits `RIVET_VALIDATE_UNVERIFIED`; a `stdout` destination keeps nothing to read back, so such an export is listed under errors with the same exit, as is a `partition_by` export whose query returns no rows (no partition to validate, whatever the destination still holds): an empty partitioned source exits `RIVET_VALIDATE_UNVERIFIED` at `source` depth until rows arrive, unlike an unpartitioned export; it never exits 0 over an export it did not read back, and a warning on that verdict does not turn the exit into 3. The columns `meta_columns` appends are not counted at the source, and a re-run split export is read from its latest generation. Columns the server will not `COUNT` (SQL Server `ntext`/`text`/`image`, Oracle large objects and `LONG`) are counted through a `CASE`, and a SQL Server query with a top-level `ORDER BY` gets `OFFSET 0 ROWS` appended. A SQL Server `query:` that starts with `WITH` or carries `OPTION (...)` cannot be wrapped in a count: it is not read back and the run exits 1. It counts rather than compares values, so a changed non-NULL value is not seen, and a source that changed since the run reads as a disagreement. `full` grades the files alone and is unchanged |
| `--output` | `-o` | PATH | Write the JSON report to this file (only with `--format json`) |
| `--date` | | YYYY-MM-DD | Resolve `{date}` to this date instead of today (UTC) |
| `--run-id` | | string | Substitute `{run_id}` in the destination prefix template (composes with `--date`). No run lookup is performed — if the template has no `{run_id}` placeholder this has no effect; use `--prefix` for an arbitrary path |
| `--prefix` | | string | Point at an explicit destination prefix |

An export with `verify: content` on a local or S3 destination is refused at `--depth sample` and `full` before anything is verified (`RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE`, exit 1), including a never-run prefix; the whole command is refused, so use `--export` to validate the others. `--depth light` still runs.

Exits non-zero when the manifest references a part that is missing or whose size does not match, and when the manifest records its last run as anything but `success` (`RIVET_VERIFY_RUN_NOT_SUCCESSFUL`, exit 1: a failed, interrupted or still-running export is not a completed dataset). A run that failed before its first write did not touch the prefix, so `validate` still reads the export that was complete before it. A prefix with no manifest and no `_SUCCESS` that the state has no successful and no unfinished run of the export at (never delivered, or delivered before manifests) falls back to the M6 reduced-guarantee path, is labelled `legacy_run: true` and exits 0; when `run_status` records a `success` run of that export at that destination, the delivery is gone and `validate` exits 3 with `RIVET_VERIFY_DELIVERY_ABSENT` (a batch export; the check creates no state, and an unreadable state is refused with `RIVET_STATE_FILE_CORRUPT` rather than read as never delivered; a delivery `rivet load` has loaded is not missed). When the newest run the state records there is still open or was cut off (killed, interrupted), or failed and left files, `validate` exits 3 with `RIVET_VERIFY_DELIVERY_UNFINISHED`, naming the run: what the prefix holds is not a complete export. Run the export again, or wait for a run that is still going. The baseline of a CDC export gets the same answer, and so does a prefix with a manifest and no `_SUCCESS` when a range unit of `apply --pool --split` did not finish there. A `_SUCCESS` without a manifest fails with `RIVET_VERIFY_MANIFEST_MISSING` (exit 3). A bucket or container that does not exist is not a legacy prefix: the export's verdict carries `RIVET_VERIFY_MANIFEST_READ_ERROR` naming the bucket, and `validate` exits 1. At `--depth sample` and above `validate` also reads the manifest copies of earlier runs at the prefix (`manifest-<run_id>.json`): one the store does not return is a `RIVET_VERIFY_MANIFEST_READ_ERROR` naming the copy, and `validate` exits 1 with `RIVET_VALIDATE_UNVERIFIED`. A run that wrote MySQL zero or partial dates as NULL records the per-column count in its manifest, and `validate` prints it as a `warning` (`RIVET_VERIFY_CELLS_WRITTEN_AS_NULL`, never a failure, exit unchanged): `d=2, dt=2` names each column and how many cells it lost. A part whose manifest records no fingerprint (a manifest of an older version) is not compared with the bytes the run wrote: `--depth full` counts such parts in a `warning` (`RIVET_VERIFY_CHECKSUM_NOT_RECORDED`, exit unchanged).

**Which runs `validate` answers for.** At `--depth sample` and above, every recorded run whose files still have to be there, not only the last one: for `incremental`, `keyset_incremental` and MongoDB `resume: true` every run since the last read from the first key, for CDC every change run of a table since its last baseline and the baseline itself, for any other export the last run. A file `rivet load` has loaded does not have to be there, whoever removed it, and neither does a file a later full read or baseline replaced. A part that is gone or changed fails under the same codes as a part of the last run; runs gone together with their manifests are one `RIVET_VERIFY_DELIVERY_ABSENT` that counts them, their parts and their rows. The runs come from the state beside the config: with no state, with `--prefix`, and at `--depth light` only the last run is verified, and a state that cannot be opened (a read-only file or directory included) makes the export of a cursor or CDC mode unverified (exit 1). `full` reads the contents of the last run. A part of an earlier run it reads again only where the store does not prove it unchanged: the listing gives no MD5 (S3, a local directory, an Azure blob stored without one) and the object changed after its run ended. So the time follows the number of files, not their size. Where the destination is written with `{date}`, the folder of every earlier day that holds such a run is verified too and gets its own block in the output; with `--date` or `--prefix` only the folder asked for is. `validate` does not upgrade the state: it reads one of an older release from a copy in memory (SQLite) or in temporary tables (PostgreSQL, the role needs `TEMPORARY` on the database), and that release goes on working with it.

If your own job or a lifecycle rule of the bucket takes delivered files away and `rivet load` does not load them, `validate` reports them as gone. Do not follow the `way out` line then: it would deliver those rows a second time, and the line says so. Validate such an export with `--depth light`, or the files of one run with `--prefix`.

When a finding means that delivered rows are lost (a part that is missing, cut or changed, a manifest that is gone or edited, a delivery or a partition that is gone), `validate` prints one line `way out:` under the findings, and `way_out` in `--format json` (`null` when no rows are lost). It says how this export delivers the rows again, which depends on its mode: a full or chunked export by the next `rivet run`; a `time_window` export by a run whose `days_window` reaches the lost rows; an incremental export, which reads only past its stored cursor, by `rivet run --resume`, once a cut or changed file is deleted; a change stream, whose events the source no longer has, by a new baseline under a new `destination.prefix`. `rivet load` gives the same advice where it refuses a run with a lost or changed file.

### Examples

```bash
# Verify today's run at the configured destination
rivet validate -c my_export.yaml

# Verify a prior run by id, JSON report to a file
rivet validate -c my_export.yaml --run-id orders_20260521T120000 --format json -o verdict.json   # -o is ignored unless --format json is set
```

## `rivet reconcile`

![Chunked + reconcile + repair walkthrough](../gifs/reconcile-repair.gif)

Partition/window reconciliation — re-runs per-chunk `COUNT(*)` on the source and compares with the stored per-chunk row counts from the last run. Surfaces **matches**, **mismatches**, and **repair candidates** without re-exporting data (Epic F).

```bash
rivet reconcile --config <PATH> --export <NAME> [OPTIONS]
```

| Flag | Short | Type | Description |
|---|---|---|---|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--export` | `-e` | string | Export name to reconcile **(required)** |
| `--format` | | `pretty` \| `json` | Output format (default `pretty`) |
| `--output` | `-o` | string | Write JSON report to this file (use with `--format json`) |
| `--param` | `-p` | KEY=VALUE | Query parameter (repeatable) |

### Scope (v1)

- **Chunked exports** — supported. Requires a previous run with `chunk_checkpoint: true` so per-chunk ranges and row counts are persisted in `.rivet_state.db`.
- **Time-window** — returns an error ("use chunked with `chunk_by_days`" for partition reconcile).
- **Snapshot / Incremental** — no natural partitions; use `rivet run --reconcile` for a whole-export count check.

### What it does

For each completed chunk task from the latest chunk run:

1. Rebuilds the exact chunk query the pipeline used (same `WHERE` predicate, same dense/range shape — `build_chunk_query_sql`).
2. Runs `SELECT COUNT(*) FROM (<chunk_query>) AS _rc`.
3. Compares the source count with the stored `rows_written` for that chunk.

Each partition is classified as:

- `match` — source and exported counts are equal.
- `mismatch` — counts differ; partition is a repair candidate (note includes `diff`).
- `unknown` — one of the counts is unavailable (chunk never completed, unparseable chunk keys); also a repair candidate.

### Examples

```bash
# Human-readable summary
rivet reconcile -c my_export.yaml -e orders

# JSON report to file
rivet reconcile -c my_export.yaml -e orders --format json -o reconcile.json
```

Reports never re-export on their own — they surface what needs repair. They are not merely advisory though: a detected mismatch exits non-zero with the data-integrity class (exit 3), so CI can gate on it.

### Verification strategy tradeoffs

Rivet has three verification mechanisms at different cost/precision tradeoffs:

| Mechanism | What it checks | Cost | When to use |
|---|---|---|---|
| `rivet run --reconcile` | `COUNT(*)` source vs exported rows for the whole export | 1 extra query | Snapshot / incremental exports; cheap sanity check after every run |
| `rivet reconcile` | Per-chunk `COUNT(*)` source vs the per-chunk row counts recorded in the state DB (parts are not read) | 1 query per chunk | Chunked exports with `chunk_checkpoint: true`; catches a chunk whose recorded count differs from the source; does not see a removed or altered part (use `rivet validate --depth full`) |
| `rivet check --type-report` | Column type fidelity + warehouse compatibility | 1 LIMIT-0 probe | Before first export of a new table; after source schema changes |

**Rule of thumb:**
- Use `--reconcile` always for snapshot/incremental exports — cost is negligible.
- Use `rivet reconcile` for chunked exports if data correctness is critical or the source is volatile.
- Use `rivet repair` only when `rivet reconcile` surfaces mismatches — it re-exports only the flagged chunks.

---

## `rivet repair`

Targeted repair of chunks flagged by reconcile. Prints a `RepairPlan` by default; with `--execute`, re-exports only the flagged chunk ranges (Epic H, [ADR-0009 RR1–RR8](../adr/0009-reconcile-and-repair-contracts.md)).

```bash
rivet repair --config <PATH> --export <NAME> [OPTIONS]
```

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--export` | `-e` | string | Export name to repair (must be `mode: chunked`) **(required)** |
| `--report` | | path | Path to a reconcile JSON report (from `rivet reconcile --format json`). Omit to run reconcile in-process against the latest chunk run |
| `--execute` | | bool | Actually re-export the flagged chunk ranges. Without this flag, the plan is printed and nothing is executed (RR2); a plan with chunks to repair, with or without `--execute`, is refused when the export's latest chunk run is unfinished (`RIVET_STATE_CHUNK_RUN_UNFINISHED`, exit 5: `rivet run … --resume` continues it, `rivet state reset-chunks` abandons it) and then, when the prefix has no `manifest.json`, with `RIVET_DEST_MANIFEST_MISSING` (exit 1), so the dry run reads the destination (the head of `manifest.json`) and needs destination access; an empty plan prints "nothing to repair" in both modes without either check |
| `--format` | | `pretty` \| `json` | Output format for the plan / post-execute report (default `pretty`) |
| `--output` | `-o` | string | Write plan / report JSON to this file (with `--format json`) |
| `--param` | `-p` | KEY=VALUE | Query parameter (repeatable) |

### Examples

```bash
# Dry run from the latest reconcile — prints the plan, nothing executes (refused when the latest chunk run is unfinished, or with RIVET_DEST_MANIFEST_MISSING when the prefix has no manifest.json)
rivet repair -c my_export.yaml -e orders

# Dry run from a saved reconcile report (reads the destination: needs destination access)
rivet repair -c my_export.yaml -e orders --report reconcile.json

# Execute — re-runs only the flagged chunks
rivet repair -c my_export.yaml -e orders --report reconcile.json --execute
```

### What `--execute` does and does not do

- Re-runs only the flagged chunk ranges via `ChunkSource::Precomputed` — same SQL shape as extraction and reconcile (RR3).
- Writes **new** files alongside originals named `<export>_<ts>_chunk<idx>_<nonce>.<ext>`, where `<nonce>` is a random 16-hex-digit value (RR5) — the nonce, not the second-granularity timestamp, is what guarantees a repair landing in the same second as the original can never clobber it. Rivet does **not** delete or overwrite prior files. Downstream deduplication (or a versioned output prefix) is the operator's responsibility.
- Refuses an export whose latest chunk run is unfinished (a crashed or interrupted run, `RIVET_STATE_CHUNK_RUN_UNFINISHED`, exit 5), as a plain run does: an older run's `manifest.json` still at the prefix would otherwise take the repair parts of the unfinished run and report a total no run wrote. Finish it with `rivet run … --resume`, or abandon it with `rivet state reset-chunks`, then repair. A finished latest run whose `manifest.json` belongs to another run is not refused: that chunk stays additive (RR5) and repair warns.
- When the repaired parts are written but `manifest.json` cannot be updated (an unparseable manifest, a refused write), the command ends with a coded error (`RIVET_DEST_CONTROL_ARTIFACT_INVALID`, or `RIVET_DEST_MANIFEST_NOT_WRITTEN` when the failure carries no code of its own or a retryable one) and never exits 2: the parts are on disk but not named in the manifest, and the chunk state is left as it was, so `rivet reconcile` still flags those chunks. Restore the manifest or write access to the prefix and run `rivet repair --execute` again: it exports the chunks once more and replaces the old parts in the manifest. The parts of the failed attempt stay unnamed; `rivet validate` (default depth) lists them as an `untracked_object` warning and still exits 0.
- A chunk that cannot be exported again does not stop the others: they are repaired and recorded, the report names every chunk with its outcome, and the command then ends with the first error of a failed chunk and its exit code (2 when that error is retryable). The failed chunks stay owed: `rivet reconcile` still flags them, and `rivet repair --execute` run again without `--report` exports only them. A saved `--report` names the chunks owed when it was taken, so the same report exports the repaired chunks once more: the rows stay right, with more superseded files. After a failure take a new report or leave `--report` out.
- Leaves `last_committed_*` untouched (RR4) — repair is corrective, not commitment. `last_verified_*` re-advances only if a subsequent clean `rivet reconcile` runs.

---

## `rivet check`

Preflight analysis: diagnose source health, estimate row counts, check indexes, recommend tuning. With `--type-report`, also introspects column types and validates them against a target warehouse.

The `Strategy:` and `Mode:` lines (and `strategy` / `mode` under `--json`) describe the plan `rivet run` builds for the export, from the same planner: the chunk column it resolved from the primary key, and `full-scan` for a `mode: chunked` export whose table fits one chunk, which runs as one unchunked pass. A catalog row estimate below `chunk_size` is confirmed by a read of at most `chunk_size + 1` rows before that pass is chosen, so a stale estimate does not turn a larger table into one pass. On MongoDB, `check` fails on a collection that does not exist (`RIVET_SOURCE_COLLECTION_NOT_FOUND`, exit 1), as `run` does.

For an export that declares `columns:`, `check` reads the first row of the export (of a `table:` with a primary key, the first by that key; of anything else, the row the source returns first) through the same converter `rivet run` uses and ends with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) when the run would refuse a declared type the reader cannot read, or `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) when that first row holds a value the declared type cannot hold; a later row, a later `partition_by` partition included, is read by `run` alone, and for an export whose `columns:` map is not empty check prints a `note[values-unread]` line on stderr naming the codes only a value raises; this costs one extra one-row query per such export, and an empty source passes as it passes the run, except for an override the reader has no builder for (a nanosecond timestamp on MySQL, a decimal past precision 38 on SQL Server or Oracle), which is decided from the column list and refused even over no rows.

For a `mode: cdc` export whose baseline is still pending (`initial: snapshot` or `backfill:` and no `snapshot/_SUCCESS` marker at the destination), `check` and `doctor` admit the baseline leg the first `run` executes, with the column, format and `columns:` refusals of a batch export, before any row is read. Once the marker exists the leg is done and is not admitted again; the pending baseline leg is admitted with the state beside the config passed to it, so `check` and `doctor` read that state for it. `rivet plan` does not plan a `mode: cdc` export and is unchanged.

`check`, `doctor` and `plan` refuse, with the code and the exit of `rivet run`, a setting the source cannot carry: a `chunk_column` that holds a NULL, is too sparse for the window size or is no date under `chunk_by_days`, a `time_column` the table does not have, a `quality` or `row_hash` rule on a missing column, and a source column named like one rivet adds. For a `mode: chunked` export they send the queries the run sends before its first row: `min` and `max` of the chunk column and a search for one NULL, which reads the whole table when the column is nullable and has no index. For a `mode: cdc` export `check` and `doctor` compare the columns of each captured table with `row_hash` and with the reserved names.

For each batch export that reads a stored cursor, `check` (with or without `--strict`), `doctor` and `plan` read the progress stored beside the config the way `rivet run` claims it, in a transaction that is rolled back so nothing is written, and stop with the refusal the run would meet: `RIVET_STATE_CURSOR_OWNER_MISMATCH` for a cursor written for another `cursor_column` or export, `RIVET_STATE_CURSOR_DESTINATION_MISMATCH` for one delivered to another destination (both exit 5; `rivet state reset -c <config> --export <name>` starts the new cursor over). A config with no state file reads nothing; a `mode: full` export skips only the cursor read, and its stored progress is still claimed as `run` claims it. An existing state is opened as `rivet run` opens it, so one written by an older rivet is migrated first. A lost CDC checkpoint is not read by `check` or `doctor`.

For a config with a `load:` block, `check` plans the load from the columns the source delivers now, as `rivet load` plans it after the run, and stops with the code and the reason `rivet load` would stop with: a `partition` or `cluster_by` the warehouse does not take on that column's type, a `partition`, `cluster_by` or `pk` column the export does not deliver, a column name the load refuses, a destination the target cannot read, or a prefix the load cannot find again. It asks the warehouse nothing for this. Each such export is read once more for its column types.

For a config with a `load:` block, `check` asks the warehouse whether the place the load writes into exists and admits the load's credential, as the load's first statement does, and stops with the code `rivet load` stops with. BigQuery: `datasets.get`, once per distinct destination credential of the checked exports; a missing `load.dataset` ends `RIVET_LOAD_WAREHOUSE_REJECTED` (exit 1), create it with `bq mk -d <project>:<dataset>`; a dataset that exists and answers `accessDenied` ends `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED` (exit 1), the code of the 403 `rivet load`'s first request gets, with a grant remedy (`roles/bigquery.dataEditor` on the dataset, `roles/bigquery.jobUser` on the project), never `bq mk`; any other 403 reason (a quota or rate limit) is a warning. ClickHouse: `SELECT count() FROM system.databases WHERE name = '<database>'` with the load's user, and when the user cannot see the database, `SHOW TABLES FROM <database>` and `EXISTS DATABASE <database>`, told apart by the server's own exception code (`X-ClickHouse-Exception-Code`), not by its text: `UNKNOWN_DATABASE` (81) ends `RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND` (exit 1), create it (`CREATE DATABASE <database>`) and grant the user access; `ACCESS_DENIED` (497) means the database exists and the user holds no grant on it, and ends with the code the load's own statement gets for that answer (`RIVET_LOAD_WAREHOUSE_REJECTED`, exit 1, on a server that answers HTTP 500; `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED` on one that answers 403) with a grant remedy, never `CREATE DATABASE`. Snowflake: `SHOW DATABASES` and `SHOW SCHEMAS` with the load's login, which needs no warehouse and no privilege beyond seeing the object; a database or schema the login cannot see ends `RIVET_LOAD_WAREHOUSE_REJECTED` (exit 1), and since Snowflake shows only what the role may see, a missing and a refused place answer alike: the message offers both remedies (create it, `CREATE DATABASE <database>`, `CREATE SCHEMA <database>.<schema>`, or grant the role usage on it). rivet creates none of these. An answer that cannot say (no credential, 401, a 403 that is not a refusal of the credential, a transport failure) is a warning on stderr with exit 0 and no code, not a refusal, and `rivet load` asks the warehouse with the same credential. All the questions of one `check` share one budget of 30 seconds: a question that finds the budget spent is not asked and says so in a warning, so a warehouse that never answers costs `check` 30 seconds in all, not 30 seconds per question. A config with no `load:` block, or whose exports write to a destination the target cannot read, asks nothing.

```bash
rivet check --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--export` | `-e` | string | Check only a specific export |
| `--param` | `-p` | KEY=VALUE | Query parameter (repeatable) |
| `--type-report` | | bool | Run a type fidelity report: show each column's source type, Rivet type, Arrow type, and fidelity |
| `--strict` | | bool | Exit non-zero if any column mapping is lossy or unsupported (use with `--type-report`) |
| `--json` | | bool | Emit type report as newline-delimited JSON instead of a table |
| `--target` | | string | Validate types against a warehouse target: `bigquery` \| `snowflake` \| `duckdb` \| `clickhouse` |

### Examples

```bash
# Standard preflight check
rivet check -c my_export.yaml

# Type fidelity report (human-readable table)
rivet check -c my_export.yaml --type-report

# Type report with BigQuery compatibility column
rivet check -c my_export.yaml --type-report --target bigquery

# Type report as JSON — pipe-friendly, one object per export
rivet check -c my_export.yaml --type-report --json

# Strict mode — exits 1 if any lossy or unsupported mapping exists
rivet check -c my_export.yaml --type-report --strict
```

### Type report output

```
Export: orders  [target: bigquery]

  Column        Source type        Rivet type       Arrow type            Fidelity        Target type   Status
  ----------    ----------------   ---------------  --------------------  --------------  -----------   ------
  id            int4               int4             Int32                 exact           INT64         ok
  amount        numeric(15,4)      decimal(15,4)    Decimal128(15, 4)     exact           NUMERIC       ok
  created_at    timestamptz        timestamp_tz     Timestamp(us, UTC)    exact           TIMESTAMP     ok
  metadata      jsonb              json             Utf8                  logical_string  STRING        ok ~
  tags          text[]             list<text>       List(Utf8)            exact           REPEATED…     ok
```

Fidelity levels:

| Level | Meaning |
|---|---|
| `exact` | Round-trips without loss |
| `compatible` | Structurally compatible; minor representation difference |
| `logical_string` | Serialized to STRING/text (no native Arrow type) |
| `lossy` | Precision or range reduction |
| `unsupported` | No safe mapping exists; the export is refused before any row is read with ``N column(s) need a `columns:` declaration`` (`RIVET_TYPE_UNSAFE_MAPPING`), naming the column, its source type and the reason, by `rivet run`, `check`, `plan` and `doctor` alike, and `rivet check --strict` exits non-zero |

Output includes: table existence, estimated row count, index analysis, tuning recommendation.

`check` also asks the state the config uses (`RIVET_STATE_URL`, or the SQLite file beside the config) whether it answers, and a state that does not answer stops it with that state's own coded error before any `Looks good.`: `RIVET_STATE_BACKEND_FAILED` for a PostgreSQL state that takes no connection (exit 2 when the cause is transient), `RIVET_STATE_FILE_CORRUPT` for a SQLite file that is not a database, `RIVET_STATE_NOT_WRITABLE` for a SQLite state whose directory does not exist (a `sqlite:` URL naming a missing directory), and `RIVET_STATE_URL_SCHEME_UNSUPPORTED` for another scheme. When `check` logged any other `ERROR` line, it does not print `Looks good.` and exits non-zero with `RIVET_CLI_CHECK_REPORTED_ERRORS`.

---

## `rivet doctor`

Verify source, state and destination connectivity/auth before running exports. The State check opens the state the config uses without creating or migrating it, and names the backend. The run-plan step that follows reads the stored cursor progress as `rivet check` does (see there), which opens an existing state as `rivet run` opens it.

For each `mode: incremental` export, once the source answers, it asks the source about the `cursor_column:` over the export's query and prints an `Incremental cursor <export>.<column>` line: a column that can hold NULL ends `RIVET_PLAN_CURSOR_NULLABLE` and one of a type the cursor cannot render ends `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (both exit 5, the same message `check` and `run` print); a source that cannot be asked about the column is shown as a pass that names the cause, as `run` warns about it.

```bash
rivet doctor --config <PATH>
rivet doctor --config <PATH> --json
```

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--config` | `-c` | string | Path to YAML config file **(required)** |
| `--json` | | bool | Print the probe results as one JSON object, `{config_path, all_ok, checks: [{name, ok, detail?, hint?}]}`, instead of the text report |

### Example

```bash
rivet doctor -c my_export.yaml
```

Output:

```
rivet doctor: verifying auth for config 'my_export.yaml'

[OK]  Config parsed successfully
[OK]  State (sqlite /etc/rivet/.rivet_state.db)
[OK]  Source auth (Postgres)
[OK]  Incremental cursor orders.id
[OK]  Destination Local(./output)

All checks passed.
```

When `tls:` is omitted from `source:` and the host is **loopback**, nothing is printed (local dev is exempt). On a **remote** host the `[WARN] source: TLS is not enforced…` line appears and the source check **fails** (`TLS required — refusing to connect to a remote (non-loopback) host without TLS`): fix it with `tls: { mode: verify-full }`, or explicitly opt into remote plaintext with `tls: { mode: disable }` on an already-trusted network path — see [reference/config.md § TLS](config.md#tls).

---

## `rivet init`

Generate a YAML config scaffold (or a machine-readable discovery artifact) by connecting to PostgreSQL, MySQL, SQL Server, MongoDB, or Oracle and introspecting tables/collections (read-only). Does **not** run an export. YAML scaffolds include **`meta_columns`** (`exported_at` / `row_hash` **on** by default); scaffolds with heuristic **`mode: chunked`** also include **`chunk_checkpoint: true`** — see [init.md](init.md).

```bash
rivet init (--source <URL> | --source-env <ENV_VAR> | --source-file <PATH>)
           [--table <NAME>] [--schema <NAME>] [--include <GLOB>...] [--exclude <GLOB>...]
           [--mode <MODE>] [--tls <MODE> [--tls-ca <PATH>]] [-o <PATH>] [--discover]
```

Exactly one of `--source`, `--source-env`, `--source-file` must be provided (enforced by the argument group).

With `-o` and `RIVET_STATE_URL` set, `init` first asks that state whether it answers and writes no config when it does not: every run of the config opens that state, and the primary keys `init` records there are what `rivet load` keys a `query:` export by.

| Flag | Short | Type | Description |
|------|-------|------|-------------|
| `--source` | | string | Connection URL: `postgresql://` \| `mysql://` \| `sqlserver://` \| `mongodb://` \| `oracle://`. **Visible in shell history / `ps`** — avoid in production |
| `--source-env` | | env var name | Name of an env var that holds the URL (e.g. `DATABASE_URL`). URL never hits the command line. **Recommended.** |
| `--source-file` | | path | Path to a file containing just the URL on one line. Credentials stay on disk |
| `--table` | | string | Single table; optionally schema-qualified (`public.orders` on PostgreSQL, `dbo.orders` on SQL Server). Omit to scaffold **all** tables/views in a Postgres/SQL Server schema or MySQL database |
| `--schema` | | string | **PostgreSQL:** schema to list (default `public`). **MySQL:** database name when the URL omits one; a `--schema` naming a *different* database than the URL's is refused — put the database in the URL instead |
| `--include` | | glob list | Whole-schema only: keep only tables/views matching these globs (`*`, `?`); several after one flag or the flag repeated; a table is kept if it matches any |
| `--exclude` | | glob list | Whole-schema only: drop tables/views matching these globs; wins over `--include` |
| `--mode` | | string | Override the suggested extraction mode for every scaffolded export. `cdc` scaffolds a CDC export (`mode: cdc` + a `cdc:` block) — see [reference/cdc.md](cdc.md); `full` / `incremental` / `chunked` / `time_window` override the auto-suggested mode |
| `--tls` | | `disable`\|`require`\|`verify-ca`\|`verify-full` | TLS posture for the introspection connection **and** the `source.tls:` block written into the scaffold. Required (or `disable`, explicitly) for a non-loopback host |
| `--tls-ca` | | path | PEM CA certificate for `--tls verify-ca` / `verify-full` against a private CA; written as `ca_file:`. Refused with `disable` / `require` |
| `--output` | `-o` | string | Write output to file (default: print to stdout) |
| `--discover` | | bool | Emit a machine-readable JSON discovery artifact instead of YAML — includes ranked cursor/chunk candidates, row estimates, on-disk sizes, and coalesce-fallback hints |

**Examples**

```bash
# One table → one export block
rivet init --source-env DATABASE_URL --table orders -o rivet.yaml

# PostgreSQL: entire schema (default public)
rivet init --source-env DATABASE_URL --schema public -o all_public.yaml

# MySQL: entire database from URL path
rivet init --source-file /run/secrets/mysql_url -o all_mydb.yaml

# JSON discovery artifact — ranked cursor/chunk candidates per table
rivet init --source-env DATABASE_URL --schema public --discover -o discovery.json
```

The destination and warehouse flag groups (`--gcs-*`, `--s3-*`, `--azure-*`, `--bigquery-*`, `--clickhouse-*`, `--snowflake-*`) scaffold the `destination:` and `load:` blocks; they are listed in [cli-reference.md](cli-reference.md#rivet-init) and described in [init.md](init.md) and [cloud-destinations.md](../cloud-destinations.md).

Narrative guide, heuristics, and Docker Compose examples: **[init.md](init.md)**.

---

## `rivet metrics`

Show export run history (duration, row count, file size, status). A run refused before it began, such as a refused `--resume`, is a failed row with an empty mode. A `rivet repair --execute` is a row with the mode `repair`, which holds the rows and files of that repair only, those a failed chunk wrote included, as the row of a failed run does; one that was killed stays `running` until the next repair or run of the export closes it as `interrupted`.

```bash
rivet metrics --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Default | Description |
|------|-------|------|---------|-------------|
| `--config` | `-c` | string | — | Config file **(required)** |
| `--export` | `-e` | string | all | Filter by export name |
| `--last` | `-l` | integer | 20 | Number of recent runs to show |
| `--json` | | bool | — | Print the metrics as a JSON array to stdout (an empty history prints `[]`) |

### Example

```bash
rivet metrics -c my_export.yaml --last 10
rivet metrics -c my_export.yaml -e orders_daily
```

---

## `rivet load`

Load an export's Parquet into a warehouse (BigQuery, Snowflake or ClickHouse). The target, partition and source URIs come from the config's top-level `load:` block; the column types come from the state recorded by each export's last successful `rivet run`, and the load never connects to the source. Walkthrough: [cheat-sheet.md § 3](../cheat-sheet.md#3-load-bigquery--snowflake--clickhouse); the destination the Parquet is read from: [cloud-destinations.md](../cloud-destinations.md).

```bash
rivet load --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Default | Description |
|------|-------|------|---------|-------------|
| `--config` | `-c` | string | — | Path to YAML config file **(required)** |
| `--export` | `-e` | string | all | Take only this export's tables |
| `--table` | | string | all | Take only this warehouse table |
| `--pool` | | integer | 16 | Load the config's tables on N worker threads, capped at the number of tables; `--pool 1` is the sequential pass. A failing table isolates to itself; N is also N connections to the state backend |
| `--run-id` | | string | generated | Correlation id stamped on every warehouse job of this load (BigQuery `rivet_run` label / Snowflake `QUERY_TAG`); env `RIVET_RUN_ID` |
| `--rebuild-changelog` | | bool | off | Rebuild a `<table>__changes` whose partitioning differs from `load.partition` (a billed query copying every row); without it such a load is refused naming the difference |
| `--json` | | bool | off | Print the per-table result as JSON to stdout (the result lines go to stderr) |
| `--summary-output` | | PATH | — | Write the per-table result as JSON to this file |

```bash
rivet load -c my_export.yaml
rivet load -c my_export.yaml --table orders --json
rivet load -c my_export.yaml --pool 4
```

---

## `rivet compact`

Merge each base-and-buffer CDC table's `<table>__changes` buffer into its base table (`MERGE` by primary key: updates, inserts, deletes flagged as `__is_deleted`) and drop the buffer. It is the billed step of the cycle `rivet run` → `rivet load` → `rivet compact`; the table's lease is shared with `rivet load`, so one that `rivet load` holds is refused. For `target: iceberg` it writes a file again without its hidden rows when they are more than 10% of it, and joins small files, in every mode; with `cleanup_source: true` it also deletes the table versions replaced over 5 days ago and the files only they need ([recipe](../recipes/iceberg-table.md)). See [cloud-destinations.md](../cloud-destinations.md).

```bash
rivet compact --config <PATH> [OPTIONS]
```

| Flag | Short | Type | Default | Description |
|------|-------|------|---------|-------------|
| `--config` | `-c` | string | — | The config `rivet load` reads **(required)** |
| `--export` | `-e` | string | all | Take only this export's tables |
| `--table` | | string | all | Take only this warehouse table |
| `--pool` | | integer | 16 | Merge the config's tables on N worker threads, capped at the number of tables; `--pool 1` is the sequential pass |
| `--run-id` | | string | generated | Correlation id stamped on every warehouse job of this compaction (BigQuery `rivet_run` label); env `RIVET_RUN_ID` |
| `--json` | | bool | off | Print the per-table result as JSON to stdout (the result lines go to stderr) |
| `--summary-output` | | PATH | — | Write the per-table result as JSON to this file |

```bash
rivet compact -c my_export.yaml
rivet compact -c my_export.yaml --pool 4
```

---

## `rivet journal`

Inspect the structured run journal for an export — per-run event log with status, file/row/byte summary, retries, quality issues, schema changes, and the first error line.

```bash
rivet journal --config <PATH> --export <NAME> [OPTIONS]
```

| Flag | Short | Type | Default | Description |
|------|-------|------|---------|-------------|
| `--config` | `-c` | string | — | Path to YAML config file **(required)** |
| `--export` | `-e` | string | — | Export name to inspect **(required)** |
| `--last` | `-l` | integer | 5 | Number of recent runs to show |
| `--run-id` | | string | — | Show a single specific run by ID |

### Examples

```bash
# Last 5 runs for the orders export
rivet journal -c my_export.yaml -e orders

# Last 10 runs
rivet journal -c my_export.yaml -e orders --last 10

# Single run by ID
rivet journal -c my_export.yaml -e orders --run-id orders_20260513T120000.123
```

### Output

Each run is shown as a block:

```
✓ orders  success  12.3s
  run_id: orders_20260513T120000.123
  files:  3  rows: 150000  size: 4.2 MB
```

`✓` = succeeded · `✗` = failed · `•` = partial / unknown.
Retries, quality issues, schema changes, and first-line error text are appended when present.

Journal entries are persisted to `.rivet_state.db` (SQLite, migration v7) at the end of every run. An empty result means the export has not run yet in this state DB, or `--run-id` does not match any stored run.

---

## `rivet state`

Manage export state (cursors, file manifests, chunk checkpoints).

### `rivet state show`

Show current cursor state for all incremental exports.

```bash
rivet state show --config <PATH> [--json]
```

`--json` prints the incremental-cursor state as a JSON array to stdout (empty: `[]`).

### `rivet state reset`

Reset the cursor for a specific export (next run will re-export all rows).

```bash
rivet state reset --config <PATH> --export <NAME>
```

The reset clears the progress the export holds on the source this config names (its cursor and any interrupted keyset run), so the config's source URL must resolve. An export of the same name that reads another source through the same state database keeps its cursor.

An export with `partition_by` keeps its progress per partition, under the names `<export>__<value>` (`events__2026-01-01`, `events__null`). A partition's suffix is a day (`2026-01-01`), a month (`2026-01`) or a year (`2026`) label, or `null`, whatever `partition_granularity` the export has now, so partitions stored before the granularity was changed are reset with the rest. Resetting the declared name clears the progress of every partition the state holds, together with the export's own, and prints the partitions it cleared. Resetting one partition by the name a refusal prints (`--export events__2026-01-01`) clears that partition only; a name that carries no such label (`events__typo`) is refused with `RIVET_CLI_EXPORT_UNKNOWN`, naming the known exports, and a label the state does not hold (`events__2026-01-02`) is refused with the same code, naming the partitions it does hold. A name that is not a partition of the export, because its suffix is no label (`events__archive`) or because it is declared (`events__x` beside `events`), keeps its own progress when `events` is reset. The same holds for `state progression`, `state files`, `state chunks`, `journal` and `metrics` with `--export`: a partition the state holds is shown, a name that is no partition is refused naming the known exports, and a label the state does not hold is refused as a partition that "holds nothing" with a pointer to `rivet state show`; `state show` takes no `--export` and lists the partitions of every declared export.

The reset takes the run lease of the export and of each partition it clears. While a run holds one, the reset waits `--lock-wait` seconds (600 by default) and then stops with `RIVET_STATE_LOCK_TIMEOUT` naming that export and `nothing was done`; with `--lock-wait 0` it stops at once with `RIVET_STATE_RUN_IN_PROGRESS`. Repeat the command once the run has ended. The partitions are cleared in batches of 16, each batch in one transaction, and the export's own rows last; every lease is probed before the first delete, so a run that was already live leaves nothing changed. A run that takes a partition's lease after that probe stops the reset between two batches with the same code, and the message names how many partitions were already reset and says the export kept its state: repeat the command and it finishes. A partition stored under another spelling of the source (its default port dropped) is cleared with the rest; a partition that exists only for another source is not listed and not cleared.

While a checkpointed run of that export (`chunk_checkpoint: true`) is alive in another rivet process, the reset is refused with `RIVET_STATE_RUN_IN_PROGRESS` (exit 2, retryable) and removes nothing: wait for the run, or stop its process, and repeat the command. A run that was killed does not hold the reset back.

### `rivet state accept`

Keep the stored progress of an export whose query or source was edited on purpose.

```bash
rivet state accept --config <PATH> --export <NAME> [--param KEY=VALUE ...]
```

A run refuses stored progress that was written reading another table, another schema or other rows (`RIVET_STATE_CURSOR_STREAM_MISMATCH`). `state accept` is the answer "the edit is meant, go on from where the export was": it records the stored progress of that one export as belonging to what the config reads now, and leaves the cursor value, its column and an interrupted run's anchor as they are. The next run continues from the cursor under the new query, so rows of the new query below the cursor are not delivered; `rivet state reset` is the command that delivers them.

`state accept` also answers `RIVET_STATE_CURSOR_SOURCE_RESPELLED`: when the export holds no progress on the source the config names, and holds a cursor or an interrupted run on another source that delivers to the same destination, it moves that progress (with its checkpoint rows) onto the source the config names, and the next run continues from it. With several such sources it takes the one that ran last. The unfinished units of an `apply --pool --split` run are not moved: finish them under the address they were started with, as the refusal says. While a run on that source is still alive it changes nothing (`RIVET_STATE_RUN_IN_PROGRESS`, exit 2). The move is recorded as a `run_journal` row with status `accepted`. To start the export over instead, follow it with `rivet state reset`.

`state accept` also answers `RIVET_STATE_EXPORT_RENAMED`: when the export holds no progress, and a name the config no longer declares holds a cursor for the same rows delivered to the same destination, it moves that cursor (with its checkpoint rows and boundary) to the export's name. It refuses with the same code for a `query:` export of a config with a `load:` block, whose warehouse table is named after the export: put the old name back, or give the export a destination of its own.

`state accept` also answers `RIVET_STATE_PROGRESS_LOST`: when the state database has no record of the export and a manifest of its successful run at the destination names a cursor, it stores that cursor, and the next run continues from it. It refuses with the same code in a config with a `load:` block, and with `RIVET_STATE_CURSOR_OWNER_MISMATCH` when that run progressed on another column.

- A `partition_by` export, or one of its partitions, moves the progress held on another source (`RIVET_STATE_CURSOR_SOURCE_RESPELLED`): the export moves every partition, a partition only itself. Any other acceptance of it is refused with `RIVET_STATE_ACCEPT_PARTITIONED` (exit 1) and nothing changes: its progress is held per partition, and `rivet state reset --export <export>` starts every partition over with a full pass. An export with `partition_by` and `mode: full` keeps no progress and is not refused.
`state accept` also answers `RIVET_STATE_CURSOR_PAST_SOURCE`: when the source holds no row at or past the stored cursor, it moves the cursor back to the newest row there is, and the next run delivers what comes after it. The rows up to that one are not delivered, so use it when only the newest rows were deleted; after a refill, `state reset` delivers the new rows. It refuses with the same code when the source holds no row.

`state accept` also answers a source table that was dropped and created again (`RIVET_STATE_CURSOR_STREAM_MISMATCH` naming the table and its two numbers in the source's catalog): it records the new table as the export's, and the next run continues from the cursor. Rows of the new table below the cursor are not delivered; when no row of it reaches the cursor, the same command moves the cursor back to its newest row. The next `DROP` and `CREATE` is refused again. See [a source table that is rebuilt](../modes/incremental.md#a-source-table-that-is-rebuilt).

`state accept` also answers `RIVET_RUN_COLUMN_REPLACED`: it records the columns the table has now as the export's, and the next run continues from the cursor. The rows delivered before keep what they hold, so use it when that is right; `state reset` reads the whole table again. See [columns that change between two runs](../modes/incremental.md#columns-that-change-between-two-runs).

- It acts on the one export named, on the source this config names, once. A later edit is refused again until it is accepted too; there is no setting that accepts edits in advance.
- It reads the config as `rivet run` does, so pass the same `--param` values.
- A cursor written for another `cursor_column` or keyset key is not accepted: the command stops with `RIVET_STATE_CURSOR_OWNER_MISMATCH` (exit 5) and changes nothing.
- When no run would be refused (no stored progress, or it already belongs to what the export reads) the command says so and changes nothing. A `cdc` export stores a log position and no cursor, so the command only answers for its tables: on PostgreSQL, when a captured name stands for another table than on the last run, it keeps the stream for the table there now (use it when that table is a copy with the same rows, see [Another table under a captured name](cdc.md#another-table-under-a-captured-name)); the slot and the checkpoint do not move. On Oracle the same case is refused with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5). On PostgreSQL, MySQL and Oracle it also answers `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED`: the stream goes on with the new column, and the rows not changed since it was added keep NULL there (see [A column added with a default](cdc.md#a-column-added-with-a-default)); on PostgreSQL also for a column that was replaced or rewritten, where those rows keep what they held (see [A column renamed, replaced or rewritten](cdc.md#a-column-renamed-replaced-or-rewritten)). In every other case nothing changes.
- While a run of that export is alive in another rivet process the command is refused with `RIVET_STATE_RUN_IN_PROGRESS` (exit 2, retryable).
- Each acceptance that changed the row is recorded in the run journal: `rivet journal --config <PATH> --export <NAME>` lists it with status `accepted` and a line naming what the progress was written reading and what it is kept for.

### `rivet state move-slot`

Move the replication slot of a PostgreSQL `mode: cdc` export from the `test_decoding` plugin to `pgoutput`, at the position it holds. The stream goes on from there: no re-baseline, and no change is lost or repeated.

```bash
rivet state move-slot --config <PATH> --export <NAME>
```

A slot in use keeps working without this command; it is for a stream that should get the typed values and the server-side table filter of a new slot. Needs PostgreSQL 14 or newer, and one free replication slot (`max_replication_slots`) while it runs.

- The command first creates the publication the new slot is read through, under the rules of [`cdc.publication`](cdc.md#postgresql--the-logical-slot): it prints the statement when its account may not create it, and refuses a table with no replica identity.
- `pgoutput` cannot send changes written before the publication existed. While the slot may still hold such changes the command is refused with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) and the slot stays as it was. Run the export as usual and repeat the command. PostgreSQL notes how far a slot has come about every 15 seconds, so on a busy database expect two or three runs.
- A command that was killed, or that lost its connection or the server, is finished by running it again; no change is lost. The position is kept meanwhile by a slot named `rivet_move_<hash>`: do not drop it. When it is the only slot left, the export refuses to run (`RIVET_SOURCE_CDC_PREREQUISITE`, exit 1) and names the command. When the export's own slot is there too, the export runs and warns, because the leftover slot makes the server keep WAL until the command is repeated.
- When the server has no free replication slot, or another process reads the slot, the command is refused with the same code and says what is on the server.
- Slot names are shared by all databases of a server. A slot that belongs to another database is refused and stays there: give the export a `cdc.slot` of its own.
- A failover slot (PostgreSQL 17 and newer) and a stream that captures a materialized view are refused, and nothing changes. A slot that already uses `pgoutput`, and an export of another engine, are answered with `nothing changed` and exit 0.
- There is no way back: rivet 0.34.0 and older refuse a `pgoutput` slot, so move the slot once you no longer plan to return to such a release.
- While a run of that export is alive in another rivet process the command waits `--lock-wait` seconds and is then refused.

### `rivet state runs`

Show the run-status ledger: the extraction-run lifecycle rows that gc and cleanup read. Layout of the ledger: [state.md](state.md).

```bash
rivet state runs --config <PATH> [--running] [--last <N>] [--json]
```

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--running` | | off | Show only `running` rows, the ones that can freeze a prefix |
| `--last` | `-l` | 50 | Number of recent rows to show |
| `--json` | | off | Print the rows as a JSON array to stdout (empty: `[]`) |

### `rivet state finish-run`

Terminal-stamp a run-status row you **know** is dead (a hard crash with no successful successor) — the escape hatch for a prefix frozen by a stale `running` row. Find the id with `rivet state runs -c <config> --running`.

```bash
rivet state finish-run --config <PATH> --run-id <RUN_ID>
```

While the process of the run is alive, it holds the run lease of its export: the command waits for it (`--lock-wait`), then stops with `RIVET_STATE_RUN_IN_PROGRESS` or `RIVET_STATE_LOCK_TIMEOUT` (exit 2) and changes nothing.

### `rivet state copy`

Copy this config's SQLite state into an empty PostgreSQL state: every table, in one transaction, each table's row count checked; the SQLite file is only read. See [State backend](#state-backend) and [state.md](state.md).

```bash
rivet state copy --config <PATH> [--to <URL>]
```

`--to` names the PostgreSQL state to copy into; it defaults to `RIVET_STATE_URL`.

### `rivet state loads`

Show the load ledger: the `rivet load` runs recorded in the state DB. See [cloud-destinations.md](../cloud-destinations.md).

```bash
rivet state loads --config <PATH> [--target <proj.ds.table>] [--last <N>]
```

`--target` (`-t`) shows only loads into that fully-qualified target; `--last` (`-l`, default 50) bounds the rows.

The `server` column names the warehouse server the load went to: the host and port of a ClickHouse `load.url` (a port of 80, 443, 8123 or 8443 is left out), or the Snowflake account. `-` stands for a BigQuery load, whose table name already holds the project, and for a load that rivet 0.34.0 or older recorded.

### `rivet state move-target`

Tell the load ledger that a warehouse server has a new address, so that `rivet load` goes on from the loads recorded under the old one.

```bash
rivet state move-target --config <PATH> --from <ADDRESS> --to <ADDRESS>
```

`--from` and `--to` take what `load.url` takes for ClickHouse, or the account for Snowflake; a login in the address is ignored. The command changes the state database only: it reads and writes nothing in the warehouse.

Use it when the server was renamed, or when its data was moved to another server. The ledger decides which runs a load leaves out, so the new server must hold **every row** the old one was given. If the copy is older than the last load, copy the table again first, or drop it on the new server: `rivet load` then delivers every run whose files are still staged.

- Every table the ledger knows on `--from` is moved, those of other configs that share the state database included.
- A table the ledger already has loads of on `--to` is not moved, and the command says so.
- An address no load is recorded on is refused with `RIVET_CLI_VALUE_INVALID` (exit 1), naming the servers the ledger knows.
- While a `rivet load` or `rivet compact` holds one of the tables the command stops with `RIVET_LOAD_TABLE_BUSY` (exit 2, retryable); run it again, and it goes on with the tables that are left.

### `rivet state files`

List files produced by exports.

```bash
rivet state files --config <PATH> [--export <NAME>] [--last <N>] [--json]
```

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--export` | `-e` | all | Filter by export name |
| `--last` | `-l` | 50 | Number of recent files |
| `--json` | | off | Print the file list as a JSON array to stdout (empty: `[]`) |

### `rivet state chunks`

Show chunk checkpoint status for a chunked export.

```bash
rivet state chunks --config <PATH> --export <NAME> [--json]
```

`--json` prints the checkpoint (run header and per-chunk tasks) as one JSON object to stdout; no checkpoint prints `null`.

### `rivet state reset-chunks`

Clear persisted chunk checkpoint rows (`chunk_run` / `chunk_task`) so the next chunked run starts a fresh plan.

**One export** — same as targeting a single table name:

```bash
rivet state reset-chunks --config <PATH> --export <NAME>
```

**Every “stuck” export in this config** — resets checkpoints only when `chunk_run.status` is still `'in_progress'` (process killed mid-run, concurrent worker left state behind, etc.). Exports whose chunk run already finished normally (`completed`) are skipped. Names that appear in state but were removed from the YAML are skipped with a printed note.

```bash
rivet state reset-chunks --config <PATH> --stuck-checkpoints
```

Alias (same semantics — **checkpoint stuck**, not “last metric row failed”):

```bash
rivet state reset-chunks --config <PATH> --failed
```

Then run `rivet run --config <PATH>` without `--resume`: the checkpoint is gone, so there is nothing to resume and `--resume` is refused.

Both forms remove the checkpoints this config's source holds and no other source's, so the config's source URL must resolve; with the source unresolved the command stops with the coded error (`RIVET_CONFIG_SECRET_UNSET` for an unset `url_env`, `RIVET_CONFIG_SOURCE_CONNECTION_INVALID` otherwise) and removes nothing. An export of the same name that reads another source through the same state database keeps its checkpoint. A checkpoint written by a release before the source was recorded (state schema older than v34) belongs to no source and is removed by either form; one recorded under another spelling of this source (its default port left out) is this source's and is removed with its resume anchor. `--stuck-checkpoints` lists the stuck exports of this config's source only.

A run that is still alive is not stuck. `--export <NAME>` against one is refused with `RIVET_STATE_RUN_IN_PROGRESS` (exit 2, retryable), naming the run; `--stuck-checkpoints` leaves that export alone, prints why, and clears the others. A run that was killed does not hold either form back.

### `rivet state vacuum`

Shrink a SQLite state DB. Deleted rows and schema migrations leave free pages that SQLite reuses but never returns to the disk; `VACUUM` rewrites the file without them and prints the size before and after (a pilot state DB went from 46.8 MB to 18.8 MB after the v32 migration). It takes the database's write lock while it runs, so concurrent runs wait for it (`busy_timeout`, 10 s). On a PostgreSQL state it does nothing: autovacuum reuses the space there.

```bash
rivet state vacuum --config <PATH>
```

### `rivet state progression`

Show explicit **committed** and **verified** export boundaries (Epic G / [ADR-0008](../adr/0008-export-progression.md)).

```bash
rivet state progression --config <PATH> [--export <NAME>]
```

| Column | Meaning |
|---|---|
| `COMM MODE` / `COMMITTED` | Strategy (`incremental` / `chunked`) and boundary value (cursor string or `chunk #N`) durably committed to the destination |
| `COMMITTED AT` | UTC timestamp of the committing run |
| `VERI MODE` / `VERIFIED` | Same shape, but only advanced by a full-match `rivet reconcile` (zero mismatches, zero unknowns) |

The progression table is **advisory**: it does not gate `rivet run`, `rivet apply`, or `rivet reconcile`. Consumers are operators and external monitoring.

---

## `rivet completions`

Generate shell completion scripts.

```bash
rivet completions <SHELL>
```

| Shell | Command |
|-------|---------|
| Bash | `rivet completions bash > ~/.local/share/bash-completion/completions/rivet` |
| Zsh | `rivet completions zsh > ~/.zfunc/_rivet` |
| Fish | `rivet completions fish > ~/.config/fish/completions/rivet.fish` |
| PowerShell | `rivet completions powershell > _rivet.ps1` |
| Elvish | `rivet completions elvish > ~/.config/elvish/lib/rivet.elv` |

---

## `rivet schema`

Emit machine-readable schemas for Rivet's data contracts.

```bash
rivet schema config
```

Today `rivet schema config` prints the JSON Schema for the `rivet.yaml` config to stdout. The schema is generated from the running binary's Rust types, so it always matches the config grammar this version accepts. Pipe it to a file and reference it via a `# yaml-language-server: $schema=…` header so VS Code / Neovim's YAML language server highlights invalid keys, suggests enum values, and surfaces required fields as you edit:

```bash
rivet schema config > rivet.schema.json
# then, at the top of rivet.yaml:
# yaml-language-server: $schema=./rivet.schema.json
```

## State backend

By default Rivet keeps all run state (cursors, metrics, manifests, chunk checkpoints, schema drift, run journal, progression) in a SQLite file — `.rivet_state.db` — placed next to the config file. This works for local and single-node deployments.

For **stateless containers / Kubernetes** where the rivet pod is ephemeral or replicated, set `RIVET_STATE_URL` to a PostgreSQL connection string:

```bash
export RIVET_STATE_URL=postgresql://rivet:rivet@localhost:5433/rivet_state
rivet run --config rivet.yaml
```

Rivet creates all state tables automatically on first connect, running the full migration ladder up to the current schema version (the same schema-version sequence as SQLite). No manual DDL required.

A `RIVET_STATE_URL` that is set and is not a `postgres://` or `postgresql://` URL (a typo such as `postgre://`, another engine's URL) is refused by every command that opens the state (`RIVET_STATE_URL_SCHEME_UNSUPPORTED`, exit 1): it is never replaced by the SQLite file. An unset or empty variable selects SQLite.

A run starts by recording itself in the state. If the state does not take that write (a read-only file, directory or filesystem, a role without write access), the run is refused before it exports anything (`RIVET_STATE_NOT_WRITABLE`). SQLite writes `-wal` and `-shm` files beside `.rivet_state.db`, so the directory must be writable as well as the file: on a read-only directory no command can open the state, and each is refused with the same code. If the incremental cursor cannot be stored after the rows and the manifest are written, the run exits non-zero (`RIVET_STATE_CURSOR_NOT_STORED`): the rows are delivered, and the next run delivers them again from the previous cursor.

### Docker Compose (local dev)

`docker-compose.yaml` includes a dedicated `postgres-state` service on port **5433** (separate from the source `postgres` service on port 5432 so data and state never mix):

```bash
docker compose up -d postgres-state
export RIVET_STATE_URL=postgresql://rivet:rivet@localhost:5433/rivet_state
rivet run --config pilot.yaml
```

### Security

- Passwords are **redacted** from all log and error messages, whether written as `user:password@`, as a `password=` query pair (any case, any percent-encoding of the key) or as a keyword/value pair: `postgresql://REDACTED@host/db`.
- A credential rivet reads from an environment variable (an Azure account key or SAS token, an S3 secret key) is masked **by value** as `***` in every log line and error text, wherever the object store's own error puts it (a SAS spelled without `sig=` included). A value shorter than 8 bytes is not masked, so ordinary text is not blanked. `rivet validate` and the `--validate` gate mask the same way in the detail of a failed `manifest read error`, `_SUCCESS read error` or `destination listing error`, in the terminal and in the `--output` file.
- A state URL for a non-loopback host must say how to connect. `?sslmode=require` (or
  `verify-ca` / `verify-full`) negotiates TLS and needs TLS enabled on the state server;
  `?sslmode=disable` connects in plaintext, the operator's choice for a private network, with
  one `WARN` line. A remote URL with neither (or with `prefer` / `allow`, which rivet cannot
  negotiate) is refused `RIVET_STATE_URL_TLS_REQUIRED`, exit 5, before any connection:

```bash
export RIVET_STATE_URL="postgresql://rivet:secret@db.internal/rivet_state?sslmode=require"
# a private network without TLS on the state server:
export RIVET_STATE_URL="postgresql://rivet:secret@10.0.0.5/rivet_state?sslmode=disable"
```

- The `RIVET_STATE_URL` value is **not** embedded in plan artifacts or config files. It is resolved from the environment at runtime.

---

## Environment variables

Every variable rivet reads by a fixed name is listed in [environment.md](environment.md), which is generated from the code.

### Example: verbose logging

```bash
RUST_LOG=debug rivet run -c my_export.yaml
```

### Example: PostgreSQL state backend

```bash
export RIVET_STATE_URL=postgresql://rivet:rivet@localhost:5433/rivet_state
RUST_LOG=info rivet run -c my_export.yaml
```

---

## Exit codes

| Code | Meaning |
|------|---------|
| 0 | All exports succeeded |
| 1 | Usage / config error — config parsing/validation, a bad command, or an export error no other class claims. Fix the input; retrying won't help |
| 2 | Retryable transient failure (connection loss, timeout, throttling), or busy: another live rivet process holds the lease or lock the command needs (`RIVET_STATE_RUN_IN_PROGRESS`, `RIVET_LOAD_TABLE_BUSY`, `RIVET_STATE_LEASE_LOST`), or a warehouse that is overloaded or away: HTTP 429, 502, 503 or 504, or a BigQuery failure Google documents as retryable (`RIVET_LOAD_WAREHOUSE_UNAVAILABLE`) — safe to retry; the retry succeeds once that process ends. Clap argument-parse errors also exit 2 (distinguishable by the usage text and absence of an `Error:` line) |
| 3 | Data-integrity failure (quality gate / reconcile / validate / duplicate-guard) — stop and investigate |
| 4 | Schema drift (`on_schema_drift: fail` tripped) |
| 5 | Protective refusal — rivet stopped on purpose so as not to lose, duplicate or overwrite data (a foreign checkpoint, a newer state DB, a cursor-owner mismatch, ...). Retrying unchanged refuses again; a human decides |
| 6 | Internal — an invariant rivet relies on did not hold; a bug, please report it |

Every coded error and the exit its kind maps to: [errors.md](errors.md).
