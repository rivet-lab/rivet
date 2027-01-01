# Recovery and Resume

Rivet stores export progress in a SQLite state file (`.rivet_state.db`) located
next to the config file. This guide covers how to inspect, resume, and reset
export state correctly.

---

## State file location

The state file is always created next to the config file:

```
./rivet.yaml          ← config
./.rivet_state.db     ← state (created automatically on first run)
```

To use a different location, point `--config` at the desired directory.

---

## Export modes and state

| Mode | What is stored | Resume behaviour |
|---|---|---|
| `full` | Completed file list (manifest) | No resume needed — re-run starts a fresh export |
| `incremental` | Last cursor value | Re-run starts from where it left off |
| `chunked` | Per-chunk completion status | `--resume` continues from the last completed chunk |
| `time_window` | Nothing — no cursor is stored | Each re-run re-evaluates the rolling window from `NOW()`; windows overlap by design |
| `cdc` | Log position (PostgreSQL slot / MySQL binlog checkpoint / SQL Server LSN / MongoDB resume token) | Resumes streaming from the last committed change position |

---

## `--resume` for chunked exports

`--resume` is only meaningful for `chunked` mode **with `chunk_checkpoint: true`**
(not the default — set it so progress is recorded per chunk). It requires an
in-progress (not yet completed) checkpoint run in the state file. On a
`full`/`incremental` export `--resume` has no effect and warns.

### Resume an interrupted export

```bash
# Start the export
rivet run --config rivet.yaml --export big_table

# If it was interrupted, resume it
rivet run --config rivet.yaml --export big_table --resume
```

### What happens if no checkpoint exists

If `--resume` is called without a prior in-progress run, Rivet exits non-zero
with a clear message:

```
error: --resume requires an in-progress chunked export in state;
       run without --resume to start a fresh export.
```

**Do not use `--resume` to start a fresh export.** It is only for continuing
interrupted runs.

### What happens after a completed export

After a chunked export completes normally, `--resume` also exits non-zero:

```
error: --resume found a completed export (not in-progress);
       use `rivet run` (without --resume) to start a new run.
```

This prevents accidentally treating a completed export as resumable.

### `--resume` on `full` or `incremental` mode

A `full` or `incremental` export keeps no checkpoint, so `--resume` continues
no interrupted run; a plan validation warning says so
(`[resume-no-checkpoint]`). What `--resume` does over the prefix a finished run
left follows the prefix verdict (ADR-0041): a finished `full` export is skipped
by `apply --resume` and refused by `run --resume` (`RIVET_DEST_ALREADY_COMPLETE`,
`--force` goes on); an `incremental` export delivers the rows past its cursor.
When a delivered part is gone, a `full` export is refused
with `RIVET_DEST_COMMITTED_PART_GONE` and an `incremental` one reads the rows
of its run again ([below](#a-delivered-file-was-removed)). A `mode: chunked` export without
`chunk_checkpoint` is refused (`RIVET_CLI_OPTION_UNSUPPORTED`, exit 1).

### A delivered file was removed

When a delivered file is gone from the destination,
`rivet run --resume` (or `rivet apply --resume`) reads the rows it held again and
writes them under a new file name. It replaces the whole unit the file belongs to:

| Export | What is read again |
|---|---|
| range `chunked` with `chunk_checkpoint: true` | the chunk |
| `chunk_by_key` read by one worker, MongoDB with `page_size` | the page |
| `incremental`; `chunk_by_key` with `parallel` above 1 | every row that run delivered |

- The rows come from the source as it is **now**: a row deleted since is absent, and
  a row changed since has its new values. The output names the run, the files, the
  range and the number of rows before and after.
- Other files of the same unit move to `_quarantine/<run_id>/`, and the manifest of
  that run names the new ones. A cursor export then goes on with its new rows.
- A run `rivet load` has already loaded is not loaded a second time, and a cursor
  export does not read its files again, whoever removed them (`cleanup_source: true` too).
- It is refused with `RIVET_DEST_COMMITTED_PART_GONE`, and nothing is written, where
  no record tells the rows: `mode: full` and `time_window`, a
  `chunked` export whose manifest is gone too, and a run whose format, compression
  or columns are not the ones of the export now.
- **Earlier** runs of a cursor export (`incremental`, `keyset_incremental`, MongoDB
  `resume: true`) are looked at too, back to the last run that read from the first key,
  also where a run is gone whole with its manifest. So do not take files of such an
  export away yourself, and set no bucket lifecycle rule on them, while it always runs
  with `--resume`: each run would deliver those rows again. Run it without `--resume`
  and use `--resume` after a crash or a loss. Only the destination the export writes to
  now is looked at: with `{date}` in the path, not the folders of other days.
- The `quality:` rules are checked over the delivery with the rows read again, and so is
  `--reconcile` where the run ends with them. Where it does not pass, the run fails with
  the code of that check and nothing read again is kept.

---

## Inspecting state

```bash
rivet state show --config rivet.yaml
```

This shows the current cursor value for each incremental export. For chunk
completion status use `rivet state chunks --config rivet.yaml --export big_table`,
and for per-run history (rows, bytes, duration, peak RSS) use
`rivet metrics --config rivet.yaml`.

---

## Resetting state

### Reset cursor for incremental exports

```bash
rivet state reset --config rivet.yaml --export incremental_export
```

The next run will re-export all rows from the beginning.

### Reset chunk state for chunked exports

```bash
rivet state reset-chunks --config rivet.yaml --export big_table
```

After reset, the next `rivet run` (without `--resume`) starts fresh from
chunk 0.

**Important:** After `reset-chunks`, do not use `--resume` — there is no
checkpoint to resume from.

---

## Common operator mistakes

### Mistake 1: Using `--resume` after reset

```bash
rivet state reset-chunks --config rivet.yaml --export big_table
rivet run --config rivet.yaml --export big_table --resume  # WRONG
```

Fix: omit `--resume` after a reset.

```bash
rivet run --config rivet.yaml --export big_table  # correct
```

### Mistake 2: Using `--resume` to start a fresh chunked export

```bash
# First run ever — no state exists
rivet run --config rivet.yaml --export big_table --resume  # WRONG
```

Fix: do not use `--resume` on the first run.

### Mistake 3: Pointing to a different config file for resume

The state file is tied to its config directory. If you copy the config to a new
location, the state file is not copied with it — the resumed export starts fresh.

---

## Crash recovery

If the process is killed mid-export:

- **Incremental** — the cursor is committed **once per run**, after the run's
  manifest is durable. A crash mid-export leaves the cursor at the previous
  run's value, so re-running re-exports the whole window — into **new,
  uniquely-timestamped part files** (names embed a per-run millisecond stamp).
  The next run first removes the files of the dead run that no published manifest
  names, because it reads their rows again. A crash after the manifest is
  published and before the cursor is stored keeps the files, and the next run
  delivers the same rows once more (load by key, see
  [semantics.md](../semantics.md)).

- **Chunked** — each chunk is committed to state only after it writes
  successfully. A crash mid-chunk means that chunk is retried on `--resume`; a file
  the crashed run wrote for it is moved to `_quarantine/<run_id>/`.
  Completed chunks are not re-exported. This holds for both the **sequential**
  checkpoint loop (`parallel: 1`) and the **parallel** worker pool
  (`parallel: N` with `chunk_checkpoint: true`); when one parallel worker
  panics, `reset_stale_running_chunk_tasks` resets every `running` task back
  to `pending` on resume so no work is lost. Coverage: `live_chunked_recovery`
  C1–C4 (see [reliability-matrix.md § Failure-mode coverage](../reliability-matrix.md#failure-mode-coverage)).

- **Full** — full exports have no cursor. Re-running after a crash starts from
  the beginning and writes new, uniquely-timestamped part files; the files of the
  dead run that no published manifest names are removed first.

---

## See also

- [CLI reference — `rivet state`](../reference/cli.md)
- [Chunked mode](../modes/chunked.md)
- [Incremental mode](../modes/incremental.md)
