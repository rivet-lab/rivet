- **`rivet apply <config> --resume --force` skipped an export that had finished.** The help says `--force`
  runs it. **Now** it runs beside the complete export, as `rivet run --resume --force` does.
  **What to do:** nothing; leave `--force` out to keep skipping what is finished.
- **Behaviour change: a chunked, keyset or paged run that loses its source after a file ends with exit 2, not 3.**
  A run on one worker said `RIVET_RUN_RETRY_WOULD_DUPLICATE` although rivet knows which chunk or page is
  missing; the same run with `parallel` said what had happened. **Now** every such run ends with the error of
  the source, `RIVET_SOURCE_CONNECT_FAILED` (exit 2) for a lost connection. An export read as one query
  (`full`, `incremental`, `time_window`) delivers its files after the read, so it ended with exit 2 before too.
  **What to do:** a scheduler that retries exit 2 now retries these runs; use `chunk_checkpoint: true` and
  `--resume` to read only what is missing.
- **A parallel chunked run asked for its key range once.** One dropped connection at that question ended the
  run although `max_retries` was left. **Now** the question has the retries of a chunk. **What to do:** nothing.
- **Behaviour change: `error_class` in the state names the real kind of a failure.** It was taken from words of
  the message, so a missing table named `deadlock_log` was filed as a deadlock, and most failures of chunked
  runs had no class or `parallel_checkpoint`. **Now** it comes from the error number of the database or the
  code of rivet, on every engine, and `parallel_checkpoint` is gone. **What to do:** change a query of
  `export_metrics` that looks for `parallel_checkpoint`.
- **The journal of a failed run did not name what failed.** Only a sequential checkpointed run recorded the
  failed chunk. **Now** every chunked, keyset and paged run does, and a chunk is listed as completed only when
  it was. **What to do:** nothing.
- **Temp files of a killed run stayed in `TMPDIR`.** **Now** the next rivet run on the machine removes them,
  and leaves those of a live run alone. Files left by an older release (`.tmp` and six letters) are not
  removed. **What to do:** delete those once by hand.
- **A resumed run was recorded as two successful runs in `run_status`.** **Now** it is one.
  **What to do:** nothing.
- **Behaviour change: the files of a failed run are removed by the next run.** A run that failed after it wrote
  files left them for good, because its own manifest (status `failed`) named them: a reader of `*.parquet` saw
  those rows twice, while `manifest.json` was right. **Now** the next run that reads the same rows again
  (`full`, `incremental`, `chunked`) removes them first, as it already did for a killed run. A `time_window`
  run does so for a failed or killed run of the same UTC day, because both read one window; on a later day the
  window has moved on and the files stay. The files of a successful run and those `--resume` goes on with stay.
  A `cdc` run removes nothing: read its files by key, operation and position, as `rivet load` does.
  The start of a run that removes them no longer warns that it adds to those files.
  **What to do:** copy the files of a failed run away before the next run if you want to look at them.
