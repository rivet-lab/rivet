- **Behaviour change: `run --validate` writes `_SUCCESS` only after the verification passes.** Until
  now the marker was written before the verdict and stayed after a failed one, so a CDC table whose
  initial snapshot failed `--validate` counted as snapshotted: later runs skipped it and exited 0, and
  a first run left that way was refused (`RIVET_SOURCE_CDC_LOG_GAP`,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`). **Now** a run that does not pass leaves no `_SUCCESS`, an
  earlier run's in the same prefix included, and the next run takes the snapshot again. A process that
  dies during the verification leaves none either, `--resume` no longer refuses such a prefix as
  complete (a range-chunked export then has nothing to resume and says to run without it), and a sensor polling `_SUCCESS` sees it only after the verification, which re-reads the
  parts. The failed run's parts and `success` manifests stay, and `rivet load` reads manifests, not
  `_SUCCESS`. A CDC export whose `--validate` fails on every run takes the snapshot every time and
  never reaches the change stream.
  A first CDC run that fails `--validate` this way keeps the anchor it created (the PostgreSQL slot, which holds WAL until a
  run succeeds or you drop it, or the checkpoint file), so a row deleted at the source before the retry is delivered as a delete.
  **What to do:** fix what the verdict names. What an earlier
  version left after a failed snapshot stays: move every file out of `<destination>/snapshot`
  (`<destination>/<table>/snapshot` with a `tables:` list), its `_SUCCESS` included, and run again.
  Rows `rivet load` already took from those files stay in `<table>__changes`; where the failed snapshot was
  the export's first run, a row deleted at the source since then has no delete event there.
- **`RIVET_SOURCE_CDC_LOG_GAP` no longer says a prior run completed the snapshot.** For a missing
  PostgreSQL slot the refusal says the export's snapshot is on record.
