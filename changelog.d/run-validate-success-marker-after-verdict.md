- **Behaviour change: `run --validate` writes `_SUCCESS` only after the verification passes.** Until
  now the marker was written before the verdict and stayed after a failed one, so a CDC table whose
  initial snapshot failed `--validate` counted as snapshotted: later runs skipped it and exited 0, and
  a first run left that way was refused (`RIVET_SOURCE_CDC_LOG_GAP`,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`). **Now** a run that does not pass leaves no `_SUCCESS`, an
  earlier run's in the same prefix included, and the next run takes the snapshot again. A process that
  dies during the verification leaves none either, and a sensor polling `_SUCCESS` sees it only
  after the verification, which re-reads the parts. The failed run's parts and `success` manifests
  stay, and `rivet load` reads manifests, not `_SUCCESS`. A CDC export whose `--validate` fails on
  every run takes the snapshot every time and never reaches the change stream.
  A first CDC run that fails `--validate` this way keeps the anchor it created (the PostgreSQL slot, which holds WAL until a
  run succeeds or you drop it, or the checkpoint file), so a row deleted at the source before the retry is delivered as a delete.
  This gate is `--validate`'s alone: a `--reconcile` count mismatch is judged after `_SUCCESS` is
  written, so a CDC snapshot leg that fails it still leaves the marker, and a first run still releases
  its anchor; this change does not touch that path.
  **`--resume` after a failed `--validate`** is no longer refused as complete
  (`RIVET_DEST_ALREADY_COMPLETE` needs `_SUCCESS`). `--resume` acts only on a range-chunked export
  with `chunk_checkpoint: true`: that one has nothing to resume and stops
  (`RIVET_CLI_OPTION_UNSUPPORTED`, run without `--resume`). On any other export, a keyset one with
  `chunk_checkpoint: true` included (sequential or parallel), it has no effect (the run warns so):
  it runs as a plain run, beside the failed run's parts, and, without `--validate`, exits 0 and
  writes `_SUCCESS` with nothing verified, in a prefix that then holds both runs' parts and `success`
  manifests while `manifest.json` describes only the new run, as a plain re-run after a failed
  verdict already did.
  **What to do:** fix what the verdict names. A CDC table whose snapshot an earlier version left after
  a failed `--validate` stays as it is, and moving the snapshot's files out is not enough: 0.31.x and
  earlier exited 0 there and recorded the snapshot as done in the state DB, so the next run delivers
  only changes. For each such stream: "Re-baseline the stream in one run: delete the checkpoint file
  if there is one; move every file out of the export's destination (for a `tables:` export, every
  table's directory under it): the parts there still hold rows the source may no longer have, and each
  table's snapshot/_SUCCESS marker goes with them; delete the export's `cdc_snapshot` rows (one per
  table) from the state DB; give the export `cdc.initial: snapshot` if it has none; and if a warehouse
  load consumes this stream, truncate its `<table>__changes` table before the next load. That run
  anchors FIRST and re-reads every table after, so nothing falls between the two. A separate
  `mode: full` export does not re-baseline the stream." The rows are
  `DELETE FROM cdc_snapshot WHERE export_name = '<export>';` in the state DB (`.rivet_state.db` beside
  the config, unless `RIVET_STATE_URL` names another).
- **`RIVET_SOURCE_CDC_LOG_GAP` no longer says a prior run completed the snapshot.** For a missing
  PostgreSQL slot the refusal says the export's snapshot is on record.
