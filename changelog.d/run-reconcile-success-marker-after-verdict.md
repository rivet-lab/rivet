- **Behaviour change: a run that does not pass `--reconcile` writes no `_SUCCESS`.** Until now a
  count mismatch (`reconcile MISMATCH`, exit 3) or a count that could not be taken
  (`RIVET_RUN_RECONCILE_UNVERIFIED`) was judged apart from the marker: the failed run left `_SUCCESS`,
  and a first CDC run with `initial: snapshot` released the anchor it had just created (the PostgreSQL
  slot or the checkpoint file) while its `_SUCCESS` counted the snapshot as done, so the next run was
  refused (exit 5, `RIVET_SOURCE_CDC_LOG_GAP` on PostgreSQL, `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`
  elsewhere) and the changes made since the snapshot could not be read from that anchor. **Now** such a run leaves no `_SUCCESS`, an earlier run's in the same prefix included, a CDC
  snapshot is not recorded as done and the next run takes it again, and a first CDC run keeps its
  anchor (see #1346). Batch exports change too: a sensor polling `_SUCCESS` does not fire after a
  failed `--reconcile`; the parts stay, and the manifest is rewritten as `status: failed` (next entry).
  `--reconcile` counts the source after the snapshot was read, so a CDC export run with `--reconcile`
  over a table that is being written does not match, takes the snapshot on every run and never reaches
  the change stream.
  **What to do:** run such a stream without `--reconcile`; the next run takes the snapshot, passes and
  reads the changes from the anchor. A stream an earlier version left after a failed `--reconcile` is
  still refused after the upgrade: re-baseline it by the steps in the `--validate` entry above.
