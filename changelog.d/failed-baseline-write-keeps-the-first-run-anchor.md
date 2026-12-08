- **Behaviour change: a first CDC run that committed baseline parts keeps its anchor when the run fails.**
  A first run with `initial: snapshot` whose snapshot wrote its parts and then could not write `manifest.json` or
  `_SUCCESS` (`RIVET_DEST_MANIFEST_NOT_WRITTEN`) released the anchor it had just created (the PostgreSQL slot or the
  checkpoint file). The next run anchored anew and exited 0, and a row deleted at the source in between stayed in the
  destination with no delete (see #1353). **Now** a baseline that committed a part keeps the anchor, whatever failed
  after it, so the next run delivers the delete (it takes the table again when its baseline was not recorded; a baseline that finished and was recorded is not taken again). A first run that failed before it committed
  any part releases the anchor as before. The stop now prints `RIVET_SOURCE_CDC_ANCHOR_KEPT` (a warning, the exit code is
  unchanged) naming the slot or the checkpoint and the command that releases it. **What to do:** a kept PostgreSQL slot
  holds WAL on the source until a run succeeds; if you abandon the export, run `SELECT pg_drop_replication_slot('<slot>')`
  on the source (the slot is the `cdc.slot` of the export). On MySQL, SQL Server, MongoDB and Oracle the anchor is the
  `cdc.checkpoint` file: delete it. If the baseline had finished and was recorded before the stop, the warning says so: a run after the release is refused (exit 5) until the stream is re-baselined by the steps the warning prints. Otherwise the next run takes the table again from a new anchor. A stream an earlier version released this way and then ran again has lost those
  deletes: re-baseline it by the steps in the `--validate` entry below.
