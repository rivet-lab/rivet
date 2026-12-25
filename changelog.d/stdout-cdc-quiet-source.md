- **`rivet cdc` to stdout reported a log gap on a quiet source when nothing was lost.** Printed to stdout, a
  run kept its `--checkpoint` at the last change it had printed, even after it had read the log to its end.
  Once the server dropped that older log (MySQL binlogs, MongoDB oplog, SQL Server change tables), the next
  run stopped with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) and asked for a re-baseline. Runs that write files
  were not affected on SQL Server, and since this release are not on MySQL and MongoDB. **Now** both outputs
  end a run through the same code: the checkpoint moves to the end of the log read. A run to stdout is also
  refused when the source began to log only a part of each row while it ran, as a run to files already was.
  This holds for the default bounded run; a run with `--stream` has no end to save and can still report the gap.
  **What to do:** nothing.
