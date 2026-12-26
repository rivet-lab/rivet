- **A continuous CDC run over a silent table now ends, and no longer leads to a false log gap (behaviour change).**
  With `rivet cdc --stream` or `cdc.until_current: false` a MySQL or MongoDB run stayed up over a silent table for
  ever. Its checkpoint stayed at the last change of the captured tables, and changes below the `rollover` stayed in
  memory. After a restart, once the server had dropped the older log, the run stopped with
  `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) although nothing was lost. **Now** the run ends with exit 0 after 60 seconds
  without a change of its tables, writes what it holds and moves the checkpoint to the end of the log it read.
  SQL Server, whose unbounded run already ended at the end of the log, moves the checkpoint there too. PostgreSQL
  was not affected; Oracle has no continuous mode.
  **What to do:** run a continuous export under a supervisor that restarts it after exit 0 as well.
