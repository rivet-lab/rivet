- **An incremental export went on from the old position after its source table was dropped and created again.**
  When the new rows reached past the stored cursor, a run delivered only those, skipped the rows
  below it and ended with exit 0. **Now** the stored progress names each table the query reads by
  the number the source's catalog gives it, on PostgreSQL, SQL Server and Oracle: `run`, `check` and
  `plan` of an `incremental` or `keyset_incremental` export stop with
  `RIVET_STATE_CURSOR_STREAM_MISMATCH`, and an interrupted chunked or keyset run with
  `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5), whose text names the table and the command that abandons the run. **What to
  do:** `rivet state accept -c <config> --export <name>` takes the new table and goes on from the
  cursor (rows below it are not delivered); `rivet state reset` starts over with a full pass, whose
  load replaces the warehouse rows that have the same key and leaves the ones the new table no
  longer holds. An export over a table that is rebuilt every night stops after each rebuild: run
  `rivet state accept` at the end of the rebuild job, or rebuild with `TRUNCATE` and `INSERT`. Not
  noticed: a table behind a view, and any table on MySQL. The first run after the upgrade records
  the number.
