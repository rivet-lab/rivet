- **Behaviour change: a MySQL table that was dropped and created again is another table.** An incremental export
  went on from the old cursor over a new table of the same name, left out its rows below the cursor and ended
  with exit 0; an interrupted chunked run finished over two tables. PostgreSQL, SQL Server and Oracle already
  refused it by the table's number, which MySQL does not have. **Now** rivet keeps the time the table was last
  altered and, when it moved, reads in the binary log what was done: an `ALTER TABLE`, an index, `OPTIMIZE
  TABLE` and the swap of gh-ost or pt-online-schema-change go on, a `DROP` with a `CREATE` or another swap is
  refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`, or `RIVET_STATE_RUN_SHAPE_CHANGED` for an interrupted run).
  For an incremental or chunked export a table swapped in by hand under the name such a tool gives its copy
  (`_t_new`, `_t_gho`) is another table too. A CDC stream still takes it for the tool's swap, as in 0.35.0: it goes
  on with exit 0 and does not deliver the rows the new table already held.
  A table that was not altered costs no read of the log, and the tables altered since the last run share one. Two
  tables with the same columns made in the same second are not told apart if they swap names, as in 0.35.0.
  A joined table counts as the exported one does, and the cut-over of a tool that names its copy another way is
  such a swap. A login that may not read the log goes on as before and is warned. **What to do:** give the login
  `REPLICATION CLIENT` and `REPLICATION SLAVE` to have it told; after a stop, `rivet state accept` keeps the
  cursor and `rivet state reset` reads the new table whole.
- **Behaviour change: a MySQL CDC stream stops when its table was changed with the log turned off.** A table
  altered or created again under `sql_log_bin = 0` leaves no statement in the binary log, so the stream went on
  and the rows of the old table stayed in the destination, exit 0. **Now** the run is refused with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5). `OPTIMIZE NO_WRITE_TO_BINLOG TABLE` (`mysqlcheck -o --skip-write-binlog`)
  stops it too. Not told: a table created again that way when a logged `ALTER TABLE` of it follows before the next
  run. **What to do:** if the table was only altered, `rivet state accept`
  and the stream goes on; otherwise re-baseline as the message says.
