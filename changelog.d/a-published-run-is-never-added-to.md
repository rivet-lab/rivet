- **A continued keyset export lost rows when a run was killed between its manifest and the end of its
  record.** For `mode: chunked` with `keyset_incremental: true`, and for MongoDB with `resume: true`, the next
  run went on under the id of the killed run. When `rivet load` had taken that run in between, it skipped the
  id from then on, so the new rows stood in the files, every command exited 0, and the rows never reached the
  warehouse. With `cleanup_source: true` the next run stopped with `RIVET_DEST_COMMITTED_PART_GONE` instead.
  Seen on 0.34.0 with PostgreSQL, MySQL, SQL Server, Oracle and MongoDB. **Now** a run whose success manifest is
  published is over: the next run stores the key it ended at, records it as finished, writes a missing run copy
  and `_SUCCESS`, and reads the new rows under an id of its own. The same holds for a loaded run whose files
  the load removed. With `--validate`, a published run that does not pass is closed too and its rows are read
  again. A change from `parallel: 1` to a higher `parallel` after such a kill is no longer refused. **What to
  do:** if a run of such an export was killed and `rivet load` ran before the next run, compare the row counts
  of the source and the warehouse; where rows are missing, run
  `rivet state reset -c <config> --export <export>`, then `rivet run` and `rivet load`.
