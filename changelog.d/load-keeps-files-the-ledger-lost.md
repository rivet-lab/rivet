- **`rivet load` with `cleanup_source: true` could lose the first load of a table.** The staged files were
  deleted before the state database recorded their runs as loaded. When that record was then lost (the state
  database was locked or unreachable, or the process was killed in between), the next load refused the table as
  one rivet had no record of, and following its advice, drop the table and load again, delivered only the newer
  runs of an incremental, `keyset_incremental` or CDC export, exit 0. **Now** the files are deleted only after
  the runs are recorded as loaded. If the record cannot be written, the load says so, keeps the files, and the
  next load delivers those runs again. The refusal (`RIVET_LOAD_TARGET_NOT_RIVETS`, exit 5) now says that an
  earlier rivet load into the table started writing and is not recorded as finished. **What to do:** nothing,
  unless a table was refused this way under an earlier version with `cleanup_source: true`: then keep the table
  until you have checked that the staged files of its first load are still there, and export again if they are not.
