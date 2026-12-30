- **`rivet load` could leave rows out of a second ClickHouse server, exit 0.** The state database recorded
  a load under `database.table` without the server, so a run loaded into one server counted as loaded into
  every other. After `load.url` was changed to a server that held an older copy of the table, and when one
  state fed two servers, an `incremental`, `keyset_incremental` or CDC load delivered only the runs no
  server had, and `rivet state loads` could not tell the two apart. A table of the same name that rivet
  had never written on the second server was overwritten. This held in every release with `rivet load`.
  **Now** each load is recorded with its server (the host and port of `load.url`, or the Snowflake
  account), a second server without the table gets every run whose files are still staged, and one that
  holds the table with no load on record is refused with `RIVET_LOAD_TARGET_NOT_RIVETS` (exit 5).
  `rivet state loads` has a `server` column, and `rivet state move-target` tells the ledger that a server
  has a new address. **What to do:** with one server, nothing: the first load that delivers a run after the
  upgrade writes its server into the older records of that table. If you change `load.url` to another
  address of the same server, the next load is refused once; run the `rivet state move-target` line it
  prints. If one state has fed two servers, load into the one that has every row first; the other is then
  refused, and dropping its table there lets the next load deliver every run that is still staged. The state
  schema moves to v42, so rivet 0.34.0 and older no longer open the state; the copy the upgrade writes
  is described in docs/reference/state.md.
