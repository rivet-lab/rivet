- **A cursor that would stop the second run is refused before the first.** An `incremental` export on a
  MySQL spatial column, a PostgreSQL composite or a PostgreSQL catalog name (`regclass`, `regtype`)
  delivered once and then failed on every run, because the server does not compare such a column with
  the text the cursor holds. **Now** `check`, `plan` and `run` refuse it with
  `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED`. On MySQL, SQL Server and Oracle a type Rivet does not know is
  refused the same way. **What to do:** use another `cursor_column:`.
- **A parallel read by a uuid key no longer stops with an internal error** when the highest key is
  `ffffffff-ffff-ffff-ffff-ffffffffffff`.
- **An Oracle incremental export goes on after a negative INTERVAL cursor** (it stopped with ORA-01867),
  and after a `DATE` or `TIMESTAMP` before year 1 under `cursor_fallback_column` (it stopped with
  ORA-01841).
