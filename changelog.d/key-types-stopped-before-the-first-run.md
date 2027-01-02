- **A cursor that would stop the second run is refused before the first.** An `incremental` export on a
  MySQL spatial column, a PostgreSQL composite or a PostgreSQL catalog name (`regclass`, `regtype`)
  delivered once and then failed on every run, because the server does not compare such a column with
  the text the cursor holds. **Now** `check`, `plan` and `run` refuse it with
  `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED`. On MySQL, SQL Server and Oracle a type Rivet does not know is
  refused the same way. **What to do:** use another `cursor_column:`.
- **`time_window` over a text column tells when a day may be left out.** A day written day or month first
  (`01/12/2026`) sorts below the window whatever day it means, and the run left it out with exit 0;
  seconds since 1970 kept as text too. **Now** the run looks for one by a few seeks where an index starts
  with the column and the query reads every row of the table, and refuses the export with
  `RIVET_CONFIG_MODE_SETTING_INVALID`. Anywhere else it does not look, since that would read the table once
  more, and `rivet check` warns that the days were not checked. One old stray such as `01/01/1900` does not stop it.
  `chunk_by_days` and `partition_by` over text refuse a lowest or highest day without its zeros
  (`2026-12-5`), whose rows they left out. **What to do:** read the column as a date through `query:`.
- **A parallel read by a uuid key no longer stops with an internal error** when the highest key is
  `ffffffff-ffff-ffff-ffff-ffffffffffff`.
- **An Oracle incremental export goes on after a negative INTERVAL cursor** (it stopped with ORA-01867),
  and after a `DATE` or `TIMESTAMP` before year 1 under `cursor_fallback_column` (it stopped with
  ORA-01841).
