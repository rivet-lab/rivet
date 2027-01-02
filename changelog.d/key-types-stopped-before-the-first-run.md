- **A cursor that would stop the second run is refused before the first.** An `incremental` export on a
  MySQL spatial column, a PostgreSQL composite or a PostgreSQL catalog name (`regclass`, `regtype`)
  delivered once and then failed on every run, because the server does not compare such a column with
  the text the cursor holds. **Now** `check`, `plan` and `run` refuse it with
  `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED`. On MySQL, SQL Server and Oracle a type Rivet does not know is
  refused the same way. **What to do:** use another `cursor_column:`.
- **`time_window` over a text column no longer leaves out a day written day or month first.** Such a text
  (`01/12/2026`) sorts below the window whatever day it means, exit 0; seconds since 1970 kept as text do
  too. **Now** the run looks for one and refuses the export with `RIVET_CONFIG_MODE_SETTING_INVALID`:
  over the whole column by a few index seeks when an index starts with it, otherwise in the first 100
  rows of the table, so the table is never read once more. Views and joins are not looked at. One old
  stray such as `01/01/1900` does not stop the run. `chunk_by_days` and `partition_by` over text refuse a
  lowest or highest day without its zeros (`2026-12-5`), whose rows they left out. **What to do:** read
  the column as a date through `query:`.
- **A parallel read by a uuid key no longer stops with an internal error** when the highest key is
  `ffffffff-ffff-ffff-ffff-ffffffffffff`.
- **An Oracle incremental export goes on after a negative INTERVAL cursor** (it stopped with ORA-01867),
  and after a `DATE` or `TIMESTAMP` before year 1 under `cursor_fallback_column` (it stopped with
  ORA-01841).
