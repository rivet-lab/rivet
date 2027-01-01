- **An incremental export lost rows when its query made the cursor NULL.** A `cursor_column` that is NOT NULL in its
  table can be NULL in the export's query: the side of a `LEFT JOIN` with no match, a `UNION` branch that selects NULL,
  a total row of `ROLLUP`, a subquery that finds nothing. PostgreSQL, SQL Server and Oracle do not say so, or say NOT
  NULL, and a row whose cursor was NULL after the first run was never exported, exit 0. 0.35.0 does this. **Now** each
  `check`, `doctor`, `plan` and `run` looks for such a row when the catalog does not prove there is none, and stops with
  `RIVET_PLAN_CURSOR_NULLABLE` (exit 5) while there is one. It stops in three cases where 0.35.0 lost nothing too: the
  NULL rows were there before the first run, which delivered them; the NULL is filled in later, such as an order that is
  paid later; the row is deleted later. In the last two the export goes on by itself once the NULL is gone. A plain
  table, or a query that only filters and sorts one, is not read for this; any other query is read until the first NULL,
  within `statement_timeout_s`, which takes seconds on a large grouped join. **What to do** when an export stops: to
  leave such rows out while they have no cursor, read `SELECT * FROM (<query>) q WHERE <cursor> IS NOT NULL` and run
  `rivet state accept -c <config> --export <name>` once; to deliver them, set `incremental_cursor_mode: coalesce` with a
  NOT NULL `cursor_fallback_column:` that grows together with the cursor and run `rivet state reset -c <config> --export
  <name>` once, which delivers every row again.
- **`incremental_cursor_mode: coalesce` lost a row that is NULL in both columns.** With a nullable
  `cursor_fallback_column` a row inserted after the first run with NULL in the cursor and in the fallback was never
  exported, exit 0. 0.35.0 does this on PostgreSQL, MySQL, SQL Server and Oracle. **Now** the export stops with
  `RIVET_PLAN_CURSOR_NULLABLE` while there is such a row. It stops also in the three cases where 0.35.0 lost nothing:
  the row was there before the first run, is filled in later, or is deleted later; in the last two the export goes on by
  itself once the NULL is gone. **What to do:** use a fallback column that is NOT NULL, or leave the rows out with
  `WHERE COALESCE(<cursor>, <fallback>) IS NOT NULL` as above.
