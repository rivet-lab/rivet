- **An incremental export lost rows when its query made the cursor NULL.** A `cursor_column` that is NOT NULL in its
  table can be NULL in the export's query: the side of a `LEFT JOIN` with no match, a `UNION` branch that selects NULL,
  a total row of `ROLLUP`, a subquery that finds nothing. PostgreSQL, SQL Server and Oracle do not say so, or say NOT
  NULL, and a row whose cursor was NULL after the first run was never exported, exit 0. 0.35.0 does this. **Now** each
  `check`, `doctor`, `plan` and `run` looks for such a row when the catalog does not prove there is none, and stops with
  `RIVET_PLAN_CURSOR_NULLABLE` (exit 5) when it finds one. A plain table, or a query that only filters and sorts one, is
  not read for this. **What to do:** when an export stops, set `incremental_cursor_mode: coalesce` with a NOT NULL
  `cursor_fallback_column:` and run `rivet state reset -c <config> --export <name>` once, or use a cursor column that the
  query never makes NULL.
