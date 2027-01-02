- **An `incremental` or `keyset_incremental` export kept the values of another column in the rows delivered before, after
  two columns of its table exchanged their names, or one was dropped and added again, at once or some runs later.** Exit 0 on PostgreSQL, MySQL,
  SQL Server and Oracle (0.35.0 does it too). **Now** `run`, `check` and `plan` stop with `RIVET_RUN_COLUMN_REPLACED`
  (exit 4) before a row is read. **What to do:** `rivet state reset` and a run to read the whole table again, or `rivet
  state accept` when the older rows are right as they are. On MySQL and Oracle a column moved to another place stops
  the run once too.
- **A column renamed between two runs of such an export was NULL in every row delivered before.** **Now** on PostgreSQL
  and SQL Server the manifest names the rename and `rivet load` renames the column in ClickHouse and BigQuery; a load
  into Snowflake or Iceberg stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5). On MySQL and Oracle the run warns
  with both names. **What to do:** after a stop or a warning, `rivet state reset`, a run and a load.
- **A column added with a `DEFAULT` was NULL in every row delivered before.** **Now** the manifest gives the value the
  older rows have and a load into ClickHouse shows it in them; other warehouses leave NULL with a warning. **What to
  do:** on MySQL, Oracle and SQL Server give the login the right to read that value, see `docs/modes/incremental.md`;
  without it the run warns and leaves NULL.
