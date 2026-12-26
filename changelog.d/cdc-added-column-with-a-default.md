- **A column added with a default reaches the rows that were there before (behaviour change).** `ALTER TABLE ...
  ADD COLUMN x int DEFAULT 7` gives every row a value, and PostgreSQL, MySQL and Oracle log no change for it. A CDC
  stream went on, exit 0, and every row not changed since stayed NULL in the destination while the source held 7.
  **Now** the run reads that value from the source's catalog, `rivet load` gives it to the ClickHouse column, and the
  manifest names it in `filled_columns` for other readers. MySQL needs `GRANT PROCESS`, Oracle `GRANT SELECT ON
  sys.ecol$` for that read. Where every row has a value of its own (`random()`, identity, `serial`, generated), where the
  login may not read the value, and for a load into BigQuery or Snowflake, `run`, `check` and `doctor` stop with
  `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED` (exit 5). A nullable column without a default passes as before; so does
  MongoDB, and SQL Server already stopped at every added column. **What to do:** give the CDC login the grant above.
  After a stop, re-baseline the stream, or run `rivet state accept -c <config> --export <name>` to go on with NULL in
  those rows. A column added this way before the upgrade is not noticed if a run has read it since: re-baseline the
  stream to fill it.
