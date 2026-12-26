- **Behaviour change: under `on_schema_drift: fail`, `rivet check`, `rivet doctor` and `rivet plan` refuse a table changed since the last run, as `rivet run` does.**
  They passed over a column added, dropped or retyped, and `run` then stopped with `RIVET_RUN_SCHEMA_DRIFT` (exit 4),
  in most modes after it had read the table and written its files. **Now** all four compare the columns before a row is
  read, for batch exports and for `mode: cdc`, and a refused run leaves no new file. A run with no new rows is compared
  too; on PostgreSQL and MySQL it used to pass. **What to do:** review the columns the message counts, then set
  `on_schema_drift: warn` to accept them.
- **Behaviour change: `on_schema_drift: fail` refuses when the stored columns cannot be read.** `run` logged
  `schema tracking error` and exported a changed table with exit 0. **Now** `check`, `doctor`, `plan` and `run` answer
  `RIVET_STATE_RECORD_UNREADABLE` (exit 1). A batch export under `warn` or `continue` goes on as before. **What to do:**
  restore the state database from its backup, or for a batch export set `warn` for one run to record the columns anew.
- **SQL Server: `rivet load` keeps the digits of a decimal that a `query:` reads through a join or an expression.**
  The warehouse column was made as `decimal(38,0)`, so ClickHouse stored 1.25 as 1 at exit 0; the Parquet files held the
  right values. A `datetime2(7)` read the same way landed at microseconds. **Now** rivet asks the server for the type of
  each column of the statement. **What to do:** run and load a `full` or `chunked` export once, which replaces the table.
  An `incremental` export stops before it writes to the old table (`RIVET_LOAD_TARGET_OBJECT_CONFLICT`, or
  `RIVET_LOAD_COLUMN_UNIT_CHANGED` for the time column): drop the table and its `__changes` log, then `rivet state reset`,
  `rivet run` and `rivet load`, since the digits already lost come back only from the source.
- **SQL Server: such a `query:` no longer reads its own decimals and 100 ns times as schema drift.**
  Under `on_schema_drift: fail` the first run already stopped with `RIVET_RUN_SCHEMA_DRIFT`. `rivet check --type-report`
  now shows the type the files get, and a decimal column whose first batch is all NULL is written with its declared
  scale; it was `decimal(38,0)`. **What to do:** nothing, or accept the change once with `on_schema_drift: warn` where
  the message names such a column after the upgrade.
- **Behaviour change: `rivet check`, `rivet doctor` and `rivet plan` refuse a `columns:` key spelled in another case than its column.**
  `run` stopped with `RIVET_CONFIG_COLUMN_OVERRIDE_CASE` and the others said good; on Oracle `plan` named another code.
  **Now** all four give that code (exit 1) before a row is read. **What to do:** spell the key as the message does.
- **A table dropped since the last run has one code in every command.** After an incremental run that stored a cursor,
  `check`, `doctor` and `plan` answered `RIVET_SOURCE_QUERY_FAILED` where `run` answers `RIVET_SOURCE_TABLE_NOT_FOUND`.
  Over a dropped MongoDB collection `doctor` passed and `plan` answered `RIVET_PLAN_SOURCE_UNREADABLE`. **Now** each gives
  the code of `run` (exit 1). **What to do:** nothing, or change a script that matches the old code.
