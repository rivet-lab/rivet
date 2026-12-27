- **A `partition_by` export, or a unit of `rivet apply --pool --split`, read its own decimal as schema drift on PostgreSQL
  and SQL Server.** With `on_schema_drift: fail` and a `numeric(p,s)` / `decimal(p,s)` column the first run stopped with
  `RIVET_RUN_SCHEMA_DRIFT` (exit 4) over an unchanged table, and so did every later one; with `warn` the first run named
  a column `retyped`. In 0.34.0 a SQL Server `datetime2(7)`, `datetimeoffset(7)` or `time(7)` column did the same. The
  modes were `full`, `incremental` and `chunk_by_key`. **Now** the columns are read as the files get them. **What to
  do:** nothing; the columns an earlier version stored are corrected without a stop.
- **Behaviour change: `on_schema_drift` sees a decimal changed in a `chunk_column` export with `partition_by` or
  `--split`.** On PostgreSQL a `numeric(10,2)` made `numeric(12,4)`, and on SQL Server a precision changed at the same
  scale, passed `check` and `run` with exit 0 under `fail`. **Now** both answer `RIVET_RUN_SCHEMA_DRIFT` (exit 4).
  **What to do:** review the change, then set `on_schema_drift: warn` to accept it.
