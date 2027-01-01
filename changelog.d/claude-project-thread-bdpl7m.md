- **A column added, renamed or retyped while a run read its table was loaded without its values, at
  exit 0.** A run recorded the columns of its first page only. `rivet load` created the warehouse
  table from that record: a column that came later stayed NULL or was missing, and a number that
  outgrew its old type was loaded as another number (`9999999117` as `1410064525`). With
  `cleanup_source: true` the files that held the right values were removed too. Since the first
  version with `keyset_incremental:` and `chunked` exports; PostgreSQL, MySQL, SQL Server and Oracle.
  **Now** every page and chunk tells the columns it read and the run records what they hold together,
  under the same type policy and `on_schema_drift` as a change between two runs. A column read as
  two types that no one table can hold stops the run with `RIVET_RUN_COLUMN_TYPE_CHANGED` (exit 4).
  A column that only an older run waiting for the same load has is loaded from it. **What to do:**
  nothing for new runs. For files an older version staged and has not loaded yet, run the export once
  more before `rivet load`; where values are already missing, export the table again in full.
