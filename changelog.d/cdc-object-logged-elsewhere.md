- **`mode: cdc` over an Oracle view, external table or temporary table, or a MySQL `MERGE`, `FEDERATED`
  or `performance_schema` table, `mysql.general_log`, `mysql.slow_log`, or an `information_schema` view in
  lower case, reported success and never delivered a change.** On Oracle this needed
  ALL COLUMNS logging, which a database-wide setting gives to every name. `check`, `doctor`, `run` and
  `validate` all exited 0. **Now** `check`, `doctor` and `run` refuse such a name before any write with
  `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` (exit 1) and say what the object is and what to capture instead.
  **What to do:** put the table the rows are written to in `table:`, or export the object with
  `mode: full`.
