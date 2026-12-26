- **`rivet check` said a MySQL query with a `NULL` literal column was good, and `rivet run` then refused it.**
  Under `mode: full` the run sends the query itself, and `check` asked about the query as a derived table, where
  MySQL stores a literal in a column of another type: `NULL` became binary text and `1` an `INT` instead of the
  `BIGINT` the run delivers. **Now** `check`, `doctor` and `plan` describe the statement the run sends, so
  `SELECT NULL AS g` ends with `RIVET_TYPE_UNSAFE_MAPPING` everywhere, `check --type-report` names the type in the
  file, and a first run with `on_schema_drift: fail` over a query with a number literal no longer stops with a
  drift that did not happen. A chunked, incremental or time-window run reads a derived table and is unchanged.
  **What to do:** nothing; a `NULL` column needs a `columns:` entry, as the run already said.
