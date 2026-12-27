- **`rivet doctor` said good over an export that PostgreSQL or MySQL refuses to read, and `rivet plan` named
  `RIVET_PLAN_SOURCE_UNREADABLE`.** A misspelled `query:` or an unknown column on both, and on PostgreSQL a table the
  login has no `SELECT` on. **Now** both end with `RIVET_SOURCE_QUERY_FAILED` and exit 1, as `rivet check` and
  `rivet run` do, and as SQL Server and Oracle already did. **What to do:** correct the query, or grant the right the
  message names; a script that matches the old code of `rivet plan` must expect the new one.
- **PostgreSQL: a parallel `keyset_incremental` export on a key rivet cannot read ahead (a `real` one) passed
  `rivet check`, `rivet doctor` and `rivet plan`, and `rivet run` refused it.** **Now** all four end with
  `RIVET_SOURCE_PROBE_UNREADABLE`, exit 5. **What to do:** remove `parallel:` from the export, or page on another key.
- **`columns_from: grants` with a `query:` that reads a column the account may not `SELECT`, on PostgreSQL and MySQL:
  `rivet check` named `RIVET_SOURCE_QUERY_FAILED`, `rivet run` `RIVET_SOURCE_COLUMNS_UNREADABLE`.** **Now** `check`,
  `doctor` and `plan` name the code of the run, exit 1. **What to do:** grant the column, or leave it out of the query.
- **MySQL: `rivet check --strict` refused a readable `query:` under `columns_from: grants` that `rivet run --strict`
  delivers.** **Now** it passes, and `rivet check` no longer warns that the type report failed.
