- **`tuning.statement_timeout_s` and `tuning.lock_timeout_s` hold for the statement that reads the column types too,
  and SQL Server stops a silent query.** A run over a table another session held locked waited until the lock was
  gone, whatever the limit, on PostgreSQL, MySQL and SQL Server. MySQL ran a `query:` with an aggregate once without
  any limit before the read. SQL Server compared the time only when a row arrived, so a query that sent none was never
  stopped; one stopped at its limit is now cancelled on the server too. **Now** each ends at the limit: a lock wait
  with exit 2, a statement with exit 1. `lock_timeout_s` works on MySQL, where it did nothing: it is the session's
  `lock_wait_timeout`, 30 s by default. **What to do:** raise `lock_timeout_s` if your MySQL tables stay under
  `ALTER TABLE` or `LOCK TABLES` for longer than 30 s during a run.
