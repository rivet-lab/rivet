- **A PostgreSQL export stopped by `tuning.statement_timeout_s` could end without naming the limit.** When the
  server took longer than the limit to start the statement, it stopped it right after that start, and rivet
  reported `RIVET_SOURCE_QUERY_FAILED` with `current transaction is aborted`. **Now** such a run ends with
  `RIVET_SOURCE_STATEMENT_TIMEOUT` and names the limit, as every other run over it does. The exit code is the
  same. **What to do:** nothing.
