- **SQL Server: a planning read stopped by `tuning.statement_timeout_s` now says so, and the next read gets its
  own answer.** The small reads that split a table between the workers of `parallel` with `chunk_by_key` (row count,
  first and last key, range bounds) stop at that budget. On SQL Server the stop was reported as
  `RIVET_SOURCE_QUERY_FAILED`, which does not name the setting, and the next such read on the same connection could
  come back empty with no error. **Now** the code is `RIVET_SOURCE_STATEMENT_TIMEOUT`, as on the other engines, and
  the connection is closed and opened again before it is used. **What to do:** nothing; if the run still stops
  there, raise `tuning.statement_timeout_s`.
