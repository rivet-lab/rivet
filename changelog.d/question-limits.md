- **A `statement_timeout_s` you write also stops the questions asked before the read.** The `MIN` and `MAX` of a
  `chunk_column`, the days of a `partition_by` and the search for a `NULL` or a fraction in a key ran without a
  limit in `run`, `plan` and `check`, so over a slow view or a key with no index they held the source for as long
  as it took, whatever the setting said. **Now** each of them stops at the `tuning.statement_timeout_s` of the
  config with `RIVET_SOURCE_STATEMENT_TIMEOUT` and exit 1. A config that leaves the setting out runs as before:
  the defaults of 300 s and, for a lock, of 30 s do not act on these questions. The row count of `--reconcile` still has no limit.
  **What to do:** nothing, unless that stop appears; then index the key, or raise the setting (`0` turns it off).
