- **A MongoDB reply that arrives incomplete is retried on a fresh connection, whatever the driver calls it.** Never released
  broken: the MongoDB driver moved from 3.9.1 to 3.10.2 after 0.34.0, and the new one reports a connection closed inside a
  reply as an invalid reply (`document length incorrect`) instead of an I/O error, so a build from `main` ended with
  `RIVET_SOURCE_QUERY_FAILED`, exit 1 and no retry. **Now** an invalid reply counts as a lost connection: the read is tried
  again up to `tuning.max_retries`, and exits 2 when every attempt fails. The driver gives a damaged reply the same type, so
  that one is retried too before it fails. A document that is not valid UTF-8 still fails at once, exit 1. **What to do:**
  nothing.
