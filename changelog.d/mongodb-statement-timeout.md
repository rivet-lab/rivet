- **Behaviour change: `tuning.statement_timeout_s` now acts on MongoDB.** The setting was accepted and ignored,
  so a read you had bounded ran on without any limit. **Now** each read carries it as the server's `maxTimeMS`,
  and a read the server cuts ends with exit 1 and `RIVET_SOURCE_STATEMENT_TIMEOUT`. It counts the time the
  server works on a read, not the time rivet takes to write it, and the count of `--reconcile` stays unbounded.
  MongoDB has no default limit: without the setting nothing changes. **What to do:** if a MongoDB config holds
  a small value, raise or remove it, or read in pages with `source.mongo.page_size`, where each page is a read
  of its own. A plan sealed by an older release carries the old default of 300 seconds: seal it again if a
  read takes the server longer.
