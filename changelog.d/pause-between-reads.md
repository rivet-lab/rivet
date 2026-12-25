- **`tuning.throttle_ms` pauses a chunked or keyset export between its chunks and pages, not inside them.** The pause
  ran while the read was open, so each chunk held its transaction or query on the source for the whole pause: a
  1 M row chunk took about 7 s instead of 2 s on PostgreSQL, and under `profile: safe` it hit its own
  `statement_timeout_s` on MySQL, SQL Server and Oracle. **Now** a chunk is read without pauses and the same time is
  waited after it, with nothing open. A MongoDB export with `source.mongo.page_size` now pauses between its pages too,
  where the setting did nothing before: about 0.1 s per 100,000 documents at the default.
  `mode: full`, `incremental` and `time_window` are unchanged: their pause still falls inside the one open read.
  **What to do:** nothing; to slow an unpaged export, use `mode: chunked`.
