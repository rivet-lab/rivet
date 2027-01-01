- **Behaviour change: a dropped connection no longer fails a chunked or `chunk_by_key` export.** With
  `parallel` above 1 a chunk or page whose connection broke failed the whole run, although `max_retries` was
  set; on one worker the run stopped with `RIVET_RUN_RETRY_WOULD_DUPLICATE` (exit 3) as soon as one file was
  delivered. MongoDB exports read in pages had the same. **Now** only the lost chunk or page is read again over
  a new connection, up to `max_retries` times, and each row is still delivered once. **What to do:** nothing;
  `max_retries: 0` keeps the old stop (#1096).
- **Every export ended up to 0.1 s later than it had to:** the run waited for its memory sampler to finish a
  pause. **Now** the sampler is woken at once (#1096).
