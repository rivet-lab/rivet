- **A PostgreSQL export reads through the wire protocol instead of `FETCH`, in portions of up to 50,000 rows (behaviour
  change).** The server holds the rows of one `FETCH` in `work_mem`, so rivet had to ask for few rows at a time, and a
  table whose first rows are narrow and later ones wide still went through temp files on the source (see #1861).
  **Now** a portion is sized by rivet's own memory budget (`batch_size_memory_mb`, 32 MB by default), the server writes
  no temp files for it, and an export over a slow network makes fewer round trips: 1M rows (620 MB) at 20 ms took 5.0 s
  instead of 12.9 s. The default `batch_size` on PostgreSQL is 50,000 rows, was 10,000; other engines keep 10,000.
  **What to do:** nothing; to use less memory, set `tuning.batch_size: 10000`. A config with `max_batch_memory_mb` keeps the
  10,000 rows and its portions are sized under half of that limit.
