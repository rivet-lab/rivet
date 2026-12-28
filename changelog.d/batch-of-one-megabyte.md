- **An export holds one megabyte of rows, not a batch of up to 32 MB, on every engine (behaviour change).** rivet kept
  the rows of a whole batch in memory before writing them out. That cost 50 to 90 MB at the peak and, on tables whose
  rows turn wide after narrow ones, several hundred: 200,000 short rows followed by rows of 48 KB peaked at 813 MB on
  MySQL and 820 MB on SQL Server. **Now** rows are written out as soon as they are 1 MB, whatever `batch_size` and
  `batch_size_memory_mb` say, and that table takes 57 MB and 54 MB. An export of 1,000,000 ordinary rows peaks at about
  110 MB and is faster on all five engines. `batch_size_memory_mb` still sizes `batch_size`, which is what one request
  asks a PostgreSQL server for; raising it no longer raises memory. Files split by `max_file_size` end closer to that
  size, so a table may be split at other rows than before. `rivet plan` no longer prints an estimate of batch memory.
  **What to do:** nothing; a `batch_size` that was lowered only to save memory can be removed.
