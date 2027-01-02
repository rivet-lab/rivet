- **An array column could land in BigQuery only as `ARRAY<STRUCT<item T>>`.** Every query had to
  unwrap it with `el.item`. **Now** `columns: { tags: list }` loads it as `ARRAY<T>`; without the
  declaration nothing changes. `ARRAY<T>` cannot hold a NULL element, so under `list` a load stops
  before writing when an array holds one (`RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE`). **What to do:**
  nothing, or declare `list` for the arrays you want plain. An `incremental` or `cdc` table that was
  loaded before must be dropped and delivered again, as the message of the stopped load says.
- **A BigQuery load could stop over a file it was never going to read.** A staged run that a later
  whole-table run replaces was still checked for dates, arrays and partitions BigQuery cannot take,
  so after `rivet state reset` and a new `rivet run`, as the message said, the load stopped again.
  **Now** only the files the load reads are checked. **What to do:** nothing.
