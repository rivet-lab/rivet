- **An array column could land in BigQuery only as `ARRAY<STRUCT<item T>>`.** Every query had to
  unwrap it with `el.item`. **Now** `columns: { tags: list }` loads it as `ARRAY<T>`; without the
  declaration nothing changes. `ARRAY<T>` cannot hold a NULL element, so under `list` a load stops
  before writing when an array holds one (`RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE`). **What to do:**
  nothing, or declare `list` for the arrays you want plain. An `incremental` or `cdc` table that was
  loaded before must be dropped and delivered again, as the message of the stopped load says. The
  plain form was not yet loaded into a real BigQuery.
