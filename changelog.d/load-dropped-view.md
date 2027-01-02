- **`rivet load` said "up to date" over a view that did not exist.** When the view `<table>` of an
  incremental or CDC export was dropped in the warehouse and its `<table>__changes` log was not, a load
  with no new rows exited 0 and the table people read stayed missing until a later run brought a row. No row
  was lost. Seen with ClickHouse, also in 0.35.0; BigQuery and Snowflake share the code. **Now** that load
  makes the view again and says so; when `load.pk` was edited to a key that does not tell the rows of the log
  apart, it stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT`, exit 5, instead. **What to do:** nothing.
