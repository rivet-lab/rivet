- **`rivet load` said "up to date" over a warehouse table that had been put back from an older copy.** The rows loaded
  after that copy were missing and nothing told of it. **Now** the load warns with `RIVET_LOAD_TABLE_OLDER`, names the
  newest row the last load wrote, and says how to deliver the whole table again. The load goes on and its exit does not
  change. The warning also comes when somebody deleted the newest rows on purpose; then nothing is needed. It repeats
  until the next load that writes rows. Asked are `incremental`, `keyset_incremental`, MongoDB `resume` and CDC exports
  with a change log, on ClickHouse, BigQuery and Snowflake; BigQuery is asked only when the table changed after the last
  load, because the question reads one column. **Not noticed:** a CDC table under `layout: base_buffer`, an Iceberg
  table, a table whose rows expire (`TTL`, partition expiration), a cursor of type uuid, float or binary, rows missing from the middle of a table, and a table last loaded by an
  earlier release. The state database moves to v45.
