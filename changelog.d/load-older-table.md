- **`rivet load` added new rows to a warehouse table that had been put back from an older copy, without a word.** The
  rows loaded after that copy were missing and no later load brings them. **Now** each load records how many rows it
  leaves in the table, and the next load that has rows to write warns with `RIVET_LOAD_TABLE_OLDER` when the table holds
  fewer, and says how to deliver the whole table again. The load goes on and its exit does not change. The load asked for
  that count before, so it sends no new request and reads no data. Where the warehouse removes rows by itself (the log of
  a change stream in ClickHouse, a `TTL`, partition expiration in BigQuery), the load compares which table it is instead.
  The warning also comes when somebody deleted rows on purpose; then nothing is needed. **Not noticed:** a table put back
  before a load that has nothing to write is told of only by the next load that has; an Iceberg table; a copy that holds
  as many rows; a table last loaded by an earlier release. The state database moves to v45.
