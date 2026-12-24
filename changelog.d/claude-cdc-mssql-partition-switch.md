- **A SQL Server CDC stream passed over `ALTER TABLE ... SWITCH` in silence.** Behaviour change. The
  server moves the rows of a switched partition, or of a whole table, with no row in the change
  table, so every run ended with exit 0 while the destination kept the rows switched out and never
  got the rows switched in. Every release with SQL Server CDC did this. **Now** rivet reads the
  statement from `cdc.ddl_history` (one more query per batch read) and stops with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5) on every run until the stream is re-baselined, as MySQL
  already does for `DROP PARTITION` and `EXCHANGE PARTITION`. A login that may not read
  `cdc.ddl_history` still reads the stream, and every run warns that the check is off. **What to do:**
  re-baseline a table that had a `SWITCH` since its last baseline, also one from before this
  release, which is not reported once the checkpoint is past it. To forbid it, enable a partitioned
  table with `@allow_partition_switch = 0`.
