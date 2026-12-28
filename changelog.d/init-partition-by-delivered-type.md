- **Behaviour change: `rivet init` proposes a warehouse partition only on a column the load can partition by.**
  It picked the column by the name of its catalog type, so for a SQL Server `datetime2` or `datetimeoffset`
  finer than a microsecond (the default scale is 7) into BigQuery, and for an Oracle `TIMESTAMP(7..9)`, with or
  without a time zone, into BigQuery, ClickHouse or Snowflake, it wrote a `load.partition` that `rivet load` of the same
  config refused with `RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED`. **Now** init asks the warehouse's own partition
  rule about the type the column is delivered as. A column the load refuses is left out: the next suitable
  column is proposed, or none, and a comment in the config says why. Other scaffolds do not change. **What to
  do** with a config an earlier release wrote and `rivet load` refuses: delete its `partition:` line, or keep
  it and declare the column `timestamp` (`timestamp_tz` with a time zone) under the export's `columns:`, which
  drops the digits below a microsecond.
