- **Rows at the ends of the calendar could not be split by date.** With `chunk_by_days` and `partition_by`, a row dated
  9999-12-31 failed the run on every SQL source, and so did a PostgreSQL date of year 10000 or later or before year 1, a
  SQL Server `smalldatetime` of 2079-06-06, and day windows across 29 February of year 0 on MySQL. On Oracle a
  `partition_by` over a date before year 1 delivered no row of that partition, with exit 0. 0.35.0 and earlier releases
  are affected. **Now** each source is asked for its first and last dates as it writes them, and every row is delivered
  once. **What to do:** run a `partition_by` export of Oracle dates before year 1 again.
