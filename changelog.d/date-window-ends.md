- **Rows at the ends of the calendar could not be split by date, and on Oracle dates before year 1 were
  lost.** With `chunk_by_days` or `partition_by`, a date before year 1 or a day window that ended past
  9999-12-31 was sent to the source with a year it does not read. The run failed on a row dated
  9999-12-31 (on every SQL source), on a PostgreSQL date of year 10000 or later or before year 1, and on a SQL Server
  `smalldatetime` of 2079-06-06. On Oracle `partition_by` read a date before year 1 one year off: the
  partition delivered no row and the run ended with exit 0. 0.35.0 and earlier releases are affected.
  **Now** each source is asked for its first and last dates as it writes them, and every such row is
  delivered once. **What to do:** export an Oracle table again if it was split by `partition_by` over a
  column that holds dates before year 1.
