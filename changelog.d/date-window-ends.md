- **`chunk_by_days` and `partition_by` lost rows on SQL Server and Oracle, with exit 0.** 0.35.0 and earlier releases
  are affected.
  - SQL Server, a `datetimeoffset` column: the first or last row was not delivered when its local day is not its UTC
    day.
  - SQL Server, a text column that holds dates like `2024-02-28`: no row was delivered.
  - Oracle, `partition_by` over a date before year 1: its partition delivered no row.

  **Now** every row is delivered once. **What to do:** export such a table again.
- **SQL Server compares a text column of `chunk_by_days` or `partition_by` as a date now.** A value that is no date
  (`2024-02-28 soon`) stops the run with `RIVET_SOURCE_QUERY_FAILED`, where an `nvarchar` column was exported by text
  order before, and each day window reads the whole column instead of its index. **What to do:** split by a column of a
  date type, or leave out the broken values in a `query:`.
- **Rows at the ends of the calendar could not be split by date.** A row dated 9999-12-31 failed the run on every SQL
  source, and so did a PostgreSQL date of year 10000 or later or before year 1, a SQL Server `smalldatetime` of
  2079-06-06, and day windows across 29 February of year 0 on MySQL. **Now** each source is asked for its first and
  last dates as it writes them.
