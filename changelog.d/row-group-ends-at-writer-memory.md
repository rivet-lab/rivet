- **A Parquet row group ends once the file writer holds 64 MB for it (behaviour change).** A row group ended at a row
  count worked out from the column types, or at 1,048,576 rows without a `parquet:` block, so on tables with many
  columns or poorly compressible values the writer held the whole file: 100,000 rows of 120 columns peaked at about
  430 MB on PostgreSQL, MySQL, SQL Server and Oracle. **Now** the group also ends by the memory it really takes, and
  that table peaks at 116 to 138 MB; four large tables exported at once take about 340 MB and not 870. The rows, their
  order and their values are the same; a large file has more row groups. An ordinary table of 1,000,000 rows gives the
  same file as before. A `target_row_group_mb` below 64 lowers the bound and one above 128 raises it.
  `max_row_group_mb` now bounds a group under `fixed_rows` as well, as its description said. **What to do:** nothing;
  for groups larger than 64 MB in the writer set `target_row_group_mb` above 128.
