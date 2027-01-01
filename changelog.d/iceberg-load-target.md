- **New: `rivet load` keeps an Apache Iceberg table over the exported files.** `load: { target: iceberg }`
  writes Iceberg format v3 metadata beside the Parquet parts on a local disk, S3 or GCS; the parts are not
  copied. A full export replaces the table, an incremental or CDC export merges by primary key with deletion
  vectors, so the table holds the source's current rows. DuckDB 1.5.5 and 2.0.1, ClickHouse 26.10 and
  26.12, Trino 484, BigQuery and Spark 3.5 to 4.1 read it; Spark refuses a table with a `time` or a
  nanosecond column, ClickHouse 25.8 and 26.3 refuse deletion vectors. `rivet compact` writes a file
  again when over 10% of its rows are hidden and joins small ones, and with `cleanup_source: true` deletes the versions replaced over
  5 days ago with the files only they need. Every version carries the table's totals, so Spark's
  `register_table` takes it. There is no catalog yet, and Azure is refused.
  **What to do:** nothing unless you want such a table; see `docs/recipes/iceberg-table.md`.
- **Changed: `rivet check` refuses a column the load target has no type for.** With a `load:` block, a column
  such as `numeric(60,10)` for BigQuery, Snowflake or Iceberg passed `rivet check` and `rivet run`, and only
  `rivet load` refused it. Now `check` exits 1 with the same `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`, and the
  message says how to declare the column. **What to do:** follow the message; such a load always failed.
