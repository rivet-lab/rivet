- **New: `rivet load` keeps an Apache Iceberg table over the exported files.** `load: { target: iceberg }`
  writes Iceberg format v3 metadata beside the Parquet parts on a local disk, S3 or GCS; the parts are not
  copied. A full export replaces the table, an incremental or CDC export merges by primary key with deletion
  vectors, so the table holds the source's current rows. DuckDB 1.5.5 and 2.0.1 and ClickHouse 26.10 and
  26.12 read it; ClickHouse 25.8 and 26.3 refuse deletion vectors. There is no catalog and no snapshot expiry
  yet, and Azure is refused. **What to do:** nothing unless you want such a table; see
  `docs/recipes/iceberg-table.md`.
- **Changed: `rivet check` refuses a column the load target has no type for.** With a `load:` block, a column
  such as `numeric(60,10)` for BigQuery, Snowflake or Iceberg passed `rivet check` and `rivet run`, and only
  `rivet load` refused it. Now `check` exits 1 with the same `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`, and the
  message says how to declare the column. **What to do:** follow the message; such a load always failed.
