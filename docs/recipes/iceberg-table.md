# An Iceberg table over the exported files

`rivet load` with `target: iceberg` turns an export's Parquet files into an Apache Iceberg table,
format version 3. No warehouse and no copy: the table is the files `rivet run` wrote plus a
`metadata/` directory beside them ([ADR-0046](../adr/0046-iceberg-load-target.md)).

```yaml
source:
  type: postgres
  url_env: DATABASE_URL

load:
  target: iceberg
  pk: auto

exports:
  - name: orders
    table: public.orders
    mode: cdc
    format: parquet
    cdc: { slot: orders_slot, checkpoint: ./orders.ckpt, initial: snapshot, until_current: true }
    destination: { type: s3, bucket: my-bucket, prefix: raw/orders/, region: eu-central-1 }
```

```bash
rivet run  -c rivet.yaml    # Parquet into the bucket
rivet load -c rivet.yaml    # one commit of the table at s3://my-bucket/raw/orders
```

The destination may be a local directory, S3 or GCS.

## What each mode gives

| Export | What a load does |
|---|---|
| `full`, `chunked`, `time_window` | the newest run takes the table's place |
| `incremental` | new rows are added; an earlier version of a key is hidden |
| `cdc` | inserts and updates are added; earlier versions and deleted rows are hidden |

The table holds the source's current rows. A deleted row is not in it: there is no `__is_deleted`
column as in a warehouse change log. Rows are hidden by deletion vectors, never by equality deletes,
so a read costs about the same however many loads came before.

An incremental or CDC load needs a primary key (`pk: auto`, or the columns). A load with nothing
new writes nothing. A load that was killed is run again.

## Compacting it

Every load adds files, and a hidden row keeps its place in its file. `rivet compact` writes a file
again without its hidden rows when they are more than 10% of it, and joins small files once there are
five:

```bash
rivet compact -c rivet.yaml    # schedule it, for example once a day
```

A file with fewer hidden rows is left as it is, so a deleted row can stay in the bucket, unseen by
readers, until its file passes 10% or is joined with others.

The rows do not change, and readers go on while it runs. It does not run beside a load of the same
table: the second of the two waits, and stops with `RIVET_LOAD_TABLE_BUSY` if the first takes long.

Nothing is deleted unless you ask for it:

```yaml
load:
  target: iceberg
  pk: auto
  cleanup_source: true
```

With `cleanup_source: true`, `rivet compact` also deletes the versions of the table that were replaced
over 5 days ago and the files only they need: exported parts, earlier compacted files, deletion vectors
and metadata. A query that still reads such a version fails, and time travel reaches back 5 days.
A tag or a branch another tool set keeps its version. `rivet load` itself deletes nothing.

## Reading it

Point the reader at the directory:

```sql
-- DuckDB
INSTALL iceberg; LOAD iceberg;
SELECT count(*) FROM iceberg_scan('/data/raw/orders');

-- ClickHouse
SELECT count() FROM icebergLocal('/var/lib/clickhouse/user_files/orders');

-- Trino: once per table, in a catalog with `iceberg.register-table-procedure.enabled=true`
CALL iceberg.system.register_table(schema_name => 'raw', table_name => 'orders',
  table_location => 's3://bucket/raw/orders');

-- BigQuery: the address of one version, the newest `v<N>.metadata.json`
CREATE EXTERNAL TABLE ds.orders
OPTIONS (format = 'ICEBERG', uris = ['gs://bucket/raw/orders/metadata/v3.metadata.json']);
```

In Spark, with the `iceberg-spark-runtime` package of its version:
`spark.read.format("iceberg").load("/data/raw/orders")`, or, with a catalog,
`CALL cat.system.register_table('raw.orders', 's3://bucket/raw/orders/metadata/v3.metadata.json')`.

BigQuery, Trino and a table registered in Spark stay on the version they were given. After a `rivet load` or a
`rivet compact` point BigQuery at the new file; in Trino call `system.unregister_table`, which deletes no
data, and register the table again; in Spark `DROP TABLE` without `PURGE`, and register it again. With `cleanup_source: true` a version's files are gone 5 days after it was replaced.

| Reader | Checked |
|---|---|
| DuckDB 1.5.5, 2.0.1 | reads every mode |
| ClickHouse 26.10, 26.12 | reads every mode; a NULL list reads as `[]` |
| Trino 484 | reads every mode, nanoseconds and lists included |
| Spark 3.5, 4.0, 4.1 with Iceberg 1.12.0 | reads every mode, lists included; refuses the whole table over one `time` or nanosecond column, see the limits |
| BigQuery, from real GCS (2027-01-01) | reads a change stream's table with deletion vectors, before and after `rivet compact`; eleven common column types compared, no lists or nanoseconds |
| ClickHouse 25.8, 26.3 | refuse a table with deletion vectors; do not use them for a full export either: 25.8 cannot read a `uuid` column and 26.3 returns its bytes in the wrong order without an error |

A reader needs Iceberg v3. Others have not been tried. S3 was checked on a local emulator only.
A nightly test reads every version of a change stream's table there with Trino 484 and Spark 4.1.

## Known limits

- **The files are the table.** Do not delete exported files under the prefix. `gc_orphans`,
  `partition`, `cluster_by` columns, `layout` and `deleted_flag` are refused.
- **No catalog yet.** A reader opens the table by its path.
- **Nothing is compacted or deleted by itself.** Many small files slow down both reads and merges
  until `rivet compact` runs, and older snapshots still show a deleted row until a cleanup.
- **`rivet validate` reports no untracked object** in a prefix that holds a table, since the table may
  be made of files whose run manifests a cleanup has deleted.
- **One load at a time per table.** Of two at once the second stops with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` and changes nothing; run it again.
- **Three types have no place in Iceberg**, so `rivet check` and `rivet load` refuse them with
  `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`: an unsigned 64-bit integer (declare `decimal(20,0)` under
  `columns:`), a decimal of more than 38 digits (declare `text`) and a SQL Server `TIME(7)` (declare
  `time`, or convert it to text in the export's `query:`).
- **A timestamp finer than a microsecond is written as Iceberg's nanosecond type**, which some readers
  lack: DuckDB 1.5.5 opens no table that has such a column with a time zone (SQL Server
  `DATETIMEOFFSET(7)` declared `timestamp_tz_ns`), DuckDB 2.0.1 does, and BigQuery's documentation lists the nanosecond types as
  not supported. For such a reader leave the SQL Server column undeclared: it is delivered in microseconds.
- **Spark has no type for a time of day.** One such column and Spark opens no column of the table. Export it
  as text: `CAST` it in the export's `query:`, or on PostgreSQL declare `text` under `columns:`. A
  `mode: cdc` export has no `query:`, so a change stream of MySQL or SQL Server with such a column is not for Spark.
- **A renamed column is refused.** Export into a new prefix.
- **Azure is refused.**
- **Another program must not write the table.** rivet reads back only what it wrote.
