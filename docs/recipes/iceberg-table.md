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

## Reading it

Point the reader at the directory:

```sql
-- DuckDB
INSTALL iceberg; LOAD iceberg;
SELECT count(*) FROM iceberg_scan('/data/raw/orders');

-- ClickHouse
SELECT count() FROM icebergLocal('/var/lib/clickhouse/user_files/orders');
```

| Reader | Checked |
|---|---|
| DuckDB 1.5.5, 2.0.1 | reads every mode |
| ClickHouse 26.10, 26.12 | reads every mode; a NULL list reads as `[]` |
| ClickHouse 25.8, 26.3 | refuse a table with deletion vectors; do not use them for a full export either: 25.8 cannot read a `uuid` column and 26.3 returns its bytes in the wrong order without an error |

A reader needs Iceberg v3. Others have not been tried, nor have cloud services: S3 and GCS were checked on
local emulators.

## Known limits

- **The files are the table.** Do not delete exported files under the prefix. `cleanup_source`,
  `gc_orphans`, `partition`, `cluster_by` columns, `layout` and `deleted_flag` are refused.
- **No catalog yet.** A reader opens the table by its path.
- **Nothing is compacted and nothing expires.** Every load adds files. Hidden rows keep their place in
  the old ones, older snapshots still show a deleted row, and many small files slow down both reads
  and merges. Load a stream every few hours rather than every minute. A `mode: full` export starts
  the table on new files again; the space in the bucket is not given back.
- **One load at a time per table.** Of two at once the second stops with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` and changes nothing; run it again.
- **Three types have no place in Iceberg**, so `rivet check` and `rivet load` refuse them with
  `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`: an unsigned 64-bit integer (declare `decimal(20,0)` under
  `columns:`), a decimal of more than 38 digits (declare `text`) and a SQL Server `TIME(7)` (declare
  `time` or `text`).
- **A timestamp finer than a microsecond is written as Iceberg's nanosecond type**, which some readers
  lack: DuckDB 1.5.5 opens no table that has such a column with a time zone (SQL Server
  `DATETIMEOFFSET(7)`), DuckDB 2.0.1 does, and BigQuery's documentation lists the nanosecond types as
  not supported. Declare the column `timestamp` or `timestamp_tz` under `columns:` for such a reader.
- **A renamed column is refused.** Export into a new prefix.
- **Azure is refused.**
- **Another program must not write the table.** rivet reads back only what it wrote.
