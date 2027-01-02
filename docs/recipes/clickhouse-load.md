# Loading rivet Parquet into ClickHouse

> **Status: GA.** Tested live against ClickHouse 24.8, 25.8, 26.3, 26.8 and 26.10, on one
> server and on two replicas. The release gate runs 24.8; the other versions run by hand.
> The ClickHouse Cloud service has not been tested. See [Known limits](#known-limits) and
> [engine maturity](../engine-maturity.md) for the evidence.

`rivet load` writes an export's Parquet into ClickHouse over the HTTP interface
([ADR-0035](../adr/0035-clickhouse-load-target.md)). The export may land in GCS, S3
or Azure (`rivet init` takes `--gcs-bucket`, `--s3-bucket` or `--azure-container`); the ClickHouse
database must already exist.

## Generate the config

```bash
export DATABASE_URL="postgresql://user:pass@host/db"
export CLICKHOUSE_PASSWORD=...

rivet init --source-env DATABASE_URL --mode cdc --tls verify-full \
  --gcs-bucket my-bucket \
  --clickhouse-url https://clickhouse:8443 --clickhouse-database raw --clickhouse-user loader \
  -o rivet.yaml

rivet run  -c rivet.yaml    # Parquet into GCS
rivet load -c rivet.yaml    # Parquet into ClickHouse
```

A CDC scaffold carries a first-run baseline, so the first run reads the rows that
already exist and then captures changes from its anchor on: `cdc.backfill: auto` over
the schema's batch exports, or `cdc.initial: snapshot` for one `--table`.

The generated block:

```yaml
load:
  target: clickhouse
  url: https://clickhouse:8443
  database: raw
  user: loader
  password_env: CLICKHOUSE_PASSWORD
  pk: auto
  cluster_by: auto
  cleanup_source: true
```

`cleanup_source: true` deletes the staged files only after the state database has recorded
their runs as loaded. When that record cannot be written, the load warns and keeps the files, and
the next load delivers those runs again. If it was the first load, the next one stops with
`RIVET_LOAD_TARGET_NOT_RIVETS` and names what to drop first.

`pk: auto` is the primary key of the source table. A key the server does not hold over every row
is not taken, because two rows that share it would become one: a key that is switched off
(Oracle `DISABLE`, SQL Server `ALTER INDEX ... DISABLE`), one added with `NOVALIDATE`, and the key
of a PostgreSQL parent table with `INHERITS` children or of a MySQL MERGE table. An incremental or CDC load then stops with
`RIVET_LOAD_PRIMARY_KEY_MISSING`: list the columns that tell the rows apart, `pk: [region, id]`.

## Another server, or a server with a new address

The state database records each load with the server it went to: the host and port of
`load.url`. A run loaded into one server is still new to another.

- **`url` names a server without the table.** The load creates it and delivers every run whose
  files are still staged. If files of earlier runs were removed (`cleanup_source: true`) the load
  of an `incremental` or CDC export stops with `RIVET_LOAD_TARGET_MISSING` and says how to deliver
  the whole table again.
- **`url` names a server that holds the table, and no load into it is on record.** The load stops
  with `RIVET_LOAD_TARGET_NOT_RIVETS` (exit 5) and changes nothing. If it is the same server under a
  new address, or it holds every row the old one was given, run
  `rivet state move-target -c rivet.yaml --from <old url> --to <new url>` and load again. If its
  copy is older, drop the table there and load.
- **The table was put back from an older copy on the same server.** The next load that
  has rows to write goes on and warns with `RIVET_LOAD_TABLE_OLDER`: the rows loaded after that copy are missing, and the warning says how to
  deliver the whole table again.
- **One state database feeds two servers.** Load into each with its own config. Keep
  `cleanup_source` off in both: the first load would delete the files the second one still needs,
  and that load reports `up to date`.

`localhost` and `127.0.0.1` are two addresses to rivet. Two servers behind one host and port,
told apart by the path of the URL only, are one.

## One cycle is `run` + `load` — no compact step

```bash
rivet run  -c rivet.yaml
rivet load -c rivet.yaml
```

Put those two lines on the schedule. There is no third step: a CDC table's change
log is a `ReplacingMergeTree(__ver)`, and ClickHouse itself collapses the versions
of a key in its background merges. The view `<table>` reads the log with `FINAL`, so
it returns one row per key — the latest version — whether or not those merges have
run yet. A change delivered twice (at-least-once after an interrupted run, or a
re-run load) carries the same key and version, so it collapses the same way.

`rivet compact` on a ClickHouse config does nothing: it passes a change-log table
by with "this warehouse keeps a change log behind a view and never compacts; nothing
to merge" (and a full-load table with "a full load overwrites its table"). A deleted key stays in the log as its last version
(`__op = 'delete'`); the view flags it `__is_deleted`, so live state is the view read
`WHERE NOT __is_deleted`.

## What lands

| Export mode | In ClickHouse |
|---|---|
| `full`, `chunked`, `time_window` | `<table>`, a `MergeTree` replaced whole by every load (filled beside it, then swapped in). Not a run that continues past its last key (`keyset_incremental`, Mongo `source.mongo.resume`): it holds only new keys and loads like `incremental` |
| `cdc` | `<table>__changes`, a `ReplacingMergeTree` keyed on the primary key, and the view `<table>` |
| `incremental` | the first run lands `<table>` as a `MergeTree`; the first delta, once every check of it has passed, renames it to `<table>__changes` and `<table>` becomes a view picking the latest cursor per key, and at an equal cursor value the row loaded last: the rows of a run that read the whole table again are appended with a `__seq` that ranks them over the ones the log holds. A continued-key export never lands `<table>` as a table: its first run already goes to `<table>__changes` behind the view |

For a CDC table the engine keeps one version per key: the highest version, computed
from the change's source position (PostgreSQL LSN, MySQL binlog file number + offset,
SQL Server LSN, Oracle commit SCN, MongoDB clusterTime and the event's ordinal within it) and its order
within the transaction. Insert order does not matter as
long as the source's positions only grow. A MySQL checkpoint that would resume into a
binlog renumbered by `RESET MASTER` or on another server is refused, and its remedy
empties the change log first (see [Known limits](#known-limits)). The view reads the log
with `FINAL` and flags deletes:

```sql
SELECT * FROM raw.orders WHERE NOT __is_deleted;
```

ClickHouse does not allow `PREWHERE` on the view. If you read `<table>__changes FINAL`
directly, filter non-key columns in `WHERE`: a `PREWHERE` runs before the engine
collapses versions and can return an old one.

## Partitions

`partition: { column, granularity }` partitions every table the load creates (the
full-load table, and the change log of a CDC or incremental export) by a `Date32` or
`DateTime64` column:

| `granularity` | `PARTITION BY` | partition id of 2026-03-10 14:05 |
|---|---|---|
| `hour` (timestamps only) | `intDiv(toYYYYMMDDhhmmss(c), 10000)` | `2026031014` |
| `day` | `toYYYYMMDD(c)` | `20260310` |
| `month` | `toYYYYMM(c)` | `202603` |
| `year` | `toYear(c)` | `2026` |

These functions are exact over the whole 1900–2299 range. `toDate` and
`toStartOfHour` would put a 1950 row in a 2129 partition, because they wrap outside
1970–2106. A NULL value gets a partition of its own.

```yaml
load:
  target: clickhouse
  # …
  partition: { column: created_at, granularity: month }
```

- **Pick `month` or coarser.** ClickHouse refuses an insert block that touches more
  than 100 partitions (`max_partitions_per_insert_block`, "Too many partitions for
  single INSERT block"). A part holding more than 100 days of history therefore fails
  under `day`. `rivet init` guesses `month` for ClickHouse.
- **A CDC log partitioned by a column that changes.** The engine merges the versions of
  a key only within one partition. When an update moves a row to another partition,
  its older version stays in the old partition for good, and `OPTIMIZE … FINAL` does
  not remove it either (measured on 24.8.14). The view still returns one row per key,
  the latest, because `FINAL` compares versions across partitions. The view pins
  `do_not_merge_across_partitions_select_final = 0`, so a profile that turns that
  setting on does not change it. The cost is storage and a slower `FINAL`. The load
  warns when a CDC export partitions by anything but a creation stamp (`created_at`,
  `CreatedDate`, …).
- **Change the partition before the first load, not after.** A change log that exists
  already keeps its partition. A load that has parts to write and declares a different
  one is refused before it writes anything, and the refusal names both; a load with
  nothing new reports the table up to date without the check. A full-load table is created again on
  every load, so it always takes the partition the config declares.
- **Not on ClickHouse:** `range:` (BigQuery's integer ranges), `ingestion:` (use
  `column: _rivet_exported_at`), `expiration_days` and `require_filter` (a TTL is the
  table owner's decision). Each is refused by name.

## Letting ClickHouse read the bucket itself

By default rivet reads each part from GCS and sends it to ClickHouse. With a
named collection ClickHouse reads the part directly, and no data passes through
the host running rivet (rivet still reads each part's footer from the store, to
check its timestamps and count its rows):

```sql
-- once, as an administrator. GCS: HMAC keys from "Interoperability"; S3: the service
-- endpoint (e.g. https://s3.<region>.amazonaws.com/ — rivet appends the bucket) and keys;
-- Azure: a connection string (the container is the export's bucket).
CREATE NAMED COLLECTION gcs_raw AS
  url = 'https://storage.googleapis.com/',
  access_key_id = '...',
  secret_access_key = '...';
CREATE NAMED COLLECTION azure_raw AS connection_string = '...';
GRANT NAMED COLLECTION ON gcs_raw TO loader;
```

```yaml
load:
  target: clickhouse
  # …
  named_collection: gcs_raw
```

A collection the server already defines in its XML config (`<named_collections>`)
works the same way: name it in `named_collection:`.

## Known limits

- **Date and timestamp range.** `DateTime64` and `Date32` hold 1900-01-01 to 2299-12-31.
  ClickHouse stores a `DateTime64` outside it as the nearest end, silently, and stores the
  `Date32` 2300-01-01 as 2299-12-31, silently (any other `Date32` outside the range it
  refuses itself). So rivet reads each part's footer first, whether it sends the part or
  ClickHouse pulls it through a named collection, and refuses the part, inserting
  nothing, if a date or timestamp column holds a value outside that range or has no
  min/max statistics (`RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE`, exit 5). Cast the column
  to text in the export's `query:` to keep the value (`columns:` does not convert a date or
  timestamp to `string` on PostgreSQL or SQL Server), or correct it at the source.
  Until 2026-11-20 a date outside the range was not inspected: 2300-01-01 loaded as
  2299-12-31 and the others were refused by ClickHouse as `RIVET_LOAD_WAREHOUSE_REJECTED`.
- **Naive timestamps are declared in UTC.** A timestamp without a zone lands as
  `DateTime64(p, 'UTC')`, so it reads back as the source wrote it whatever the server's
  or the session's time zone. A table created by 0.32.2 or earlier declares it
  `DateTime64(p)`, which ClickHouse shows in the server's time zone; rivet keeps loading
  such a table and warns with the `ALTER TABLE ... MODIFY COLUMN` that declares it in UTC
  (the stored instants do not change; a key column cannot be altered).
- **Types that land as something else.** `json`/`jsonb` as `String` holding the JSON text and
  `time` as `Decimal64` seconds since midnight. `rivet check --type-report --target clickhouse`
  lists each one.
- **UUID.** `uuid` (PostgreSQL `uuid` and `uuid[]`, SQL Server `uniqueidentifier`) lands as a
  native `UUID` (`Array(Nullable(UUID))` for a list). A change log an earlier release
  created with `FixedString(16)` bytes is refused before anything is written, with the
  four `ALTER TABLE` statements that convert the column in place (not possible for a
  key column) or the drop-and-reload that takes the new type; a `mode: full` load
  replaces the table by swap, so it needs no step.
- **A NULL array is refused.** A ClickHouse `Array` cannot be NULL, so a NULL array would
  load as `[]`, the same value as an empty array. A load whose parts hold one stops before
  any table is created, with `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` naming the column. In
  a batch export's `query:` read the column as `COALESCE(a, '{}') AS a` to load `[]` on
  purpose, or as `a::text AS a` to keep the NULL in a `String` column. A `mode: cdc` export
  has no `query:`, and the part holding the NULL stays staged: give every row a list in the
  source, then re-baseline the stream (the refusal prints the recipe, the same as
  [CDC failure modes](../reference/cdc-failure-modes.md)). An empty array and an array
  holding NULL elements load as before. In a change log, the NULL columns of a delete are
  not NULL arrays and still load. A table written by an earlier version keeps the `[]` it
  holds; re-export its NULL-array rows through one of the two remedies to tell them apart.
- **Retries.** Every statement is one HTTP request with a 1200-second timeout, tried up
  to 5 times. A request that never connected is always tried again. A lost answer, a
  429/502/503/504, or "too many simultaneous queries"/"too many parts" is tried again
  only where a second run changes nothing: catalog reads, the `IF NOT EXISTS` /
  `OR REPLACE` DDL, and inserts into a CDC change log (the engine collapses the copy).
  An insert into a full load's swap table or an incremental log, and the `EXCHANGE` /
  `RENAME` that swap a table in, are not: the load fails and the next `rivet load`
  starts that table over (a full load keeps serving the old table until its swap).
  ADR-0035 CH13 lists every statement.
- **ClickHouse Cloud is not tested.** Every check ran on self-managed servers.
- **Replicas.** In a database with `ENGINE = Replicated` rivet creates replicated tables
  (`ReplicatedMergeTree`, `ReplicatedReplacingMergeTree`), so every replica serves the rows.
  In any other database it creates plain `MergeTree` tables, which ClickHouse Cloud turns
  into shared ones itself. A change log an earlier release created as a plain table in a
  `Replicated` database is refused before anything is written, with the way to start it over;
  a `mode: full` load replaces its table by swap and needs no step. A load counts its rows
  right after it inserts them: when `url:` is a balancer in front of the replicas, give the
  load's user `insert_quorum = 'auto'` and `insert_quorum_parallel = 0`, or name one replica.
  Without them the count can reach a replica that lags, and the load stops with
  `RIVET_LOAD_COUNT_MISMATCH` and the table untouched.
- **MySQL binlog renumbering.** The version orders MySQL changes by binlog file number,
  then offset, so it only holds while positions grow. A checkpoint is refused on another
  server and in a binlog that `RESET MASTER` renumbered back to its file name
  (`RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT`); a changes-only stream whose checkpoint file is
  gone is refused too (`RIVET_SOURCE_CDC_CHECKPOINT_INVALID`). Both remedies that
  re-baseline the stream truncate `<table>__changes` first. The one path left to the
  operator: after the lost-checkpoint refusal, `rivet state reset` anchors at the current
  position without touching the change log. If the binlog was renumbered in between,
  truncate `<table>__changes` before that run, or its changes lose to older versions of
  the same keys. A checkpoint written before rivet recorded its commit resumes with a
  warning and is not checked against a renumbering.
- **Grants.** The load's user needs, on the target database (measured on 24.8):

  ```sql
  GRANT SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, DROP TABLE,
        CREATE VIEW, DROP VIEW ON raw.* TO loader;
  ```

  `DROP TABLE` covers the full load's `CREATE OR REPLACE` of its swap table and the
  `EXCHANGE TABLES` that swaps it in; the catalog reads (`system.tables`,
  `system.columns`) need nothing more. A pulled load also needs
  `GRANT NAMED COLLECTION ON <name>`.
- **TLS.** An `https://` URL uses rustls with the Mozilla root certificates built into
  rivet. For a server certificate signed by a private CA, set `ca_file:` in the `load:`
  block to a PEM file of its root certificate(s) (an absolute path; a relative one is
  read from the directory rivet runs in); a file that is missing or holds no PEM
  certificate fails the load before any statement. A remote (non-loopback) `http://`
  URL is refused at config load with `RIVET_CONFIG_REMOTE_PLAINTEXT` (exit 1), because the
  password and every row would cross the network in cleartext; loopback hosts stay allowed.
  The URL is read the way the HTTP client reads it, so `http:/host`, `http:host` and
  `http://host\@127.0.0.1` are refused as the remote host they dial, and a URL that does not parse
  is refused with the same code.
  On a network path you already trust, set `allow_plaintext: true` in the `load:` block.

## Not supported

- **`rivet compact`** and **`layout: base_buffer`**: the engine collapses the log
  itself, so there is nothing to merge.
- **A CDC stream over a table from an earlier full load**: refused; drop or
  rename the table first. The change log holds only changes from the stream's
  anchor on, so to keep the table's existing rows also set `cdc.initial: snapshot`
  (or a `cdc.backfill:`) and `rivet run` again before the load; the stream is
  already anchored, so the snapshot overlaps it and nothing falls between them.
