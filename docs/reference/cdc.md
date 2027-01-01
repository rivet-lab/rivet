# CDC Reference

Rivet's change-data-capture (CDC) reads a source's **transaction log** — not the
tables — and emits each `INSERT` / `UPDATE` / `DELETE` as a row change. Because it
tails the log that the database already writes for replication and durability, it
adds almost no load to the OLTP path: no table scan, no locks, no read snapshot
(see [Why CDC is gentle on the source](#why-cdc-is-gentle-on-the-source)).

> **Status.** All three SQL engines support NDJSON streaming and typed Parquet/CSV
> `--output` (real `Timestamp` / `Date32` / `Decimal128` columns). This page
> documents all three so the **permissions** are clear up front — they are the
> part operators most need to get right.
>
> **MongoDB** also has CDC — via change streams, with a different setup (a replica
> set, not per-table grants) and the JSON-blob document image rather than typed
> columns. It has its own reference: [mongodb.md](mongodb.md#scenario-b--cdc-change-capture).

## The command

```bash
# stream changes as NDJSON to stdout (no schema resolution, fewest privileges)
rivet cdc --source 'mysql://rivet_cdc:***@127.0.0.1:3306/app' --table orders

# write typed Parquet files (one row per change, after-image / upsert shape)
rivet cdc --source 'mysql://rivet_cdc:***@127.0.0.1:3306/app' \
          --table orders --output ./cdc-out --format parquet \
          --checkpoint ./orders.ckpt --rollover 100000
```

Prefer `--source-env VAR` or `--source-file path` over an inline URL outside local
dev — the URL is otherwise visible in `ps` / shell history.

The `rivet cdc` CLI is **loopback-only**: it carries no TLS configuration, so the
TLS gate refuses any remote (non-loopback) host before connecting. For a remote
source, use the config-driven `rivet run` path with a `source.tls:` block (see
[From config](#from-config-rivet-run)).

| flag | meaning |
| ------ | --------- |
| `--server-id` | replica id for the binlog connection (MySQL). **Must be unique** — distinct from the source and every real replica. Default `4271`. |
| `--checkpoint PATH` | persist/resume the log position. **Omission semantics differ per engine**: MySQL and MongoDB tail from the current position without checkpointing; PostgreSQL anchors server-side at the slot regardless (omission disarms the slot-loss hard error and, on this command, the check that no other reader moved the slot, which a `rivet run` export without a checkpoint keeps in the state DB); SQL Server with no checkpoint re-reads the **entire retained change table on every run**. Keep it set. A checkpoint belongs to one stream: `rivet cdc` over a checkpoint a `mode: cdc` export owns (or another `rivet cdc` stream's record names) is refused `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` (exit 5) before it reads or acks a change. On the **first** checkpointed MySQL run the open position is persisted immediately (the client-side analogue of PostgreSQL's slot pinning at creation), so an idle first run still anchors the resume position — without it, changes landing between two idle scheduler cycles would be skipped. |
| `--table NAME` | only emit this table (repeatable for NDJSON; **exactly one** required for `--output`, whose schema is resolved from the source). |
| `--output DIR` | write typed Parquet/CSV files instead of NDJSON. |
| `--max-events N` | stop after N changes; without it the default bounded run drains to the log end as of open and exits (stream until interrupted only with `--stream`). The checkpoint is saved at transaction-commit boundaries (never mid-transaction), so an interrupted run resumes from the last fully committed transaction — re-reading, never skipping, a partially processed one. **MongoDB is different**: every change of a transaction carries its own resume token, so the run stops at exactly N, inside a transaction too, and the next run delivers the rest of it. |
| `--rollover N` | rows per output part file (default `100000`); also rolls at a transaction boundary, never splitting one (on MongoDB a part can end after any change of a transaction). **This is the file-size ⇄ memory dial**: larger ⇒ fewer, bigger files but more drain memory (the PostgreSQL peek reads a part's worth per batch, so drain RSS is O(rollover) — ≈`28 MB + 1.3 KB × rollover`). Raise it to cut file count on a big host; lower it to cap memory on a small extractor. From 1 to 9223372036854775807: `--rollover 0` ends `RIVET_CONFIG_CDC_ROLLOVER_INVALID` (exit 1) before the stream is read, as `cdc.rollover: 0` does. (Config: `cdc.rollover`.) |
| `--slot NAME` | PostgreSQL logical slot (default `rivet_slot`; created if absent). |
| `--capture-instance NAME` | SQL Server CDC capture instance (e.g. `dbo_orders`) — required for `sqlserver://`. |
| `--stream` | **Opt out of the default bounded run and stream continuously** (a long-lived daemon). By default `rivet cdc` catches up to the source's log end **as of the moment the run opened**, then **exits** instead of streaming — this is the scheduler-friendly model, so no flag is needed for it. Every engine pins that boundary at open (PostgreSQL: `pg_current_wal_lsn()`; MySQL: the binlog coordinates, plus `BINLOG_DUMP_NON_BLOCK` as the catch-up backstop; SQL Server: `fn_cdc_get_max_lsn()`; MongoDB: the cluster `operationTime`; Oracle: the current SCN), so a hot table whose writers outpace the drain cannot keep the run alive chasing a moving log end — the run's work is O(backlog at open), and everything committed after the boundary is picked up by the next run from the checkpoint. With `--max-events N`, the bounded run stops at the smaller of "N events" or the boundary — so it never blocks waiting for the N-th event. Passing `--stream` removes the open-time boundary, but what that means is engine-specific: MySQL and MongoDB stay up and wait for changes, and end with exit 0 once the captured tables had no change for 60 seconds, counted from where the run has read the log up to its end at open; PostgreSQL and SQL Server are poll adapters that still exit on catch-up — one unbounded pass, not a daemon. Oracle refuses `--stream` (and `cdc.until_current: false`): LogMiner here is always a bounded drain to the SCN current at open. On PostgreSQL and SQL Server a continuous pipeline needs an external supervisor re-running the command (or just the default bounded model on a schedule). On a PostgreSQL **standby** (PG 16+ logical decoding) the ceiling query (`pg_current_wal_lsn()`) is unavailable during recovery, so the default bounded run fails loudly at open — pass `--stream`, or point the source at the primary. |

The engine is chosen from the URL scheme (`mysql://` / `postgresql://` /
`sqlserver://` / `mongodb://`) by `create_change_stream`, the CDC sibling of the batch
`create_source`. With `--output`, each part goes through the same commit
path the batch export uses (ADR-0004) and a `manifest.json` + `_SUCCESS` is
written at clean end — but the CLI's `--output` is a **local directory only**
(it is wired to the local destination; a `gs://…`/`s3://…` string would be
taken as a literal local path). For a cloud destination, use the config path
(`mode: cdc` with a `destination:` block) below. Typed columns
(real `Timestamp` / `Date32` / `Decimal128`, not strings) flow through `RivetValue`
structural typing — for all three engines (MySQL binlog values, PostgreSQL
test_decoding parse, SQL Server change-table `ColumnData`).

## From config (`rivet run`)

CDC also runs as an export in a config, so a scheduled `rivet run` captures
changes alongside batch exports and records the run the same way:

```yaml
source:
  type: mysql
  url_env: DATABASE_URL          # credentials out of the file
  tls: { mode: verify-full }     # required for a remote host (see below)
exports:
  - name: orders_cdc
    table: orders
    mode: cdc
    format: parquet
    cdc:
      checkpoint: /var/lib/rivet/orders.ckpt
      until_current: true        # drain to now and exit — for a scheduler
      # per-engine, all optional:
      server_id: 4271            # MySQL replica id
      slot: rivet_orders         # PostgreSQL logical slot
      capture_instance: dbo_orders  # SQL Server (required for sqlserver://)
    destination: { type: gcs, bucket: my-bucket, prefix: cdc/orders }
```

```bash
rivet run --config cdc.yaml      # captures, writes typed Parquet, records the run
rivet metrics -c cdc.yaml        # the CDC run appears with mode=cdc, like a batch
```

A `mode: cdc` export reuses the export's `table`, `destination`, and `format`; the
`cdc:` block carries only the CDC-specific knobs.

**`initial: snapshot` — the safe switch, enforced by construction.** On the
first run (no anchor yet) rivet performs, in order: ① create the resume anchor
(PostgreSQL slot / MySQL binlog checkpoint / SQL Server max-LSN checkpoint),
② run a full batch snapshot of each table into
`<destination>[/<table>]/snapshot/` (its own parts + `manifest.json` +
`_SUCCESS`), ③ drain the change stream. Because the anchor predates the
snapshot read, a change landing mid-snapshot appears in **both** the snapshot
and the stream — an overlap the PK + `__op` dedupe absorbs, never a gap.
Subsequent runs skip the snapshot because the state DB records it as done (`cdc_snapshot` — the authoritative signal; the `snapshot/_SUCCESS` marker remains a legacy co-signal, so re-snapshotting requires clearing BOTH; a snapshot whose run did not pass `--validate` is recorded in neither, so the next run takes it again) and go straight to draining;
a run that crashes mid-snapshot re-snapshots on retry (the anchor stays put, so
nothing is lost). A first run that ends in an error before anything was delivered (no baseline done, no part written) releases the anchor it created: it drops the PostgreSQL slot, deletes the checkpoint file and forgets the captured-tables record, so the next run starts the stream clean; a slot or checkpoint that existed before the run is never dropped. A PostgreSQL slot that existed is moved to the present before the baseline when the stream starts over (no checkpoint, no baseline taken or half-taken, no file at the destination): the changes it held are older than the rows the baseline reads, and replayed after it they would put older values back. The move waits for the transactions open at that moment, as the creation of a slot does. A first run whose baseline wrote a part and then stopped (its `manifest.json` could not be written, a later chunk failed, it did not pass `--validate`) keeps the anchor and says so, so the next run takes the table again and captures every change made since, a delete included. A kept PostgreSQL slot holds WAL until a run succeeds; to give the export up, run the command the warning prints. If the release itself fails the run keeps its exit code and prints `RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED` with the object and the command that removes it. Once any snapshot completed, a MISSING server-side anchor
(a dropped PostgreSQL slot) is a loud error, never a silent re-anchor — see
"A vanished slot" below. Load order downstream: the snapshot prefix as the base table,
then MERGE the CDC parts. MySQL / SQL Server require `cdc.checkpoint:` with
`initial: snapshot` (it is the anchor); PostgreSQL anchors in the slot.

```yaml
  - name: orders_cdc
    table: orders
    mode: cdc
    format: parquet
    cdc: { initial: snapshot, checkpoint: /var/lib/rivet/orders.ckpt, until_current: true }
    destination: { type: gcs, bucket: my-bucket, prefix: cdc/orders }
```

**`cdc.backfill:` — the baseline by reference, for tables that disagree.**
`initial: snapshot` synthesizes one single-connection `mode: full` scan per
captured table. That is right for a small table and wrong for a large
one — a 313M-row table read end to end on one statement runs into
`tuning.statement_timeout_s` (300 s by default) long before it
finishes, while the same table as a batch export, keyset-paged with `parallel: 4`,
takes ~22 minutes. And a multiplex stream's tables do not agree on how they are
read: one has a unique `id` and keysets, another has only a non-unique index and
must range-chunk.

So the baseline is declared by REFERENCE — each captured table names the ordinary
batch export that already describes how to read it:

```yaml
exports:
  - name: orders                 # an ordinary export; `rivet init` already writes it
    table: orders
    mode: chunked
    chunk_by_key: id             # keyset
    parallel: 4
    chunk_checkpoint: true       # the baseline is resumable
    format: parquet
    destination: { type: gcs, bucket: my-bucket, prefix: exports/orders/ }
    columns: { price: decimal(10,2) }

  - name: app_cdc
    tables: [orders]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: /var/lib/rivet/app.ckpt
      backfill: auto             # or: [orders, …]
    destination: { type: gcs, bucket: my-bucket, prefix: cdc/ }
```

`auto` pairs each entry of `tables:` with the export whose `table:` names it;
a list names them explicitly. One `rivet run` then does anchor → baseline → drain,
and the ordering is what makes it safe: the anchor is taken before the first row
is read, so a row changed mid-baseline also arrives on the stream and the
current-state view keeps the higher `(__pos, __seq)`.

What the leg borrows and what stays its own is the whole design. **Borrowed:**
mode, `chunk_by_key` / `chunk_column`, page size, `parallel`, `chunk_checkpoint`,
`tuning` and the column types. **Its own:** the name, the `<destination>/<table>/snapshot/`
prefix, the format and the meta columns — so the referenced export contributes a
recipe, never a second load target, and every load invariant that holds for a
synthesized leg holds unchanged here. Types MERGE (the recipe's, with a qualified
`"table.column"` key on the CDC export still winning); a column both sides declare
**differently** is refused, because the two legs write into one `<table>__changes`
and one column cannot have two types.

The run loop skips an export that is named as a backfill recipe, so a full
`rivet run` reads each table once — `rivet run -e orders` still exports it on its
own. An interrupted baseline resumes on the next plain `rivet run` from its chunk
checkpoints (range-chunked and keyset legs alike, both live-proven against a crash
after the first page — no `--resume`, no synthesized name; a leg whose recipe
changed after the crash names `rivet state reset-chunks -e <leg>`) and
leaves the anchor alone; once a table's baseline is recorded (per table, in the
state DB), later runs go straight to the drain. `cdc.initial:` and `cdc.backfill:`
both describe the first run's baseline, so config load refuses the pair.

**Multiple CDC exports: each owns its stream resources.** A PostgreSQL slot has
ONE consumer (a shared slot is advanced past changes the other export never
read), a MySQL `server_id` has ONE connection (the server kills the older one),
and a checkpoint file has ONE writer. Config validation rejects two `mode: cdc`
exports that resolve to the same slot / `server_id` / checkpoint — **including
the defaults** (`rivet_slot`, `4271`): a multi-table CDC config must set them
explicitly per export:

```yaml
exports:
  - name: orders_cdc
    table: orders
    mode: cdc
    cdc: { slot: rivet_orders, checkpoint: /var/lib/rivet/orders.ckpt }
    ...
  - name: users_cdc
    table: users
    mode: cdc
    cdc: { slot: rivet_users, checkpoint: /var/lib/rivet/users.ckpt }
    ...
```

**Or multiplex: several tables through ONE stream (`tables:`).** N single-table
exports cost N slots — and PostgreSQL decodes the WAL once **per slot** (MySQL:
N binlog connections). One export with `tables:` rides a single slot/connection
and a single checkpoint, and routes each table's changes to its own sub-prefix
(`<destination>/<table>/`, each with its own parts + `manifest.json` +
`_SUCCESS` — exactly like N exports, minus the N−1 slots):

```yaml
exports:
  - name: app_cdc
    tables: [orders, users, payments]
    mode: cdc
    format: parquet
    cdc: { slot: rivet_app, checkpoint: /var/lib/rivet/app.ckpt, until_current: true }
    destination: { type: local, path: /data/cdc }   # → /data/cdc/orders/, /data/cdc/users/, …
```

The resume position is a property of the *stream*, so the at-least-once
sequence generalises: every table's buffered part is flushed **before** the one
checkpoint/ack advances — a crash mid-roll re-reads for all tables rather than
losing any one of them.

**`columns:` overrides on a multi-table export** support two key shapes: a bare
column name applies to **every** captured table that has it, and a qualified
`"table.column"` key targets one table and **wins** over the bare key there —
so same-named columns needing different treatments never collide:

```yaml
    columns:
      amount: "decimal(20,4)"          # every table's `amount`
      "legacy_orders.amount": text     # …except this one
```

A qualified key naming a table the export does not capture is a **config
error** (a typo must fail at load, never silently miss its target), and a key that
names no column of any captured table it applies to stops the run before it writes
(`RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN`).

**Whole-database CDC across engines — and why the config shape differs.**
`tables:` multiplexing is for **PostgreSQL, MySQL and Oracle**, and that is a property of the
*engine*, not a rivet or driver limit. MySQL exposes one server-wide binlog,
PostgreSQL one logical slot and Oracle one redo log per database — a single stream carrying every table's changes, so
rivet reads it once and routes by table (and two exports sharing the
slot/`server_id` would collide — exactly the scarce resource the one-stream form
conserves). SQL Server has no such stream: CDC is enabled **per table**
(`sys.sp_cdc_enable_table`) and read through a **per-capture-instance** function
(`cdc.fn_cdc_get_all_changes_<instance>`) — there is no server-wide "all changes"
surface to tap, so capture is inherently per-table. Use **one export per table**
there, each with its own `capture_instance`; sharing a `capture_instance` between
exports is safe (the change-table poll is read-only and resume state lives in the
per-export checkpoint), and per-table exports never collide (no slot / `server_id`
— the change tables are populated by one shared capture Agent regardless of how
many readers).

The **operator flow is identical across the three SQL engines**, only the config
shape differs (MongoDB's whole-database change stream uses the same `mode: cdc`
config shape — see [mongodb.md](mongodb.md)):

- `rivet init --mode cdc` (no `--table`) scaffolds the whole database on every
  engine — **one** `tables:` export on MySQL (and on PostgreSQL when every table
  is in the `public` schema; mixed schemas fall back to per-table exports),
  **one export per table** (distinct `capture_instance`) on SQL Server — so you
  never hand-list tables. Over two or more tables on MySQL/PostgreSQL the stream
  gets `backfill: auto` and one batch recipe per table (the baseline read), and
  its `load:` may carry `tables: { <table>: { pk, partition, cluster_by, … } }`
  so each captured table has its own warehouse shape. A single table that can be
  paged by a key (an integer chunk column or a keysettable primary key; not a table
  named `snapshot`; a name usable unquoted; on MySQL, or on PostgreSQL with the table
  in `public`) takes the same shape: one batch recipe and one CDC export with
  `backfill: auto`, no `initial: snapshot`. A single table that cannot be paged, or
  on another engine or a non-`public` PostgreSQL schema, keeps `initial: snapshot`.
- `rivet run -c <config>` drains the whole set; add `--parallel-export-processes`
  to run SQL Server's per-table exports concurrently.
- `rivet validate -c <config>` descends into every table's prefix **and** its
  `initial: snapshot` sub-dataset on every engine, so one command certifies the
  whole stream.

The per-table vs one-stream split is connection/resource **topology**, not
throughput or memory: PostgreSQL and SQL Server read up to a part `rollover` of
changes per batch and MySQL a small portion, whatever the table count. Each run produces the standard
per-export summary block and an `export_metrics` row (rows / files / bytes /
duration / status), so CDC shows up in `rivet metrics` and the run aggregate
exactly like a batch export. **TLS:** unlike the CLI (which is loopback-only),
the config path passes `source.tls` to the change stream — so a remote source over
TLS requires the `tls:` block, and a remote host without it is refused before any
connection (the same gate the batch path uses).

## The four models

Rivet normalises four different source mechanisms behind one `ChangeStream`:

| engine | mechanism | model |
| -------- | ----------- | ------- |
| **MySQL** | binlog (ROW) streamed as a replica | push — the client reads the log directly |
| **PostgreSQL** | logical replication slot (`pgoutput`; `test_decoding` on 12 and 13) | poll the slot via `pg_logical_slot_peek_binary_changes()` or `pg_logical_slot_peek_changes()` |
| **SQL Server** | `cdc.*` change tables the capture Agent extracts | poll the change function by LSN window |
| **MongoDB** | whole-database change stream (`db.watch()` over the oplog) | tailable stream; the resume token checkpoints the position (JSON-blob image — see [mongodb.md](mongodb.md)) |
| **Oracle** | LogMiner over the redo logs, mined from `CDB$ROOT` | poll: each run mines `[checkpoint, SCN at open]` with `COMMITTED_DATA_ONLY` ([ADR-0037](../adr/0037-oracle-cdc-logminer.md)) |

MySQL and PostgreSQL expose the log to the client; SQL Server does not — there a
server-side Agent extracts the log into change tables that rivet polls.

---

## Permissions & prerequisites

### MySQL — the binlog grants

Rivet registers as a **replica** and streams the binlog. Least privilege:

```sql
CREATE USER 'rivet_cdc'@'%' IDENTIFIED BY '***';

-- read the binlog stream (register as replica, COM_BINLOG_DUMP).
-- Server-wide: REPLICATION SLAVE cannot be scoped to a database/table.
GRANT REPLICATION SLAVE  ON *.* TO 'rivet_cdc'@'%';

-- read the current binlog coordinate (SHOW MASTER STATUS) when starting
-- without a checkpoint.
GRANT REPLICATION CLIENT ON *.* TO 'rivet_cdc'@'%';

-- OPTIONAL: read the value a column added with a DEFAULT has in the rows older than
-- it (information_schema.INNODB_COLUMNS). Without it the stream stops at such a column.
-- PROCESS also shows the statements other sessions run.
GRANT PROCESS ON *.* TO 'rivet_cdc'@'%';

-- ONLY for `--output`: rivet resolves the table's column types with
-- `SELECT * FROM <table> LIMIT 0` (metadata only, no rows). Not needed for NDJSON.
GRANT SELECT ON `app`.`orders` TO 'rivet_cdc'@'%';

FLUSH PRIVILEGES;
```

Server configuration (`my.cnf` `[mysqld]`, or `SET GLOBAL` + restart where
allowed):

```ini
log_bin           = ON       # binary logging on (often already on for replication/PITR)
binlog_format     = ROW      # rivet needs row images, not statements — MIXED/STATEMENT will not work
binlog_row_image  = FULL     # full before/after image — REQUIRED for the after-image / MERGE shape;
                             # MINIMAL drops unchanged columns and breaks "overwrite all columns"
binlog_row_metadata = FULL   # REQUIRED (8.0.1+): column names in every TABLE_MAP; rivet refuses MINIMAL
server_id         = 1        # any unique id for the source; rivet uses a DIFFERENT --server-id
```

Notes:

- **`REPLICATION SLAVE` is server-wide by design.** You cannot grant binlog
  access for one database only — the binlog is a single server-wide stream. Scope
  data exposure with `--table` (rivet filters client-side) and the `SELECT` grant.
- **A `server_id` has one reader.** The server ends the older stream when another reader connects
  with its id; rivet stops with `RIVET_SOURCE_CDC_PREREQUISITE`, exit 1, and the next run resumes
  from the checkpoint. Give rivet a `--server-id` no other replica uses.
- **Connect CDC *directly* to MySQL — not through ProxySQL / MaxScale.** The binlog
  stream is `COM_BINLOG_DUMP`, a replication protocol query proxies don't carry; the
  batch path can go through a pooler, CDC cannot. Rivet probes the connection and
  fails fast with this exact reason if it sees a proxy, so point the source at the
  MySQL host (the replication endpoint), not the proxy port.
- **`binlog_row_metadata = FULL` is required, and it is NOT MySQL's default.**
  Under `MINIMAL` the binlog carries no column names, so values could only be
  mapped by position, and after a column reorder or `ALTER` they land under the
  wrong names. rivet refuses instead: the run fails at open with
  `RIVET_SOURCE_CDC_PREREQUISITE`, and `rivet doctor` fails the "CDC binlog
  server config" check. Fix it with `SET PERSIST binlog_row_metadata = FULL;`
  (needs `SYSTEM_VARIABLES_ADMIN` or `SUPER`), or `binlog_row_metadata = FULL`
  under `[mysqld]` and a restart. Events already written under `MINIMAL` stay
  nameless after the switch: a run that reaches one of a captured table fails
  with `RIVET_SOURCE_CDC_UNDECODABLE`, naming the table and the binlog position,
  and writes no part. If the export already had a checkpoint,
  [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream after the switch. MySQL before
  8.0.1 has no such variable and is refused for the same reason.
  Under `FULL` the table map also carries the ENUM and SET labels, which is the
  only place a label with a character outside the Basic Multilingual Plane (an
  emoji) survives: MySQL prints it as `?` in `information_schema.columns`,
  `SHOW COLUMNS` and `SHOW CREATE TABLE`. rivet reads those labels from the
  table map; a cell whose label can only come from the catalog's `?` stops the
  run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`, naming the table, the column and
  the `SET PERSIST binlog_row_metadata = FULL;` remedy, and never delivers `?`.
- `binlog_row_image = FULL` is MySQL's default; the risk is a source that has set
  it to `MINIMAL` to shrink the binlog — that path needs the column-mask MERGE,
  not the simple overwrite (see [Output shape](#output-shape)).
- **JSON documents arrive as MySQL prints them**, the same text a batch export delivers,
  with a `DECIMAL`, a date, a time or bytes inside them too. An `UPDATE` logged under
  `binlog_row_value_options = PARTIAL_JSON` is delivered as the whole document after it.
  One value differs on purpose: MySQL 8.0 and 8.4 (measured on 8.0.13, 8.0.20, 8.0.46 and
  8.4.13) print a `TIME` of 32 hours or more inside a document as another time, `838:59:59` as
  `630:59:59`; 9.7.4 prints it right. A batch export and the snapshot of a stream carry the
  server's text; the change stream delivers the stored time.
- **Amazon RDS / Aurora MySQL: two managed-only settings, and neither is in
  `my.cnf`.** Both were diagnosed the hard way on a customer replica, a day apart.
  1. **Binary logging follows automated backups.** With backup retention at 0 the
     instance runs `log_bin = 0` no matter what the parameter group says, and
     `SHOW BINARY LOGS` answers `ERROR 1381 (HY000): You are not using binary
     logging`. Set backup retention above zero (this restarts the instance), then
     `binlog_format = ROW`, `binlog_row_image = FULL` and `binlog_row_metadata =
     FULL` in the parameter group. A read replica also needs
     `log_replica_updates = 1` to re-log what it applies.
  2. **`binlog_expire_logs_seconds` does not govern retention here.** RDS purges a
     binlog as soon as the engine itself no longer needs it — typically within
     minutes — so a checkpoint written by one run is unreadable by the next and
     the resume fails with **ERROR 1236**. Measured: a checkpoint taken at 13:42
     was already past retention at 13:59. Set the managed knob instead, sized well
     above the CDC cadence:

     ```sql
     CALL mysql.rds_set_configuration('binlog retention hours', 72);
     CALL mysql.rds_show_configuration;   -- confirm
     ```

  The filenames are the tell: `mysql-bin-changelog.NNNNNN` is RDS's naming, so an
  `ERROR 1236` naming one of those is this, not `PURGE BINARY LOGS`.

#### MySQL — column grants (`source.columns_from: grants`)

The binlog carries every column of a row. Under `source.columns_from: grants` rivet
reads and delivers only the columns the account may `SELECT`, in every mode. Batch reads
are enforced by the server (the `SELECT` names only readable columns). The change stream is a
client-side projection: the binlog carries every column of a changed row to rivet, which drops
the unreadable ones before anything is written. That is data minimisation, not access control.
`rivet check` prints this boundary and a change-stream run logs it at start.

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rivet_cdc'@'%';
GRANT SELECT (id, name, email) ON `app`.`users` TO 'rivet_cdc'@'%';  -- not `pass`
```

```yaml
source:
  type: mysql
  url_env: DATABASE_URL
  columns_from: grants
```

| Mode | What is read |
|---|---|
| Batch `table:` (full, chunked, incremental, time_window, partition, split) | `SELECT <readable columns>` |
| Batch `query:` | The query as written; a hidden column is refused by MySQL (`1142`) |
| `cdc` + `initial: snapshot` | `SELECT <readable columns>`, then the stream projected to them |
| `cdc` + `backfill: auto` | Each recipe export reads `SELECT <readable columns>` |
| `cdc` + `until_current: false` | The stream projected; a grant change in the binlog stops the run (below) |

| What | Behaviour |
|---|---|
| Readable set | Each column is judged by the server: a `PREPARE SELECT <col>` per column, read at run start |
| Hidden column | Never in a Parquet part, a schema, the spill, the state DB, `check --target` or the load plan |
| Column added later | Not delivered (fail-closed) until a grant covers it and a new run starts |
| One value per run | The readable set is read once before the anchor and shared by the snapshot legs, the stream open and the mid-run re-reads. A grant change between that read and the stream open is refused with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), never delivered as a mix of two column sets. A snapshot leg whose `SELECT` is denied because a column was revoked after that read is the same refusal (exit 2, re-run), not a stale-plan failure |
| Grant change between runs | Takes effect on the next run |
| Policy switched on or off over existing state | Takes effect on the next run, as a grant change does: the schema-drift check reports the columns that disappeared (or appeared) per `on_schema_drift`. Values already delivered stay where they are (switching on does not remove a hidden column from earlier parts or from the warehouse), and switching off does not backfill the earlier changes. Re-baseline the stream to start clean |
| Grant change during a run | Under the policy, a statement in the binlog that is not a row change and not the frame of a transaction (`BEGIN`, `COMMIT`, `ROLLBACK`, `XA ...`, `SAVEPOINT ...`, in exactly the text the server writes) marks a re-read of the grants. The re-read is taken before the next row event of a captured table (its table map), or at the end of the stream, so consecutive statements and the events between them share one: writes to other tables, and the `Rows_query` (`binlog_rows_query_log_events`), user-variable, `INSERT_ID`/`LAST_INSERT_ID` and `RAND` events that carry no row. Any other or unknown event takes the re-read at once. It logs in afresh (so database-level and global privileges and login-time roles are seen as they are now, not as the session cached them); a captured table whose readable column set changed → `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), nothing past it delivered, and a re-run resumes under the new grants; a statement that changed no readable column set does not stop the stream. No statement is read to decide this: the statement kinds that can change privileges (`GRANT`, `REVOKE`, `CREATE`/`ALTER`/`DROP USER`, `SET DEFAULT ROLE`, `FLUSH PRIVILEGES`, anything inside a procedure) all take the same path. Row changes inside `BEGIN ... COMMIT` cost no re-read. Cost: a connection is opened at most once per privilege or DDL statement outside a transaction (writes alone open none); events in between decide only how many statements share one re-read. Measured: 40 consecutive statements, privilege or not, open at most 8 more connections as the run's account than 2 do (live cell `privilege_statements_in_the_backlog_cost_the_server_a_bounded_number_of_connections_mysql`), and so do 40 privilege statements each followed by a write to a table the export does not capture (live cell `writes_to_other_tables_between_privilege_statements_cost_the_server_no_connection_mysql`, whose check is that bound) |
| A statement that names a captured table | Under the policy, any statement in the binlog (other than the frame of a transaction) whose bytes contain the name of a captured table, in any case and in any database (`orders` for `shop.orders`), stops the stream before it unless it is one of the [statements read past](#mysql-statements-read-past-under-the-policy), naming the table, with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5) when the statement is a `TRUNCATE` or `DROP` spelled exactly as the configured name and with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) for every other statement that names it; nothing past it is delivered and the checkpoint stays before it. The remedy is the re-baseline the message ends with (`GRANT SELECT` on the columns the export needs first if they are missing). A table name inside a longer name (`orders_archive`), or next to a multibyte character, matches too: that is an over-stop, accepted. Column names are not matched. A column-level `GRANT` or `REVOKE` on a captured table names it and stops the same way; a privilege statement that names no captured table (`REVOKE SELECT ON db.* ...`, `ALTER USER`, `SET DEFAULT ROLE`) takes the re-read of the row above. The match does not lex the statement, so a comment, a quote, a version comment or the client character set cannot hide a name from it |
| Partial row image | A change written with `binlog_row_image` = `MINIMAL` or `NOBLOB` (a session override counts) is refused with `RIVET_SOURCE_CDC_PREREQUISITE` before it is projected: its values cannot be placed under the table's column names. Setting `binlog_row_image = FULL` fixes only the changes written after it: the refused change stays in the binlog and a re-run is refused again. Set FULL for every writer, then re-baseline the stream (the refusal prints the steps; the same ones as for a lost log position) |
| Update of hidden columns only | Not delivered; the checkpoint advances over it exactly as it does without the policy (so does an update of a table the export does not capture) |
| A column of a captured table is renamed (`RENAME COLUMN`, `CHANGE`) while the stream has a backlog | MySQL does not move column privileges with a rename, so the old name's changes cannot be placed under the new name. Refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5), naming the table; the statement names the table, so the name rule above stops it too. The checkpoint stays before it and the remedy is the re-baseline the message ends with. Without the policy a rename is delivered as before |
| A captured table is renamed (`RENAME TABLE t TO t_old, t_new TO t`, `ALTER TABLE t RENAME [TO] t2`) while the stream has a backlog | MySQL does not move privileges with a rename: they stay with the name, so the table now under a name is not the one its readable columns were granted on. Refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) when either the old or the new name is a captured table, naming the table; the checkpoint stays before the statement, and the remedy is the re-baseline the message ends with, after a `GRANT SELECT` on the columns of the table that holds the name now. A rename between tables the run does not capture, whose statement does not contain a captured name, is read as before. Without the policy such a rename is refused with `RIVET_SOURCE_CDC_TRUNCATED`, see [Another table under a captured name](#another-table-under-a-captured-name) |
| Key column not readable | The key the export uses (`load.pk` if declared, else the primary key) is judged by the server once, before the anchor: a key the account may `SELECT` is accepted even when the listing hides it (a generated invisible primary key). Otherwise refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` before anything is read or written |
| `cursor_column`, `chunk_column`, `chunk_by_key`, `time_column` or `partition_by` naming a hidden column | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE`, naming the column and the setting, before the read |
| Sealed plan applied after a `REVOKE` | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` naming the column; run `rivet plan` again |
| Schema change (`ADD COLUMN`) | A nullable column added without a default is read past: the column is NULL in every earlier row at the source and at the destination. Under a column-level grant it is not delivered until a grant covers it (a column-level `GRANT` names the table and stops the stream, see above): each run warns with the names of the columns it leaves out once it reads a change of the table (MySQL does not list them to the account, so a run without changes, `check` and `doctor` cannot). While a run is open the re-read above still refuses it once with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), and the next run delivers the new column. A column added with a default, `NOT NULL` or a generated value stops the stream (exit 5, re-baseline): MySQL writes no row event for the value the earlier rows got. A readable column set that changes without a statement naming the table (a database-level `GRANT`, a role) is reported as `RIVET_SOURCE_CDC_GRANTS_CHANGED`, naming the column that appeared or was lost |
| No readable column | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` |
| Without `columns_from` | A column-grant account is refused by MySQL (`1142`) at the `SELECT *` of `rivet run` (a fresh run). `rivet cdc` (the CLI, which reads no config and so never applies the policy) resumed from a checkpoint prints every column the binlog carries |

##### MySQL statements read past under the policy

Each statement is judged by its own text, never by the table as it is now: the log may hold several
`ALTER`s since the statement, and a table whose columns were swapped twice looks unchanged. A
statement is read past only when every part of it is on this list; anything else that names a
captured table stops the stream.

| Statement | Read past |
|---|---|
| `ALTER TABLE` | `ADD INDEX`, `KEY`, `UNIQUE`, `FULLTEXT`, `SPATIAL` or `CHECK`; `DROP INDEX`, `KEY`, `FOREIGN KEY` or `CHECK`; `RENAME INDEX`; `ALTER INDEX ... VISIBLE` or `INVISIBLE`; `ALTER COLUMN ... SET DEFAULT` or `DROP DEFAULT`; `ENGINE = InnoDB`, `FORCE`, `COMMENT`, `AUTO_INCREMENT`, `ROW_FORMAT`, `KEY_BLOCK_SIZE`, `STATS_*`, `ALGORITHM`, `LOCK` |
| `ALTER TABLE ... ADD COLUMN` | One nullable column with no default (or `DEFAULT NULL`), not a `TIMESTAMP`, in any position |
| `CREATE INDEX`, `DROP INDEX` | Every form but a drop of the primary key |
| `ANALYZE TABLE`, `OPTIMIZE TABLE` | With table names only |

Still a stop: a column renamed, dropped, retyped or hidden, `CONVERT TO CHARACTER SET`, a change of
the primary key, `ADD FOREIGN KEY` (MySQL does not log the rows its cascades change), a partition
clause, a table swap by gh-ost or pt-online-schema-change, and any statement with a line comment, an
executable comment (`/*! */`), a backslash, a double quote or a character outside ASCII.

Limits:

- Every source engine enforces the policy: MySQL here, PostgreSQL, SQL Server, Oracle and MongoDB in their sections below.
- The binlog still leaves the server in full: the filter is in rivet, not in MySQL.
- Without `columns_from: grants` a column added with a default does not stop the stream where the server keeps the value its earlier rows hold: see [A column added with a default](#a-column-added-with-a-default).
- Why a name match is enough, where the stream cannot read a statement: a captured name is built of ASCII letters, digits, `_` and `.` (the stream's open refuses any other); every client character set MySQL allows (it refuses `ucs2`, `utf16`, `utf16le` and `utf32`) writes ASCII as the same ASCII bytes; a comment cannot split an identifier (`ord/**/ers` is two words); an identifier has no escape that spells a letter another way (a doubled backtick is a different name); and DDL run from a procedure or `EXECUTE` is logged with its own text, naming what it changes. A statement that changes a captured table therefore carries its name as bytes, and the match finds it.
- Where the server folds case (`lower_case_table_names` 1 or 2, read when the stream opens) the name in a statement can be spelled with characters that are not the ASCII letters of the configured name: the server folds the Kelvin sign (`U+212A`) to `k` and `U+0130` to `i`. So under a folding server a name matches when it matches under ASCII case folding with a non-ASCII unit allowed to stand for one `k` or one `i` and for no other letter (a unit is a byte of `0x80` or more, with one ASCII byte after it when the client character set writes the character with two or more bytes; one letter may be spelled by up to four such units). The argument: the server folds one character to at most one ASCII character, and the characters it folds are the ones the MySQL 8.0.46 and 8.4.13 collation corpus lists in its `folds` header (`U+0130` to `i`, `U+212A` to `k`); every non-ASCII character of an allowed client character set starts with a byte of `0x80` or more; ASCII never folds to a non-ASCII character. The rule over-matches (`ship` also matches `sh<non-ASCII>p` when that was never folded to `i`), and an over-match is an accepted over-stop, not a delivered loss; text in another script (Chinese, Cyrillic) cannot stand for a letter other than `k` or `i`, so a name that holds any other letter is never matched by it. With `lower_case_table_names = 0` the rule is the exact ASCII-case-insensitive byte match above, as before. The match runs on the bytes the statement was logged with, so it holds whatever the client character set, and a spelling the server folds (`TRUNCATE TABLE shop.KINDS`, or the Kelvin sign for `k`) is refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) like any other statement that names the table (`RIVET_SOURCE_CDC_TRUNCATED` is the code of a `TRUNCATE` or `DROP` spelled exactly as the configured name). Without `columns_from: grants` the statement is read, not matched by bytes, and a statement is matched to its table by the exact fold of the server: on a folding server the ASCII letters of the name match in either case, and `U+0130` and `U+212A` match `i` and `k` only in the spelling the client character set gives them (`C4B0` and `E284AA` in utf8mb3, utf8mb4 and binary, `81309032` and `8136BF32` in gb18030, `8FAAC4` and nothing for `k` in ujis and eucjpms, `DD` and nothing for `k` in latin5; no other character set can spell them). A name that holds no letter the fold changes is compared exactly, so a table whose name only resembles a captured one (another script, an accented letter) is not stopped on. On `lower_case_table_names` = 0 the compare is exact, as before.
- Without `columns_from: grants`, and under it, more statements that remove or move the rows of a captured table without a row event stop the stream before them with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5; the re-baseline the message ends with is the remedy): `DROP DATABASE` or `DROP SCHEMA` of a database that holds a captured table (message: ``database `X`, which holds a captured table, was DROPped``), and `ALTER TABLE ... TRUNCATE PARTITION`, `DROP PARTITION` or `EXCHANGE PARTITION` of a captured table, an `EXCHANGE PARTITION` that swaps one in, or `DISCARD TABLESPACE` or `IMPORT TABLESPACE` of a captured table or of its partitions (message: ``captured table `shop.kinds` had a partition truncated, dropped or exchanged, or its tablespace discarded or imported``). MySQL logs none of them as row events, so every row they take out would stay live in the destination. Before this change they passed without a stop when `columns_from: grants` was off. `ANALYZE`, `OPTIMIZE`, `REBUILD` and `REORGANIZE PARTITION` change no row and continue. A table of the same name in another database is not the captured one, also when `table:` holds the bare name, and its statements continue. A `TRUNCATE`, `DROP TABLE` or statement-format write that the server resolves to a captured table through its case fold (`TRUNCATE TABLE SHOP.KINDS` on `lower_case_table_names` = 1) stops the same way; before this change it passed.
- `DROP DATABASE` of a database that holds a captured table is refused when the next run starts, or by the grants re-read, with `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1), as before: a table that is gone cannot be told from one whose columns were revoked, and the message asks for a `GRANT SELECT` that cannot be given on a table that does not exist. To get past it, re-create the table, `GRANT SELECT` on the columns the export needs, and re-baseline the stream (delete the checkpoint and the export's `cdc_snapshot` rows, move the destination files out, as the message of the other stops prints), or drop the table from the export.
- A grant change not written to the binlog (`sql_log_bin = 0`, a direct `mysql.*` edit without `FLUSH PRIVILEGES`) takes effect on the next run only.

#### PostgreSQL - column grants (`source.columns_from: grants`)

Logical decoding does no column privilege check: the `test_decoding` output rivet reads carries every
column of a changed row of every table the slot sees. Under `source.columns_from: grants` rivet delivers
only the columns the account may `SELECT` (column-level and table-level grants, judged by the server with
`has_column_privilege`), in every mode. Batch reads are enforced by the server (the `SELECT` names only
readable columns). The change stream is a client-side projection: the unreadable columns of a captured
table are dropped while the change is parsed, before it is buffered, spilled, recovered from TOAST or
written. That is data minimisation, not access control: restrict the replication account itself if the
values must not reach the host. `rivet check` prints this boundary and a change-stream run logs it at start.

```sql
GRANT SELECT (id, name) ON app.users TO rivet_cdc;  -- not `pass`
```

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  columns_from: grants
```

| What | Behaviour |
|---|---|
| Readable set | Each column is judged by `has_column_privilege(.., 'SELECT')`, read once before the anchor and shared by the snapshot legs, the stream open and every batch read |
| Hidden column | Never in a Parquet part or its schema |
| Column added later | Not delivered until a grant covers it. `run`, `check` and `doctor` warn with the names of the columns left out; values written before the grant are not delivered later |
| Grant change during a run | The readable set is read again at each batch of the slot, after the batch is peeked and before any of its rows is processed. A captured table whose readable set changed (a `REVOKE`, a `GRANT`, an `ALTER TABLE` under a table-level grant) is refused with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), nothing of that batch delivered and the checkpoint kept; a re-run reads the grants as they are now and resumes. A `REVOKE` that is undone before the next read is not seen |
| Grant change since the read | The same refusal when the stream opens, before the slot is created |
| Update of hidden columns only | Under `REPLICA IDENTITY FULL` (both images in the slot) the update is not delivered and the checkpoint advances over it. Under the default identity the slot carries no old image, so it cannot be told from an update of a readable column: it is delivered with the readable columns |
| Key column not readable | The key the export uses (`load.pk` if declared, else the primary key) is judged by the server once, before the anchor; refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` before anything is read or written |
| No readable column | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` |
| `cursor_column`, `chunk_column`, `chunk_by_key`, `time_column` or `partition_by` naming a hidden column | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE`, naming the column and the setting, before the read |
| Tables the export does not capture | Not projected: their changes are not delivered |
| Without `columns_from` | A column-grant account is refused by PostgreSQL (`42501`) at the snapshot `SELECT *`; the change stream reads every column |

Limits:

- The slot leaves the server in full: the filter is in rivet, not in PostgreSQL.

#### MongoDB - fields granted through a view (`source.columns_from: grants`)

MongoDB has no column privileges. Under `source.columns_from: grants` the fields rivet delivers
are the fields of a **view** of the collection whose only stage is a `$project` that keeps them
(`_id` must be kept). Batch reads go through the view, and the server enforces it. A change stream
cannot be opened on a view, so a CDC run watches the database and removes the hidden fields from
each event inside the server's stream pipeline: a hidden value never reaches rivet or the
destination, but the account itself can read the collection, so this is data minimisation, not
access control. `rivet check` prints this boundary and a change-stream run logs it at start.

```js
db.createView("users_visible", "users", [{ $project: { name: 1, email: 1 } }])
db.createRole({ role: "rivet_view", privileges: [
  { resource: { db: "app", collection: "users_visible" }, actions: ["find"] },
  { resource: { db: "app", collection: "" }, actions: ["listCollections"] } ], roles: [] })
```

| Mode | What is read |
|---|---|
| Batch (`table:` of the collection) | `SELECT * FROM <view>`; the view's fields only |
| Batch `query:` | Not applicable: a MongoDB source reads a collection |
| CDC snapshot and stream | The collection through the stream pipeline: insert, replace, update (`updatedFields`, `removedFields`, `truncatedArrays`), the post-image and the delete pre-image keep only the view's fields |
| Update of hidden fields only | Not delivered as a row; the checkpoint advances over it |
| Account holds `find` or `changeStream` on the collection itself, or database-wide (batch) | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1): the server would not enforce the view |
| No view, or two views, of the collection; a view that is not a single `$project`; a view that drops `_id` | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1) with the `createView` remedy; nothing read or written |
| Connection without credentials | Refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` (batch) |

Limits:

- A CDC run needs `find` and `changeStream` on the collection (or database-wide); the view protects batch reads, the pipeline protects change events.
- A delete carries its pre-image from MongoDB 6.0 with pre- and post-images enabled on the collection; before that, or without them, it carries only its key.
- A view created, replaced or dropped while a run is open is read by the next run.

### PostgreSQL — the logical slot

Rivet's PostgreSQL reader consumes a logical slot through the **normal SQL
connection** (`pg_logical_slot_peek_binary_changes()`), not the streaming-replication
protocol. That changes what you must grant:

```sql
-- REPLICATION attribute: required to create and read a logical slot, even via
-- the SQL functions (pg_create_logical_replication_slot / _get_changes).
ALTER ROLE rivet_cdc WITH LOGIN REPLICATION PASSWORD '***';

-- ONLY for `--output`: schema resolution (SELECT ... LIMIT 0).
GRANT SELECT ON app.orders TO rivet_cdc;

-- PostgreSQL 14 and newer: the publication the slot is read through. Run by an account
-- with CREATE on the database that owns the tables, before the first rivet run. rivet
-- runs it itself when its own account may. ONLY keeps inheritance children out.
CREATE PUBLICATION rivet_slot FOR TABLE ONLY app.orders;
```

Server configuration (`postgresql.conf`, needs a **restart**):

```ini
wal_level            = logical   # log enough to decode row changes (default is 'replica')
max_replication_slots = 10       # >= 1 (defaults are usually fine)
max_wal_senders       = 10       # >= 1
```

Notes:

- **No `pg_hba.conf` `replication` line is required.** That entry is for the
  streaming walsender protocol; rivet's poll model uses an ordinary connection, so
  the normal `host app rivet_cdc ...` rule suffices. (This is the main way the
  poll model is operationally lighter than streaming CDC tools.)
- **A logical slot pins WAL** until it is consumed/advanced. An abandoned slot
  prevents WAL recycling and **fills the disk** — the number-one PostgreSQL CDC
  foot-gun. Drop unused slots with
  `SELECT pg_drop_replication_slot('rivet_slot');`.
- **The slot's plugin.** On PostgreSQL 14 and newer a slot rivet creates uses `pgoutput`, which
  sends typed binary values and only the captured tables. On 12 and 13 it uses `test_decoding`,
  and so does a stream PostgreSQL cannot publish whole: one that captures a materialized view, one
  that captures a table with a stored generated column on 14 to 17 (`pgoutput` sends its value only
  from 18 on), or one that names no table and so captures the whole database. Neither plugin needs
  an extension. A slot that exists keeps its plugin: a `test_decoding` slot is read as before on every version, a
  `pgoutput` slot on 14 and newer (refused on 12 and 13).
  [`rivet state move-slot`](cli.md#rivet-state-move-slot) moves an old slot to `pgoutput` at the
  position it holds, with no re-baseline. A slot with any other plugin
  (`wal2json`) is refused when the stream opens, before any read, with
  `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) naming the slot and its plugin. Drop the
  slot (`SELECT pg_drop_replication_slot('<slot>')`) and re-baseline the stream, or
  point `cdc.slot` at a new name.
- **`cdc.publication`** (PostgreSQL only; default: the slot name) names the publication a
  `pgoutput` slot is read through; a `test_decoding` slot does not use it.
  - **Who creates it.** rivet, before the slot, when its account has `CREATE` on the database and
    owns the tables. Otherwise the run stops with `RIVET_SOURCE_CDC_PREREQUISITE` and prints the
    `CREATE PUBLICATION` statement for an account that may run it. `rivet check` and
    `rivet doctor` answer the same before the first run. rivet drops a publication of
    its own when it drops the slot it created for a failed first run. When you retire a stream,
    drop both the slot and the publication.
  - **One you create** may hold more tables than the export captures, or be `FOR ALL TABLES`. It
    must send every captured table with all its columns and rows, and publish insert, update,
    delete and truncate. A captured partition must be a member itself: one that is there only
    through its parent leaves the publication on `DETACH PARTITION`, and rows written before it
    is attached again are sent to nobody. Otherwise the run is refused with
    `RIVET_SOURCE_CDC_PREREQUISITE`, naming the statement to run. rivet never alters a
    publication it did not create.
  - **A table with no replica identity.** PostgreSQL refuses the application's `UPDATE` and
    `DELETE` on such a table once it is published. rivet does not publish it, and asks for
    `ALTER TABLE <t> REPLICA IDENTITY FULL` (or a primary key) first.
  - **Stored generated columns.** On PostgreSQL 18 rivet creates its publication `WITH
    (publish_generated_columns = stored)`. One you made without it is refused when a captured table
    has such a column, naming the `ALTER PUBLICATION` to run. On 14 to 17 a table that gets such a
    column while a `pgoutput` slot reads it stops the stream the same way: drop the slot and
    re-baseline, and the new slot is a `test_decoding` one.
  - **A table added to `tables:` later** joins rivet's own publication on the next run. In a
    publication you made, add it yourself first.
  - **Open transactions.** Rows of a transaction that was open while a table joined the
    publication are sent to nobody, so the run waits up to 300 seconds for such transactions to
    end, then stops with `RIVET_SOURCE_CDC_PREREQUISITE`.
  - **Changes the publication does not cover.** Changes written before it existed cannot be sent,
    and rivet stops with `RIVET_SOURCE_CDC_LOG_GAP` when the slot still holds some, whether the
    server fails the read (14 to 17) or only warns and skips them (18). A captured table that
    left rivet's own publication (dropped and created again, or removed by hand) stops the run
    with the same code: drop the slot and re-baseline.
  - **Names.** A name of 0 or over 63 bytes (or one holding a NUL) is refused with
    `RIVET_CONFIG_CDC_SHAPE_INVALID`; the key on a MySQL, SQL Server, MongoDB or Oracle
    source is refused with the same code; two exports that resolve to one publication
    (an explicit name, or a name equal to another export's default, its slot) are refused
    with `RIVET_CONFIG_CDC_RESOURCE_CONFLICT`, like a shared slot.
- **`bit` / `bit varying` columns and arrays of types without an Arrow mapping are delivered as the
  server's text, as batch delivers them.** `test_decoding` prints a bit string as the literal
  `B'110'`; rivet unwraps it to `110`, the text batch writes. An array of a type batch delivers as
  the server's text (`inet[]`, `cidr[]`, `macaddr[]`, `point[]`, `int4range[]`, `tstzrange[]`,
  `bit(n)[]`, `money[]`, `daterange[]` and the like) arrives as the server's own array literal in
  one text column, with no list column; the set is read from the catalog through the same
  function batch uses. A bit string that arrives in any other form is refused with
  `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` rather than delivered as the decoder's text.
- A schema, table or column name that holds `: `, `[` or `]:` is read whole; the line is cut
  at the operation and at each quoted name's closing quote, never at the first separator.

### SQL Server — CDC change tables

SQL Server has **no client-streamable log**. A server-side Agent job extracts the
log into `cdc.*` change tables, which rivet polls. Two distinct privilege levels:

```sql
-- ONE-TIME ENABLE (requires sysadmin or db_owner):
EXEC sys.sp_cdc_enable_db;                         -- creates the cdc schema + capture job
EXEC sys.sp_cdc_enable_table
     @source_schema = N'dbo', @source_name = N'orders',
     @role_name = N'cdc_reader',                   -- gating role for readers (or NULL = no gate)
     @capture_instance = N'dbo_orders',
     @supports_net_changes = 0;

-- RUNTIME READER (what rivet connects as — least privilege):
CREATE USER rivet_cdc FOR LOGIN rivet_cdc;
GRANT SELECT ON SCHEMA::cdc TO rivet_cdc;          -- read the change tables + functions
GRANT VIEW DEFINITION ON dbo.orders TO rivet_cdc;  -- only for a table with computed columns
ALTER ROLE cdc_reader ADD MEMBER rivet_cdc;        -- if a gating role was set above
```

Notes:

- **SQL Server Agent must be running.** The capture job (default ~5 s scan cycle)
  is what populates the change tables. If the Agent stops, the change tables
  silently freeze **and the transaction log can't truncate** — disk pressure. A
  production reader should watch for a non-advancing `sys.fn_cdc_get_max_lsn()`,
  not read "no rows" as "no changes".
- **`ALTER TABLE ... SWITCH` stops the stream.** The server moves the rows of a switched
  partition (or of a whole table that is not partitioned) with no row in the change table, out of
  the captured table or into it. rivet reads the statement from `cdc.ddl_history` and refuses with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5) on every run until you
  [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery). To make the server refuse the
  `SWITCH` instead, enable a partitioned table with `@allow_partition_switch = 0`; the server
  ignores that setting on a table that is not partitioned. A login that may not read
  `cdc.ddl_history` still reads the stream, and every run warns that this check is off.
- **Computed columns.** The change table holds NULL for a computed column, persisted or not, so rivet
  has the server compute it from the stored columns of the same change, by the formula the table has
  now. That needs `VIEW DEFINITION` on the table, `EXECUTE` on a function the formula calls, and every
  column the formula reads in the capture instance. Without them, or when a stored change holds a
  value the formula fails on (a division by zero, on which a `SELECT` of the table fails too), the
  stream stops with `RIVET_SOURCE_CDC_PREREQUISITE`, naming the columns and the server's error. A
  formula that depends on the time or on other tables gives its value at the read, not at the change.
- **Edition gate:** CDC is on Enterprise / Standard / Developer — **not Express or
  Web**. On Express, use Change Tracking instead (different, lighter, but only
  tells you *which* rows changed, not the data).
- Enabling CDC needs `sysadmin`/`db_owner`; the **runtime reader needs only the
  grants** above.
- **Retention:** the cleanup job keeps ~3 days by default. If rivet is offline
  longer than retention, the saved LSN falls below `sys.fn_cdc_get_min_lsn()` and
  the read errors — [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream.

- **A captured text that is not valid in its own encoding stops the stream.** SQL Server stores an
  `nvarchar` with half of a surrogate pair, which has no UTF-8 form. The run stops with
  `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) and names the column. The change table keeps the
  old value, so correct it at the source, then
  [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream.

#### SQL Server — column grants (`source.columns_from: grants`)

SQL Server enforces the policy itself. Batch reads (and the baseline snapshot) `SELECT` an
explicit column list of the columns the login may `SELECT`, each judged by the server
(`HAS_PERMS_BY_NAME(..., 'COLUMN')`). The change stream is read through the capture
instance's `cdc.fn_cdc_get_all_changes_<instance>`, which returns **nothing** to a reader that
may not `SELECT` every column the instance captures. So the instance must capture exactly the
columns the login may read: rivet compares `cdc.captured_columns` of `cdc.capture_instance` to
the readable set at run start and refuses an instance that holds a column the login may not
read (or leaves a readable one out) with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1), nothing read
or written. `rivet check` prints the boundary and a change-stream run logs it at start.

```sql
GRANT SELECT ON dbo.users (id, name) TO rivet_cdc;          -- not `pass`
GRANT SELECT ON SCHEMA::cdc TO rivet_cdc;                    -- read the catalog and change functions
EXEC sys.sp_cdc_enable_table
     @source_schema = N'dbo', @source_name = N'users', @role_name = NULL,
     @capture_instance = N'dbo_users_grants',
     @captured_column_list = N'[id], [name]';                -- exactly the readable columns
```

```yaml
source:
  type: mssql
  url_env: DATABASE_URL
  columns_from: grants
exports:
  - name: users
    cdc: { capture_instance: dbo_users_grants }
```

| What | Behaviour |
|---|---|
| Readable set | One query per table at run start: every column of `sys.columns` with the server's `SELECT` verdict, in `column_id` order |
| Hidden column | Never in a Parquet part, a schema, the spill or the load plan: batch and snapshot select the readable list, the stream reads an instance made of exactly it |
| Column added later | Not delivered until a grant covers it and an instance captures it. `run`, `check` and `doctor` warn with the names of the columns left out |
| Instance captures a column the login may not read | Refused with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) naming the columns and the `sys.sp_cdc_enable_table ... @captured_column_list` statement over the readable ones. Create that instance and point `cdc.capture_instance` at it |
| Instance leaves out a readable column | Refused the same way: every change would miss a column the baseline carries |
| Instance equal to the readable set (a subset of the table) | Read as a whole image |
| Key not readable | The key the export uses (`load.pk` if declared, else the primary key) must be readable; otherwise `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1), nothing read or written |
| `cursor_column`, `chunk_by_key`, `time_column` or `partition_by` naming a hidden column | `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1), naming the column and the setting |
| Grant change between runs | Takes effect on the next run: a revoked column makes the instance wider than the grants and the run is refused as above |
| Batch `query:` | The query as written; a hidden column is refused by the server |
| Without `columns_from` | A column-grant login is refused by the server (`SELECT` denied) at the `SELECT *` |

Limits:

- The login needs `GRANT SELECT ON SCHEMA::cdc` to read `cdc.captured_columns`; without it the policy cannot read the instance and refuses with the setup statement.
- A checkpoint taken on the old (wider) instance cannot resume on the new one: its LSN is below the new instance's minimum and the run stops with `RIVET_SOURCE_CDC_LOG_GAP`. [Re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) with `cdc.initial: snapshot` and a fresh checkpoint.
- A grant change while a run is open is seen when rivet reads each batch of the change table, not when it happens: the run is refused with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) naming what changed, nothing of that batch is delivered, and the next run reads the grants as they are then (a revoked column makes the instance wider than the grants and that run is refused as above). A `REVOKE` undone before the next batch read is not seen. A denied read inside a run ends with the server's error (`RIVET_SOURCE_QUERY_FAILED`).
- `rivet check` needs `VIEW DATABASE PERFORMANCE STATE` for its row-size probe on any account, with or without the policy.

### Oracle — LogMiner

Oracle CDC reads the redo logs through LogMiner, which ships with every edition
(Free included) and needs no GoldenGate licence. rivet never sets
`ENABLE_GOLDENGATE_REPLICATION` (that one does need the licence).

```sql
-- ONCE, as SYSDBA in CDB$ROOT:
SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;              -- minimal logging
CREATE USER c##rivetcdc IDENTIFIED BY … CONTAINER = ALL;
GRANT CREATE SESSION, SET CONTAINER, LOGMINING TO c##rivetcdc CONTAINER = ALL;
GRANT EXECUTE_CATALOG_ROLE TO c##rivetcdc CONTAINER = ALL;
GRANT SELECT ON v_$database TO c##rivetcdc CONTAINER = ALL;   -- and the same for
--   v_$archived_log, v_$log, v_$logfile, v_$logmnr_contents, v_$logmnr_logs, v_$transaction,
--   v_$pdb_incarnation
-- OPTIONAL: the value a column added with a DEFAULT has in the rows older than it.
-- Without it the stream stops at such a column.
GRANT SELECT ON sys.ecol$ TO c##rivetcdc CONTAINER = ALL;

-- PER CAPTURED TABLE (its owner or a DBA), in the pluggable database:
ALTER TABLE app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
GRANT SELECT ON app.orders TO c##rivetcdc;
-- ALSO, when the table has a CLOB, NCLOB, BLOB, JSON or BOOLEAN column:
GRANT FLASHBACK ON app.orders TO c##rivetcdc;
```

Notes:

- **The URL names the pluggable database** (`oracle://c%23%23rivetcdc:…@host:1521/ORCLPDB1`
  — `#` percent-encoded). rivet switches the session to `CDB$ROOT` to mine and
  keeps only that PDB's changes. A non-CDB works without the switch.
- **ALL COLUMNS logging, not PRIMARY KEY.** With key logging an UPDATE's redo
  carries only the changed columns, so the change cannot represent the row; rivet
  refuses such a table and prints the statement above.
- **CLOB, NCLOB, BLOB, JSON and BOOLEAN come from the row history.** LogMiner does not
  print their values, so for a table with such a column rivet takes from the log which
  rows changed and at which commit, and reads the rows as each commit left them with a
  Flashback Version Query (`VERSIONS BETWEEN SCN`), one query per table for every 1,000
  log rows. It opens a second session in the pluggable database. What follows from it:
  - LogMiner does not always name the changed row. rivet then looks it up by its primary
    key, in the table as it stands at the last of those changes, or by the block the log
    names. When that does not find it, rivet mines the log of those transactions a second
    time, in a third session, with the records LogMiner leaves out of a committed
    transaction: they carry the ROWID.
  - In a table with a JSON or BOOLEAN column the log does not tell where an inserted row
    longer than a database block (8 KB by default) lies. Such a row makes rivet read the
    table through to find it, at most once a run: 1.4 seconds and 154,000 blocks on a
    table of 3 million rows and 1.3 GB. A row inserted and deleted by one transaction can
    cost the same in a table with a BOOLEAN column, no CLOB, NCLOB, BLOB or JSON one, and
    columns that can take more than about 1,700 bytes together. Tables whose only such
    columns are CLOB, NCLOB and BLOB are not read through.
  - The values live in the server's undo. Run the export more often than the undo is
    kept (`UNDO_RETENTION`, 900 seconds by default), or raise it and give the undo
    tablespace the room. A change whose undo is gone stops the run with
    `RIVET_SOURCE_CDC_UNDECODABLE`, and the stream has to be re-baselined.
  - The old values of a large column stored outside the row are not in the undo: the column
    keeps them by a `RETENTION` of its own, which by default follows `UNDO_RETENTION`.
    `ALTER TABLE app.orders MODIFY LOB (note) (RETENTION MIN 3600)` keeps them for that many
    seconds: give it more than the time between two runs, and the tablespace the room. It is
    a DDL, so run the export before it. A value that is gone stops the run with the same
    refusal, which then names this statement.
  - In a large column that is new or was hardly written yet, the server overwrites a few of
    the first old values under every `RETENTION`. If a run stops on that, re-baseline once;
    after some hundred rewrites it does not come back.
  - A DDL that changes the table (`MODIFY`, `RENAME COLUMN`, `DROP COLUMN`, `MOVE`,
    `TRUNCATE`, `ADD SUPPLEMENTAL LOG DATA`) hides the history before it and for a few
    seconds after it, with the same refusal. Run the export before the DDL, and let the
    table rest for some seconds after it. `ADD` of a column does not hide it.
  - A change is what its transaction left: several updates of one row in one transaction
    are one `update`, and a row inserted and deleted in one transaction is no change.
  - The old values of such an update carry every column but the CLOB, NCLOB, BLOB and
    JSON ones.
  - The table must keep its ROWIDs: an index-organized table, or one with
    `ENABLE ROW MOVEMENT`, is refused with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`.
  - Without the `FLASHBACK` grant the run is refused before anything is written
    (`RIVET_SOURCE_CDC_PREREQUISITE`), and `rivet check` says so first.
- **Tables rivet refuses by name:** a column of type LONG, LONG RAW, BFILE, XMLTYPE,
  VECTOR, UROWID or an object type; a name over 30 bytes; and,
  before 23ai, an identity column (LogMiner ignores those tables entirely).
- **Each run commits one empty transaction** (no table is written) and waits for the
  log writer, so commits made with `COMMIT WRITE NOWAIT` are on disk before they are mined.
  It calls `DBMS_TRANSACTION`, which Oracle grants to `PUBLIC`.
- **Retention is the DBA's**, as with the binlog: nothing pins archived logs for
  rivet. If the checkpoint needs a log that was deleted, the run fails with a
  data-loss error (see *Failure modes*).
- **Loading** an Oracle stream with `rivet load` works into ClickHouse and BigQuery: a
  `mode: cdc` Oracle export under a Snowflake `load:` block is refused when the
  config is read. The table lands as `<SCHEMA>_<TABLE>` with upper-case columns, so an
  explicit `pk:` is spelled as Oracle stores it (`pk: [ID]`).

#### Oracle — column grants (`source.columns_from: grants`)

Oracle has no column-level `SELECT` privilege: a table is readable whole or not at all.
Under `source.columns_from: grants` rivet asks the server, column by column
(`SELECT "<column>" FROM <table> WHERE 1 = 0` as the capture account; a denial
`ORA-01031`, `ORA-00942`, `ORA-00904` or `ORA-41900` means unreadable), and delivers
only the readable columns, in table order. Invisible columns (`hidden_column = 'YES'`)
are not listed. So for a table the account may `SELECT` the readable set is every
visible column, and a table it may not `SELECT` is refused. A batch read selects the
readable list (the server enforces it). The LogMiner stream is asked for the readable
columns only, so a hidden column's value is never fetched by rivet's own query. That is
data minimisation, not access control: the capture account's LogMiner views and the redo
carry every column. `rivet check` prints this boundary and a change-stream run logs it
at start.

```yaml
source:
  type: oracle
  url_env: DATABASE_URL
  columns_from: grants
```

| What | Behaviour |
|---|---|
| Readable set | Read once before the anchor, per configured table, and shared by the baseline legs, the stream and every batch read |
| Key column not readable | The key the export uses (`load.pk` if declared, else the primary key) must be readable; otherwise `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1), nothing read or written |
| No readable column, or no such table | `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1): grant `SELECT` on the whole table to the account |
| Update of an invisible column only | Delivered with the readable columns as they are: rivet does not ask LogMiner for the hidden value, so the update cannot be told from one of a readable column |
| Captured table outside the grants the run resolved, or a readable column gone from the catalog when the stream opens | `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), nothing read or written; a re-run reads the grants as they are |
| Without `columns_from` | The account reads and delivers every column |

---

## Reading from a replica (no primary access)

A common real-world constraint: you're handed a database but **only a read
replica**, never the master. Rivet reads the **log of whatever host you point
`source.url` at** — it never needs the primary *specifically*. Whether a replica
can serve that log is an engine + replica-config question, not a rivet limitation:

| engine | from a replica? | what the replica needs | verified |
| --- | --- | --- | --- |
| **MySQL** | ✅ yes | `log_bin = ON` **and `log_replica_updates = ON`** (`log_slave_updates` pre-8.0.26) so the replica re-logs replicated changes into its *own* binlog — this is **off by default**: a replica applies changes but does not re-log them without it. Plus the `REPLICATION SLAVE` / `REPLICATION CLIENT` grant and a `server_id` distinct from both the primary and the replica. rivet **refuses** a replica with `log_replica_updates = OFF` at start, because its binlog holds none of the replicated changes. | live test + release gate: capture from a re-logging replica, refusal on one that does not |
| **PostgreSQL** | ✅ 16+, **continuous mode only** | Logical decoding on a standby is a PostgreSQL 16 feature. Run with `cdc.until_current: false`: the default bounded run **refuses** on a standby, because the position it bounds by (`pg_current_wal_lsn()`) does not exist during recovery. The refusal (`RIVET_SOURCE_CDC_PREREQUISITE`) comes before a slot or a baseline is written, and `rivet init` against a standby writes `until_current: false`. The first run creates the slot on the standby and waits until the primary logs a running-transactions snapshot (routine on a busy primary; `SELECT pg_log_standby_snapshot()` on the primary forces one). A standby is read-only, so create the [publication](#postgresql--the-logical-slot) on the primary first. Set `hot_standby_feedback = on` on the standby so the primary keeps the rows the slot still needs. Below 16 a standby cannot host a logical slot — point rivet at the primary. | live test + release gate: continuous capture from a 16 standby, refusal of the bounded mode |
| **SQL Server** | ✅ yes (readable secondary) | CDC is enabled and captured on the **primary** (the capture job runs there); the `cdc.*` change tables replicate to an Always On secondary with `SECONDARY_ROLE (ALLOW_CONNECTIONS = ALL)`, and rivet reads them there with plain `SELECT`s. | live test + release gate: a read-scale availability group (`CLUSTER_TYPE = NONE`), capture read from the secondary |
| **MongoDB** | ✅ yes (secondary) | Point `source.url` at a secondary with `readPreference=secondary` (and `directConnection=true` for one member); the change stream reads that member's oplog. | live test + release gate: a two-member replica set, capture from the secondary |

**MySQL caveat — the checkpoint is replica-local.** Rivet resumes by binlog
`{file, pos}` (not GTID), and a replica's binlog coordinates are its *own*, not the
primary's. A checkpoint taken against one replica does **not** transfer to another
host, and rivet refuses one written by a different server (it records `server_uuid`).
If you fail over (to a different replica, or to the primary), [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the
stream on the new host.

**MySQL — a `RESET MASTER` does not pass for the same binlog.** The checkpoint also
records the commit it ends at (where that event starts and its xid or `COMMIT` text), and
a resume reads that event back with `SHOW BINLOG EVENTS`. A binlog that `RESET MASTER`
renumbered back to the checkpoint's file name holds other events there, so rivet refuses
to resume (`RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT`, exit 5) instead of reading from an
offset in another file, with GTID on or off. Recover with a
[re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery). A checkpoint written
before rivet recorded the commit resumes with a warning.

**SQL Server — the checkpoint follows a failover, and nothing else.** An availability
group's replicas share one log, so a checkpoint written on the primary resumes on a
secondary (verified live). The checkpoint records the database's `family_guid` and
`recovery_fork_guid`, and rivet refuses to resume against a database whose
`family_guid` differs (another server's database: its LSNs address a different log) or
whose `recovery_fork_guid` changed (a `RESTORE` rewound the log). Recover with a
[re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery): the run anchors first and re-reads the table after.
A checkpoint written before rivet recorded the identity resumes with a warning.

**PostgreSQL — the slot does not survive a failover.** The slot is the resume position, and
it lives on the server it was created on, so a promoted standby has none. With
`cdc.checkpoint:` set, rivet refuses to continue there (`slot … is missing but prior-run
evidence exists`) and writes nothing. **Without a checkpoint it creates a new slot with a
warning, and the changes written between the failover and that run are lost** — set
`cdc.checkpoint:` on any stream that may fail over. Following a failover (failover slots,
PostgreSQL 17+) is not implemented.

**MongoDB — the stream follows a member switch.** The resume token lives in the replica
set's shared oplog, so pointing the same config at another member continues the stream
with every change captured once (verified live; a primary election itself is not yet
exercised).

**Oracle — not measured.** A checkpoint from another database is refused; what a Data Guard
failover does to it is untested.

So the answer to "can I read the log from a slave?" is **yes on all four engines**, each
verified live: MySQL (with `log_replica_updates = ON`), PostgreSQL 16+ in continuous mode,
a SQL Server readable secondary, and a MongoDB secondary. Point `source.url` at the replica;
everything else (grants, `mode: cdc`, output) is identical to running against a primary.

---

## Output shape

`--output` writes one row per change in the **typed after-image (upsert)** shape:

```
__op     __pos                              __seq  id   name    amount
insert   {"file":"binlog.000046","pos":681} 0      1    alice   100
update   {"file":"binlog.000046","pos":682} 0      1    alice   150
delete   {"file":"binlog.000046","pos":683} 0      2    bob     200
```

- `__op` — `insert` / `update` / `delete`.
- `__pos` — the transaction's **commit position** (the same value rivet
  checkpoints). Every change of one transaction shares it — it is *not* a total
  order over changes.
- `__seq` — the change's **ordinal within its transaction** (0-based, log order),
  so `(__pos, __seq)` *is* a total order. It is the tiebreak when one transaction
  touches a key more than once and, being a column, survives the load into an
  (unordered) warehouse table (Parquet row order does not). See
  [CDC change ordering](../cdc-seq-ordering.md). (MongoDB gives every event a
  distinct `__pos`, so its `__seq` is always `0`.)
- the source columns, **typed** (resolved from the source schema), carrying the
  **after-image** for insert/update and the **key (before-image)** for delete.

**An UPDATE that changes the key** is written as two rows: a `delete` of the old
key, then an `insert` of the new row, at the same `__pos` with the insert's
`__seq` after the delete's ([ADR-0030](../adr/0030-primary-key-update-representation.md)).
So the MERGE below retracts the old key with no extra step. The key is the
export's declared `load.pk:` when there is one, otherwise the table's primary
key, read from the source at the start of the run. `pk: none` means no key, so
nothing is split. A declared key column the table does not have fails the run at
the start, naming the column. SQL Server's change table already records an
UPDATE of the primary key as a delete and an insert. This was measured with a
clustered key and with a nonclustered key on a heap; rivet reads only the new row
of any other UPDATE. MongoDB's `_id` cannot change.

An UPDATE counts as a key change only when its old image carries EVERY key
column and one of them differs. A column the old image does not carry is absent,
not NULL. On PostgreSQL the old image is what the replica identity logs: the
whole row under `REPLICA IDENTITY FULL`, and otherwise only the identity's
columns, and only when one of them changes. So an UPDATE that changes a key
column the identity does not log stays one `update`, and its old key stays live
downstream. This happens under `REPLICA IDENTITY USING INDEX` on an index that is
not the key, and with a declared `load.pk:` that is not the primary key. Use
`REPLICA IDENTITY FULL` for such a table.

**A statement that renumbers keys.** Oracle checks uniqueness per statement, so
`UPDATE t SET id = id + 1` is logged as `1 -> 2`, then `2 -> 3`. The delete of 2
belongs to the row that held 2 before the statement, not to the row that just
moved into it, and rivet orders it before that row's insert. It tells the two
rows apart by LogMiner's `ROW_ID`, so rows whose other columns are equal (a
junction table) keep every row. On a heap table without row movement, a change
whose `ROW_ID` is missing is refused (`RIVET_SOURCE_CDC_UNDECODABLE`) rather than
guessed. An UPDATE that changed no value (NULL written over a trailing NULL) has no
`ROW_ID` either; it moves no key and is delivered.

What this does not handle:

- **An Oracle table whose ROWID can change inside a transaction.** This is an
  index-organized table (LogMiner gives every row of one the same placeholder
  `ROW_ID`) or a table with `ENABLE ROW MOVEMENT` (an UPDATE that moves a row to
  another partition reports the row's old `ROW_ID`, and the row's next change its
  new one). There rivet compares images instead, and a renumber over rows whose
  non-key columns are all equal loses a row. The same applies to PostgreSQL with
  a `DEFERRABLE` primary key under `REPLICA IDENTITY FULL`, which carries no row
  identity.
- **A key change the old image cannot show stays one `update`, and its old key
  stays live.** Nothing warns about these cases:
  - PostgreSQL under `REPLICA IDENTITY FULL`, with a declared `load.pk:` column
    that goes from NULL to a value. `test_decoding` does not print the NULL old
    cell, so the old image does not carry that key column.
  - MySQL with a session-level `binlog_row_image = NOBLOB` (the global setting is
    refused at the start), when one UPDATE changes both the key and a BLOB/TEXT
    column. The old image then lacks the unchanged BLOBs and cannot be read by
    name.
  - SQL Server with a declared `load.pk:` that is not the primary key. An UPDATE
    of that column is an update in place, and rivet reads only the new row.
- **A PostgreSQL table whose changes carry no old image.** This covers four
  cases:
  - a table with `REPLICA IDENTITY NOTHING`;
  - `REPLICA IDENTITY USING INDEX` on an index that has since been dropped, which
    PostgreSQL treats as `NOTHING`;
  - a table without a primary key under `REPLICA IDENTITY DEFAULT`;
  - a table whose primary key is `DEFERRABLE` (PostgreSQL does not use a
    deferrable key as the replica identity). An UPDATE on
  such a table carries no old values, and a DELETE carries no columns at all. So a
  key change stays one `update` and the old key stays live, and a DELETE retracts
  nothing downstream. The run warns at the start, naming each such table
  schema-qualified, with its remedy: `REPLICA IDENTITY FULL`; for a deferrable
  key, also `REPLICA IDENTITY USING INDEX` on a non-deferrable unique index (which
  then rejects `SET id = id + 1`); for a dropped index, an existing one; for no
  key, a primary key.

An old-image cell rivet cannot decode (`infinity`, a BC date, 24:00) refuses the
run only where the old image is written: the delete of a key change, and the
`before` of `rivet cdc` NDJSON. An UPDATE that keeps its key is delivered as
before.

Downstream applies it by primary key:

```sql
MERGE target t USING staged s ON t.id = s.id
WHEN MATCHED AND s.__op = 'delete' THEN DELETE
WHEN MATCHED                       THEN UPDATE SET t.* = s.*   -- overwrite all columns
WHEN NOT MATCHED AND s.__op <> 'delete' THEN INSERT (...);
```

With a full row image, *which* columns changed is irrelevant — the latest image
per key already contains every prior change, so dedup-by-key + overwrite is
correct. "Latest" is the highest `(__pos, __seq)` — the commit position, then the
intra-transaction ordinal (a transaction that updates one key twice shares
`__pos`, so `__seq` breaks the tie). This is why `binlog_row_image = FULL` matters.

### Deduplicating by position, per engine

`__pos` granularity differs by engine, and the dedup recipe follows from it:

| engine | `__pos` | unique per event? |
| --- | --- | --- |
| MySQL | `{file, pos}` — the transaction's **commit** position | per *statement* under autocommit; all events of one multi-statement transaction share it |
| PostgreSQL | `{lsn}` — the transaction's **COMMIT LSN** | all events of one transaction share it |
| SQL Server | `{lsn}` — `__$start_lsn` | per transaction (rows within share it) |

Two distinct problems:

1. **At-least-once re-delivery** (a crashed run's part re-read on resume): the
   re-delivered event is **byte-identical** — same `__op`, `__pos`, and image —
   so `SELECT DISTINCT` over the staged rows (or dedup on `(pk, __pos, __op)`)
   removes it exactly.
2. **Latest-image-per-key** (the MERGE): order by `(__pos, __seq)` — the commit
   position, then the intra-transaction ordinal. `__seq` breaks the tie when a
   transaction touches one key more than once (those changes share `__pos`); it is
   a column, so — unlike Parquet row order — it survives the load. See
   [CDC change ordering](../cdc-seq-ordering.md).

```sql
-- DuckDB replay: newest surviving image per key.
WITH ev AS (
  SELECT *,
         upper(lpad(split_part(__pos->>'lsn', '/', 1), 8, '0')) ||
         upper(lpad(split_part(__pos->>'lsn', '/', 2), 8, '0')) AS lsn_key   -- PostgreSQL X/Y → sortable
  FROM read_parquet('…/sessions/cdc-*.parquet')
), latest AS (
  SELECT * FROM (
    SELECT *, row_number() OVER (
      PARTITION BY id
      ORDER BY lsn_key DESC, __seq DESC) AS rn        -- (__pos, __seq) = total order
    FROM ev)
  WHERE rn = 1
)
SELECT * FROM latest WHERE __op <> 'delete';
```

(MySQL: order by `(file, pos)` parsed from `__pos`, then `__seq`; SQL Server: the
fixed-width hex `lsn` string is already lexically ordered, then `__seq`.) In a
warehouse MERGE, apply the same window to the staged batch first, then merge the
winners by PK + `__op`.

### Downstream loading

CDC output is the **same typed Parquet** the batch export writes (same
`build_arrow_field` pipeline), so the warehouse-loading recipes apply unchanged —
the engine-specific `MERGE` and the JSON-as-`BYTES` / naive-timestamp autoload
recovery are in
[recipes/idempotent-warehouse-load.md](../recipes/idempotent-warehouse-load.md)
(BigQuery) and [recipes/snowflake-load.md](../recipes/snowflake-load.md), keyed on
the PK + `__op` above.

Verified cross-engine on a CDC part: **DuckDB** reads `json` natively, **ClickHouse**
as `String` (`JSONExtract*` parses it), **BigQuery** as `BYTES` (`PARSE_JSON` after
`SAFE_CONVERT_BYTES_TO_STRING`); integers keep their width (`INT32`/`INT64`) and
timestamps their microseconds. The JSON text round-trips losslessly in all three — the
type that auto-detects differs, the data does not.

**Part naming.** Parts are run-stamped — `cdc-<run_id>-000000.parquet` — so a
scheduler re-running into the same prefix **appends** each cycle's parts alongside
the previous cycle's (nothing is overwritten). `manifest.json` / `_SUCCESS`
describe the **latest** run only; a glob reader over the prefix sees the union of
all cycles, which is the intended at-least-once stream — dedupe by PK + `__op` +
`__pos` downstream, and archive parts you have already loaded if you want the
prefix to stay small.

Without `--output`, rivet emits the changes as NDJSON (one JSON object per change)
to stdout, as the engine delivered them: `op`, `schema`, `table`, `before`,
`after`, `pos`, `seq`. NDJSON is NOT split: a key change is one `update` line.
When a drain to stdout ends it acknowledges the last commit it printed, so on
PostgreSQL the slot advances and the next drain starts after that commit. A drain
that stops before its end acknowledges nothing and the next one prints the same
lines again: a consumer of the pipe must tolerate a repeated line.
A change whose row image is partial, in its `after` or in its `before` (MySQL
`binlog_row_image` = `MINIMAL` or `NOBLOB`, a session override included; an SQL Server
capture instance with fewer columns than its table, with or without `--table`), is never
printed or written as positional values, by `--output`, `mode: cdc` and stdout alike: the
drain stops with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) before that line or row and the
checkpoint does not move past it, so a repeat is refused the same way. On MySQL the refusal of
a change already in the binlog prints the re-baseline steps, the same ones `--output` and `mode: cdc` print (`Re-baseline the stream in one run:`). For `rivet cdc` alone the short form is enough: delete the checkpoint file and drain once. `rivet run` with `mode: cdc` follows every printed step, because deleting the checkpoint file alone is refused with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5). The
refusal at open prints the setting to change instead: for a global `MINIMAL` or `NOBLOB`,
to set `binlog_row_image = FULL` and re-run; for an SQL Server capture instance that omits
a column, to re-enable the table with the full column list (`Re-enable the table with the
full column list`) and re-run.
`before` holds the old image's cells in the order the engine logged them. On
PostgreSQL every UPDATE that carries an old image also gets `before_columns`, which
names those cells. That is the replica identity's columns, or under
`REPLICA IDENTITY FULL` the whole old row minus its NULL cells, which
`test_decoding` does not print. A column `before_columns` does not name was
either not logged or NULL.

## Why CDC is gentle on the source

| | batch (`SELECT`) | CDC (log) |
| --- | --- | --- |
| touches | the **table** | the **log only** |
| locks / read snapshot | yes | **no** |
| buffer-pool eviction | yes (scans cold pages) | **no** |
| cost scales with | **table size** (re-scan) | **change rate** (deltas) |
| when it costs | actively, every run | latently (log retention / disk) |

The log is written anyway (WAL for durability, binlog for replication/PITR), so on
MySQL/PostgreSQL CDC mostly *reads what already exists* — near-zero incremental
OLTP cost. The one real CDC cost is **disk via log retention** if the consumer
lags (PG slots pin WAL; MySQL keeps binlog until read). SQL Server is the
exception: its Agent **writes** changes into change tables (extra write volume +
storage), so CDC there trades read-contention for an ongoing write/storage
overhead.

## Failure modes & recovery

Every CDC run is **bounded and resumable**, and the durable sequence is
flush → checkpoint → ack: the resume position only advances **after** the part is
durably written. So on *any* failure — a dropped connection, a query error, a full
source disk — the run **fails loudly** (non-zero exit, with the per-engine setup
hint), the checkpoint/slot is **not advanced**, and the **next run re-reads** from
the last good position. Rivet never silently loses a change; the trade-off is
at-least-once, so a failed run's already-uploaded parts can reappear — **dedupe
downstream by primary key + `__op`** (the output is the upsert / after-image shape).

A failed run leaves its durable parts in the destination but **no `manifest.json` /
`_SUCCESS`** — that pair marks a *clean* end, so a missing `_SUCCESS` is how you (and
`rivet validate`) tell a partial run from a complete one.

Before its first part, a run writes a `running` manifest for each table
(`manifest-<run id>.json`, no parts), so a `rivet load` with `gc_orphans` from
another state DB sees the run and spares its parts. A run killed mid-flight leaves
that marker, and the next run that ends cleanly supersedes it. A run that fails
cleanly removes the marker when no part of the table reached the destination, and
rewrites it as `failed` over the parts that did.

### PostgreSQL — the slot fills / the source disk fills

A logical slot pins WAL until rivet advances it (`confirmed_flush_lsn`). The
behaviour depends on whether rivet is **running**:

- **Running + advancing** — each successful run reads the changes, writes them
  durably, then advances the slot, so PostgreSQL **releases the WAL** up to that
  point. The slot only ever holds the WAL *since the last advance* — it does not
  grow unbounded while rivet keeps the slot moving.
- **Stopped (abandoned slot)** — rivet does nothing (it isn't running); the slot
  keeps pinning WAL and the **source disk fills**. This is the number-one
  PostgreSQL CDC foot-gun, and it is *operator* responsibility:
  `SELECT pg_drop_replication_slot('rivet_slot');` when you stop capturing for good.
- **Source disk already full** — run rivet (it *reads* WAL to advance the slot,
  which **releases** WAL and relieves the pressure) or drop the slot. If PostgreSQL
  is too degraded to answer, rivet's query fails → the run fails → re-read next run.

**Memory on MySQL, PostgreSQL, Oracle and SQL Server does not grow with the transaction.** Changes are written to
the open part as they arrive, in portions of 5,000 rows or 16 MiB per table, and
the part is uploaded only when it is complete, so a transaction is still one part
and the position still moves only after its COMMIT. While the adapter waits
for that COMMIT (SQL Server: for the end of a poll) it keeps the first portion in memory and the rest in a file under
`.rivet-spill` beside the checkpoint (`<config dir>/.rivet/spill` without one);
the file is readable by its owner only and is deleted when the transaction has
been read back. Every record in it carries a checksum: a record the disk changed
stops the run (`RIVET_INTERNAL_SPILL`, exit 6) with the position unmoved, and a
file a killed run left is deleted by the next run, never read. `RIVET_CDC_SPILL_DIR` names
another directory for that file, and `RIVET_CDC_SPILL_DIR=0` keeps the
transaction in memory. When the directory cannot be used, rivet warns and keeps the transaction
in memory too. Measured peaks of one transaction:

| Rows in the transaction | MySQL, 550-byte rows | PostgreSQL `pgoutput`, 120-byte rows | PostgreSQL `test_decoding` | Oracle, 170-byte rows | SQL Server, 150-byte rows |
|---|---|---|---|---|---|
| 600,000 | 88 MB | 82 MB | 83 MB | 73 MB | 74 MB |
| 1,200,000 | 94 MB | 89 MB | 95 MB | 75 MB | 79 MB |

PostgreSQL answers a peek of the slot in one piece, so rivet first takes the whole answer off
the connection: what passes the first portion waits in a second file of the same directory, also
when it is many small transactions. Plan free disk for two copies of the largest transaction there.

A SQL Server poll reads up to a part `rollover` of changes and then to the end of the last
transaction, and nothing of it is delivered before the poll is over and the types of the captured
columns are read again. What passes the first portion therefore waits on disk also when it is many
small transactions: plan free disk for the larger of the two.

Oracle rows are delivered in the order of LogMiner's `SEQUENCE#`, which the view does not promise,
so a commit SCN that passes the first portion goes to disk whole, sorted: one file when its rows
arrive in order, and one more for each part that does not (at most 64, then they are merged into
one). LogMiner also stages the whole transaction in the memory of the Oracle server; where that
passes `PGA_AGGREGATE_LIMIT` the server refuses the read with `ORA-04036` and the position stays
(measured: 1,200,000 rows at the stand's default of 3,000 MB). Raise the limit, or split the
transaction.

A transaction kept in memory that passes the hard caps (5M buffered rows or 2 GiB
estimated bytes by default; `RIVET_CDC_MAX_TX_ROWS` / `RIVET_CDC_MAX_TX_BYTES`
override them) fails the run LOUDLY before it can OOM. The same caps hold for a
transaction that moves rows to other key values: such a row waits in memory until
the COMMIT, because a later change may have to be written before it. See
[CDC failure modes](cdc-failure-modes.md). Run bulk backfills in batched
transactions, or through `mode: full`/`initial: snapshot` (the batch path streams).

**DDL inside a capture window: safe where the engine names its columns, a
LOUD ERROR where it does not.** PostgreSQL (wire text) and SQL Server (change
tables) always name every image column, so rivet maps values by NAME and never
by position: after a `DROP COLUMN` between runs the older changes are delivered
without the dropped value. When the table has a new column where the change
carries one that is gone, the log cannot tell a `RENAME` from a `DROP` and an
`ADD`, so PostgreSQL and MySQL refuse the change as
`RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) instead of guessing whose value it is.
To deliver every change, add the old column back with the type it had, run the
export until it has caught up, then drop it again: each value lands under the
name it was written by. To rename a captured column without a stop, let the
export catch up right before the `RENAME`, with no writes between the two; what the rows
delivered before then hold is told in
[its own section](#a-column-renamed-replaced-or-rewritten).
A column ADDED while a run is open
(a continuous run, `until_current: false`) shows up in the first change that carries it: the run
closes the table's part under the old schema, reads the table's columns again, stops if its earlier rows hold
[values nobody can tell](#a-column-added-with-a-default), judges the change by
`on_schema_drift` (`fail` stops the run there, before the change is acknowledged), and continues in
a new part with the new column, so none of its values is dropped. One run's parts then carry two
schemas; `rivet load` takes both into one change log (a part without the column reads it as
the value its default gave the earlier rows, else NULL). A column RETYPED while a run is open is met the same way: the part under the old type is
closed, and the changes written after the retype continue in a new part under the new type, so
text written into a column that was an integer lands as written. A bounded run
(`until_current: true`, the default) resolves its schema after its read bound, so it never meets
either change. SQL Server is the exception: a capture instance carries
the columns it was created with, so a column added after it never reaches the change table; a run
that sees its table outgrow the instance stops with `RIVET_SOURCE_CDC_PREREQUISITE`, the refusal a
run opening on that instance meets, instead of ending clean — re-enable the table with the full
column list, then re-baseline it. MySQL's binlog carries
names only when the server runs with **`binlog_row_metadata=FULL`** (8.0.1+),
which rivet requires (see [MySQL — the binlog grants](#mysql--the-binlog-grants)), so MySQL behaves the
same. rivet never maps a binlog image by position: a server at `MINIMAL` is
refused at open, and an event written under `MINIMAL` is refused when it is
read. DDL *between* runs is always fine, because each run resolves the schema
fresh. A value written before a TYPE change is decoded by the type it was
written under and lands as the value the server itself makes of it for the type the
column has now, so a run after an `ALTER` and a batch export of the table agree:

- **PostgreSQL**: the server casts the value, by the same cast `ALTER COLUMN ... TYPE` uses
  when it has no `USING` of its own. A custom `USING` expression is not in the log, so the
  values it computed are not either; the rows delivered before are the subject of
  [the section on a renamed, replaced or rewritten column](#a-column-renamed-replaced-or-rewritten). A text the server prints by the session's settings
  (`TimeZone`, `DateStyle`) is printed in UTC and ISO.
- **MySQL**: rivet makes the conversions it can reproduce exactly (`ENUM` and `SET` labels
  are the ones the column had at the write; a date, a time, a `FLOAT` or a `DOUBLE` turned
  into text is MySQL's own text of it) and refuses the others, such as a number turned into
  a `TIME`, a value that would be rounded, or a `TIMESTAMP` turned into another type on a
  server whose time zone is not UTC.
- **SQL Server**: the capture job alters the change table after the table, and the server
  converts the changes it holds. A run that comes between the two waits up to a minute for
  the job, then stops with `RIVET_SOURCE_CDC_PREREQUISITE`; start the job and run again.

A stop over such a value carries `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` and loses nothing:
alter the column back to the type it was written as, run until the stream has caught up,
then alter it again.
A value the new type cannot hold is refused by code, never altered. The rewrite an
`ALTER` makes of rows already stored is in no change log: run a migration that
changes stored values, and its backfill, through a re-baseline.

**The value checksum runs on CDC too.** The same always-on two-ended check the
batch export performs — an independent fold of the decoded cells vs a fold of
the built Arrow column — runs per column before every CDC part is written; a
mismatch fails the run naming the column, never writes the corrupted part.
Failure behaviour is also parity: a value unrepresentable in the declared
column (PostgreSQL `'NaN'::numeric` in a Parquet decimal) fails loudly on both
paths, never a silent NULL.

For the full operational failure playbook — every symptom, what rivet does, how to recover, how to prevent — see [cdc-failure-modes.md](cdc-failure-modes.md).

**A vanished slot is a loud error, not a silent restart.** When a resume
checkpoint exists but the slot is gone (dropped by an operator, or invalidated
and removed), rivet refuses to re-create it — a fresh slot would anchor at the
*current* position and silently skip everything since the drop. The run fails
with the [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) steps; delete the checkpoint file alone only when you explicitly
accept a fresh anchor and the gap. Without a checkpoint or a completed baseline,
rivet cannot tell a dropped slot from a first run: it creates the slot and warns
with the same steps.

**Bound the blast radius:** set `max_slot_wal_keep_size` (PG 13+). PostgreSQL then
**invalidates the slot** rather than fill the disk; rivet's next run fails with a
slot-invalidated error and you [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery). **Monitor** `pg_replication_slots`
(`active`, and `restart_lsn` vs the current LSN = how much WAL the slot is holding).

> **`rivet doctor` automates this monitoring.** For a config with `mode: cdc`
> exports, doctor probes the engine: PostgreSQL — the export's slot (retained
> WAL, fails above 1 GiB) **and any other inactive slot pinning WAL** (the
> abandoned-slot foot-gun); MySQL — `log_bin`/`binlog_format=ROW`/
> `binlog_row_image=FULL`, and whether the checkpoint's binlog file is still
> retained (a purged file is reported *before* the run fails with ERROR 1236);
> SQL Server — CDC enabled, the capture instance exists, the checkpoint is
> within retention, and the Agent service is running. Doctor and `rivet check`
> also ask the question the run refuses by, through the same
> function (`run` asks it before the first write): a prerequisite the run would
> refuse (PostgreSQL `wal_level`, a bounded drain on a standby, a table that
> does not exist; MySQL `binlog_row_metadata`, binlog compression, a replica
> that does not re-log, a global `binlog_row_image` other than `FULL`; SQL Server a
> capture instance that does not carry every column of the table) is a failed
> `Run plan <export>` check in doctor and an error in `check`, each carrying the
> run's own message. A MySQL session that writes under `binlog_row_image` =
> `MINIMAL` or `NOBLOB` while the global setting is `FULL` is not seen by this question (it
> reads the server's global value); that writer's change is refused by the drain, with
> `RIVET_SOURCE_CDC_PREREQUISITE`, before it is projected.

### MySQL — the binlog was purged

If rivet is offline long enough that the saved binlog position is **purged**
(`binlog_expire_logs_seconds` / `PURGE BINARY LOGS`), the resume read fails with
MySQL **ERROR 1236** (the requested binlog file is gone). The position is
unrecoverable — [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream. Size binlog retention comfortably above your CDC cadence.
A binlog that ends before the saved position (the server crashed and lost the end of its log, or was
restored or reset) is refused the same way: `RIVET_SOURCE_CDC_LOG_GAP`, exit 5.

### SQL Server — the checkpoint fell below retention

If the saved LSN falls **below** `sys.fn_cdc_get_min_lsn()` (the cleanup job — ~3
days by default — removed the changes after it, or the capture instance was disabled and
re-enabled), rivet **fails loudly** (exit 5, `RIVET_SOURCE_CDC_LOG_GAP`), from the first run
after the baseline — *"the
resume position is older than the SQL Server CDC change-table retention … Re-baseline the stream"* —
rather than resume from the new min and **silently skip the gap**. [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the
stream. Also watch for a **non-advancing `sys.fn_cdc_get_max_lsn()`**:
that means the **Agent capture job stopped**, so the change tables are frozen — read
"no rows" as "the job is down", not "no changes".

### Oracle — the archived logs were deleted

If the checkpoint needs redo older than the oldest archived log still listed (RMAN
`DELETE INPUT`, a retention policy), or a log sequence is missing in between, the run
fails with *"… LOST to this stream"* instead of mining from whatever remains.
Restore the archived log, or [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream.

A checkpoint written against another database (a different `DBID`, a `RESETLOGS`
since, or another pluggable database) is refused the same way: an SCN means nothing
outside the database that issued it.

So is a checkpoint written before the pluggable database was rewound (flashback or
point-in-time recovery): the destination holds changes the database no longer has.
Without `SELECT` on `v_$pdb_incarnation` rivet cannot see the rewind; every run and
`rivet doctor` then print the missing grant.

### A column added with a default

`ALTER TABLE t ADD COLUMN x int DEFAULT 7` gives every row a value, and the log carries no change for it: only
the rows changed later arrive with their 7. The server keeps the one value it shows in all the earlier rows, and
rivet reads it from the catalog when it meets the column:

- `rivet load` creates the ClickHouse column with that value as its `DEFAULT`, so the rows loaded before show it,
  and gives it to the parts written before the column was there. A NULL or another value written later stays as
  written.
- A change made before the `ALTER` and read after it is written with the value.
- The run's manifest names it in `filled_columns` (`[{"column": "x", "value": {"text": "7"}}]`). A reader of the
  files gives it to every row of a part that has no such column.

The value is the one the rows got at the `ALTER`: `DEFAULT now()` is one moment for all of them, and a default
changed later does not change it.

| Engine | Where the value is read | What the login needs |
|---|---|---|
| PostgreSQL | `pg_attribute.attmissingval` | nothing more |
| MySQL | `information_schema.INNODB_COLUMNS` | [`PROCESS`](#mysql--the-binlog-grants) |
| Oracle | `sys.ecol$` | [`SELECT` on it](#oracle--logminer) |
| SQL Server | nowhere: a capture instance keeps the columns it was created with, so every added column stops with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) | |
| MongoDB | not needed: an `updateMany` that fills a field is logged for each document | |

Where there is no such value the stream stops with `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED` (exit 5), whatever
`on_schema_drift` says, and nothing past the last delivered change is acknowledged. `rivet check` and
`rivet doctor` stop the same way; a run that is open when the column is added stops at the first change that
carries it. That is so when:

- each row has a value of its own: `random()`, an identity, `serial`, `AUTO_INCREMENT` or generated column, an
  expression default of MySQL such as `(UUID())`;
- the login may not read the value (the table above);
- the table was rewritten between the `ALTER` and the run (`VACUUM FULL`, `CLUSTER`, a type change on PostgreSQL;
  `ALTER TABLE ... FORCE`, `OPTIMIZE TABLE` on MySQL): the server then keeps the value in the rows alone. On
  PostgreSQL such a table no longer tells a default set later from one the column was added with, so both stop;
- the column was placed among the others (`AFTER`, `FIRST` on MySQL), is retyped by `columns:`, or the MySQL
  table has a name outside ASCII;
- the export loads into BigQuery or Snowflake, which cannot show a value in rows already loaded;
- the stream runs with `columns_from: grants`: on MySQL it stops as
  [that section](#mysql-statements-read-past-under-the-policy) says, and `state accept` does not lift that stop.

Three ways on:

- Grant what the table above names, when that is what is missing, and run again.
- [Re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream: every row arrives with its value.
- `rivet state accept -c <config> --export <name>`: the stream goes on, and the rows not changed since the
  `ALTER` keep NULL in the new column until their next change. Right when the column was added empty and filled
  by an `UPDATE`, which is logged, or when the old rows do not matter. It covers the columns there are now; the
  next one stops the stream again.

`rivet load` refuses a table that already has a column of that name with another default or none: one dropped at
the source and added again. Its old values and the new ones cannot share the column, and the message says how to
load the table anew.

Limits:

- A column added this way before an upgrade to the version that reads the value, and delivered since, is not
  noticed: re-baseline the stream to fill it.
- A column dropped and added again under one name, or one that took another's place by `RENAME`, is the subject of
  [the next section](#a-column-renamed-replaced-or-rewritten).
- `_rivet_row_hash` of a row delivered before the column was added does not cover it.

### A column renamed, replaced or rewritten

A rename, a column dropped and added again under its name, and a type change that writes every value anew leave no
change of a row in the log. rivet compares the columns with the ones it recorded when a run starts and when an open run
meets new columns, and tells a renamed column from a new one by:

| Source | How |
|---|---|
| PostgreSQL | the catalog's number of the column (`pg_attribute.attnum`, which a rename keeps and a new column never takes) and the version of its rows |
| MySQL, Oracle | the `ALTER TABLE` statements in the log. When the catalog says the table was altered since the last run (`information_schema.TABLES.CREATE_TIME`; `ALL_OBJECTS.TIMESTAMP`), the run first reads the binlog or the redo log from the checkpoint to its end for them. No other right is needed than the stream's own. |

| What happened | What the run does |
|---|---|
| `RENAME COLUMN w TO x` | Goes on. The manifest names it in `renamed_columns` (`[{"from": "w", "to": "x"}]`) and `rivet load` renames the column of the loaded ClickHouse or BigQuery table, then reads the parts written before under their old name. |
| `DROP COLUMN w`, then `ADD COLUMN w`, or two names exchanged | Stops: the delivered rows hold the values of another column. |
| PostgreSQL: `ALTER COLUMN w TYPE ...` that rewrote the table, with or without `USING` | Stops where nothing after the run would notice: the warehouse keeps the type of the column, or has a type that takes both. Where `rivet load` refuses the new type, the run goes on and the load stops with its remedy. A change that writes no row, such as `varchar(10)` to `varchar(20)`, passes. A plain `int` to `bigint` rewrites the table and is one type in BigQuery, so an export that loads there stops once: `state accept` is right. |
| MySQL, Oracle: `MODIFY` or `CHANGE` to a type that may not hold every value as it was (fewer fraction digits, `VARCHAR` to `CHAR`, an `ENUM` without a label it had) | Stops under the same condition. A type that only got wider passes, and so do an index, a comment, a default and a table rebuild. |

Each stop is `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED` (exit 5), by `run`, `check` and `doctor`, with nothing past the last
delivered change acknowledged. The way on is to [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the
stream, or `rivet state accept -c <config> --export <name>` when what the delivered rows hold is right: the stream
goes on, and each row not changed since keeps what it held.

- A reader of the files renames too: every part of the manifests before, and the first `parts_before` parts of this
  one where a run was open, hold the old name.
- `rivet load` stops (`RIVET_LOAD_TARGET_OBJECT_CONFLICT`) when it cannot rename: the column is part of the
  table's sorting key, partitioning or clustering, or the new name is taken by an older column of the table.
- The export of a load into Snowflake stops at a rename: that load does not rename a column yet.
- A change made before the rename and read after it is refused as `RIVET_SOURCE_CDC_UNDECODABLE`, as told above.
- MySQL: a copy that gh-ost or pt-online-schema-change puts in the table's place counts by the `ALTER`s of the copy. A
  column dropped and added again there keeps its values, since the tool copies them by name.
- MySQL: a copy made with a `CREATE TABLE` of its own columns says nothing of a rename. When it takes the table's place
  with one column gone and another new, the run stops.
- Oracle: a column made `INVISIBLE` counts as dropped, and one made `VISIBLE` again as added. When a run reads the
  table between the two, the changes made while the column was hidden are not delivered and nothing stops:
  re-baseline the stream.
- PostgreSQL: any other edit of a column (its statistics target, for example) followed by a `VACUUM FULL` or `CLUSTER` between
  two runs looks like a rewrite and stops the stream once; `state accept` is right there.
- PostgreSQL: a column without a default, rewritten by `ALTER COLUMN ... TYPE ... USING` under the type it had, is not told
  from a neighbour when a column before it in the table was altered too between the same two runs. The stream goes on and
  the rows not changed since keep the old values: re-baseline it after such a change.
- PostgreSQL: a column added with a default that was dropped later (`ADD COLUMN ... DEFAULT 0`, then `DROP DEFAULT`) stops the
  stream once at the next `VACUUM FULL` or `CLUSTER`; `state accept` is right there.
- State written by an earlier rivet has no column numbers. The first run after the upgrade records them. On MySQL and
  Oracle that run still reads the log, so it carries a rename made since the last run. On PostgreSQL, when it finds one
  column gone and another new, it stops, since nothing tells whether they are one.

SQL Server refuses to rename a captured column. A column dropped and added again under its name is not captured by the
instance that was there, so the run stops with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1): enable a new capture instance,
point `cdc.capture_instance` at it and re-baseline the stream. MongoDB delivers whole documents and logs each one an
update touches.

### Another table under a captured name

A stream reads the tables its config names. When `t` is renamed away or dropped and another table takes
the name `t`, the log carries no row change for that: the destination would keep the rows of the old
table and miss the rows the new one already held. rivet stops with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5),
and the message ends with the [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery).

| Engine | How it is noticed | What reads on |
|---|---|---|
| MySQL | the `RENAME TABLE`, `ALTER TABLE ... RENAME` or `DROP TABLE` in the binlog | the cut-over of gh-ost (`_t_gho`) and pt-online-schema-change (`_t_new`, with up to ten leading underscores): one `RENAME TABLE` that takes `t` away and gives its name to the copy in the same database |
| MongoDB | the `rename` or `drop` event in the change stream | nothing |
| PostgreSQL | the table's `oid` differs from the one the last run recorded in the state DB | the table after `rivet state accept`, on a `test_decoding` slot; nothing on a `pgoutput` slot |
| Oracle | the table's `OBJECT_ID` differs from the one the last run recorded in the state DB, or the redo log holds the `DROP TABLE`, `RENAME` or `ALTER TABLE ... RENAME TO` | nothing: LogMiner names an old change by the table's name of today, so the changes of the two tables cannot be told apart |
| SQL Server | the capture instance follows the old table (`RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH`, or `RIVET_SOURCE_CDC_PREREQUISITE` when it was dropped with the table, both exit 1) | nothing |

`TRUNCATE`, `VACUUM FULL`, `CLUSTER`, a type change, `ALTER TABLE ... MOVE` and index changes keep the
table's number, so none of them is taken for another table.

On PostgreSQL a `pgoutput` slot, which is what a new stream gets, sends only the changes of the tables
published for it, and a table swapped in is not one of them. So `rivet state accept` is refused there,
and the re-baseline starts by dropping the slot; the message prints the statement.

On a `test_decoding` slot a schema-change tool that swaps in a copy with the same rows is refused once.
`rivet state accept -c <config> --export <name>` keeps the stream, and the next run delivers the changes made
to the copy after the swap. Do not use it when the new table holds other rows: they would never be
delivered. The re-baseline there starts by moving the slot past the old table's changes, and the message
prints the statement.

Not noticed on PostgreSQL, where only the numbers are compared, between runs:

- a swap made before the first run of a release that records the numbers: that run records the table it finds;
- a swap that is undone before the next run;
- a stream run by `rivet cdc`, which has no state DB.

On MySQL the two-step cut-over of gh-ost (`--cut-over=two-step`) renames in two statements, so it stops
the stream.

### Copying a CDC config (staging beside production)

A CDC stream's position belongs to one reader. A copy of a CDC config that reads the same cluster
needs its own stream objects and its own state, or the two configs consume each other's changes:

- **PostgreSQL**: its own `slot:` (`rivet init --mode cdc -o <file>` names it after the file). The
  slot is consume-on-read: a second config reading the same slot takes the changes the first one
  has not read yet. rivet records the last position it confirmed before it advances the slot, in
  the `checkpoint:` file and in the state DB, and a run whose slot another reader moved past that
  position is refused, `RIVET_SOURCE_CDC_LOG_GAP` (exit 5, "another reader consumed the changes
  between them"): the changes are gone from this stream, so re-baseline it as the text says. The
  file answers when it holds a position, the state DB otherwise. Three cases to know without a
  `checkpoint:` file:
  - You moved the slot yourself, or you accept the loss: `rivet state reset -c <config> -e <export>`,
    and the next run goes on from where the slot stands.
  - The state DB was lost or replaced: rivet has nothing to compare, and records where the slot
    stands on that run.
  - Two machines take turns on one slot, each with a state DB of its own: the one that waited is
    refused. Give both one state (`RIVET_STATE_URL`).
- **MySQL**: its own `server_id:` (two readers with one id evict each other's binlog connection)
  and its own `checkpoint:`; the binlog itself is not consumed by a reader, so a second config loses
  nothing from it.
- **Every engine**: its own `checkpoint:` path and its own state (a state DB of its own, or a config
  directory of its own for the SQLite file).

### Recovery, in one line

Re-run to resume from the last checkpoint (the common case). If the run reports the
position is unrecoverable (PostgreSQL slot invalidated, MySQL binlog purged, SQL
Server retention exceeded), **[re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream**: delete the checkpoint, move every
file out of the export's destination, delete its `cdc_snapshot` rows, give it
`cdc.initial: snapshot` if it has none, and re-run. That run anchors first and re-reads the table after, so the stream overlaps the
snapshot (duplicates, which the load deduplicates) instead of leaving the changes in
between in neither. A separate `mode: full` export is not a re-baseline.

## Limitations (current)

Typed output (real `Timestamp`/`Date32`/`Decimal128`), commit-boundary
checkpointing, cloud destinations + `manifest.json`/`_SUCCESS`, and the
config-driven `rivet run` path with a recorded run are all in place for all three
engines. What remains:

- **Continuous capture** is bounded-poll-and-exit by default on every engine (they
  drain their backlog and stop). The supported continuous model is a scheduler
  running the default bounded `rivet cdc` (or `rivet run` with
  `cdc.until_current: true`, now the default) on an interval, each run resuming from
  the checkpoint. For an unbounded run, pass `--stream` (config:
  `cdc.until_current: false`; the config-driven `rivet run` path logs an
  engine-specific warning). MySQL and MongoDB then stay up while changes
  arrive and end once the captured tables were silent for 60 seconds; PostgreSQL
  and SQL Server exit on catch-up (one unbounded pass). Run it under a supervisor
  that restarts it. At its end a run writes the changes it still holds and moves
  the checkpoint to the end of the log it read, as a bounded run does, so a
  restart does not ask for log the server has dropped since. The bounded run
  remains the intended model.
- **Schema drift:** the sink schema is frozen at the first flush — a column added
  mid-run is not picked up until the next run re-resolves the table, and its values
  captured in the meantime are dropped (the events are still acked) — [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery)
  the stream to recover them.
- **No lag metric:** the run records rows / files / bytes / duration / status, but
  not replication lag ("how far behind the source is") — the next observability step.
- **Pre-image completeness** depends on the source config: full UPDATE/DELETE
  before-images need `binlog_row_image=FULL` (MySQL) / `REPLICA IDENTITY FULL`
  (PostgreSQL); otherwise only key columns are carried.
- **Type parity with the batch export**: every type both modes deliver —
  including PostgreSQL arrays of text, numbers, dates, times, timestamps, uuids
  and bytea (real `List` columns, inner NULLs preserved) and `NUMERIC`/`DECIMAL`
  above precision 38 (`Decimal256`) — is byte-identical to the batch export.
  A PostgreSQL `numeric` with no declared precision and a numeric array are the
  server's text in both modes. Enforced per engine by the live
  `*_cdc_delivers_values_as_batch_does` tests, generated from that
  ledger.
