# Tuning Reference

Tuning controls how Rivet queries the source database: batch sizes, timeouts, throttling, and retries.

> **MongoDB sources** don't use the SQL tuning on this page — a document store has no chunked mode or `chunk_size`, though `tuning.batch_size` (per-batch row cap) and `batch_size_memory_mb` (which sizes that cap from the row width) ARE honored. Mongo's tuning levers are the driver connection pool and `parallel: N` `_id`-range fan-out; see [MongoDB → Connection pool & parallel tuning](mongodb.md#connection-pool).

## Where to place tuning

Tuning can be set at two levels:

1. **Global** (`source.tuning`) -- applies to all exports
2. **Per-export** (`exports[].tuning`) -- overrides global for that export

Per-export values take precedence. Unset per-export fields fall back to the global value.

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tuning:
    batch_size: 10000               # global default

exports:
  - name: small_table
    query: "SELECT * FROM users"
    format: parquet
    destination: { type: local, path: "./out/{export}" }
    # inherits global tuning (batch_size=10000)

  - name: huge_table
    query: "SELECT * FROM events"
    format: parquet
    destination: { type: local, path: "./out/{export}" }
    tuning:
      batch_size: 2000              # override for this export only
```

> **Common mistake:** placing `batch_size` directly under `source:` or in the export root instead of under `tuning:`. Rivet will reject such configs with a clear error message.

## All tuning parameters

There are eight. The defaults suit a shared production database; set one only
for a reason this page names.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | integer | sized from memory¹ | The most rows of one batch. A batch also ends at 1 MB of rows. An explicit value turns the sizing by memory off |
| `batch_size_memory_mb` | integer | `32` | Sizes `batch_size` from the width of the first rows, so that many rows are about this many MB. On PostgreSQL that is what one request asks the server for. Cannot be used together with `batch_size`. It does not raise memory: rows are written out every 1 MB ([why](#wide-rows-and-the-memory-budget)) |
| `max_value_mb` | integer | `256` | Hard ceiling on a **single cell** (text/JSON/blob) in MB. A larger value stops the run with `RIVET_SOURCE_VALUE_TOO_LARGE`. `0` disables it. See [Per-value ceiling](#per-value-ceiling-max_value_mb) |
| `statement_timeout_s` | integer | `300` | Database statement timeout in seconds (0 = no timeout); it also bounds each read of the parallel keyset range sampler (a `COUNT`, an `OFFSET` skip, a `MIN`/`MAX` or snap seek) and the statement a run sends to learn the column types of a `query:`. A value you write also bounds the questions `run`, `plan` and `check` ask about a table or a `query:` before they read it (the `MIN` and `MAX` of a `chunk_column`, the days of a `partition_by`, a `NULL` or a fraction in the key); the default does not. It does not bound the `COUNT(*)` of `--reconcile` and `rivet reconcile`, nor the counts of `rivet validate`. On MongoDB there is no default limit: only a value you write acts, as the server's `maxTimeMS` on each read, and it counts the time the server works, not the time rivet takes to write the rows |
| `lock_timeout_s` | integer | `30` | How long a statement waits for a lock another session holds, in seconds (0 = the server's own limit). On MySQL it is `lock_wait_timeout`, the wait for a table's metadata lock. An Oracle read waits for no lock |
| `max_retries` | integer | `3` | Retries after a transient error. The first waits 2 s and each further one twice as long, 60 s at most. [What is read again](#what-a-retry-reads-again) depends on the mode |
| `throttle_ms` | integer | `0` | Pause in ms for every batch's worth of rows read. A chunked or keyset export takes it between chunks and pages, with nothing open on the source; an unpaged read takes it between batches, inside its open query. See [What relieves a busy source](#what-relieves-a-busy-source) before you set it |
| `adaptive` | boolean | `false` | Sample source write-pressure at runtime and react: shrink or restore the fetch batch size, and, on a `parallel > 1` chunked or keyset export, drive the [concurrency governor](#adaptive-concurrency-governor) (see that section for the exact per-runner coverage) |

¹ `batch = 32 MB / estimated_row_bytes`, clamped to 1,000–150,000 rows, on
MySQL, SQL Server and Oracle; at most 50,000 rows on PostgreSQL, sized again after every
batch. A ~320-byte row therefore batches at ~100k rows, a 4 KB row at ~8k.
Where the schema is not known yet (`plan` before resolve) reports show 10,000,
or 50,000 on PostgreSQL. The batch is a CLIENT-side fetch window: it never
enters the source SQL (page size is `chunk_size`), so a larger batch adds no
server work.

### What a retry reads again

| The export | After a dropped connection or another transient error |
|---|---|
| `mode: full`, `incremental` and `time_window`, read as one query | The whole read starts again: its files are delivered after the read has ended. When `max_retries` is used up, the run ends with the error of the source (exit 2 for a lost connection). A transient error while the files are delivered stops the run with `RIVET_RUN_RETRY_WOULD_DUPLICATE` (exit 3); `rivet run` again delivers every row |
| `mode: chunked`, with and without `chunk_by_key`, any `parallel`, and MongoDB with `page_size` or `parallel` | Only the chunk or the page that was lost is read again, over a new connection. Each has its own `max_retries`. Before the first delivered file an export on one worker starts over instead. The question for the key range has the same retries. When they are used up, the run ends with the error of the source (exit 2 for a lost connection) |
| `mode: cdc`, and `rivet cdc` | Nothing inside the run: it stops with exit 2, and the next run goes on from the stored position, so no change is lost or delivered twice |

### When a server stops answering

No setting limits how long rivet waits for a source or a store that is alive: a long query is not cut by it (`statement_timeout_s` is the limit you set). When a connection rivet waits on has been silent for 30 seconds, rivet asks the server over a second connection, by a login for a source and by an unsigned request for an object store. Any answer, a refusal too, keeps the wait going, and the next question comes after a silence of 60 seconds, then 120, up to every 5 minutes. When two questions in a row stay unanswered, the wait ends with an error that `max_retries` covers: after about one minute when the address takes no connection, after about three when the server accepts it and says nothing. A request to an object store is tried again five times before the run counts it as failed, so a run into a frozen store ends after about 14 minutes. MongoDB's driver watches its server by itself.

A server that answers logins while the one connection of the run is stuck counts as alive; the keepalive probes of the connection (every 30 seconds) end it when the network lost it. A PostgreSQL connection over a Unix socket is not watched.

### Settings of an older rivet

A config that names one of these still runs. The run says once, as a warning,
what to write in its place.

| Older setting | What it does now | Write |
|---|---|---|
| `profile: balanced`, `environment: replica` or `production` | nothing: the defaults above apply, without the pause of 50 ms a batch | remove it |
| `profile: fast`, `environment: local` | works as before | `batch_size_memory_mb: 64`, `statement_timeout_s: 0`, `lock_timeout_s: 0`, `max_retries: 1`, each only if you need it |
| `profile: safe` | read as `batch_size: 2000`, so that memory stays as it was; nothing else | `batch_size: 2000`, and `mode: chunked` with `parallel: 1`; for its other limits `throttle_ms: 500`, `statement_timeout_s: 120`, `lock_timeout_s: 10`, `max_retries: 10` |
| `max_batch_memory_mb: N` | read as `batch_size_memory_mb: N` where that is less than the batch would hold anyway, on MongoDB always; nothing beside a `batch_size` | `batch_size_memory_mb: N` |
| `on_batch_memory_exceeded` | nothing: every batch is sized by the budget | remove it |
| `memory_threshold_mb` | nothing: rivet does not pause over its own memory | `batch_size_memory_mb`, and fewer `parallel` workers |
| `min_parallel` | nothing: `adaptive: true` may go down to one worker | leave `adaptive` out to keep every worker |
| `retry_backoff_ms` | nothing: 2 s, then twice as long each time | `max_retries` |

## What relieves a busy source

**Fewer workers, first.** `parallel` is what the other sessions of the database
feel. Pauses and batch size are not. Measured on one table of 1 million rows
(620 MB) read whole, beside another client that sends 200 short queries a second
(30% updates); the last three columns are that client's 95th percentile latency
in milliseconds, with the export's seconds after the slash:

| Engine | no export | `parallel: 1` | `parallel: 2` | `parallel: 4` |
|--------|-----------|---------------|---------------|---------------|
| PostgreSQL 16 | 0.9 | 0.9 / 8.5 s | 0.9 / 4.8 s | 1.3 / 3.8 s |
| MySQL 8 | 1.9 | 3.2 / 5.3 s | 2.8 / 3.9 s | 4.2 / 3.6 s |
| SQL Server 2022 | 1.8 | 6.6 / 11.4 s | 13.3 / 6.6 s | 16.4 / 6.8 s |
| Oracle 23ai | 1.6 | 1.8 / 8.2 s | 2.7 / 5.5 s | 4.0 / 4.6 s |

Two workers give most of the speed: the second saves 26 to 44% of the time, the
third and fourth together 21% at most, and nothing on SQL Server. That is why
[`rivet init`](init.md) writes `parallel: 2` for a table of 500,000 rows or more.

Raise `parallel` when the server has cores and disk to spare: a read replica, a
night window, a server with many more cores than the two used here. Raise it one
step at a time and watch the latency of the application, not only the time of
the export. Lower it to 1 when the application feels the export.

The limits of this measurement: every server ran on 2 cores with a local disk
and no network delay, the table was in one piece and read once, three runs each.
A larger server moves the point where more workers start to hurt; the order of
the columns stays the thing to check on your own.

**Short statements, second.** `mode: chunked` ends its transaction after every
chunk. Read with `parallel: 1` in one chunk, the same table held one statement
open for 8 s on PostgreSQL and 6 s on MySQL; in chunks of 100,000 rows
(PostgreSQL) and 250,000 rows (MySQL) the longest was 0.8 s and 2.0 s. See
[Choosing `chunk_size`](#choosing-chunk_size-and-bounding-statement-duration).

**Pauses do little.** `throttle_ms` made the export longer and the neighbour no
faster on any of the four engines, with one worker. In an unpaged read
(`mode: full`, `incremental`, `time_window`) a pause is worse than nothing: it
falls inside the one open query and keeps its snapshot open longer. Set it only
with `mode: chunked` or `chunk_by_key`, to spend less of a metered disk or
network budget per second.

**What stays open on the server while a chunk drains** (per-engine hold
model): PostgreSQL reads through a protocol portal, `batch_size` rows at a time —
between two portions nothing executes, but the snapshot transaction stays open (vacuum-horizon
cost); MySQL and SQL Server hold one streaming `SELECT` per chunk, drained
under socket flow control — the query stays visible (`Sending data`) for the
chunk's drain duration and holds the MVCC read view. A chunked or keyset
export therefore pauses for `throttle_ms` **between** chunks and pages, when
the read is closed and nothing is open on the server. An unpaged read
(`mode: full`, `incremental`, `time_window`) has no such gap: there the pause
falls inside the one open query and lengthens it, so set `throttle_ms: 0` or
use `mode: chunked`. `chunk_size` bounds the
worst case held by any single query.

### Per-value ceiling (`max_value_mb`)

A batch ends at 1 MB of rows, but a row is never cut, so that does not bound a *single* pathological cell: one 300 MB JSONB document or `bytea` blob among otherwise-small rows still lands whole in memory and can OOM the process.

`max_value_mb` is a hard per-value ceiling. Before a batch is encoded, Rivet checks every variable-length cell (text / JSON / binary — fixed-width types can't be individually huge); a value over the limit aborts the run:

```
column 'body' has a single value of 301.2 MB, exceeding the
per-value ceiling of 256 MB. ...Raise `tuning.max_value_mb` (or set it to 0 to
disable the guard) if this value is expected.
```

It is **on by default at 256 MB** — high enough to never trip on realistic data, low enough to catch a runaway cell before it OOMs. Raise it for tables that legitimately store large blobs, or set `max_value_mb: 0` to disable the guard entirely.

## Choosing `batch_size`

Leave it out. Rivet turns the rows it has read into a batch and writes it out every 1 MB of them, on every engine, so
`batch_size` does not decide memory: a value above what fits 1 MB changes nothing in rivet itself. It still matters in two
places:

- on **PostgreSQL** it is the number of rows one request asks the server for (50,000 unless set), so a small value costs a round trip per batch over a slow network;
- a value **below** what fits 1 MB makes batches smaller than rivet would, which costs time and saves little.

`batch_size_memory_mb` sets the same number from the measured width of the first rows instead of a count. The two cannot
be used together.

## Wide rows and the memory budget

A batch is built from at most 1 MB of rows, or from one row when that row alone is larger. Rows that turn wide in the
middle of a table therefore do not pile up, and neither `batch_size` nor `batch_size_memory_mb` has to be lowered for them.

Measured in a cloud container, peak RSS of `rivet run` in full mode with no tuning: rows of about 10 bytes and then rows
of 48 KB (4 KB on Oracle).

| Engine | Rows held up to 32 MB (before) | Rows held up to 1 MB (now) |
|--------|-------------------------------:|---------------------------:|
| PostgreSQL | 312 MB | 152 MB |
| MySQL | 813 MB | 57 MB |
| SQL Server | 820 MB | 54 MB |
| Oracle | 490 MB | 71 MB |

An ordinary table of 1,000,000 rows and 13 columns peaks at about 110 MB on the SQL engines and 150 MB on MongoDB.

The release gate (cell `memory_within_budget`) reads 200 rows of 1 MiB on every engine, once with no tuning and once with
`batch_size_memory_mb: 64`, and holds both runs under the engine's flat-memory ceiling plus three rows.

## Choosing `chunk_size` (and bounding statement duration)

`chunk_size` is a different lever from `batch_size`, which only sets the most rows
of one batch inside rivet. `chunk_size`
is the unit of **work and output**: in chunked mode it is the size of one
`WHERE key BETWEEN …` (or keyset `… LIMIT n`) window, which is **one SQL
statement** and **one output part file**.

That makes `chunk_size` the knob for the **longest single query** the source
sees — the thing a DBA's `statement_timeout`, long-running-query alert, or
lock-duration monitor reacts to. On a wide table, one chunk statement transfers
`chunk_size × row_width` bytes and stays active on the server for that whole
duration. Measured on MySQL `content_items` (wide ~4 KB rows; one chunk
statement, wall):

| `chunk_size` | one chunk statement | output files (for 1 M rows) |
|---|---|---|
| 1,000 | ~0.4 s | 1,000 small files |
| 10,000 | ~0.6 s | 100 files |
| 100,000 (default) | ~3.4 s (≈9 s at ~12 KB rows) | 10 large files |

**If a strict `statement_timeout` on the source trips your chunk queries, or you
want to keep each read short and gentle on a busy OLTP source, lower
`chunk_size`** (e.g. `chunk_size: 10000`):

```yaml
exports:
  - name: orders
    mode: chunked
    chunk_column: id
    chunk_size: 10000     # ~0.5 s per statement instead of ~3-9 s
```

The trade-off is more, smaller part files and a small (~25%) increase in total
wall time (more index seeks / round-trips for the same rows). It is **not** a
throughput win — it trades total speed and query count for shorter individual
statements. Pick the point that fits your source's tolerance.

> **PostgreSQL** is unaffected: it reads each chunk through a protocol portal, a
> portion of `batch_size` rows at a time (50,000 by default, fewer where 32 MB
> hold fewer), so its per-statement
> work is already bounded regardless of `chunk_size`. The lever above matters
> for **MySQL / SQL Server**, which run one statement per chunk.
>
> Why not give MySQL the same server-side cursor? Because its read-only cursor
> works differently: it **materialises the whole result into temp tables when
> the cursor opens**, then fetches cheaply — the open itself is the long
> statement, and it adds tempdb pressure. Measured directly with a
> `libmysqlclient` probe: cursor-open 0.8–1.8 s and 3 temp tables created, every
> run (`dev/spikes/mysql_cursor_efficacy.c`). So a MySQL cursor would be *worse*
> than just lowering `chunk_size` (short pages, no temp tables). Lowering
> `chunk_size` is the right lever; there is no free server-cursor shortcut on
> MySQL.

## Adaptive concurrency governor

On an export with `parallel > 1`, setting `adaptive: true` arms a governor that adjusts how many workers (and therefore source connections) run concurrently, in response to source write-pressure. It backs parallelism down when the source is under load and recovers it when the load eases, staying between 1 and `parallel`.

Which runners it covers, precisely — the governor is per-runner wiring, so this list is the contract, not an approximation:

| Runner | Governed? |
|--------|-----------|
| `mode: chunked`, `parallel > 1` | yes — sheds at chunk granularity |
| `mode: chunked` + `chunk_checkpoint: true`, `parallel > 1` (the shape [`rivet init`](init.md) scaffolds) | yes — sheds at claimed-task granularity |
| `chunk_by_key` (keyset), `parallel > 1` | yes — sheds at page granularity |
| MongoDB `parallel: N` (`_id`-range fan-out) | **no** — that runner has no shared permit ceiling to shrink. `adaptive` still drives Mongo's batch-size adaptation; it does not vary worker count. |
| Anything with `parallel: 1` (or unset) | **no** — one worker has nothing to shed. |

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tuning:
    adaptive: true        # arm batch-size adaptation + the governor

exports:
  - name: orders
    table: public.orders
    mode: chunked
    chunk_column: id
    parallel: 8           # ceiling — governor varies the live count in [1, 8]
    format: parquet
    destination: { type: local, path: ./out }
```

**How it decides.** A dedicated monitoring connection polls a source write-pressure counter every ~1.5 s and compares it to the previous reading. A *rising* counter means pressure is climbing, so the governor sheds one worker; a flat/falling counter lets it recover one. The counter is:

| Engine | Governor pressure proxy | Read via |
|--------|-------------------------|----------|
| PostgreSQL (< 17) | `pg_stat_bgwriter.checkpoints_req` | `SELECT checkpoints_req FROM pg_stat_bgwriter` |
| PostgreSQL (17+) | `pg_stat_checkpointer.num_requested` | `SELECT num_requested FROM pg_stat_checkpointer` |
| MySQL | global `Innodb_log_waits` | `SHOW GLOBAL STATUS LIKE 'Innodb_log_waits'` |
| SQL Server | `Log Flush Waits/sec`, cumulative `cntr_value` of the `_Total` row | `SELECT cntr_value FROM sys.dm_os_performance_counters WHERE counter_name LIKE 'Log Flush Waits%' AND instance_name = '_Total'` |

Two per-engine details worth knowing if you correlate rivet's decisions with
your own monitoring:

- **PostgreSQL 17 moved the counter.** `pg_stat_bgwriter.checkpoints_req` was
  removed in PG 17 and lives on as `pg_stat_checkpointer.num_requested`. rivet
  picks the right one at runtime with an existence probe
  (`SELECT to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL`) rather
  than a single `CASE` statement, because PG plans the whole statement up front
  — a dead branch referencing the missing column still ERRORs, and that error
  would abort the export's own cursor transaction. Each sample is preceded by
  `pg_stat_clear_snapshot()`.
- **SQL Server reads the `_Total` row, it does not SUM.** The
  `SQLServer:Databases` object exposes one row *per database* **plus** a
  `_Total` row (verified live: `_Total` equals the sum of the others), so a
  `SUM(cntr_value)` over all rows double-counts — and it *shrinks* when a
  database is dropped, which the governor would read as "pressure eased". Use
  the `_Total`-filtered single-row read above if you want the series rivet
  actually sees.

The governor's proxy is deliberately **NOT** the adaptive batch loop's. On
MySQL the batch loop listens to **own-extraction** pressure (spill/temp
counters the export's own reads inflate — shrinking the batch genuinely
shrinks the per-query spill); on PostgreSQL the batch loop shares
`checkpoints_req` with the governor; SQL Server's batch loop currently has no
pressure sampling (batch adaptation is inert there). The governor asks a
different question — *is someone ELSE
straining this server while I run?* — so it listens to **write/redo**
counters a read-only export cannot move. Feeding it the batch loop's spill
counters makes it read its own exhaust: a keyset export whose pages spill by
design would shed workers 4→3→2→1 and never recover (the counter keeps
rising as long as its own pages run) — measured on a production pool run as
every keyset export slowing 2–2.7×.

### Required privileges (read-only is enough)

The governor needs **no elevated privileges**. A plain read-only role can run every query it issues — verified against PostgreSQL 16 and MySQL 8:

- **PostgreSQL** — a role with only `CONNECT` + `USAGE ON SCHEMA` + `SELECT ON TABLES` can read `pg_stat_bgwriter` (< PG 17) or `pg_stat_checkpointer` (PG 17+), run the `to_regclass` probe that chooses between them, and call `pg_stat_clear_snapshot()` — all are available to `PUBLIC`. No `pg_read_all_stats`, no superuser.

  ```sql
  CREATE ROLE rivet_ro LOGIN PASSWORD '…';
  GRANT CONNECT ON DATABASE mydb TO rivet_ro;
  GRANT USAGE ON SCHEMA public TO rivet_ro;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO rivet_ro;
  ```

- **MySQL** — a user with only `SELECT` on the target schema can run `SHOW GLOBAL STATUS`; it needs no `PROCESS` or other global privilege.

  ```sql
  CREATE USER 'rivet_ro'@'%' IDENTIFIED BY '…';
  GRANT SELECT ON mydb.* TO 'rivet_ro'@'%';
  ```

**Graceful degradation — a transient miss holds flat, a dead signal fails OPEN.**
An unreadable pressure sample (locked-down role, unsupported engine view, a
statement timeout on a busy catalog view) never fails the run. It degrades in
two stages:

1. **Transient miss** — fewer than 3 consecutive unreadable samples hold
   parallelism exactly where it is, and keep the last real reading as the
   baseline so the next successful sample is still compared against it.
2. **Signal lost** — at 3 consecutive unreadable samples (~4.5 s at the default
   1.5 s interval) the governor says so **once** for the episode — at `warn`
   when a signal it *had* been reading died — and then steps parallelism *back
   up* one worker per tick until it reaches the export's `parallel` ceiling. A
   signal that cannot be READ is not evidence of pressure, so the governor
   fails open rather than leaving the run pinned at whatever level the last
   shed reached for the rest of its hours. If you need a hard cap while blind,
   lower `parallel` (the ceiling).

A failed monitoring *connection* (as opposed to a failed sample) logs a warning
and disables the governor entirely for that run; parallelism then stays static
at `parallel`. Neither case aborts the export.

> **Note on richer signals.** A future iteration may read lock waits / `idle in transaction` from `pg_stat_activity` or `SHOW PROCESSLIST`. Those *do* require elevated privileges (`pg_read_all_stats` on PostgreSQL; the `PROCESS` privilege on MySQL) to observe sessions other than your own. The current proxy was chosen specifically so the default least-privilege, read-only setup keeps working. When the richer signals land, this section will document the additional grants.

**Visibility.** Every adjustment is recorded in the run journal as a
`ParallelismAdjusted` event (`from`, `to`, `reason`). The log level is
**asymmetric on purpose**: a shed is a deliberate slowdown of your run, so it
must be visible at the default level (an `info`-level "this will be slower" is
functionally silent — a field pool run lost 1h48m to invisible sheds), while a
recovery is good news and stays quiet.

| Event | Level | Line |
|---|---|---|
| Governor armed | `info` | `export 'orders': adaptive concurrency governor active (parallel 1..8)` |
| Shed | **`warn`** | ``export 'orders': governor parallelism 8 → 7 (source pressure rising: backed off) — set `adaptive: false` to keep every worker`` |
| Recovery | `info` | `export 'orders': governor parallelism 7 → 8 (source pressure eased: recovered)` |
| Armed but no signal at all (first probe) | **`warn`** | `export 'orders': governor armed, but the source provides no pressure signal … — parallelism stays at 8` |
| Signal died mid-run (see above) | **`warn`** | `export 'orders': governor lost its pressure signal … parallelism was pinned at 3 of 8; stepping back toward 8 …` |
| Monitoring connection failed | **`warn`** | `export 'orders': governor monitoring connection failed; parallelism stays static at 8: …` |

The lines above are quoted to show the level and the shape; grep for
`governor parallelism` (adjustments) and `governor ` (everything else) rather
than matching a full line, since the trailing hints get refined between
releases.

## Write pipelining

For single/snapshot exports (`mode: full`), Rivet runs the **fetch+convert**
stage and the **Parquet encode+compress** stage on two threads with a small
bounded channel between them, so the database round-trip wait overlaps the
compression CPU. It is **on by default**, FIFO-ordered (byte-identical output),
and free — no measurable RSS penalty at the default depth, and the commit-
critical finalize still runs on the main thread.

- Disable it (old synchronous path): `RIVET_PIPELINE_WRITES=0`.
- Tune the channel depth (memory ↔ overlap): `RIVET_PIPELINE_WRITES=<n>`.

The gain scales with how much real work compression does: on diverse data the
encoder is busy and the overlap is worth it; on trivially-compressible data
(near-zero zstd work) there is little to overlap. Chunked exports already run
each chunk on its own worker and are not intra-chunk pipelined.

## Memory optimization tips

1. **Lower `parallel`**: every worker holds its own batches and its own file writer
2. **Lower `parquet.target_row_group_mb`**: the writer keeps one row group in memory, 64 MB at most unless the target is above 128
3. **jemalloc is the default allocator** -- ordinary builds (`cargo build`, `cargo install rivet-cli`) already include it (a default cargo feature), so its 20-40% RSS reduction is in effect out of the box; only a `--no-default-features` build loses it

Measured settings for small hosts: [Low-memory runners](../best-practices/low-memory-runners.md).

## Examples

### Minimal (use defaults)

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  # No tuning block: the defaults of the table above
```

### Read replica, no limits on a statement

```yaml
source:
  type: postgres
  url_env: REPLICA_URL
  tuning:
    batch_size_memory_mb: 64
    statement_timeout_s: 0
    lock_timeout_s: 0
```

### Busy production database

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tuning:
    statement_timeout_s: 60
    lock_timeout_s: 5

exports:
  - name: orders
    table: public.orders
    mode: chunked
    chunk_column: id
    chunk_size: 50000       # short statements
    parallel: 1             # one session on the source
    format: parquet
    destination: { type: local, path: ./out }
```

---

## Capacity and memory planning

### Peak RSS formula

```
peak_rss ≈ (1 MB of rows + 64 MB of row group) × parallel_workers
         + 1.5 × Σ distinct destination.oneshot_budget_mb   (64 MB when unset; cloud only)
```

The half on top holds the pieces of parts over the budget, which are sent several at once. The one-shot term is per rivet process: under `parallel_export_processes` each
child adds its own. Add ~50–150 MB overhead for the Tokio runtime, the source connection pool, jemalloc bookkeeping, and the OS page cache on the temp file.

The row width does not enter the formula: a batch ends at 1 MB of rows ([why](#wide-rows-and-the-memory-budget)).

### Parallelism and source capacity

Each parallel chunk worker opens its own source connection. Postgres `max_connections` is typically 100–200 for shared instances and 20–50 for read replicas. `rivet check` warns when `parallel >= max_connections`.

`parallel ≤ max_connections / 4` leaves connections for the application. It is a limit on connections, not advice on speed: see [What relieves a busy source](#what-relieves-a-busy-source) for how many workers pay off.

### Per-export memory isolation

`--parallel-export-processes` spawns one OS process per export, at most 16 at once — each export has its own allocator and heap, so peak RSS is per-export rather than aggregate. Use this mode when running many wide-table exports at once on memory-constrained hosts.
