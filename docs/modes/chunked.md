# Chunked Export Mode

## When to use

Use `mode: chunked` when the table is too large for a single `full` export. Rivet splits the data into ranges by a numeric ID column and can process multiple chunks in parallel. Best for:

- Tables with millions or billions of rows
- Tables with a numeric primary key (`BIGINT`, `SERIAL`)
- When you need parallel extraction to save time
- Initial loads of large tables

## Required fields

- `chunk_column` -- a numeric, date, or timestamp column to partition by (typically the primary key). Ranges need whole numbers: a float, a decimal with a scale, a text, bytes or a MySQL `enum` is refused with `RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER`, under `query:` as under `table:`. A text that holds whole numbers can be cast to an integer in the `query:`. An Oracle `NUMBER` of no declared scale, or `FLOAT`, is taken for a whole number: a row whose value has a fraction can fall between two ranges, so use `mode: full` for such a column. **Auto-resolved from the single-integer primary key** if you use the `table: schema.name` shortcut (works on Postgres, MySQL, and SQL Server) — warn-level log line: `` export 'orders_chunked': chunk_column not set — auto-resolved to 'id' from the single-integer primary key on public.orders. Set `chunk_column:` explicitly to pin the choice and silence this warning. ``

## Chunking strategies — pick one

Four ways to slice the table. They differ in how chunk boundaries are computed; everything below the strategy line (parallel, checkpoint, retry) is orthogonal and combines with any of them.

| Strategy | YAML | How boundaries are computed | When to use | Mutually exclusive with |
|---|---|---|---|---|
| **Fixed size** (default) | `chunk_size: 100000` | `SELECT MIN, MAX` → `[min..min+N)`, `[min+N..min+2N)`, ... — `N` rows of range per chunk | Dense numeric PK, predictable size budget per chunk | `chunk_size_memory_mb` |
| **Fixed count** | `chunk_count: 16` | Range divided into exactly `N` equal slices; per-chunk size derived dynamically | You want exactly *N* workers / files (e.g. = CPU cores) | `chunk_by_days` |
| **Date-native** | `chunk_by_days: 365` | `chunk_column` must be `DATE` / `TIMESTAMP` / `TIMESTAMPTZ`; windows of N days with `>= AND <` (open-end) semantics | Time-series, event logs, historical backfills by period | `chunk_count` |
| **Memory-target** | `chunk_size_memory_mb: 256` | Auto-computes `chunk_size` from the engine's row-size estimate (PG `pg_class`/`reltuples`, MySQL `information_schema` avg row length; SQL Server has no estimate and falls back to 512 B/row); clamped to `[10_000, 5_000_000]` rows. Requires `table:` shortcut. Works on Postgres, MySQL, and SQL Server | You want to budget by megabytes, not rows; wide tables where row-width is hard to guess | explicit `chunk_size` |
| **Keyset** (seek) | `chunk_by_key: uid` | Pages with `WHERE key > last ORDER BY key LIMIT chunk_size` on a unique index — **sequential by default; `parallel: N` fans it into N disjoint key ranges** — each page is one part file | **MySQL** tables with no single-integer PK (UUID / string / composite PK) — the only bounded shape without a server cursor. See [Keyset pagination](#keyset-seek-pagination--the-safe-shape-without-an-integer-pk) below | `chunk_column`, `chunk_by_days`, `chunk_count` |

**Orthogonal options that combine with any strategy:**

| Field | Effect |
|---|---|
| `parallel: N` | Up to `N` chunks execute concurrently (separate DB connections). Default `1`. `rivet init` scaffolds a row-scaled value (≤500 K → 1, <5 M → 2, ≥5 M → 4) |
| `chunk_checkpoint: true` | Per-chunk row in state DB → after a crash, the next run (plain or `--resume`) skips completed chunks |
| `chunk_max_attempts: 3` | **Requires `chunk_checkpoint: true`.** Total attempt budget per chunk (first attempt + retries): `3` means each failed chunk is retried up to 2 times before the run bails. The budget is stored on the checkpoint run and enforced when a chunk task is claimed, so without `chunk_checkpoint` it has no effect: there each chunk is retried up to `tuning.max_retries` times. Defaults to `tuning.max_retries + 1` |

> **Picking `parallel`.** Extraction is I/O-bound, so the win comes from
> overlapping FETCH round-trips, not from CPU. Measured on a 10-core host,
> 2 M-row tables: a **narrow** table scales near-linearly (`1→4` ≈ **4.2×**
> faster), while a **wide** table (many large columns) saturates the wire early
> and plateaus at **`parallel: 2`** (`2→4` buys almost nothing for +60 % RSS).
> Each worker holds its own chunk buffer, so RSS grows roughly linearly with
> `N` — raise it for narrow tables, keep it at 2 for wide ones. The `init`
> heuristic is a good starting point; tune from there if memory or source
> connection count is constrained.

**Each integer-range chunk runs:** `SELECT * FROM (<base_query>) AS _rivet WHERE <chunk_column> BETWEEN <lo> AND <hi>` — inclusive bounds (hi = lo + chunk_size - 1) inlined as literals, not bind parameters. The subquery wrap applies to `query:` exports; a `table:` shortcut renders the unwrapped `SELECT * FROM <table> WHERE <chunk_column> BETWEEN <lo> AND <hi>`. The date variant (`chunk_by_days`) uses half-open `WHERE col >= '<start>' AND col < '<end>'`.

## Minimal config

```yaml
source:
  type: postgres
  url: "postgresql://user:pass@host:5432/dbname"

exports:
  - name: orders_chunked
    query: "SELECT id, user_id, product, price, status, ordered_at FROM orders"
    mode: chunked
    chunk_column: id                # numeric column to split ranges on
    chunk_size: 100000              # rows per chunk (default: 100,000)
    parallel: 4                     # concurrent chunk workers
    format: parquet
    destination:
      type: local
      path: ./output
```

Output files: one per chunk, named `{export}_{YYYYMMDD_HHMMSS}_chunk{N}_{16-hex-nonce}.parquet`, e.g. `orders_chunked_20260406_120000_chunk0_a1b2c3d4e5f60718.parquet`. The random nonce makes retried/re-run parts additive (never overwriting); match on `*_chunk{N}_*.parquet`, not on an exact stem.

## Run it

```bash
# Preflight — shows chunk plan (how many chunks, range distribution)
rivet check --config large_table.yaml

# Run with validation and reconciliation
rivet run --config large_table.yaml --validate --reconcile
```

## Progress bar (chunked exports)

In **`mode: chunked`**, Rivet shows a **terminal progress bar** while chunks run: export name, `current/total` chunks, running row count, elapsed time, and ETA. It appears when stderr is an **interactive TTY** (a normal terminal window). The bar does **not** depend on **`RUST_LOG`** (that variable only controls `env_logger` text lines). In CI, or when you **pipe or redirect** stderr, the bar is usually suppressed — then set **`RUST_LOG=info`** (or `debug`) to follow progress in the log instead.

![Per-chunk progress: fetched N rows, chunk k/10, validation, file written, end-of-run summary](../gifs/chunked-progress.gif)

The GIF above was recorded with `RUST_LOG=info` on a 50,000-row fixture (10 chunks of 5,000) so the per-chunk log line `export 'events': chunk N/10 (...)` and the final summary are both visible. On a real interactive terminal you would see the progress bar instead; the log lines appear when stderr is captured.

Use a **small `chunk_size`** relative to your table if you want many steps on the bar (each finished chunk advances it once). **`parallel: 1`** still updates the bar after each sequential chunk.

**Ready-made example in this repo:** [`dev/scenarios/chunked_postgres_bench.yaml`](https://github.com/rivet-lab/rivet/blob/main/dev/scenarios/chunked_postgres_bench.yaml) includes **`bench_content_p4_safe`**: PostgreSQL `content_items` with **`parallel: 4`** and small, paused batches (good for trying the bar on a wide table without hammering the source). Other exports in the same file cover serial / highly parallel / fatchunk / balanced profiles.

```bash
# From repo root; Postgres up + seeded (e.g. docker compose + make seed-postgres)
mkdir -p dev/scenarios/output/bench
rivet check --config dev/scenarios/chunked_postgres_bench.yaml
rivet run --config dev/scenarios/chunked_postgres_bench.yaml --export bench_content_p4_safe
# Optional: RUST_LOG=info for more log detail; RUST_LOG=warn to reduce log noise (bar unchanged in a TTY)
```

## What happens

1. Rivet queries `SELECT MIN(id), MAX(id) FROM orders` to determine the range
2. Splits into chunks: `[min..min+chunk_size)`, `[min+chunk_size..min+2*chunk_size)`, ...
3. Each chunk runs independently: `SELECT ... WHERE id BETWEEN <lo> AND <hi>` (inclusive, hi = lo + chunk_size - 1)
4. With `parallel: 4`, up to 4 chunks execute concurrently
5. Each chunk writes a separate output file

## Chunk checkpoint (resume after crash)

For very large exports, enable checkpointing so you can resume from where you left off:

```yaml
exports:
  - name: orders_chunked
    query: "SELECT id, user_id, product, price, ordered_at FROM orders"
    mode: chunked
    chunk_column: id
    chunk_size: 100000
    parallel: 4
    chunk_checkpoint: true          # persist progress per chunk
    chunk_max_attempts: 3           # total attempt budget per chunk (3 attempts = 2 retries)
    format: parquet
    destination:
      type: local
      path: ./output
```

Resume after a crash:

```bash
# Resume only processes incomplete chunks
rivet run --config large_table.yaml --resume

# View checkpoint status
rivet state chunks --config large_table.yaml --export orders_chunked

# Clear checkpoint (to re-export from scratch)
rivet state reset-chunks --config large_table.yaml --export orders_chunked
```

### Clean re-runs are NOT idempotent

Chunked mode is **not** "extract once, skip on the next clean run". Two
plain `rivet run` invocations against the same table re-extract every
chunk both times — `chunk_checkpoint: true` only matters after a crashed
run, which the next run resumes. Each clean run produces a new file set with a
fresh `run_id` and timestamp suffix.

| Invocation | Behaviour |
|---|---|
| `rivet run` (fresh) | extracts all chunks, writes files with `run_id` A |
| `rivet run` (again, no crash) | extracts all chunks **again**, writes files with `run_id` B |
| `rivet run --resume` (after a crash) | extracts only the chunks `chunk_state` says are incomplete |

If you want skip-on-no-change semantics, use **`mode: incremental`**
with a `cursor_column` instead — that mode persists the cursor between
runs, and `skip_empty: true` records a run that found nothing new as
`skipped`.

## Chunk sizing guidance

| Table size | Suggested `chunk_size` | `parallel` |
|-----------|----------------------|------------|
| 1M rows | 100,000 | 2 |
| 10M rows | 100,000 | 4 |
| 100M+ rows | 200,000-500,000 | 4-8 |

Larger chunks = fewer queries but more memory per batch. Smaller chunks = more queries but lower peak RSS.

## Date-based chunking

When your table's natural partition boundary is **time** rather than a numeric ID, use `chunk_by_days` instead of relying on integer ranges.

```yaml
exports:
  - name: orders_by_year
    query: "SELECT id, user_id, product, price, ordered_at FROM orders"
    mode: chunked
    chunk_column: ordered_at        # DATE or TIMESTAMP column
    chunk_by_days: 365              # one chunk per ~year
    format: parquet
    destination:
      type: local
      path: ./output
```

Rivet fetches `MIN` / `MAX` of the column as text, parses the dates, then generates non-overlapping windows:

```sql
-- each chunk window (open-end exclusive):
WHERE ordered_at >= '2023-01-01' AND ordered_at < '2024-01-01'
WHERE ordered_at >= '2024-01-01' AND ordered_at < '2025-01-01'
...
```

The open-end `< end_date` bound is intentional: it correctly captures all `TIMESTAMP` values within the day, including `23:59:59.999…`.

An empty table plans one window that matches nothing: the run exports zero rows with exit 0, as an empty table range-chunked on an integer key does. A column with a NULL in it is refused (`RIVET_PLAN_CHUNK_KEY_NULL`), because no window would hold those rows.

**When to use date chunking over numeric chunking:**

- The table has no dense numeric PK (UUIDs, composite keys)
- You want even partitions by time, not by row count
- The source DB has better statistics / indexes on the timestamp column
- You want to avoid unix-epoch arithmetic that JDBC tools often get wrong

`chunk_by_days` can be combined with `parallel` for concurrent date windows, and supports `chunk_checkpoint` / `--resume` like numeric chunked mode.

`rivet check` will report the strategy as `date-chunked(ordered_at, 365d)`.

## Sparse ID ranges

If IDs have large gaps (e.g. UUIDs cast to BIGINT, or deleted rows), many chunks may be empty. On a unique key use keyset (`chunk_by_key`, below) — it pages by rows, so gaps cost nothing. Otherwise `chunk_count: N` caps the number of windows.

`rivet check` will warn you about sparse ranges.

> **`chunk_dense` was removed.** It paged by `ROW_NUMBER() OVER (ORDER BY chunk_column)`,
> recomputed per chunk, so concurrent inserts or deletes skipped or duplicated rows
> even on a unique key. A config that still sets `chunk_dense: true` is refused at load.

## Keyset (seek) pagination — the safe shape without an integer PK

Range chunking needs a **single integer PK** to slice `MIN..MAX`. A MySQL table
whose PK is a UUID, string, or composite key has no such column, and — unlike
PostgreSQL — MySQL has **no server-side cursor** to bound a `mode: full`
snapshot. That left a real hole: such tables could only be exported as one
long-held `SELECT *` (the exact "don't hold a long query on prod" risk Rivet
exists to avoid).

> **MongoDB** has the same shape, but under `mode: full` (a document store has
> no `chunked` mode): `source.mongo.page_size` enables keyset (seek) paging on
> `_id`, `parallel: N` fans out over disjoint `_id` ranges, and both resume on
> `_id`. See [../reference/mongodb.md](../reference/mongodb.md).

**Keyset pagination** closes it. Rivet pages the table by a unique, NOT NULL,
**index-backed** key:

```sql
-- first page
SELECT * FROM (<base>) AS _rivet ORDER BY `uid` LIMIT 1000
-- subsequent pages (cursor = last page's max key)
SELECT * FROM (<base>) AS _rivet WHERE `uid` > ? ORDER BY `uid` LIMIT 1000
```

Each page is a bounded, **index range scan** (verified `EXPLAIN`: `type: range`
on the PK, no `filesort`, no full scan) and becomes one part file. This bounds
**both** peak RSS (`≤ chunk_size` rows in flight) and longest-query time.

```yaml
exports:
  - name: events
    table: app.events            # `table:` shortcut required (index check)
    mode: chunked
    chunk_by_key: event_uuid     # single-column UNIQUE / PRIMARY, NOT NULL
    chunk_size: 1000             # rows per page
    format: parquet
    destination:
      type: local
      path: ./output
```

Output files: one per page, named `{export}_{run_id}_keyset_{tag}.parquet` where run_id is `{export}_YYYYMMDDTHHMMSS.mmm` (filename sanitization maps the `.` to `_`) and the tag is `start` for the first page, then a 16-hex hash of that page's seek cursor — e.g. `events_events_20260529T120000_123_keyset_start.parquet`. The run_id/seek-based name makes a crash-resume overwrite its own page idempotently.

**Composite primary key.** When the table's primary key has several columns
(for example `uuid` + `varchar`), list them in key order:

```yaml
    chunk_by_key: [id, kind]     # the PRIMARY KEY's columns, in key order
```

Each page seeks past the last row's key tuple
(`WHERE id >= ? AND (id > ? OR kind > ?) ORDER BY id, kind LIMIT n`), so every
query is a bounded range scan on the primary key and no transaction outlives a page.
The list must be exactly the primary key's columns in order, each of an integer,
string, date, timestamp without time zone or uuid type; otherwise the plan stops with
`RIVET_PLAN_CHUNK_KEY_UNUSABLE` and names the primary key. `keyset_incremental: true`
is refused with a composite key. `chunk_checkpoint: true` resumes a crashed run from
the stored key tuple.

With `parallel: N`, the workers split the table by the key's **first** column:
boundaries are sampled on `id` at run open, and each worker reads its range
`(id > lo AND id <= hi)` page by page on the whole tuple. All rows that share one
`id` value fall in the same range, so the union reads every row exactly once. With
`chunk_checkpoint: true` each finished range is recorded, and a resume re-reads only
the ranges that had not finished. Boundary sampling is the same as for a single key
(a row count plus one ordered offset read per boundary), so on a very large table
the run's opening queries scan the key's index.

**Auto-resolution (MySQL).** With the `table:` shortcut and **no** `chunk_by_key`,
if the table has no single-integer PK but *does* have a usable single-column
unique key, Rivet auto-selects keyset on it and logs a `warn` naming the key
(set `chunk_by_key:` to pin the choice and silence the warning). On PostgreSQL,
auto-resolution stays off — its read is already bounded, a portion at a time, so
`mode: full` is the safe answer there; `chunk_by_key:` still works if you want
per-page files.

**The key must be index-backed.** This is the load-bearing safety property: an
`ORDER BY` on a non-indexed column degrades to a full-scan + `filesort` — worse
than the snapshot it replaces. Rivet **refuses** a `chunk_by_key` that is not a
single-column, NOT NULL, `UNIQUE`/`PRIMARY` key rather than emit such a query.

**The key must hold over every row the table gives.** A page seeks past the last key, so a
second row with that key would be skipped. These keys are refused, alone and in a list: one the
server has switched off (Oracle `DISABLE`, SQL Server `ALTER INDEX ... DISABLE`), one it never
checked over the rows it already held (Oracle `NOVALIDATE`, a PostgreSQL index that is not
valid, a column whose `NOT NULL` is `NOT VALID`), the key of a PostgreSQL parent table with
`INHERITS` children, which the children do not share (a declaratively partitioned table and a
TimescaleDB hypertable are not among these), and the key of a MySQL `ENGINE=MERGE` table. Switch the key on with its
check, export each child as its own table, read by ranges of an integer `chunk_column:`, or use
`mode: full`.

The refusal names the cause:

```
export 'events': chunk_by_key 'payload' is not a usable keyset key on app.events — it must be a
single-column, NOT NULL, UNIQUE or PRIMARY key WHOSE TYPE the keyset cursor can
read (integer / float / string / timestamp / date / uuid). Column 'payload' is
binary, which the cursor cannot render. Without a usable key, `ORDER BY payload
LIMIT n` would also full-scan + filesort. Key the keyset on an integer, text,
uuid, date or timestamp column, range-chunk an integer `chunk_column:`, or use
`mode: full`.
```

On SQL Server the remedy line adds "(a timestamp finer than a microsecond needs
the `timestamp_ns` / `timestamp_tz_ns` column override)"; on Oracle it adds "(a
TIMESTAMP finer than a microsecond, a NUMBER with a scale and a FLOAT stay refused
whatever `columns:` delivers them as: key on a TIMESTAMP(6), a whole-number
NUMBER or a text column)".

One seam decides which delivered types can key a keyset, for every engine and
for the explicit key, the key MySQL picks by itself and a composite key alike.
The cause is named after the column. Refused: `decimal`/`numeric` on PostgreSQL,
MySQL and SQL Server, binary, boolean (`TINYINT(1)`, `BIT(1)`), a time of day,
an interval, an array, JSON (a PostgreSQL `jsonb` key a seek: the server orders
and compares it by its own btree order on both sides of the cursor), a MySQL
`ENUM`/`SET` (it sorts by member position, not by the label the cursor binds)
and `BIT` (its bytes are compared with the digits of the cursor), a SQL Server
`SQL_VARIANT` or CLR type, a column that `columns:` declares a type the server does
not sort it by (text declared a date or a number, binary declared `uuid`, and outside SQL Server
text declared `uuid`), a column delivered as text (the one exception is an Oracle `NUMBER`, delivered as
exact `decimal_plain` text), and a SQL Server `datetime2`/`datetimeoffset` finer
than a microsecond, which is delivered in microseconds unless `columns:` declares it
`timestamp_ns` / `timestamp_tz_ns` (a nanosecond key is admitted). On Oracle the catalog decides, not the delivered
type: a bare `NUMBER` and an integer `NUMBER(p)` key a seek; a `NUMBER` with a
scale (`NUMBER(12,2)`, `NUMBER(5,-2)`, `NUMBER(*,2)`, `NUMBER(38,39)`), a `FLOAT`
and a `TIMESTAMP(7)` to `TIMESTAMP(9)` are refused as a single key whatever
`columns:` delivers them as (`timestamp_ns` included: the Oracle reader refuses a
sub-microsecond cursor on any export), and a composite key refuses the
`TIMESTAMP(7..9)` the same way and keeps a `FLOAT`. The refusal comes at plan
time, so a table that fits in one chunk is refused too instead of running as a
snapshot.

With `parallel:` the planner also reads the key's boundaries (and, with
`keyset_incremental: true`, its current maximum) through a scalar probe. On
PostgreSQL the probe reads `smallint`, `integer`, `bigint`, `oid`,
`double precision`, strings, `date`, `timestamp`, `timestamptz` and `uuid`. A
key of another type (`real`, `time`, an enum) stops the run with
`postgres: cannot read a planner probe's <type> value`; remove `parallel:` and
the sequential keyset pages it from the rows.

**Required privileges:** read-only is sufficient — the introspection probe reads
`information_schema` index metadata, no elevated grants needed.

**Resumability (`chunk_checkpoint`).** `rivet init` defaults `chunk_checkpoint: true`
on keyset exports. It is **crash-recovery**: a run that dies mid-stream resumes from
its last committed key on the next run (its in-progress `run_id` is still open); a
run that finished CLEANLY clears that marker, so a plain re-run does a full pass and
never silently skips already-exported rows.

**Append-only incremental (`keyset_incremental`).** Off by default. When set, a
CLEAN re-run continues from the last exported key — pulling ONLY rows past the
high-water mark. Correct **only for append-only tables**: on a mutable table a row
whose key already passed is silently never re-read. For a mutable table use
`mode: incremental` on a timestamp cursor instead.

A transaction takes its key before it commits, so a row can become visible after a run with a
key below the last one read; it is never exported, and the run exits 0. `rivet check` and
`rivet run` warn. When no row may be missed use `mode: cdc`, or `mode: incremental` with a
[`settle.column`](incremental.md#settle-window) that holds the row's insert time.

```yaml
    chunk_by_key: event_uuid
    chunk_checkpoint: true       # crash-recovery (default on for keyset)
    keyset_incremental: true     # append-only ONLY: clean re-run pulls just new keys
```

### Parallel keyset (`parallel: N`)

By default keyset pages sequentially — each page seeks past the previous page's
last key. Set `parallel: N` and Rivet instead splits the key into **N key
ranges** and seeks each range concurrently on its own connection:

```yaml
    chunk_by_key: event_uuid
    chunk_size: 1000
    parallel: 4                  # 4 workers, each seeks a disjoint key range
```

The ranges are half-open (`[lo, hi)`) and adjacent, so together they partition
the key — **every row is read exactly once** (structural parity, proven on all
engines). Each worker still pages by seek within its range, so peak RSS stays
bounded (`≤ N × chunk_size` rows in flight) and no worker holds a long query.
Per-range crash-recovery is tracked in the state DB (`chunk_checkpoint`): a run
that dies resumes only the unfinished ranges.

> **Sweet spot.** Extraction is I/O-bound, so the speedup plateaus early —
> **~3.1× at `parallel: 4`** on an indexed table, little beyond 4.
>
> **How the ranges are cut.** Rivet first reads the table's row estimate from
> the catalog, never by counting: `pg_class.reltuples` on PostgreSQL,
> `information_schema.TABLES.TABLE_ROWS` on MySQL, `sys.partitions` on SQL
> Server, `ALL_TABLES.NUM_ROWS` on Oracle.
>
> A `mode: chunked` export with no explicit chunk shape (`chunk_count`,
> `chunk_by_days`, `chunk_checkpoint`) runs as one unchunked pass when that
> estimate says the table fits one `chunk_size`. A catalog estimate can be stale
> (statistics sampled or last gathered over fewer rows), so before rivet takes
> that pass it counts at most `chunk_size + 1` rows of the table: a table that
> holds more than one chunk is range-chunked, whatever the catalog said.
>
> - **A key with an integer axis** (an integer, or a uuid on PostgreSQL, MySQL and
>   Oracle), at any table size: rivet reads the key's `MIN` and `MAX`, cuts that
>   span into 16 ranges per worker (at most 256, run at most `N` at a time) by an
>   index seek to the next existing key, then probes the density of up to 32
>   ranges. When the probed densities differ by more than 8x it recuts where the
>   density changes, for up to eight rounds, until the heaviest range holds at
>   most twice the mean (a skewed integer key, a UUIDv7 key, a uuid with a dense
>   block and a gap). The run log names the path (`seek+recut`, rounds and
>   ranges); a recut that cannot balance warns with the estimated heaviest range
>   and keeps the best cuts it found. No full-table `COUNT` or `OFFSET` scan runs (bounded probes do run).
> - **Any other key** (float, date, timestamp, text, a SQL Server
>   `uniqueidentifier`, whose order differs from the byte order of its text) is
>   not recut. **Under 10 M rows by the catalog estimate** the ranges are exact
>   row percentiles: one `COUNT(*)` and `N − 1` ordered offset reads, so every
>   worker gets the same number of rows however the key is spread. **At 10 M
>   rows or more, or with no estimate** (a table never analyzed, MySQL's
>   `TABLE_ROWS` of 0 on a fresh table), rivet splits the span into 16 ranges per
>   worker (at most 256) by the key's own **value** and snaps each cut to the next
>   existing key by an index seek. A text key is cut in the characters its first
>   and last key hold (digits, letters of one case, a shared separator), and a
>   `uniqueidentifier` in the order SQL Server sorts it. When the cuts fall
>   between far-apart groups of keys (`eu-…`, `us-…`), each group is cut again
>   between its own first and last key. Those ranges follow the key's value, not
>   its row count: a **skewed** key can still get uneven ranges. Every row is
>   still read once.
>
> If the server refuses a cut (a key type whose split point it cannot read
> back), the keys above the last good cut stay in one range with a warning;
> the data is complete, with fewer workers. The same holds for a key whose
> sampled cut points fall before year 1 (a PostgreSQL or Oracle BC date or
> timestamp): no engine reads such a cut back from its text, so the range is read
> in one worker with the warning `parallel keyset cannot cut a key range at a
> date before year 1`. A `TEXT` or `VARCHAR2` key whose values look like BC dates
> also reads in one worker. Sequential keyset and incremental seeks over a BC key
> are issued in the form the engine parses (`0002-04-26 BC` on PostgreSQL, a
> bound timestamp on Oracle) and deliver every row once. Still failing as before:
> `chunk_by_days` over a BC date; an Oracle composite keyset over a BC date
> (`ORA-01841`); a parallel `keyset_incremental` over a BC key (the same config
> without `parallel` runs); and a PostgreSQL BC cursor stored by the previous
> binary, which needs `rivet state reset --config <file> --export <name>` and an
> emptied destination prefix (see the changelog entry for the BC key fix).
>
> **Canary first.** Parallel keyset is new in 0.23.0. Run it on a canary table
> and diff row counts against a sequential (`parallel: 1`) pass before rolling
> it out across a fleet — the sequential path is unchanged and remains the
> conservative default.

`rivet init` scaffolds a row-scaled `parallel` (≤500 K → 1, <5 M → 2, ≥5 M → 4)
on **range** `chunk_column` tables (no single-column PK). A **keyset**
(`chunk_by_key`) table is scaffolded **sequential** — add `parallel: N` yourself
to opt into parallel keyset. A preflight warns past ~5 M rows that peak RSS scales
with `N`.

**Limitations (current):**

- **Composite keys must be the primary key** — a `chunk_by_key` list is accepted only when it is exactly the primary key's columns in key order; a composite unique key that is not the primary key is refused with `RIVET_PLAN_CHUNK_KEY_UNUSABLE`.
- **Decimal (`numeric`) keys and `partition_by` are rejected for ALL keyset
  exports, sequential included**: a decimal key is refused at plan time because
  the keyset cursor cannot read/advance past it, and `partition_by` is
  incompatible with `chunk_by_key` at config validation. (Parallel keyset adds
  no extra key-type restriction beyond these.)

## Troubleshooting

**Many empty chunks** -- Your ID column has gaps. Use `chunk_by_key` on a unique key, or `chunk_count: N`.

**High memory usage with parallel > 1** -- Lower `parallel` or `parquet.target_row_group_mb`.

**Export fails midway through 1000 chunks** -- Enable `chunk_checkpoint: true`; the next run resumes from the completed chunks, whether the last run crashed or failed.
