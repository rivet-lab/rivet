# Incremental Export Mode

## When to use

Use `mode: incremental` when you only want to export rows that are new or updated since the last run. Best for:

- Append-only tables (events, logs, audit trails)
- Tables with a reliable `updated_at` timestamp
- Tables with a monotonically increasing ID
- Daily/hourly syncs where re-exporting everything is wasteful

> **SQL sources only** (PostgreSQL, MySQL, SQL Server). `incremental` does not
> apply to MongoDB, a document store — use `full` or `cdc` there
> ([../reference/mongodb.md](../reference/mongodb.md)).

## Required fields

- `cursor_column` -- the column used to track progress (must be monotonically increasing)

## Minimal config

```yaml
source:
  type: postgres
  url: "postgresql://user:pass@host:5432/dbname"

exports:
  - name: orders_incremental
    query: "SELECT id, user_id, product, price, status, updated_at FROM orders"
    mode: incremental
    cursor_column: updated_at       # tracks last exported value
    format: parquet
    destination:
      type: local
      path: ./output
```

## Run it

```bash
# First run — exports all rows (no cursor yet)
rivet run --config orders.yaml --validate --reconcile

# Second run — only exports rows with updated_at > last cursor
rivet run --config orders.yaml --validate

# Check current cursor position
rivet state show --config orders.yaml

# Reset cursor to re-export everything
rivet state reset --config orders.yaml --export orders_incremental
```

## What happens

![First run exports all rows and saves cursor; second run is skipped when no new data](../gifs/incremental-cursor.gif)

1. First run: no cursor exists, so all rows matching the query are exported
2. Rivet records the maximum value of `cursor_column` as the cursor
3. Subsequent runs: Rivet wraps your query in a subquery, adds `WHERE updated_at > <last cursor>`, and orders by the cursor column (the cursor is an inlined literal on Postgres/SQL Server — Postgres uses the escaped `E'…'` form — and a bind parameter on MySQL)
4. Only new/updated rows are exported; the cursor advances after a successful write. A run that does not pass `--validate` leaves the cursor where it was, so the next run exports the same window again

Without `settle` a row that becomes visible after a run with a cursor value at or below the stored one is never exported, and the run exits 0. A transaction takes its id or stamp before it commits, so an id cursor can pass such a row as a date/time one can. A row re-updated within the same timestamp as the stored cursor is passed too. `rivet check` and `rivet run` warn; see [Settle window](#settle-window) for the remedy, or use `mode: cdc` when no row may be missed.

```
Run 1 (no cursor):  SELECT * FROM (SELECT ... FROM orders) AS _rivet ORDER BY "updated_at"
                     → 5000 rows, cursor saved: 2026-04-05 23:59:59
                     (the sort applies even to the full first run — an index
                      on the cursor column matters)

Run 2 (with cursor): SELECT * FROM (SELECT ... FROM orders) AS _rivet
                       WHERE "updated_at" > E'2026-04-05 23:59:59' ORDER BY "updated_at"
                      → 47 rows (only changes since last run)
```

## Cursor column tips

| Column type | Example | Notes |
|-------------|---------|-------|
| `TIMESTAMP` / `DATETIME` | `updated_at` | Most common; ensure it updates on every change |
| `BIGINT` / `SERIAL` | `id` | Works for append-only tables |
| `TIMESTAMPTZ` | `created_at` | Good for event streams |

The cursor column must be:
- Present in the SELECT clause
- Monotonically increasing (new rows always have a larger value)
- NOT NULL: a `cursor_column` that can hold NULL in its table, or does in a row of the export's query, is refused at plan, `check`, `validate`, `doctor` and `run` with `RIVET_PLAN_CURSOR_NULLABLE` (exit 5), because the cursor delivers the NULL rows once and never again
- Of a type the cursor can render (integer, decimal, text, date, timestamp, uuid): a boolean, time of day, binary, array or sub-microsecond-unit column is refused, by `doctor` too, with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5)
- Of a type the server sorts by the relation it compares the cursor by. A MySQL `ENUM` or `SET` sorts by member position and compares by label, a MySQL `BIT` compares its bytes with the digits of the cursor, a MySQL `FLOAT` declared `text` prints another number than it holds, MySQL `JSON` sorts by the value inside, and a SQL Server `SQL_VARIANT` or CLR type sorts by more than its text, so a run could pass rows it never delivers; each is refused with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5), and the message names the select expression to read the column through (`COALESCE(<column>, '')`, `CAST(<column> AS UNSIGNED)`, `CAST(<column> AS BIGINT)`). The same types are refused as a `chunk_by_key`
- Not of a type `columns:` changes to one the server does not sort it by: text declared a date, timestamp or number, or binary declared `uuid`. Text declared `uuid` is a cursor on MySQL and SQL Server only, where it is compared as its text: in any letter case when the column's collation ignores case, else in lower case, always with its hyphens; the first value of another form stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`. To keep such a column's declared type, read it a second time in `query:` (`k AS k_text`, for binary its hex text) and use that as the cursor. A PostgreSQL `NUMERIC` or an Oracle `NUMBER` without a precision is a number, and may be declared one. The cursor would hold the declared value while the server compares the stored one, so rows could be passed; it is refused with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5), for the `cursor_fallback_column:` too, and as a `chunk_by_key` with `RIVET_PLAN_CHUNK_KEY_UNUSABLE` (exit 1). Remove the column from `columns:`, or use another column. A SQL Server `datetime2(7)` or `datetimeoffset(7)` declared `timestamp` or `timestamp_tz` stays allowed: its cursor is cut to the microsecond, so the newest rows can be delivered again by the next run, never passed
- Not a PostgreSQL date, timestamp or timestamptz declared `text` under `columns:`: its text order is not its order in time (a year above 9999, a BC date), so the cursor could skip rows; it is refused with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5) at plan, `check`, `doctor` and `run`, and removing the column from `columns:` is the remedy

The type is read from the server's description of the export query. Whether the cursor can be NULL is read from the catalog where it tells of the query's own rows:

- A table, or a query that only filters, sorts or limits one (on PostgreSQL also through views that do no more): the column's NOT NULL in the table decides, and no row is read for it. A nullable column is refused.
- MySQL: the description of the query decides; it tells of joins, unions, `ROLLUP` and expressions too.
- Any other query on PostgreSQL, SQL Server and Oracle (a join, a union, a grouping, an expression, a view): Rivet looks for one row with a NULL cursor, on every `check`, `doctor`, `plan` and `run`. If there is one, the export is refused; if there is none, it runs, and the next run looks again. A NULL row that the first run already delivered, or whose cursor is filled in later, stops the export too; it goes on by itself once no row holds NULL. The search stops at the first NULL. Without one it reads what the query reads, so an index on the cursor column helps. It is bounded by `statement_timeout_s`; when that runs out, the export is warned about and runs.

A query whose cursor is NULL for some rows has two ways to run:

- Leave those rows out for as long as they have no cursor: read `SELECT * FROM (<query>) q WHERE <cursor> IS NOT NULL`. After an earlier run, run `rivet state accept -c <config> --export <name>` once. No other row is missing or delivered twice, and a row arrives when its cursor is filled in. A row that stays NULL never arrives.
- Deliver them: set [`incremental_cursor_mode: coalesce`](incremental-coalesce.md) with a NOT NULL `cursor_fallback_column:` that grows together with the cursor, and run `rivet state reset -c <config> --export <name>` once. Every row is delivered again.

A source that cannot be asked is warned about, not refused.

## Batch size and tuning

On the first incremental run (no cursor yet), **all rows** are exported, so it behaves like a full export. In every mode Rivet writes rows out as it reads them, 1 MB at a time, so a first run over millions of rows needs no more memory than a small one and no `batch_size`.

See [reference/tuning.md](../reference/tuning.md) for all tuning parameters.

## Common options

```yaml
exports:
  - name: orders_incremental
    query: "SELECT id, user_id, product, price, updated_at FROM orders"
    mode: incremental
    cursor_column: updated_at
    format: parquet
    skip_empty: true            # a run with no new rows reports `skipped`
    meta_columns:
      exported_at: true         # add _rivet_exported_at for dedup downstream
    destination:
      type: local
      path: ./output
```

## Switching to incremental

The usual path is a full load first, then `mode: incremental` on the same export. What the first incremental run does depends on the export's previous mode ([ADR-0033](../adr/0033-mode-transitions.md), [matrix](../mode-transition-matrix.yaml)):

| Previous mode | New cursor | First incremental run |
|---|---|---|
| `full`, `time_window`, range `chunked` | any | full pass — no cursor was stored |
| keyset (`chunk_by_key`), any variant | the same key | continues after the last exported key |
| keyset or `incremental` | a different column, or a changed `incremental_cursor_mode` | refused until `rivet state reset -c <config> --export <name>` |
| any that stored a cursor | the same column on ANOTHER table (the export was repointed, or another export in the same state database has this name) | refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`) until each export has its own name, or `rivet state reset -c <config> --export <name>` |
| any that stored a cursor | the same column and table with an edited `query:` filter (anything after the `FROM` table: a `WHERE`, a join, a CTE), or the same unqualified table under another PostgreSQL `search_path` in the source URL | refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`) until the query or URL is restored, or `rivet state reset -c <config> --export <name>` starts what it reads now with a full pass, or `rivet state accept -c <config> --export <name>` keeps the cursor under what it reads now (rows of the new query below the cursor are not delivered). A changed column list, letter case or layout of the query is not an edit; any other change of the text is, a renamed alias or reordered predicates included |
| any that stored a cursor | the same table named without a schema, read by another login of the source URL that finds the name in another schema (PostgreSQL `$user` in the `search_path`, a SQL Server default schema, an Oracle user) | refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`), naming both schemas, until the login is restored, the export names the schema (`table: schema.name`), or `rivet state reset` / `rivet state accept` as above. A new password, and a login that finds the same table, keep the cursor. On MySQL the URL names the database, so a login never picks another table. An interrupted chunked or keyset run is refused by `RIVET_STATE_RUN_SHAPE_CHANGED`. A cursor stored by rivet 0.34 or older names no schema: the first run records the one it reads |
| any that stored a cursor | the same table, with a source URL that names another database whose name differs only in letter case (PostgreSQL, MySQL, a SQL Server with a case-sensitive collation) | refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`), naming both databases, until the URL is restored, or `rivet state reset` / `rivet state accept` as above; an interrupted chunked or keyset run is refused by `RIVET_STATE_RUN_SHAPE_CHANGED`. MySQL is compared as the URL spells the name, so a server that ignores letter case stops once too. A cursor stored by an older release names no database: the first run records the one it reads |
| any that stored a cursor | the source table dropped and created again under its name, told by the number the source's catalog gives a table (PostgreSQL, SQL Server, Oracle) or by the binary log (MySQL) | refused (`RIVET_STATE_CURSOR_STREAM_MISMATCH`, exit 5), whatever rows the new table holds. `rivet state accept -c <config> --export <name>` takes the new table and the next run goes on from the cursor: rows of the new table below it are not delivered, and a cursor past every row of it moves back to its newest row. `rivet state reset -c <config> --export <name>` starts over with a full pass, whose load replaces the warehouse rows that have the same key and leaves the ones the new table no longer holds. See [A source table that is rebuilt](#a-source-table-that-is-rebuilt) |
| any that stored a cursor | the same query text with another value of a `${param}` (from `--param` or the environment) | continues: the query is compared as written, before substitution |
| any that stored a cursor | the same source URL spelled without its default port (`:5432`, `:3306`, `:1433`, `:1521`, `:27017`), or with it | continues |
| `incremental` | the same column with `settle` added | continues |
| any that stored a cursor, or left an interrupted checkpointed run (range chunks, `chunk_by_key`, MongoDB `resume: true`) | the same export reaching the same server under another source key (`127.0.0.1` for `localhost`, an IP for a DNS name, the config moved into a container or a scheduler), delivering to the same `destination`, with no progress yet under the new key | refused (`RIVET_STATE_CURSOR_SOURCE_RESPELLED`, exit 5): a run would read the whole table again beside what was delivered. If both are one server, `rivet state accept -c <config> --export <name>` moves the progress onto the new key and the next run continues from the cursor or finishes the interrupted run; if they are two servers, `rivet state accept` followed by `rivet state reset -c <config> --export <name>` starts the new key over with a full pass (the old key's progress is discarded; empty the destination first if the pass lands in it too), or give the export a destination of its own. Two sources that deliver to their own destinations keep their own progress. An interrupted run is not compared once a later run under the new key has finished at the same destination. Progress written before state v33 records no destination and is not compared, except where the URL itself is one that releases up to 0.34.0 read another way (see [config](../reference/config.md)) |
| any that stored a cursor | the same export under another `name:`, with no progress yet under the new name | refused (`RIVET_STATE_EXPORT_RENAMED`, exit 5) until `rivet state accept -c <config> --export <new name>` moves the progress, or the old name is put back; see [config.md](../reference/config.md) for `partition_by` and for a `query:` export that is loaded |
| any that stored a cursor | the state database lost or replaced by one with no record of the export, over a destination whose manifest names a cursor | refused (`RIVET_STATE_PROGRESS_LOST`, exit 5) until the state is put back, or `rivet state accept -c <config> --export <name>` takes the cursor from the manifest, or the destination is emptied; see [config.md](../reference/config.md) for `partition_by`, `load:` and `{date}` |
| any that stored a cursor | the same cursor with another `destination` (bucket, `path`, `prefix` or store) or another `format` | refused (`RIVET_STATE_CURSOR_DESTINATION_MISMATCH`) until the destination and format are restored, or `rivet state reset -c <config> --export <name>` starts over with a full pass delivered where the config points now. The parts already delivered are not moved or removed; empty that location first if the full pass lands in it too. A `{date}` or `{export}` placeholder in the path is one destination on every day |
| any that stored a cursor | the source table emptied, refilled with lower cursor values, or its newest rows deleted | refused (`RIVET_STATE_CURSOR_PAST_SOURCE`, exit 5) when a run finds no row at or past the cursor, until `rivet state accept -c <config> --export <name>` moves the cursor back to the newest row left or `rivet state reset` starts over; see [config.md](../reference/config.md) |
| any that stored a cursor | the stored cursor itself edited past the `cursor_high` of the success manifest at the destination (rows between them were never delivered there) | refused (`RIVET_STATE_CURSOR_PAST_MANIFEST`) until `rivet state reset -c <config> --export <name>`. Compared only against the `manifest.json` of this export at the destination, when it is a success with a cursor: a first run, a prefix of another run, a run that delivered no rows, or a warehouse load are not compared |
| any that stored a cursor under rivet 0.31 or earlier | the same cursor, config unchanged | continues, and records where the export delivers (one warning). An edit of the destination or format made in the same step as the upgrade is not seen |

#### A source table that is rebuilt

`TRUNCATE`, `ALTER TABLE`, a rename away and back, `VACUUM FULL` and an index rebuild keep the table, and the export continues. `DROP TABLE` with `CREATE TABLE`, and a swap by rename (what dbt does for a `table` model), make another table, and the next run stops. For a table that is rebuilt on a schedule, choose by what the rebuild does to the rows below the cursor:

- they stay the same: run `rivet state accept -c <config> --export <name>` as the last step of the rebuild job;
- they may change: use `mode: full`, or run `rivet state reset -c <config> --export <name>` after each rebuild;
- or rebuild with `TRUNCATE` and `INSERT`, which keeps the table: a run then stops only when no row reaches the cursor (`RIVET_STATE_CURSOR_PAST_SOURCE`).

Not noticed: a table created again behind a view the export reads, and a table on MySQL when the log does not tell. MySQL gives a table no number. rivet keeps the time the table was last altered (`CREATE_TIME`) and, when it moved, reads in the binary log what was done since: an `ALTER TABLE`, an index, `OPTIMIZE TABLE` or the swap of gh-ost and pt-online-schema-change is the same table, a `DROP` or another swap is not. The tool is told by what it writes to the log, not by the name of its copy: a table a person fills and swaps in as `_t_new` is another table, and where the log since the last run shows neither the tool nor the making of the copy the run goes on with a warning. After the cut-over of a tool that names its copy another way, `rivet state accept` goes on from the cursor. The log is read too when another table with the same columns was made in the same second, since a swap of the two moves no time; a login sees only the tables it has a grant on, so one that cannot see the other table is not told of their swap. This takes `GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.*`. Without it, with the log purged, over 256 MB long since the last run or turned off for the statement, or on another server, the run goes on and warns once that the table was altered or created again, or on every run that it may have been swapped with such a table. A table created again with the log turned off is not noticed when a logged `ALTER TABLE` of it follows before the next run, and on MySQL 5.7, whose time is that of a file, when one comes before it too. Every table a query reads counts: a joined lookup table that is dropped and created again stops the export too, on every engine. A cursor stored by rivet 0.34 or older has no number: the first run records the table it reads. An interrupted chunked or keyset run is refused by `RIVET_STATE_RUN_SHAPE_CHANGED`: it holds rows of the old table, so `rivet state accept` does not answer it, and the command the refusal prints (`rivet state reset-chunks` or `rivet state reset`) abandons it.

An export with `partition_by` keeps one cursor per partition (`<export>__<value>`), so the commands above name the declared export: `rivet state reset -c <config> --export <name>` clears the cursor of every partition and the next run delivers every partition in full. A refusal that names one partition (`--export <name>__2026-01-01`) is answered by resetting that partition alone, or the whole export; the suffix of a partition is a day, month or year label (`2026-01-01`, `2026-01`, `2026`) or `null`, whatever `partition_granularity` the export has now, and a name with any other suffix is refused as unknown. A reset that a run interrupts between its batches says how many partitions it had cleared; repeat it once the run ends. `rivet state accept` moves the progress of every partition (or of the one it names) onto the source the config names after `RIVET_STATE_CURSOR_SOURCE_RESPELLED`; for any other refusal it does not apply to a partitioned export (`RIVET_STATE_ACCEPT_PARTITIONED`). Empty the destination before the full pass if it lands there too.

#### Columns that change between two runs

A run reads only new rows, so the rows delivered before keep the columns they were written with. For a `table:` export with a cursor (`incremental`, and keyset with `keyset_incremental: true`) the run compares the columns with the ones of the run before:

| The change | What happens |
|---|---|
| Two columns exchange their names, or a column is dropped and another is added under its name | `run`, `check` and `plan` stop with `RIVET_RUN_COLUMN_REPLACED` (exit 4) before a row is read: the older rows hold the values of the other column under that name |
| A column is renamed (PostgreSQL, SQL Server) | the run goes on, its manifest names the rename in `renamed_columns`, and `rivet load` renames the column in ClickHouse and BigQuery. A load into Snowflake or Iceberg renames no column and stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) |
| A column is renamed (MySQL, Oracle) | the run goes on with a warning that names both columns: the server does not tell a renamed column from a new one. The older rows keep their values under the old name and hold NULL under the new one |
| A column is added with a `DEFAULT` | the run goes on, its manifest gives the value the older rows have in `filled_columns`, and a load into ClickHouse shows it in them. Another warehouse leaves NULL there, and the load warns |
| A column is added without a default, or dropped | the run goes on; the older rows hold NULL in a new column |

After `RIVET_RUN_COLUMN_REPLACED`, `rivet state reset -c <config> --export <name>` makes the next run read the whole table again, and `rivet load` replaces the rows by their key. If the older rows are right as they are, because the new column was filled with the same values, `rivet state accept -c <config> --export <name>` takes the columns as they are now. `rivet state reset`, a run and a load also lead out of every other row of the table that leaves NULL or stops.

Columns are told apart by the number the catalog gives each one on PostgreSQL and SQL Server, and by their order on MySQL and Oracle. So on MySQL and Oracle:

- a column moved to another place (`MODIFY ... AFTER`) stops the run once; `rivet state accept` lets it go on;
- the last column dropped and added again with the same type is not noticed.

A healthy run asks the source nothing more for this. A run that meets a new column asks the catalog once for the value the older rows have:

| Engine | What the login needs | Without it |
|---|---|---|
| PostgreSQL | nothing more | |
| MySQL | `GRANT PROCESS ON *.* TO '<user>'@'%'` | a warning, and NULL in the older rows |
| Oracle | `GRANT SELECT ON sys.ecol$ TO <user>` | a warning, and NULL in the older rows |
| SQL Server | membership in `db_owner` | a warning, and NULL in the older rows |

The same warning is given for a default that is not one value for all rows (`random()`, an identity, a generated column), for a column declared under `columns:`, and under `columns_from: grants`. A `query:` export is not compared. A new column reaches the warehouse with the next rows that are delivered. Columns recorded by rivet 0.35 or older have no numbers: the first run tells them apart by their order on every engine.

`rivet load` follows what each run holds. A run that re-read the whole table — a full load, or an incremental export's first run — lands as a plain `<table>`. The first delta renames that table to `<table>__changes`, adds `__op` / `__pos` / `__seq` (NULL on the rows it already held) and makes `<table>` a view over it; the log keeps the table's partitioning and clustering, and nothing is copied or dropped. A whole-table load onto a table rivet did not load, one whose partitioning or clustering differs from the config, or a view left by an earlier incremental load fails naming the difference and changes nothing — drop or rename the table, or align the config. The rename refuses the same way when the table's columns differ from the export's or a `<table>__changes` already exists beside it. An append also refuses a view at `<table>`, or a `<table>__changes`, that the state DB has no record of rivet loading: it exits 5 with `RIVET_LOAD_TARGET_NOT_RIVETS` and writes nothing. The record lives in the state DB `rivet load` opens, so that state DB must outlive the run (a volume, or a PostgreSQL state); with a fresh one every cycle, the second load is refused.

A delta is loaded only beside the rows delivered before it. When the warehouse no longer has the table (it was dropped or renamed, or `load:` names another database) and the load does not read the files of the earlier runs again, `rivet load` is refused with `RIVET_LOAD_TARGET_MISSING` and writes nothing, also when no new run is waiting. Put the table or the database back and load again, or deliver the whole table again: `rivet state reset -c <config> --export <name>`, `rivet run`, `rivet load`. A table that is there and holds no row (a `TRUNCATE`) is loaded: the load warns, and the table then holds only what changed since. The check reads the load ledger, so a load without a state database does not make it.

## Settle window

Some rows keep changing for a while after they are inserted, and no column records when: a page view's time-on-page arrives with the next hit, a session's totals grow until it closes. A cursor exports such a row as soon as it appears, before its final values exist, and never sees the later write.

`settle` holds each row back until it is older than `after` by the source clock:

```yaml
exports:
  - name: page_views
    table: page_views
    mode: incremental
    cursor_column: id              # a cheap primary-key range per run
    settle:
      column: server_time          # the row's insert time
      after: 1h                    # longer than the time the row keeps changing
```

- `after` takes `s`, `m`, `h` or `d`. The warehouse copy lags the source by that much.
- Without `column`, the cursor itself is aged (`cursor_column`, or the `COALESCE` in coalesce mode) — the right choice for an `updated_at` cursor.
- With a separate `column`, the cursor also stops below the first row that is still settling, so a row committed out of id order is never skipped.
- A row whose settle value is `NULL` never ages, so it is exported without waiting.
- The column must be a date or timestamp; zone-less values are compared as UTC.
- Deletes stay invisible to a cursor. Use `mode: cdc` when they must reach the warehouse.

## Transactions that commit during a run

Each incremental read must see a transaction either whole or not at all. PostgreSQL and MySQL (InnoDB) read every statement from one snapshot, so they do. SQL Server does only when the database has a row-versioning option on:

| database option | how rivet reads the window |
| --- | --- |
| `READ_COMMITTED_SNAPSHOT ON` | plain READ COMMITTED, which already reads one snapshot |
| `ALLOW_SNAPSHOT_ISOLATION ON` | rivet switches the read to `SNAPSHOT` |
| neither (the SQL Server default) | locking READ COMMITTED, with a warning |

Under locking READ COMMITTED a scan can pass a row, wait on a row a writer holds, and read it once the writer commits, so the scan returns that transaction half-applied. The cursor then moves past the rows it had already passed, and no later run reads them. Enable `ALLOW_SNAPSHOT_ISOLATION` (`ALTER DATABASE [<db>] SET ALLOW_SNAPSHOT_ISOLATION ON`), or set a `settle` window longer than your longest write transaction.

A snapshot does not cover everything. A transaction that stamps its rows, commits late, and ends up with a cursor value below a row that committed earlier is skipped on every engine, since each read already moved past it. `settle` guards that race: set `after` longer than your longest write transaction.

## Troubleshooting

**`the stored cursor ... was written for ...`** -- The export's cursor changed (a new `cursor_column`, or a keyset `chunk_by_key` export switched to incremental on another column). The old value means nothing for the new column; `rivet state reset --config ... --export <name>` starts the new cursor with a full pass.

**A run with no new rows reports `success`** -- Add `skip_empty: true` to record it as `skipped` (no file is written for 0 rows either way).

**Data appears duplicated across runs** -- Ensure `cursor_column` updates when rows are modified. If rows are updated without changing `updated_at`, they will be missed.

**Need to re-export all data** -- `rivet state reset --config ... --export <name>` clears the cursor.

**`rivet apply` fails with `invalid configuration: password missing`** -- A prior `rivet plan` silently stripped the plaintext `password:` from the artifact (ADR-0005 PA9). Migrate to `password_env: DB_PASSWORD` in the config and re-generate the plan. See the WARN line in the plan output.

## Composite cursor (nullable primary)

If your primary column can be `NULL` for some rows (e.g. `updated_at` only set on updates), see [incremental-coalesce.md](incremental-coalesce.md) — progression switches to `COALESCE(primary, fallback)` via `incremental_cursor_mode: coalesce`.
