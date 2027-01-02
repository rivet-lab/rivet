# Time-Window Export Mode

## When to use

Use `mode: time_window` to export only rows within a rolling N-day window from the current timestamp. Best for:

- Event tables where you only need the last 7/30/90 days
- Periodic refresh of a "recent activity" dataset
- When `incremental` is not suitable because you need overlapping windows

## Required fields

- `time_column` -- the timestamp column to filter on
- `days_window` -- how many days back from now to include

## Minimal config

```yaml
source:
  type: postgres
  url: "postgresql://user:pass@host:5432/dbname"

exports:
  - name: recent_events
    query: "SELECT id, user_id, event_type, payload, created_at FROM events"
    mode: time_window
    time_column: created_at         # timestamp column to filter
    days_window: 30                 # include rows from the last 30 days
    format: parquet
    destination:
      type: local
      path: ./output
```

## Run it

```bash
rivet check --config events.yaml
rivet run --config events.yaml --validate
```

## What happens

1. Rivet calculates the cutoff: `NOW() - 30 days`
2. Appends `WHERE created_at >= '2026-03-07 00:00:00'` to your query
3. Exports all matching rows as a fresh file
4. No cursor is stored -- each run re-evaluates the window

A text `time_column` is compared as text, so its days must be written `YYYY-MM-DD`. Before the run rivet
looks below the window for a text that means a day but sorts on the wrong side of it, and refuses the
export with `RIVET_CONFIG_MODE_SETTING_INVALID` when it finds one: a day or a month written first
(`01/12/2026`), a day behind a space or a quote, seconds since 1970, a column of `2026/12/05` where the
server sorts that below `2026-12-01`, or a column of months (`2026-12`). One old stray (`01/01/1900`), a
zero date (`0000-00-00`) and a text that is no day (`n/a`, `-`, `0`, an empty one) do not stop the run; a
text built like a day (`10:30:00`, `1.2.3`) or a second old stray does.

The look never reads the table once more, so how far it sees depends on the column:

| The query reads | The look |
|---|---|
| every row of a table, the column as it is, with an index that starts with the column | the whole column, by at most five index seeks |
| any other query of one table: no such index, a `WHERE`, an expression | the first 100 rows the server meets |
| a view, a join, a subquery, a `GROUP BY`; on MySQL also a `WHERE` or an expression over a table with a `LONGTEXT`, `LONGBLOB` or `JSON` column | none |

So without an index a column written in another form throughout is refused, but a day written otherwise
only further down the table is left out without a word, as is any such day of a view or a join. Keep an
index on the column, or read it as a date through `query:`.

It does not find a stray such as `2026 12 30`, `2026/12/30` or `2026-12` in a column that is otherwise
`YYYY-MM-DD`: such a text can sort below the window and is then left out. Nor does it find every day
behind other marks (`"20261231"`, `+1767312000`, a tab on some collations).

Oracle reads the text as a time in its own format and stops on any other.

Unlike `incremental`, this mode produces overlapping data across runs (the last 30 days always overlap with yesterday's last 30 days).

### Re-runs always emit a new file (intentional)

`time_window` does not persist "we already exported this window" anywhere.
Each `rivet run` re-evaluates the rolling window relative to `NOW()` and
writes a fresh file. Two back-to-back runs inside the same minute will
produce two near-identical files — same rows, different `run_id` /
timestamp suffix. That is the contract: this mode is built for *rolling
recent activity* (alerting, daily syncs), not for *exactly-once
delivery*. If you need the latter, switch to `mode: incremental` with a
`cursor_column` and `skip_empty: true`.

Downstream consumers that need deduplication should key off the
`id` / business key inside the rows themselves, not on file name or
`run_id`.

## Time column types

By default, Rivet compares a `DATE`, `TIMESTAMP`/`DATETIME` or ISO text column with the first day of the window. For Unix epoch integers, set `time_column_type`:

```yaml
exports:
  - name: recent_events
    query: "SELECT id, user_id, event_type, created_at_epoch FROM events"
    mode: time_window
    time_column: created_at_epoch
    time_column_type: unix          # column stores Unix epoch (seconds)
    days_window: 7
    format: csv
    destination:
      type: local
      path: ./output
```

| `time_column_type` | Column type | Filter generated |
|-------------------|-------------|-----------------|
| `timestamp` (default) | `DATE`, `TIMESTAMP` / `DATETIME`, or text that starts with `YYYY-MM-DD` | `WHERE col >= '2026-03-07'` (SQL Server reads the day through the type of the column; Oracle: `TIMESTAMP '2026-03-07 00:00:00'`) |
| `unix` | `INT` / `BIGINT` | `WHERE col >= 1741305600` |

A column the window cannot be compared with (a number under `timestamp`, a date under `unix`, a time of day, an interval) is refused before the run with `RIVET_CONFIG_MODE_SETTING_INVALID` (exit 1). A text column is compared as text on PostgreSQL, MySQL and SQL Server and is checked before the run, see [What happens](#what-happens). `chunk_by_days` and `partition_by` over text, on Oracle too, refuse a lowest or highest day that does not start with `YYYY-MM-DD`. Oracle reads the text of a `time_column` as a timestamp in the session's format and stops with `RIVET_SOURCE_QUERY_FAILED` on a text in another one.

## Common options

```yaml
exports:
  - name: recent_events
    query: "SELECT id, user_id, event_type, created_at FROM events"
    mode: time_window
    time_column: created_at
    days_window: 30
    format: parquet
    compression: zstd
    skip_empty: true
    destination:
      type: local
      path: ./output
```

## Troubleshooting

**0 rows exported but the table has data** -- Check that `days_window` is large enough. Events older than the window are excluded. Also check timezones.

**Duplicates across runs** -- This is by design. Each run exports the full window. Downstream consumers should deduplicate by primary key.

**Need non-overlapping exports** -- Use `mode: incremental` with `cursor_column` instead.
