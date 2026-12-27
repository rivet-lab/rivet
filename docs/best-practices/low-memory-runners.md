# Low-Memory Runners

How to run Rivet reliably on hosts with 512 MB to 4 GB of RAM: containers, small VMs, and CI workers.

Every number on this page is a measurement: a table of 100,000 rows of about
3 KB of text each (300 MB in the database), read with `mode: full`, peak RSS of
the `rivet` process, the middle of three runs.

---

## What holds memory

Two buffers, and each has one setting:

| Buffer | Setting | Default |
|---|---|---|
| The batch of rows just read | `tuning.batch_size_memory_mb`, or `tuning.batch_size` for a fixed row count | 32 MB |
| The Parquet row group being written | `parquet.target_row_group_mb` | 128 MB |

Every `parallel` worker has both of its own.

| Config | PostgreSQL | MySQL | Output |
|--------|-----------:|------:|-------:|
| `batch_size: 25000` | 387 MB | 408 MB | 146 MB |
| defaults | 318 MB | 320 MB | 146 MB |
| `batch_size_memory_mb: 16`, `target_row_group_mb: 32` | 217 MB | 221 MB | 146 MB |
| `batch_size_memory_mb: 8`, `target_row_group_mb: 16`, `compression_profile: fast` | 143 MB | 160 MB | 278 MB |
| `batch_size: 500`, `target_row_group_mb: 16` | 98 MB | 99 MB | 146 MB |

No row of the table is slower than the defaults by more than the runs differ
among themselves.

---

## Under 1 GB

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tuning:
    batch_size_memory_mb: 16

exports:
  - name: my_table
    query: "SELECT * FROM my_table"
    format: parquet
    destination: { type: local, path: ./out }
    parquet:                       # per-export setting: lives inside the export entry
      row_group_strategy: auto
      target_row_group_mb: 32
```

## 512 MB container

A fixed `batch_size` takes the estimate of the row width out of the picture:

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tuning:
    batch_size: 500

exports:
  - name: my_table
    query: "SELECT * FROM my_table"
    format: parquet
    destination: { type: local, path: ./out }
    parquet:
      row_group_strategy: auto
      target_row_group_mb: 16
```

`compression_profile: fast` (snappy) does not save memory by itself, and on this
table it nearly doubled the file. Keep the default zstd unless CPU is what you
are short of.

---

## Rows of 64 KB and more

`batch_size_memory_mb` cannot hold very wide rows on MySQL and SQL Server, because the first read is 500 rows whatever the budget. Set `batch_size`
to a small number there (`16` for rows of 1 MB). Numbers for five engines:
[Wide rows and the memory budget](../reference/tuning.md#wide-rows-and-the-memory-budget).

One value larger than `tuning.max_value_mb` (256 MB) stops the run with
`RIVET_SOURCE_VALUE_TOO_LARGE`. On a small host lower it below the memory you
have, so that the run stops with that message and not by the kernel's OOM killer.

---

## Several workers or exports at once

Memory adds up over everything that runs at the same time:

```
peak ≈ (RSS of one export at parallel: 1) × parallel × exports running at once
```

This errs on the high side, because workers share the process's base. On a small
host run one export at a time with `parallel: 1`; it is also the gentlest setting
for the source ([measured](../reference/tuning.md#what-relieves-a-busy-source)).

---

## Monitoring RSS in production

Rivet always reports peak RSS in the run summary printed to the terminal:

```
✓ events  full  142,380 rows  1 files  71.2 MB  16.6s  RSS 154 MB
```

The `RSS` value is sampled by a background thread during the run, so it reflects the high-water mark rather than end-of-process RSS.

The same value is stored in the state DB and accessible via:

```bash
rivet metrics --config rivet.yaml --export events
```

Use these to validate that RSS stays within your host budget across different table sizes. The first run on a new table is the most reliable baseline — query planner cache, filesystem buffer, and jemalloc slab warmth all affect subsequent runs.

---

## See also

- [Resource-aware extraction](resource-aware-extraction.md): what holds memory and the RSS formula
- [Parquet tuning](parquet-tuning.md): row group strategies and downstream implications
- [Tuning reference](../reference/tuning.md): all tuning parameters
