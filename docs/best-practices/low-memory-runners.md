# Low-Memory Runners

How to run Rivet reliably on hosts with 512 MB to 4 GB of RAM: containers, small VMs, and CI workers.

Every number on this page is a measurement: a table of 100,000 rows of about
3 KB of text each (300 MB in the database), read with `mode: full`, peak RSS of
the `rivet` process, the middle of three runs.

---

## What holds memory

The Parquet row group being written. It ends once the writer holds 64 MB of memory for it, or earlier at
`parquet.target_row_group_mb`, and every `parallel` worker has its own. The rows just read take 1 MB whatever `batch_size` and `batch_size_memory_mb` say
([why](../reference/tuning.md#wide-rows-and-the-memory-budget)).

| Config | PostgreSQL | MySQL | Output |
|--------|-----------:|------:|-------:|
| defaults | 117 MB | 123 MB | 160 MB |
| `target_row_group_mb: 32` | 87 MB | 93 MB | 160 MB |
| `target_row_group_mb: 16` | 70 MB | 76 MB | 160 MB |
| `target_row_group_mb: 16`, `batch_size: 500` | 68 MB | 77 MB | 160 MB |
| `target_row_group_mb: 16`, `compression_profile: fast` | 75 MB | 75 MB | 300 MB |

The fast profile was a third quicker and doubled the output; the other rows took the same time.

---

## Under 1 GB

```yaml
source:
  type: postgres
  url_env: DATABASE_URL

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

A smaller row group is the setting that helps:

```yaml
source:
  type: postgres
  url_env: DATABASE_URL

exports:
  - name: my_table
    query: "SELECT * FROM my_table"
    format: parquet
    destination: { type: local, path: ./out }
    parquet:
      row_group_strategy: auto
      target_row_group_mb: 16
```

`compression_profile: fast` (snappy) does not save memory, and on this table it
nearly doubled the file. Keep the default zstd unless CPU is what you
are short of.

---

## Rows of 64 KB and more

Nothing to set: a batch ends at 1 MB of rows, or at one row when it is larger.
Numbers: [Wide rows and the memory budget](../reference/tuning.md#wide-rows-and-the-memory-budget).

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
