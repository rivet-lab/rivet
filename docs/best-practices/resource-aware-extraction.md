# Resource-Aware Extraction

What an export costs in memory, on the runner and on the source, and which
setting bounds which part.

---

## Memory of the runner

| What | Bounded by | Default |
|---|---|---|
| One batch of rows | nothing to set: a batch ends at 1 MB of rows, or at one row when it is larger | 1 MB |
| One Parquet row group per open file | `parquet.target_row_group_mb` | 64 MB in the file writer |
| One value (text, JSON, blob) | `tuning.max_value_mb` | 256 MB |
| Upload buffers | `destination.oneshot_budget_mb` (cloud only) | 64 MB |
| Everything above except the last, once per worker | `parallel` | 1 |

`batch_size` and `batch_size_memory_mb` do not raise or lower this by much: they set how many rows a batch may have
at most, and 1 MB of rows is usually fewer ([why](../reference/tuning.md#wide-rows-and-the-memory-budget)). What is left
to lower on a small host is `parallel` and the row group.

## Load on the source

| What the source feels | Set by |
|---|---|
| Sessions reading at the same time | `parallel` |
| How long one statement and its snapshot stay open | `mode: chunked` with `chunk_size`, or `chunk_by_key` |
| How long a statement may run or wait for a lock | `tuning.statement_timeout_s`, `tuning.lock_timeout_s` |

Batch size and pauses are not in the table on purpose: measured on four engines,
they did not change what other sessions felt. Numbers:
[What relieves a busy source](../reference/tuning.md#what-relieves-a-busy-source).

---

## Recommended configurations

### Shared production database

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
    chunk_size: 50000
    parallel: 1
    format: parquet
    destination: { type: local, path: ./out }
```

### Read replica

```yaml
source:
  type: postgres
  url_env: REPLICA_URL
  tuning:
    batch_size_memory_mb: 64
exports:
  - name: orders
    table: public.orders
    mode: chunked
    chunk_column: id
    parallel: 4
    format: parquet
    destination: { type: local, path: ./out }
```

### Small runner

See [Low-memory runners](low-memory-runners.md), with measured memory for each
setting.

---

## See also

- [Tuning reference](../reference/tuning.md): full parameter list
- [Parquet tuning](parquet-tuning.md): row group size and its memory implications
- [Compression profiles](compression-profiles.md): CPU and size trade-offs
