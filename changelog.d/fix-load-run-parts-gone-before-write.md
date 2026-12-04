- **A whole-table load whose newest run lost one of its parts replaced the table with the parts
  that were left.** `rivet load` checked only that a run kept at least one of its parts, so a
  `full` or `chunked` load into ClickHouse or BigQuery landed the remaining parts over the table
  and only then failed `RIVET_LOAD_COUNT_MISMATCH` (exit 3), with the old rows gone. **Now** a
  run missing any committed part is refused with the new code `RIVET_LOAD_RUN_PARTS_GONE`
  (exit 5) before anything is written, naming the run, its manifest and each gone part. A run
  with none of its parts left was `RIVET_LOAD_RUN_NOT_LOADABLE` before and now carries the new
  code too. **What to do:** run the
  export again; nothing else.
- **A whole-table load replaced the table before it compared the row count.** BigQuery
  overwrote the target and ClickHouse swapped it in before the count the runs declare was
  checked, and ClickHouse checked the Parquet footer sum, not what the server kept. **Now**
  the count is judged before the target changes: ClickHouse counts its `<table>__rivet_swap`
  on the server, BigQuery counts its `<table>__staging` when the load needs several jobs or a
  rename, and otherwise checks the Parquet footers before its single `LOAD DATA OVERWRITE`
  (which keeps the table and its metadata, as before); Snowflake as before. On a mismatch the
  staged table is dropped and the target is left as it was. **What to do:** nothing.
- **An incremental run whose parts were gone blocked every later load with a remedy that did
  not lift it (#1355).** "Re-run the export" added a new run beside the stale one, which stayed
  selected. **Now** the refusal names the stale run's manifest and says how to retire it.
  **What to do:** export the rows again (`rivet state reset` for the export, then `rivet run`),
  delete the manifest the refusal names, then load.
