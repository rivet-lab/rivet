- **A whole-table load whose newest run lost one of its parts replaced the table with the parts
  that were left.** `rivet load` checked only that a run kept at least one of its parts, so a
  `full` or `chunked` load into ClickHouse or BigQuery landed the remaining parts over the table
  and only then failed `RIVET_LOAD_COUNT_MISMATCH` (exit 3), with the old rows gone. **Now** a
  run missing any committed part is refused with `RIVET_LOAD_RUN_NOT_LOADABLE` (exit 5) before
  anything is written, naming the run, its manifest and each gone part. **What to do:** run the
  export again; nothing else.
- **A whole-table load replaced the table before it compared the row count.** BigQuery
  overwrote the target and ClickHouse swapped it in before the count the runs declare was
  checked, and ClickHouse checked the Parquet footer sum, not what the server kept. **Now**
  every warehouse lands the load beside the target (BigQuery always through `<table>__staging`,
  ClickHouse through `<table>__rivet_swap`, Snowflake as before), counts it on the warehouse,
  and replaces the target only when the count matches; on a mismatch the staged table is
  dropped and the target is left as it was. **What to do:** nothing.
- **An incremental run whose parts were gone blocked every later load with a remedy that did
  not lift it (#1355).** "Re-run the export" added a new run beside the stale one, which stayed
  selected. **Now** the refusal names the stale run's manifest and says how to retire it.
  **What to do:** export the rows again (`rivet state reset` for the export, then `rivet run`),
  delete the manifest the refusal names, then load.
