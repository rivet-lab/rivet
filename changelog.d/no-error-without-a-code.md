- **Some failures had no `RIVET_` code, so a script could tell them apart only by their text.** Driver errors met outside the
  main read, state database errors, file errors, and the stops of `quality:`, `reconcile` and `on_schema_drift: fail` printed words alone.
  **Now** every failure `rivet` reports after its arguments are read carries a code in `--json-errors` and as a `[CODE]` prefix. New codes: `RIVET_RUN_QUALITY_FAILED`,
  `RIVET_RUN_RECONCILE_MISMATCH` and `RIVET_RUN_RETRY_WOULD_DUPLICATE` (exit 3, as before), `RIVET_RUN_SCHEMA_DRIFT` (exit 4, as before),
  `RIVET_RUN_PART_NOT_WRITTEN`, `RIVET_DEST_REQUEST_FAILED`, `RIVET_STATE_RECORD_UNREADABLE`, `RIVET_SOURCE_CDC_CHECKPOINT_NOT_STORED`,
  `RIVET_SOURCE_CDC_LOG_SET_CHANGED`, `RIVET_LOAD_WAREHOUSE_WAIT_EXPIRED` and `RIVET_CONFIG_SOURCE_TLS_REQUIRED`.
  **What to do:** a script that treats a missing `code` as its own case no longer meets it.
