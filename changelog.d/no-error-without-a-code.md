- **Some failures had no `RIVET_` code, so a script could tell them apart only by their text.** Driver errors met outside the
  main read, state database errors, file errors, and the stops of `quality:`, `reconcile` and `on_schema_drift: fail` printed words alone.
  **Now** every failure `rivet` reports after its arguments are read carries a code in `--json-errors` and as a `[CODE]` prefix. New codes: `RIVET_RUN_QUALITY_FAILED`,
  `RIVET_RUN_RECONCILE_MISMATCH` and `RIVET_RUN_RETRY_WOULD_DUPLICATE` (exit 3, as before), `RIVET_RUN_SCHEMA_DRIFT` (exit 4, as before),
  `RIVET_RUN_PART_NOT_WRITTEN`, `RIVET_DEST_REQUEST_FAILED`, `RIVET_STATE_RECORD_UNREADABLE`, `RIVET_SOURCE_CDC_CHECKPOINT_NOT_STORED`,
  `RIVET_SOURCE_CDC_LOG_SET_CHANGED`, `RIVET_LOAD_WAREHOUSE_WAIT_EXPIRED` and `RIVET_CONFIG_SOURCE_TLS_REQUIRED`.
  Seven failures also change their exit code, from 1 or 2 to the class they belong to:
  - `rivet load`, a staged manifest that is not JSON: 1 to 5 (`RIVET_LOAD_STAGING_OBJECT_UNSAFE`);
  - `rivet load`, a manifest with a negative row count: 1 to 3 (`RIVET_LOAD_MANIFEST_INCONSISTENT`);
  - `rivet load`, the warehouse closes the connection without an answer: 1 to 2 (`RIVET_LOAD_WAREHOUSE_UNAVAILABLE`);
  - `rivet load`, a warehouse answer `rivet` cannot read: 1 to 6 (`RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE`);
  - MySQL CDC, a binlog event `rivet` cannot decode: 2 to 5 (`RIVET_SOURCE_CDC_UNDECODABLE`);
  - MongoDB CDC, a damaged resume token in the checkpoint: 2 to 5 (`RIVET_SOURCE_CDC_CHECKPOINT_INVALID`);
  - Oracle CDC, the redo log set changes under every attempt: 1 to 2 (`RIVET_SOURCE_CDC_LOG_SET_CHANGED`), a hole in it: 1 to 5 (`RIVET_SOURCE_CDC_LOG_GAP`).

  **What to do:** a scheduler that retries exit 2 now retries a cut warehouse connection, and stops on a damaged log or checkpoint
  instead of repeating a run that cannot succeed. A script that treats a missing `code` as its own case no longer meets it.
