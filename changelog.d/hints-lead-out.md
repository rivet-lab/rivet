- **`rivet validate` told every export with a lost file to run again, and an incremental export or a change stream does
  not read those rows again.** After a part, a manifest or the whole prefix was lost, the named run exited 0 and the rows
  stayed gone. **Now** `validate` prints one line `way out:` (and `way_out` in `--format json`) that fits the mode of the
  export: run again; or a new `destination.prefix`, `rivet state reset` and a run; or a new baseline. **What to do:**
  nothing; if you ran an incremental export again after such a finding, do what the new line says.
- **Several other stops named a step that did not help.** After a broken connection (`RIVET_RUN_RETRY_WOULD_DUPLICATE`)
  rivet named `rivet reconcile`, which needs a checkpoint and delivers nothing; an `int64` was offered for a PostgreSQL
  `numeric` cursor, which refuses it; `query:` was offered for a MongoDB collection, which takes none; a spill directory
  that cannot be made was not named. **Now** each names a step that ends in a whole delivery: `rivet run` again, with
  `--resume` where there is a checkpoint; `decimal(20,0)`; a view under a plain name; the directory and
  `RIVET_CDC_SPILL_DIR`. A ClickHouse load over too many partitions names a coarser `granularity:`. **What to do:** nothing.
- **A `source.tls.ca_file` that is missing or holds no certificate was told as a server that cannot be reached.** **Now**
  every command stops with `RIVET_CONFIG_TLS_CA_INVALID` (exit 1) before it connects. Before, it was
  `RIVET_SOURCE_CONNECT_FAILED` on MySQL (exit 2), SQL Server and MongoDB (exit 1), and
  `RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED` on Oracle, which takes no `ca_file`. `rivet doctor` names this code too, where
  it said `RIVET_CLI_PREFLIGHT_FAILED`. **What to do:** change a script that matches the old code or the MySQL exit 2.
- **SQL Server CDC that is off for the whole database was told as a missing grant.** **Now** `run`, `check` and `doctor`
  stop with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1, before `RIVET_SOURCE_QUERY_FAILED`) and name `sp_cdc_enable_db`.
  **What to do:** nothing.
- **`rivet check` said "Looks good" about an incremental load ordered by a PostgreSQL `numeric` with no precision, which
  `rivet load` refuses.** **Now** `check` stops with the code of the load, `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT` (exit 5).
  **What to do:** declare the cursor as `decimal(20,0)` under `columns:`.
