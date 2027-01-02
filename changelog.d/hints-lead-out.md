- **`rivet validate` told every export with a lost file to run again, and an incremental export or a change stream does
  not read those rows again.** After a part, a manifest or the whole prefix was lost, the named run exited 0 and the rows
  stayed gone. **Now** `validate` prints one line `way out:` (and `way_out` in `--format json`) that fits the mode of the
  export: run again; or a wider `days_window` first; or `rivet run --resume`, which reads
  the rows of a lost file again; or a new baseline. `rivet load` names the same. **What to do:**
  nothing; if you ran an incremental export again after such a finding, run `rivet validate` and do what the line says.
- **Several other stops named a step that did not help.** After a transient error past the first file (`RIVET_RUN_RETRY_WOULD_DUPLICATE`)
  rivet named `rivet reconcile`, which needs a checkpoint and delivers nothing; an `int64` was offered for a PostgreSQL
  `numeric` cursor, which refuses it; `query:` was offered for a MongoDB collection, which takes none; a spill directory
  that cannot be made was not named. **Now** each names a step that ends in a whole delivery: `rivet run` again;
  `decimal(20,0)`; a view under a plain name for a batch export and a rename for a stream; the directory and
  `RIVET_CDC_SPILL_DIR`. A ClickHouse load over too many partitions names a coarser `granularity:`, or the
  user's `max_partitions_per_insert_block` for a table already loaded. A state file that is no database says what the next
  run does. **What to do:** nothing.
- **A `source.tls.ca_file` that is missing or holds no certificate was told as a server that cannot be reached.** **Now**
  a command that connects to the source stops with `RIVET_CONFIG_TLS_CA_INVALID` (exit 1), as on PostgreSQL. Before, it was
  `RIVET_SOURCE_CONNECT_FAILED` on MySQL (exit 2), SQL Server and MongoDB (exit 1). A file nothing is checked
  against (MySQL and SQL Server under `mode: require` or `accept_invalid_certs`) is not read. **What to do:** change a script that matches the old code or the MySQL
  exit 2.
- **`rivet doctor` named `RIVET_CLI_PREFLIGHT_FAILED` for a config that every other command refuses by its own code**, such
  as an unset `url_env`, an unset `access_key_env` or an unreadable `destination.ca_file`. **Now** it ends with the code of `run`; the exit stays 1.
  **What to do:** change a script that matches the old code.
- **SQL Server CDC that is off for the whole database was told as a missing grant.** **Now** `run`, `check` and `doctor`
  stop with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1, before `RIVET_SOURCE_QUERY_FAILED`) and name `sp_cdc_enable_db`.
  **What to do:** nothing.
- **`rivet check` said "Looks good" about an incremental load ordered by a PostgreSQL `numeric` with no precision, which
  `rivet load` refuses.** **Now** `check` stops with the code of the load, `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT` (exit 5).
  **What to do:** declare the cursor as `decimal(20,0)` under `columns:`.
- **A MongoDB change stream over a view, a time series or a `system.` collection delivered its baseline and then no change, with exit 0
  from every command.** No change event names them. **Now** `run`, `check` and `doctor` stop with
  `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` (exit 1), as on PostgreSQL and MySQL. **What to do:** name the collection the view
  reads in `table:` and take a new baseline; export a time series collection with `mode: full`.
