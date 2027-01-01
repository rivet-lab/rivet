- **`rivet doctor` said "CDC is not enabled" on SQL Server while CDC was enabled.** Until the capture job
  finishes its first scan, the database has no max LSN; `doctor` read that as CDC switched off, and a first
  run with `initial: snapshot` stopped with the same advice. **Now** both ask the catalog: `doctor` says the
  job has not scanned yet, and the first run takes its baseline and starts the stream where the capture
  instance starts. `doctor` also no longer says that the position of such a first run is below the retained
  minimum. **What to do:** nothing.
- **`rivet check` passed two configs that the run refuses.** A SQL Server change stream without
  `cdc.capture_instance` is now refused by `check` too (`RIVET_CONFIG_MODE_SETTING_INVALID`). A MongoDB
  export with `query:` is refused by `check` and `plan` when its URL names no database
  (`RIVET_CONFIG_SOURCE_URL_INVALID`) or its server does not answer; an export with `table:` already was.
  `doctor` and `plan` now end with the code of the run when the fault is in the config, for example in the
  URL or a TLS file; they ended with `RIVET_CLI_PREFLIGHT_FAILED` and `RIVET_PLAN_SOURCE_UNREADABLE`. The exit
  is 1 as before. **What to do:** if a script reads those two codes, let it accept `RIVET_CONFIG_...` too.
- **`tuning.throttle_ms` did nothing on MongoDB.** The setting was accepted and a read without
  `source.mongo.page_size` never paused. **Now** it pauses for each batch of documents, as on the other
  sources. **What to do:** if a MongoDB config or profile sets `throttle_ms`, expect the read to take that
  much longer; set it to 0 to keep the old speed.
- **MySQL rows over 64 MiB could not be read.** The client's packet limit was fixed at 64 MiB and
  overrode `max_allowed_packet` in the URL, so the run stopped with `RIVET_SOURCE_QUERY_FAILED`. **Now** the
  limit is 1 GiB, the most the protocol allows; a single value is still held by `tuning.max_value_mb`.
  **What to do:** nothing.
- **`rivet check` could pass and refuse the same `columns:` override over the same rows.** It read the row
  the source returned first, which on Oracle depends on where the rows lie on disk. **Now** the first row of
  a `table:` is the first by its primary key; a `query:` and a table without a key are read as before.
  **What to do:** nothing.
