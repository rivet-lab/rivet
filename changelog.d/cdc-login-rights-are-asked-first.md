- **`rivet check` passed a change stream whose login may not read the change log, and `rivet run` refused it.** Behaviour
  change. MySQL without `REPLICATION SLAVE` or `REPLICATION CLIENT`, MongoDB without `changeStream`, SQL Server without
  SELECT on the `cdc` schema or outside the gating role, Oracle without `LOGMINING`, `DBMS_LOGMNR` or one of the `V_$`
  views. On Oracle even `run` passed while there was nothing to mine, and the first run with a change failed. **Now**
  `check`, `doctor` and `run` ask for the rights first and stop with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1), which names
  what is missing. Before, `run` gave no code (MySQL, MongoDB, SQL Server), `RIVET_SOURCE_QUERY_FAILED` (Oracle) or, for
  a SQL Server login outside the gating role, `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) with the advice to re-baseline.
  **What to do:** grant the rights `docs/reference/cdc.md` lists for the engine.
