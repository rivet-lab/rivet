- **Behaviour change: `rivet check` and `rivet doctor` refuse a `mode: cdc` export whose server is not set up for CDC,
  by the code `rivet run` stops with.** `check` passed over a MySQL server that writes no binary log and over an
  Oracle database without minimal supplemental logging or ARCHIVELOG, and the run then failed. **Now** all three
  answer `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1). On a SQL Server database where CDC is not enabled the run
  failed with a driver error and no code; it now ends as `RIVET_SOURCE_CDC_PREREQUISITE` and names
  `sys.sp_cdc_enable_db`. `doctor` also passed over a dropped SQL Server table while its capture instance still stood.
  **What to do:** apply the statement the message names, then run again.
- **Behaviour change: a CDC export over a table that does not exist ends as `RIVET_SOURCE_TABLE_NOT_FOUND` (exit 1)
  in `check`, `doctor` and `run`**, on PostgreSQL, MySQL, SQL Server and Oracle, as a batch export does. It
  was `RIVET_SOURCE_CDC_PREREQUISITE`, the code of a server that is not set up for CDC. On Oracle a table the account may not read is answered the same way.
  **What to do:** a script that matches the old code for a missing table has to match the new one.
