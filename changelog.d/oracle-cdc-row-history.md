- **Oracle CDC refused a whole table for one `CLOB`, `NCLOB`, `BLOB`, `JSON` or `BOOLEAN` column.** LogMiner does not
  print the values of these types, so rivet stopped with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`. **Now** a change stream
  delivers them with the values of a batch export: for a table with such a column it takes from the log which rows
  changed, and reads the rows as each commit left them from the server's row history (a Flashback Version Query). **What to do:** `GRANT FLASHBACK ON <table> TO <the capture user>`, and run the
  export more often than the server keeps its undo (`UNDO_RETENTION`, 900 seconds by default), or raise it. For a large column that is rewritten
  often, `ALTER TABLE <table> MODIFY LOB (<column>) (RETENTION MIN <seconds>)` keeps its old values longer. A change
  whose history is gone stops the run with `RIVET_SOURCE_CDC_UNDECODABLE`; nothing is skipped. The changed rows are read by their address. Only an
  inserted row longer than a block in a table with a `JSON` or `BOOLEAN` column can make rivet read the whole table, at
  most once a run ([what follows from it](docs/reference/cdc.md#oracle--logminer)). Index-organized tables
  and tables with `ENABLE ROW MOVEMENT` are still refused.
