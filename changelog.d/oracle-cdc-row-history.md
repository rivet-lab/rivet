- **Oracle CDC refused a whole table for one `CLOB`, `NCLOB`, `BLOB`, `JSON` or `BOOLEAN` column.** LogMiner does not
  print the values of these types, so rivet stopped with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`. **Now** a change stream
  delivers them with the values of a batch export: for a table with such a column it takes from the log which rows
  changed, and reads the rows as each commit left them from the server's row history (a Flashback Version Query). **What to do:** `GRANT FLASHBACK ON <table> TO <the capture user>`, and run the
  export more often than the server keeps its undo (`UNDO_RETENTION`, 900 seconds by default), or raise it, and give a large column that is rewritten
  often `ALTER TABLE <table> MODIFY LOB (<column>) (RETENTION AUTO)`. A change
  whose history is gone stops the run with `RIVET_SOURCE_CDC_UNDECODABLE`; nothing is skipped. A table with a `BOOLEAN` column and no
  large one, or with a large one and no primary key, is read through to find the changed rows, which costs time on a
  large table ([what follows from it](docs/reference/cdc.md#oracle--logminer)). Index-organized tables
  and tables with `ENABLE ROW MOVEMENT` are still refused.
