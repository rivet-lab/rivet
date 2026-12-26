- **SQL Server CDC delivers the values of computed columns.** The server writes NULL for a computed
  column, persisted or not, into the change table, so every inserted, updated or deleted row carried
  NULL there at exit 0, and a table keyed by one could not be loaded. **Now** rivet has the server
  compute the column from the stored columns of the same change. **What to do:** a login that is not
  `db_owner` needs `GRANT VIEW DEFINITION` on each table with such a column; without it `run`, `check`
  and `doctor` stop with `RIVET_SOURCE_CDC_PREREQUISITE` and print the statement. A formula the server
  cannot compute for a stored change (a division by zero) stops the stream the same way. Rows already
  delivered with NULL stay so until they change again or the stream is re-baselined.
