- **An export asked its source for the types of its columns, then asked again by reading them, over a second
  connection.** **Now** a read of one statement tells its own columns, and the same rules (`--strict`, `on_schema_drift`,
  declared types) are applied to them before the first row is taken. Such an export holds one source
  connection, and a run of 20 small tables opens 1 instead of 2 (3 instead of 6 on MongoDB). It sends 535 requests
  instead of 694 on PostgreSQL, 275 instead of 304 on MySQL, 215 instead of 344 on SQL Server, 235 instead of 328 on
  Oracle, 209 instead of 256 on MongoDB. Values and file types stay the same, those of `query:` exports included.
  `rivet run --strict` on a query the source refuses now says that the read was refused; the code and the exit
  status are the same. **What to do:** nothing.
