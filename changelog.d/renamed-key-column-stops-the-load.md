- **After the key column of a loaded table was renamed in the source, or `load.pk` was given a column the older rows have
  no value in, `rivet load` of an `incremental` or `keyset_incremental` export served all those rows as one, and after a
  `rivet state reset` one row too many.** Exit 0 on PostgreSQL, MySQL, SQL Server and Oracle (0.35.0 does it too). **Now**
  the load stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) and writes nothing. **What to do:** fill the column for
  every row, drop `<table>__changes` and `<table>`, set a new `destination.prefix`, then `rivet state reset`, a run and a
  load.
