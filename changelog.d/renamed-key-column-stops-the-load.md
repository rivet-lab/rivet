- **After the key column of a loaded table was renamed in the source, `rivet load` of an `incremental` or
  `keyset_incremental` export served all the older rows as one, and after a `rivet state reset` one row too many.** Exit 0
  on PostgreSQL, MySQL, SQL Server and Oracle (0.35.0 does it too). **Now** the load stops with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) and writes nothing. **What to do:** drop `<table>__changes` and `<table>`,
  set a new `destination.prefix`, then `rivet state reset`, a run and a load.
