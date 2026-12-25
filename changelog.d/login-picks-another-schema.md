- **A new login in the source URL could make a run read another table from the old position, with exit 0.**
  A table named without a schema is looked up in the login's own schema first on PostgreSQL (`$user`),
  SQL Server (its default schema) and Oracle (the user). After only the login changed, an incremental run
  delivered just the rows of the other table above the old cursor, and an interrupted chunked run was
  finished with the other table's rows; through 0.34.0. **Now** the stored progress names the schema of
  each table the query reads: a run, `check`, `plan` or `state accept` that finds one in another schema
  stops with `RIVET_STATE_CURSOR_STREAM_MISMATCH`, and `run`, `reconcile` and `repair` of an unfinished
  or finished chunked run with `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5). A new password, or a login that
  finds the same table, continues as before. **What to do:** nothing for a normal rotation; if you
  switch to a login with its own schema, write `table: schema.name`. The first run after the upgrade
  records the schema, so change the login after that run, not together with the upgrade.
