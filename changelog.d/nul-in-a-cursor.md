- **A cursor value with a NUL character gave a remedy that does not help.** SQL Server, MySQL and Oracle hold
  such text, a PostgreSQL state database does not, so every incremental run delivered the same rows again,
  exited 1 and asked to repair the state database. **Now** the message names the NUL character. **What to
  do:** use a cursor column without it, or keep the state in SQLite.
