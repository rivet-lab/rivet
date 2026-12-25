- **Under `columns_from: grants` a CDC run names the columns it leaves out.** A column added to a captured table
  that the account may not `SELECT` was left out of the output without a word on PostgreSQL and SQL Server. The
  column is still left out and the run still exits 0; each run now warns with the names (#1855). MySQL stops at
  an `ALTER` that names the table, and Oracle has no column grants.
