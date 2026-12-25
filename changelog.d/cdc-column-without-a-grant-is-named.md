- **Under `columns_from: grants` a CDC run names the columns it leaves out.** A column added to a captured table
  that the account may not `SELECT` was left out of the output without a word. It is still left out and the run
  still exits 0, but on PostgreSQL and SQL Server `run`, `check` and `doctor` now warn with the names, and on MySQL
  a run does once it reads a change of the table (#1855). Oracle has no column grants.
