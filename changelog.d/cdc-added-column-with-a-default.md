- **Behaviour change: a CDC stream stops at a column that was added with a default.** `ALTER TABLE ... ADD
  COLUMN x int DEFAULT 7` gives every row a value, and PostgreSQL, MySQL and Oracle log no change for it. The
  stream went on, exit 0, and every row not changed since stayed NULL in the destination while the source held 7;
  the same for `NOT NULL`, identity, `serial` and generated columns. **Now** `run`, `check` and `doctor` stop with
  `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED` (exit 5) and nothing past the last delivered change is acknowledged. A
  nullable column without a default passes as before; so does MongoDB, and SQL Server already stopped at every
  added column. **What to do:** re-baseline the stream, or run `rivet state accept -c <config> --export <name>` to
  go on with NULL in those rows. To add such a column without a stop, add it nullable without a default, let the
  export run, then `UPDATE` the rows and set the default. A column added this way before the upgrade is not
  noticed if a run has read it since: re-baseline the stream to fill it.
