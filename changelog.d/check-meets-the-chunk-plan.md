- **`rivet check` and `rivet doctor` said an export was good and `rivet run` then refused it.** This held for a
  NULL or a sparse `chunk_column`, `chunk_by_days` on an integer column, a `time_column` the table does not
  have, a `quality` or `row_hash` rule on a missing column, and a source column named `_rivet_row_hash`; on a
  change stream, for a missing `row_hash` column and a source column named `__op`, `__pos`, `__seq` or
  `__is_deleted`. `rivet plan` caught only the chunk settings. **Now** all four commands ask one function, so
  they give one answer, one error code and one exit code. To do so `check` and `doctor` send the queries
  `run` sends before its first row: the smallest and the largest `chunk_column` value and a search for a NULL,
  which reads the whole table when the column is nullable and has no index. **What to do:** nothing; a CI job
  that passed on such a config now fails at `check`.
- **A change stream with `row_hash` over a table that has a column `_rivet_row_hash` wrote two columns of that
  name into one file, at exit 0.** **Now** the stream is refused with
  `RIVET_CONFIG_META_COLUMN_COLLISION`, as a batch export is. **What to do:** rename the source column, or turn
  `meta_columns.row_hash` off.
- **`row_hash` with a column list refused an empty table on PostgreSQL and MySQL.** **Now** the run passes and
  delivers no rows, as on the other engines. **What to do:** nothing.
- **An Oracle change stream could not read a table with a column whose name is lower case or starts with an
  underscore.** The run stopped with ORA-00911, or with a `RIVET_SOURCE_CDC_UNDECODABLE` that blamed the
  supplemental logging. **Now** the changes are delivered. **What to do:** nothing.
