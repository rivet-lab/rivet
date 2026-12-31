- **A `cursor_column` without `mode: incremental` was ignored without a word.** Such an export read its
  whole table on every run (no row was lost), while `check` printed the unused column as the cursor and
  could rate the export better than it reads; for a `time_window` export it looked at that column
  instead of `time_column`, and on Oracle and SQL Server it failed on an unknown column that `run` never reads. **Now**
  the config is accepted as before with a warning that the cursor is not used, and `check` describes
  only the columns the run reads by. **What to do:** set `mode: incremental` if only new rows were
  meant, or remove `cursor_column`.
