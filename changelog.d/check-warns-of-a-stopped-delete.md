- **SQL Server CDC: `rivet check` warns of a `text`, `ntext` or `image` column.** The change table holds no value for
  these types on a delete, so `rivet run` stops at the first one with `RIVET_SOURCE_CDC_PREREQUISITE`, which could be
  weeks after the start. **Now** `check`, `doctor` and `plan` name the columns and the remedy in a warning; the exit code
  stays 0, because a stream without deletes is delivered whole. **What to do:** convert the columns before the first
  delete, as the warning says.
