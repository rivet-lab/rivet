- **A run no longer passes rows, exit 0, because the server sorts a column otherwise than it
  compares the value rivet stored.** Found on 0.35.0 (older releases were not checked). **Lost
  rows:** MySQL `cursor_column` of `ENUM`, `SET` or `JSON`; MySQL `BIT` in `cursor_column` and
  `chunk_by_key`; MySQL `YEAR` in `chunk_by_key` with a year of `0000`; MySQL 5.7
  `incremental_cursor_mode: coalesce` over a `BIGINT` above 2^53; SQL Server text columns
  (`VARCHAR`, `NVARCHAR`) that hold dates written in two forms, in `cursor_column` and
  `chunk_by_key`; a key or cursor that `columns:` declares another type: MySQL text declared a date,
  a timestamp or a number, MySQL `BINARY(16)` and Oracle `RAW(16)` declared `uuid`. SQL Server
  `SQL_VARIANT` cursors delivered the same rows again on every run. **Now** the types that cannot be
  compared exactly, and text or binary declared a type it is not sorted by, are refused before the
  run with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` or `RIVET_PLAN_CHUNK_KEY_UNUSABLE`; the refusal of a
  cursor names the way on, which for a declared column keeps its type: read the column a second time
  in `query:` and use that as the cursor. Uuid text declared `uuid` on MySQL and SQL Server stays a
  cursor and, on SQL Server, a key, in any letter case where the column's collation ignores case; a
  value the server sorts apart from the uuid (upper case under a binary or case-sensitive collation,
  braces, no hyphens) stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, where 0.35.0 lost or
  repeated rows, or never ended. A value below the stored cursor is not read, as with any cursor:
  under a binary or case-sensitive collation an upper-case uuid sorts below the lower-case ones. The
  other cases deliver every row. A PostgreSQL key above the year 9999 no longer stops the run; where
  0.35.0 stored such a cursor, the state reset below clears it. **What to do:** for an export on
  such a column, run `rivet state reset -c <config> --export <name>` once; the next run delivers
  every row.
- **Time windows, `chunk_by_days` and `partition_by` no longer leave out rows.** On SQL Server
  `chunk_by_days` and `partition_by` lost rows, exit 0, of a `DATETIMEOFFSET` column whose earliest
  value has an offset east of UTC, and of a text column that holds ISO dates, and delivered none of
  a `SQL_VARIANT` column; a `mode: time_window` over a text column lost rows of the window's first
  day on PostgreSQL, MySQL and SQL Server. On MySQL a `mode: time_window` over a number without
  `time_column_type: unix` exported nothing or the whole table, exit 0. **Now** these compare with a
  day, and a column that cannot be compared with one is refused with
  `RIVET_CONFIG_MODE_SETTING_INVALID`. **What to do:** run such a `chunk_by_days` or `partition_by`
  export again; for epoch seconds set `time_column_type: unix`.
- **`rivet apply` checks the key of a plan that another version of rivet made**, and reads the
  bounds of its day chunks from the source again, so a plan of 0.35.0 over a column above is refused
  or delivers every row.
