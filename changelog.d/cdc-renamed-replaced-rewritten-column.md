- **A CDC stream carries a renamed column on PostgreSQL, MySQL and Oracle, and stops where a column was replaced or rewritten (behaviour
  change).** The log has no change of a row for `RENAME COLUMN`, for `DROP COLUMN` and `ADD COLUMN` of one name, or for
  a type change that alters values (`ALTER COLUMN ... TYPE ... USING`, `MODIFY` to fewer fraction digits). The stream went on, exit 0: after a rename every row not changed since was NULL
  under the new name, after the other two it kept the old values. **Now** the manifest names a rename in
  `renamed_columns` and `rivet load` renames the ClickHouse or BigQuery column (with a load into Snowflake the run
  stops). A replaced column, and a rewrite the type in the warehouse would hide, stop `run`, `check` and `doctor` with
  `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED` (exit 5). **What to do:** re-baseline the stream, or run `rivet state accept -c
  <config> --export <name>` when what the delivered rows hold is right. A rename read before the upgrade is not
  noticed: re-baseline the stream. MySQL and Oracle number no column, so there the run reads the `ALTER TABLE`
  statements of the log when the table was altered since the last run.
- **SQL Server CDC stops at a captured column dropped and added again under its name.** The capture instance kept
  the dropped column, so no later value arrived, exit 0. **Now** the run stops with `RIVET_SOURCE_CDC_PREREQUISITE`
  (exit 1): enable a new capture instance, point `cdc.capture_instance` at it and re-baseline.
- **`rivet load` no longer advises `MODIFY COLUMN` alone after a type change.** It converts the values the table holds,
  which is not what the source did after `USING` or a rounded decimal. The refusal now names the re-baseline too.
