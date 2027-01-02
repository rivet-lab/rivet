- **A SQL Server table keyed by a `sql_variant` column lost rows in a keyed CDC load.** Int `1`, float `1` and
  varchar `'1'` are different keys there and have one text, so the load kept one row of the three and a delete of
  one removed the others, with exit 0, in every version. **Now** a stream that starts delivers the type of each
  key in a new column `<key>_type`, and the load keys on both columns. A stream that is already running delivers
  what it did; it stops with `RIVET_SOURCE_ID_TYPES_MIXED` (exit 5) when its key holds a second type.
  **What to do:** re-baseline a stream that is stopped so; its tables may already lack rows. A keyed
  load of a `mode: incremental` export still merges such keys: use `mode: full` or `mode: cdc` for that table.
- **`rivet check` passed a stream that `rivet run` refuses for its key types.** A MongoDB collection that had got
  `_id` values of a second BSON type was refused with `RIVET_SOURCE_ID_TYPES_MIXED` only by the run. **Now**
  `check`, `plan` and `doctor` refuse it too. **What to do:** nothing.
