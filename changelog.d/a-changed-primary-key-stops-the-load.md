- **`rivet load` of a change stream could serve an old version of a row beside the new one after the source table's
  PRIMARY KEY changed.** With `load.pk: auto`, a row updated before the key change stayed in the warehouse under its old
  values when the new key took the updated column in, and the load exited 0: on BigQuery and Snowflake, and on ClickHouse
  when the runs before and after the change waited for one load. 0.34.0 does it too. **Now** the load is refused before any
  write (`RIVET_LOAD_TARGET_OBJECT_CONFLICT`, exit 5) and names both keys, and `rivet compact` does not merge by the new
  key until the table is loaded again. The refusal does not read the rows, so it also comes when no updated column is in
  the key. **What to do:** after a key change, drop `<table>__changes` and `<table>`, set a new `destination.prefix`,
  `rivet run`, `rivet load`; the export needs `cdc.initial: snapshot` or `cdc.backfill:`. A table that an older rivet
  loaded across a key change is not reported: load it again the same way.
