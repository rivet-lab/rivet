- **A load of an `incremental` or `keyset_incremental` export applies the column renames and the older rows' values that
  a run's manifest states, as a change stream's load does.** ClickHouse and BigQuery rename the column, ClickHouse
  shows the value; another warehouse leaves NULL with a warning, and one that renames no column stops with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) while it holds the older name. **What to do:** after that stop, `rivet
  state reset`, a run and a load.
