- **`rivet load` after `apply --pool --split` did not know the columns the split run delivered.** The units
  recorded them under `<export>#0`, `<export>#1`, and the load looks under the export's own name. A column the
  source gained since the last run that was not split was left out of the warehouse with a warning and exit 0,
  for as long as the export was split; an export that had only ever been split refused every load
  (`RIVET_LOAD_SPEC_MISSING`). In 0.35.0 too, on PostgreSQL, MySQL, SQL Server and Oracle. **Now** each unit
  records its columns under its export, and the refusal says to empty a prefix a split run wrote before the
  export is run again. **What to do:** run the split export once more after the upgrade and load it; that
  brings the missing column.
