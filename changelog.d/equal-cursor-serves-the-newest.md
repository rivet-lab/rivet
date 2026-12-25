- **An incremental table could serve an old version of a row after the export read the table again.** After
  `rivet state reset` (or a lost state DB) the next run holds the whole table, and `rivet load` appends it to
  `<table>__changes` beside the rows already there. A row that changed at the source without a new cursor value
  was then held twice with one cursor value, and the current-state view picked either version: on ClickHouse the
  old one, once ClickHouse had merged the log, with exit 0. It hit every row of an export whose cursor is its key
  (`keyset_incremental`, a MongoDB `resume` export, `cursor_column: id`).
  **Now** the rows of such a run are ranked over the ones the log holds (by `__seq`, NULL until now), and at an equal
  cursor value the view serves them. ClickHouse writes the rank with the rows, so the load needs no new grant; BigQuery
  and Snowflake run one `UPDATE` of the log per whole pass. A load of new rows only does neither. Runs that wait for one
  load are appended one whole pass at a time.
  A `keyset_incremental` or `resume` run of rivet 0.34 or older does not say in its manifest that it continued an
  earlier one, and is loaded as a whole pass would be.
  **What to do:** nothing for the next loads. A table whose log already holds such a pair is repaired by
  `rivet state reset`, `rivet run` and `rivet load` with this version.
