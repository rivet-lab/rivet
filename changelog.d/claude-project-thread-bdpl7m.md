- **A column added, renamed or retyped while a run read its table was loaded without its values, at
  exit 0.** A run recorded the columns of its first page only. `rivet load` created the warehouse
  table from that record: a column that came later stayed NULL or was missing, and a number that
  outgrew its old type was loaded as another number (`9999999117` as `1410064525`). With
  `cleanup_source: true` the files that held the right values were removed too. Since the first
  version with `keyset_incremental:` and `chunked` exports; PostgreSQL, MySQL, SQL Server and Oracle.
  **Now** every page and chunk tells the columns it read and the run records what they hold together,
  under the same type policy and `on_schema_drift` as a change between two runs. A column read as
  two types that no one table can hold stops the run with `RIVET_RUN_COLUMN_TYPE_CHANGED` (exit 4).
  A column dropped while the run reads is told as removed by that run, no longer `schema: unchanged`
  (under `on_schema_drift: fail` it stops the run), and the values read before are loaded.
  A column added with a default while a cursor export reads is filled in the rows read before it, as
  one added between two runs is; another column under a name, or a renamed one, stops the run with
  `RIVET_RUN_COLUMN_REPLACED` (exit 4) on PostgreSQL and SQL Server, which number their columns; on
  MySQL and Oracle it stops the run when the order of the columns shows it, and is a warning otherwise.
  A column that only an older run waiting for the same load has is loaded from it. A run that died
  and is continued (`--resume`, or the next run of a checkpointed export) counts the columns it read
  before it died; until now a column retyped in between was loaded with wrong values, integers as
  dates of 1970. The same holds for the parts of one `rivet apply --split`: continued with `--resume`
  after a column changed its type, it left parts of two types, and the full load that joins them wrote
  wrong values at exit 0. That load now stops with `RIVET_LOAD_COLUMN_TYPE_CHANGED` (exit 5) and writes
  nothing; run the split again without `--resume`. A column only the earlier parts have is loaded from
  them. `rivet repair --execute` stops with the same code when the source columns are no
  longer the ones the run recorded, and leaves that run as it was. **What to do:**
  nothing for new runs. A run that died under an older version kept no columns, so its
  pages are judged by the columns of the last finished run; if the export never finished a run,
  `rivet run` warns, and a table changed since then has to be exported from the start. For files an older version staged and has not loaded yet, run the export once
  more before `rivet load`; where values are already missing, export the table again in full.
