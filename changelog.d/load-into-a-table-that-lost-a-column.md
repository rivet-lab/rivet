- **`rivet load` added a column again that had been dropped or renamed in the warehouse by hand, and the rows loaded
  before kept NULL there.** Exit 0, in every mode but `full` (0.35.0 does it too). `rivet compact` did the same to a
  base table. **Now** both stop with `RIVET_LOAD_ADOPTION_COLUMN_MISMATCH` (exit 5), name the table and the column,
  and write nothing. A column that is new in the source is still added. **What to do:** give a renamed column its
  name back, or add the column yourself to go on with NULL in the older rows, or deliver the whole table again, as
  the message says.
- **A source table with two columns whose names differ only in letter case (`c` and `C`)** is refused by a target that
  takes them for one (Iceberg, BigQuery, Snowflake) with `RIVET_LOAD_TARGET_COLLISION` (exit 1), before the load. **What
  to do:** rename one of them in the source, or give it another name in a `query:`.
