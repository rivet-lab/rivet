- **`rivet load` added a column again that had been dropped or renamed in the warehouse by hand, and the rows loaded
  before kept NULL there.** Exit 0, in every mode but `full` (0.35.0 does it too). `rivet compact` did the same to a
  base table. **Now** both stop with `RIVET_LOAD_ADOPTION_COLUMN_MISMATCH` (exit 5), name the table and the column,
  and write nothing. A column that is new in the source is still added. **What to do:** give a renamed column its
  name back, or add the column yourself to go on with NULL in the older rows, or deliver the whole table again, as
  the message says.
- **A source column that got the same name in another letter case (`c` to `C`) was lost in an Iceberg table.** The
  table got a second column, and its readers, which match names in any case, showed one of the two as NULL in every
  row, exit 0. **Now** it is one column: every row keeps its value, under the newest name. A source table with two
  columns whose names differ only in case is refused by a target that takes them for one (Iceberg, BigQuery,
  Snowflake) with `RIVET_LOAD_TARGET_COLLISION` (exit 1). **What to do:** rename one of them in the source, or give
  it another name in a `query:`.
- **A column renamed in an Iceberg table by another writer (Spark's `RENAME COLUMN`) lost its values.** `rivet compact`
  wrote the older files again without them, for good, and a `rivet load` left them unreadable by dropping the former
  name from the table's name mapping, exit 0 both times. **Now** a column is found by its id under every name it has
  had, and the mapping keeps those names. New files that have both the new and the former name as two columns are
  refused with `RIVET_LOAD_ADOPTION_COLUMN_MISMATCH` (exit 5), since the older files cannot tell them apart.
