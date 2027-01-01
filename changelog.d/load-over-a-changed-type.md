- **`rivet load` changed values silently when a column's type had changed between two runs loaded together.**
  Every file was read as the newest run typed the column, exit 0 (0.35.0 does it too): a date made a timestamp
  became `1970-01-01`, a `bigint` made an `int` turned 9999999999 into 1410065407, text made a `timestamptz`
  became NULL, and bytes made text stood raw beside `\x4142`, in ClickHouse and
  BigQuery even with a load between the two runs, or with the column dropped in between. The change could come from an `ALTER TABLE` in the source or from `columns:`. **Now**
  the load stops with `RIVET_LOAD_COLUMN_TYPE_CHANGED` (exit 5) and writes nothing, unless every older value is
  the same under the new type (a wider integer or decimal, an integer as text, JSON as text). **What to do:**
  drop the table and its `__changes` log, set a new `destination.prefix`, and deliver the whole table again, as
  the message says. A table that took such a load before holds the changed values: deliver it again too.
