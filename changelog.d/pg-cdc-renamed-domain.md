- **PostgreSQL CDC over a `test_decoding` slot reads a value written under a domain that was renamed since.**
  The log holds only the name of a type. After `ALTER DOMAIN ... RENAME` or `SET SCHEMA`, a change written
  before it stopped the stream with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` on every run, for a domain over a list,
  a number, a date or `bytea`, and the way out was a new baseline. **Now** rivet asks the catalog whether the
  column has held one type since before every unread change. When it has, the value is read as that type,
  whatever became of the name. A column whose type changed in between is refused as before. `pgoutput` slots
  were not affected.
