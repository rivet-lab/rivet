- **A `chunk_column` of a text or binary type under `query:` lost most rows on MySQL, SQL Server and Oracle, exit 0.**
  The server takes the MIN and MAX of a text in text order, so of the keys `1` to `60` only the nine from
  `1` to `9` were read. A MySQL `enum` lost rows the same way. **Now** the run refuses every column that is
  not a whole number with `RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER` (exit 1) before it reads, as it does under
  `table:`. Some such exports were whole by chance and are refused too: texts of one length (`0001`), a
  MySQL `json` and a SQL Server `sql_variant` of whole numbers. **What to do:** cast the column to an
  integer in the `query:`, chunk by an integer column, or use `mode: full`; deliver a table exported this way
  again, and make a saved plan of such an export again.
