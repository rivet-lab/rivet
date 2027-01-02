- **A `chunk_column` of a text type under `query:` lost most rows on MySQL, SQL Server and Oracle, exit 0.**
  The server takes the MIN and MAX of a text in text order, so of the keys `1` to `60` only the nine from
  `1` to `9` were read. A MySQL `enum` lost rows the same way. **Now** the run refuses such a column with
  `RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER` (exit 1) before it reads, as it does under `table:`. Texts of one
  length (`0001`) were read whole by chance and are refused too. **What to do:** chunk by an integer column,
  cast the column to an integer in the `query:`, or use `mode: full`; deliver a table exported this way again.
