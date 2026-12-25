- **A CDC change read after its column was altered could land as another value, exit 0.** Four
  cases: text written into an integer column retyped while a run was open (`until_current: false`)
  was read as a number, so `007` landed as 7 (PostgreSQL, MySQL, SQL Server); a value written
  before `DROP COLUMN` and `ADD COLUMN` landed in the added column (PostgreSQL, MySQL); on MySQL a
  change written before `ENUM` or `SET` labels were reordered took the label at the old index; and
  on MySQL a change written before a type change was decoded by the new type (`MEDIUMINT` -1 as
  16777215 in a `BIGINT`, an `ENUM` label as its index in a `VARCHAR`). **Now** each cell is decoded
  by the type and the labels it was written under, an open run continues a retyped column in a new
  part under its new type, and a change whose column was replaced by another is refused as
  `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5). **A `RENAME COLUMN` between a write and the run that
  reads it is refused too**, because the log is the same after a rename and after a drop and an
  add; before, the older values landed under the new name. **What to do:** on that refusal add the
  old column back with the type it had, run until the export has caught up, then drop it again:
  every change is delivered under the name it was written by. Values already landed wrong are
  corrected by a re-baseline.
