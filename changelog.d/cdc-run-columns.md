- **`rivet load` refused its own ClickHouse table after a column was added while a CDC run was ending.** When
  `ALTER TABLE ... ADD COLUMN` with a default landed between the last change a PostgreSQL, MySQL or Oracle
  run read and the run's end, the load made the column without values, and the next load stopped with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT`. **Now** the load takes the columns the stream read, and the new one
  arrives with the run that first carries it, in the earlier rows too.
  A column renamed at that moment of a first run is fixed too: its values were missing in the warehouse, exit 0.
  A column widened at that moment of a first run is now created with the type the run delivered, so the next
  load stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` as after any widening between two runs; before, the
  warehouse column was made wide at once.
