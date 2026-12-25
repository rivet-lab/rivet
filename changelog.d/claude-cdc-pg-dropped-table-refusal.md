- **A CDC run over a dropped table is refused by code, and the message says that its rows stay in the
  destination.** On MySQL a captured table, or its database, that was gone when the next run started
  ended the run with the raw driver error (`ERROR 1146`, `ERROR 1049`) and no code. SQL Server ended it
  as the generic `RIVET_SOURCE_QUERY_FAILED`, or advised setting `table:` to a name made up from the
  capture instance's name. PostgreSQL named only a wrong `table:`. **Now** all three
  are `RIVET_SOURCE_CDC_PREREQUISITE`,
  exit 1 as before, and say what to do with the table and its rows; docs/reference/cdc-failure-modes.md
  has a row of its own for it. **What to do:** nothing; an alert that matched the raw text should match
  the code.
