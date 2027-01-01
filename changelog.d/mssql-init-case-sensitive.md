- **`rivet init` failed on a SQL Server database with a case-sensitive collation.** It stopped with
  `RIVET_SOURCE_QUERY_FAILED` and `Invalid object name 'information_schema.TABLES'`, because rivet spelled that view in
  lower case; `check` and `run` of a hand-written config worked there. **Now** `init` writes the config there as on any other
  database. **What to do:** nothing.
