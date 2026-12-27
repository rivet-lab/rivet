- **`--parallel-export-processes` started a process for every export at once.** A config of 150
  tables opened up to 282 source connections at the same time on SQL Server, and on PostgreSQL
  with `max_connections = 100` a run could end with most tables refused. **Now** at most 16
  processes run at once, the bound `--parallel-exports` has, and the next export starts when any
  one ends, so a very large table does not hold the small ones back. The same bound holds inside
  a wave of `rivet apply`. A CDC export with `until_current: false` is not counted, because it may
  run until it is stopped. **What to do:** nothing.
