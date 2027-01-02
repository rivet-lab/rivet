- **`rivet metrics` showed a finished `rivet repair --execute` as `running`, 0 ms, for ever.** No data was lost.
  Also in 0.35.0. **Now** every repair has a row in the mode `repair` that says how it ended, how long it took
  and how many rows it wrote; a repair that was killed is closed as `interrupted` by the next repair or run.
  A repair does not count as a run when `plan`, `check` or the pool predict the next run from the history, and a
  failed repair does not make the last run a failed one. **What to do:** nothing; a row an older version left
  open is closed as `interrupted` by the next repair or run of that export, also when that repair had finished.
