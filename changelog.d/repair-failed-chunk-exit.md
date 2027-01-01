- **Changed exit code: `rivet repair --execute` with a chunk that failed no longer exits 0.** It printed `failed 1`
  and ended as a success, also when every chunk failed. Also in 0.35.0. **Now** it repairs the other chunks, prints
  the same report and ends with the first failed chunk's error and exit code (2 when a retry can help).
  **What to do:** a script that ignored the report now sees the failure. Run `rivet repair --execute` again
  without `--report`, or with a new `rivet reconcile` report: it exports only the chunks still owed. The report
  the failed repair used exports the repaired chunks once more (the rows stay right).
