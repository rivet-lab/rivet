- **Changed exit code: `rivet repair --execute` with a chunk that failed no longer exits 0.** It printed `failed 1`
  and ended as a success, also when every chunk failed. Also in 0.35.0. **Now** it repairs the other chunks, prints
  the same report and ends with the first failed chunk's error and exit code (2 when a retry can help).
  **What to do:** a script that ignored the report now sees the failure; run `rivet repair --execute` again, it
  exports only the chunks still owed.
