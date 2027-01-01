- **A SQLite state file held by another program stopped a run with exit 1, which tells a scheduler not to try again.** A
  backup, a `sqlite3` session or a slow disk can hold `.rivet_state.db` for longer than the 10 seconds rivet waits.
  **Now** the command exits 2 (retryable) under the same code, `RIVET_STATE_BACKEND_FAILED`, and says that another
  program held the state database. **What to do:** nothing if the scheduler retries exit 2; otherwise close that program
  and run again.
