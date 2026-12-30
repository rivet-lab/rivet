- **`rivet doctor`, `rivet check` and `rivet plan` failed with `database is locked` beside a live `rivet run`.** With the
  SQLite state (`.rivet_state.db`), a run that was writing its progress at that moment made the command stop at once,
  without the 10 second wait rivet promises for a busy state, so a healthy export was reported as broken. New in v0.34.0.
  The run itself delivered, and no data was touched. **Now** the command waits for its turn at the state, as
  `run` does. **What to do:** nothing.
