- **A state upgrade that could not be stored was reported as done.** When a newer rivet migrated an
  older SQLite state (`.rivet_state.db`) and the last step, the `COMMIT`, failed, the error was
  dropped and the command went on. It happens when the state is not in WAL mode (a state put back
  from a `.bak` copy, or a filesystem without WAL) and another program keeps it open for reading for
  more than about 10 seconds, or when the disk fills up at that moment. `rivet state finish-run`
  then printed that the run was stamped, exit 0, and nothing was stored; `rivet run` stopped with
  `RIVET_STATE_NOT_WRITABLE` and a wrong cause. **Now** the command stops with
  `RIVET_STATE_MIGRATION_LOCKED` (exit 2, retryable) for a reader and `RIVET_STATE_BACKEND_FAILED`
  for any other cause, the state stays as it was, and the copy made for the upgrade is deleted.
  **What to do:** after an upgrade over such a state, check `rivet state show`; a command that names
  a program keeping the state open is run again once that program is closed.
