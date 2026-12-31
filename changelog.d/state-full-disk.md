- **Behaviour change: a full disk under the state database gives exit 2 whatever holds the state and whatever the mode.** It was 1 with
  a SQLite state, 2 with PostgreSQL and 3 for a chunked export on PostgreSQL. **Now** it is 2 (retryable). A chunked
  run stops by `RIVET_STATE_BACKEND_FAILED` and no longer by `RIVET_RUN_RETRY_WOULD_DUPLICATE`, which sent the operator to
  `rivet reconcile`. **What to do:** free the disk; the next run goes on from where the state was.
- **Behaviour change: a run whose end the state database did not store no longer exits 0.** A `mode: full` run on a full or
  broken state delivered its rows, warned `run outcome not stored` and exited 0, so `rivet metrics` never showed it.
  **Now** it fails with `RIVET_STATE_BACKEND_FAILED` and says that the rows were delivered. The same holds for `mode: cdc`.
  **What to do:** make the state database writable and run again.
- **A first incremental run whose state database failed in the middle left every later run at exit 5.** The rows were delivered,
  but the state held only the start of the run, so the next one refused with `RIVET_STATE_PROGRESS_LOST` until the
  operator stepped in. **Now** a state that knows the run is not taken for a lost one: the next run reads the table again,
  as after any run whose progress was not stored. **What to do:** nothing.
