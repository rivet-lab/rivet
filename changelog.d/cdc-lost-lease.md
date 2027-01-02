- **A `cdc` run that had lost its export lease went on.** With a PostgreSQL state database, a run that stalled
  longer than its lease (30 seconds) while another run delivered the same changes woke up, published them once
  more and wrote its older position over the newer one, with exit 0. On MySQL, SQL Server, Oracle and MongoDB the
  next run delivered those changes again; on PostgreSQL it stopped with `RIVET_SOURCE_CDC_LOG_GAP` and asked for
  a new baseline although nothing was lost. **Now** such a run stops with `RIVET_STATE_RUN_LEASE_LOST` (exit 2):
  it publishes nothing more, leaves the position where it is and removes the files it had not published. A run
  whose lease only ran out, with no other run in between, takes it again and goes on. If the state database still
  does not answer when the lease has run out and the run has changes to publish, the run stops with the same code.
  **What to do:** nothing; the next run goes on.
