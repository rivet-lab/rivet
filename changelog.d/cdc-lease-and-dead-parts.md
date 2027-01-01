- **A `cdc` run that had lost its export lease went on.** With a PostgreSQL state database, a run that stalled
  longer than its lease (30 seconds) while another run delivered the same changes woke up, published them once
  more and wrote its older position over the newer one, with exit 0. On MySQL, SQL Server, Oracle and MongoDB the
  next run delivered those changes again; on PostgreSQL it stopped with `RIVET_SOURCE_CDC_LOG_GAP` and asked for
  a new baseline although nothing was lost. **Now** such a run stops with `RIVET_STATE_RUN_LEASE_LOST` (exit 2):
  it publishes nothing more, leaves the position where it is and removes the files it had not published.
  **What to do:** nothing; the next run goes on.
- **Behaviour change: the files of a failed or killed `cdc` run are removed by the next run.** A run that stopped
  after it wrote a file and before it published it left the file, and the next run delivered the same changes
  again, so a reader of every file saw them twice (`rivet load` did not). **Now** the next `cdc` run of the export
  removes the files no successful manifest names, after it has read the source and before it writes its own. Files
  a killed run of 0.35.0 or older left stay, and a warning names them. A run killed between its manifest and its
  position still leaves changes that are delivered twice: read change files by key, operation and position.
  **What to do:** copy such files away before the next run if you want to look at them.
