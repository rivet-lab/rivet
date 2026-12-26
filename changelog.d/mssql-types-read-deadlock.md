- **A SQL Server CDC run beside an `ALTER TABLE` could deliver a column as NULL and exit 0.** The
  catalog reads of the open joined the CDC tables with the table's columns, so beside an `ALTER` of
  the captured table the server could end them as a deadlock victim (error 1205). When that happened
  to the check that the capture instance holds every column, the check was skipped: an instance that
  lacked a column delivered it as NULL and the checkpoint moved on. In every version through 0.34.0.
  **Now** each read takes the locks of one table at a time, a read the server still ends as the victim
  is run again (its own CDC functions read both tables), and a check the server did not answer stops
  the run (exit 2, retry) before anything is read; the next run goes on with nothing lost. **What to do:** nothing; a run whose log shows `code=1205` and still succeeded is
  worth a re-baseline if a column was added to that table.
- **A deadlock or a lost connection in a CDC run no longer comes with the advice to set CDC up.** The
  error clears on its own and the exit code already says so (2, retry).
