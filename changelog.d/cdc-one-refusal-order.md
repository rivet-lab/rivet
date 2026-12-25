- **Behaviour change: `rivet check`, `rivet doctor` and `rivet plan` ask what a CDC stream has stored, and
  whether its server can serve it, as `rivet run` does.** The run and the read-only commands each kept their
  own list of refusals, in their own order. So `check` and `doctor` said a stream was fine while the next run
  stopped: a checkpoint file another export holds (`RIVET_SOURCE_CDC_CHECKPOINT_SHARED`), a table that comes
  back over an old baseline (`RIVET_STATE_CDC_TABLE_REJOINED`), a source table dropped and created again, a
  checkpoint or slot that is gone, a checkpoint of another server (`RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT`), a
  log that no longer reaches back to the checkpoint (`RIVET_SOURCE_CDC_LOG_GAP`), a server that cannot serve
  CDC (`RIVET_SOURCE_CDC_PREREQUISITE`), a SQL Server capture instance of another table. And they refused a
  stream the run goes on with: one whose baseline was taken before its `chunk_column` was changed. **Now**
  there is one list in one order, `run` cannot start a stream that did not pass it, and all four commands stop
  with the same code. A refused run is always a failed run in `rivet metrics` and the run report; one refused
  over its checkpoint or baseline used to leave no row. On PostgreSQL a table dropped and created again stops
  a stream with a baseline with `RIVET_SOURCE_CDC_TRUNCATED`, as on the other engines; it was
  `RIVET_SOURCE_CDC_LOG_GAP`. `check` and `doctor` still write nothing, on the server or in the checkpoint; on
  MySQL and MongoDB they also read the part of the log the next run will read, for the removal of a captured
  table (at most 256 MB of binlog on MySQL, 60 seconds on MongoDB). What only the changes themselves tell (a
  value rivet cannot read, a TRUNCATE on PostgreSQL and Oracle) still stops the run alone. **What to do:** a
  scheduled `check` or `doctor` that was green over such a stream now exits as the run does; follow the remedy
  it prints.
