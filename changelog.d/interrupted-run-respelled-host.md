- **An interrupted run is no longer started over beside its own parts when the server is written another way (all
  engines).** A checkpointed export (range chunks, `chunk_by_key`, MongoDB `resume: true`) killed under `127.0.0.1` and
  run again under `localhost`, a DNS name or a container's host name read the whole table again into the same
  destination at exit 0: 60 rows for 40 keys. v0.34.0 does this too. **Now** that run stops with
  `RIVET_STATE_CURSOR_SOURCE_RESPELLED` (exit 5) before it reads or writes, as an export that holds a cursor already
  did. **What to do:** if both are one server, `rivet state accept -c <config> --export <name>` and run again: the
  interrupted run is finished and each row is delivered once. For an interrupted `rivet apply --pool --split` put
  the old address back, run it once with `--resume`, then change the address. If they are two servers, give each a destination of its
  own. Exports with their own destinations, and an interrupted run followed by a finished one, are not affected.
- **`rivet state accept` no longer moves the progress of a run that is still going.** While a run on the source the
  progress is held on is alive, the command stops with `RIVET_STATE_RUN_IN_PROGRESS` (exit 2). **What to do:** wait
  for the run to finish and repeat the command.
- **A `partition_by` export stopped by `RIVET_STATE_CURSOR_SOURCE_RESPELLED` can be continued.** The refusal named
  `rivet state accept`, which refused partitioned exports, and `rivet state reset` left the refusal in place. **Now**
  `rivet state accept -c <config> --export <name>` moves the progress of every partition, and `--export
  <name>__2026-01-01` that of one. **What to do:** nothing beyond the command the message names.
