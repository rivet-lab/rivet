- **Fix: a first CDC run whose baseline wrote parts and then failed keeps its anchor.** When the baseline of a
  first `mode: cdc` run wrote its parts and then stopped (its `manifest.json` could not be written, or a later
  chunk failed), rivet dropped the replication slot or the checkpoint it had just created. The next run started
  from a new point and exited 0, and a row deleted at the source in between stayed in the first run's parts with
  no delete after it. **Now** the slot or checkpoint stays, the run says so, and the next run captures every
  change made since. A run that wrote no part still releases what it created. On PostgreSQL a kept slot holds WAL
  until a run succeeds; to give the export up, run the command the warning prints.
