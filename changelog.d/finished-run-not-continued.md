- **A `keyset_incremental` run killed in its last moment lost the next run's new rows, exit 0.** A run
  whose process died after the manifest was written and before the state cleared its resume point was
  continued by the next run under the same run id. If `rivet load` had taken that run in between, it
  skipped the new rows as already loaded. MongoDB `resume: true` lost them the same way, and a parallel
  `chunk_checkpoint` export delivered changed rows one run late; v0.34.0 does the same. **Now** a run recorded as
  a success is never continued: the next run starts a run of its own from the stored cursor. **What to
  do:** nothing on an export that was not killed; where rows are missing, run
  `rivet state reset -c <config> --export <name>`, then `run` and `load`.
