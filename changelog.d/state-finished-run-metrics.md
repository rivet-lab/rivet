- **`rivet metrics` showed a finished run as `running` for good.** When the disk of the state database filled up while a
  run was ending, its run status could be stored and its metrics not, and no later run closed that row (0.34.0 does the
  same). The data was not affected. **Now** the next run of the export marks the row `interrupted`, as it does for a run
  that was killed. **What to do:** nothing.
