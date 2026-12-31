- **A first load of an incremental export could create its table without the rows of an earlier run, exit 0.** It happened
  when the state database was put back from a copy older than a load with `cleanup_source: true`: the load refused the
  table it did not remember, asked to drop it, and then built a new one from the later runs alone. Staged files deleted
  before their first load did the same. **Now** `rivet load` refuses with `RIVET_LOAD_TARGET_MISSING` when no run to load
  read the whole table and the table does not exist, and the refusals name an older state copy as a cause. **What to
  do:** what the message says: `rivet state reset`, `rivet run`, then `rivet load` deliver the whole table again.
