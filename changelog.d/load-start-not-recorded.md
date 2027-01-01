- **The first load after an upgrade could not tell whether the runs of an older rivet held the whole
  table.** Runs of `chunk_by_key` with `keyset_incremental: true`, or of MongoDB with `resume: true`,
  made by 0.34 and older do not record whether they began at the first key. Such a run was loaded even
  when the files of the run before it were gone, which left a table without their rows, exit 0.
  **Now** the load reads it from the names of the run's files, its lower key bound and the ends of the
  earlier runs in the state: a whole table is loaded, a tail without its beginning stops with
  `RIVET_LOAD_TARGET_MISSING`, and where nothing tells, the load warns. **What to do:** nothing.
