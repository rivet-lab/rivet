- **`rivet load` said "up to date" when a finished run was gone from the bucket before its load.** The load
  learned which runs to load from the bucket alone, so a run whose files and manifest were deleted was not
  missed: exit 0, and in `incremental`, `keyset_incremental`, MongoDB `resume: true` and CDC its rows never
  arrived. **Now** the load asks the state for the runs that ended and were not loaded, and stops before the
  first write with `RIVET_LOAD_RUN_NOT_LOADABLE`, exit 5, when one is gone. Runs already loaded, replaced by
  a later full run or baseline, or removed by `cleanup_source` stop nothing. **What to do:** follow the
  message: `rivet run --resume` and load again, or for CDC a new baseline.
