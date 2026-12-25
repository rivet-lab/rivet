- **An export whose state database was lost read its whole table again.** An `incremental`,
  `keyset_incremental` or MongoDB `resume` export over an empty state delivered every row once more
  beside the parts its earlier runs left, printed a warning and exited 0. **Now** the run,
  `rivet check` and `rivet plan` read the manifests at the destination when the state has no record
  of the export, and stop with `RIVET_STATE_PROGRESS_LOST` (exit 5) when one names a cursor.
  **What to do:** put the state database back; or `rivet state accept -c <config> --export <name>`
  takes the cursor from the manifest (not with `partition_by` or a `load:` block); or empty the
  destination for a full pass. A container that keeps no state between runs needs
  `RIVET_STATE_URL`. Not noticed under a `{date}` destination on a later day, nor after
  `cleanup_source` removed the staged files.
