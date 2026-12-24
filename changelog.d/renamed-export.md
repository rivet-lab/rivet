- **An export whose `name:` was edited read its whole table again.** Progress is stored under the
  export's name, so an `incremental`, `keyset_incremental` or MongoDB `resume` export found none
  under the new name, delivered every row once more beside the parts of the old name, and exited 0.
  **Now** the run, `rivet check` and `rivet plan` stop with `RIVET_STATE_EXPORT_RENAMED` (exit 5)
  when a name the config no longer declares holds a cursor for the same rows delivered to the same
  destination. **What to do:** `rivet state accept -c <config> --export <new name>` moves the
  progress; an export with `partition_by`, and a `query:` export that `rivet load` loads, need the
  old name back or a destination of their own. A rename made together with an edit of the query or
  the destination is not noticed.
