- **Under `{date}`, a run killed the day before was looked for in today's folder only.** A
  `mode: incremental` run killed after its file was written and recorded was delivered again the next
  day, so its rows stood twice with exit 0; a keyset run killed after its first page
  (`keyset_incremental: true`, MongoDB `resume: true`) was refused with
  RIVET_DEST_COMMITTED_PART_GONE every day until its state was reset. In 0.34.0 and 0.35.0. **Now** a
  new run removes what a dead run left in the folder that run wrote to, and a keyset run is finished
  in the folder it began in; the run after it writes to the folder of its own day. **What to do:**
  nothing.
- **`rivet state accept` moves the runs on record together with the progress**, so files lost from
  runs made under the server's or the export's earlier name are missed by `rivet validate` and read
  again by `run --resume` too. **What to do:** nothing. After a move accepted by an earlier release,
  the runs before it are not looked at.
