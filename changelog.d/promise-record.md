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
- **A run killed after its file was written, before the export was renamed and the move accepted,
  was delivered twice**: the next run looked for the dead run's file under the new name only. **Now**
  it finds it under the name that run began with. For `mode: incremental` and `keyset_incremental`
  exports that finished a run before the killed one. Where the killed run was the export's first, and
  for other modes, `state accept` has no progress to move and the dead run's file stays. **What to
  do:** after such a rename, remove that run's files by hand or start in an empty destination.
- **A cursor moved by hand or by `rivet state accept` is no longer passed over in silence.** Nobody
  can tell whether the runs before the move still have to be there, so `rivet validate`, `run
  --resume` and `rivet load` did not look at them. **Now** they print a WARN naming such a run when
  its file is gone; the exit code stays. **What to do:** when the destination has to hold those rows,
  do what the WARN says: empty the destination, `rivet state reset -c <config> --export <name>`, then
  `rivet run`.
