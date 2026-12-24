- **Behaviour change: a run that could not write only `_SUCCESS` has delivered its data.** Until now such a run was
  handled as if it had delivered nothing: the incremental cursor stayed, and a CDC first snapshot was
  not recorded done, so the next run took the same rows again. Both runs' manifests said `success`, and
  `rivet load` counted the rows twice. **Now** the cursor moves, the snapshot is recorded done and the next run
  writes the missing marker. The run still exits non-zero, by the new code
  `RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN` in place of `RIVET_DEST_MANIFEST_NOT_WRITTEN` (same exit code).
  `rivet apply --pool --split` that cannot write the marker of the whole prefix now exits by that code too;
  it used to warn and exit 0. **What to do:** restore write access to the destination and run again.
