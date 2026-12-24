- **Behaviour change: a run that could not write only `_SUCCESS` has delivered its data.** Until now such a
  run was handled as if it had delivered nothing: the incremental cursor stayed, and a CDC first snapshot was
  not recorded done, so the next run took the same rows again. Both runs' manifests said `success`, and `rivet
  load` counted the rows twice. **Now** the cursor moves, the snapshot is recorded done, the load spec is
  recorded, and the next run into that prefix writes the missing marker, a run that finds nothing new under
  `skip_empty: true` included. The run still exits non-zero, by the new code
  `RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN` (it was `RIVET_DEST_MANIFEST_NOT_WRITTEN`, or no code on a CDC
  stream); its summary and notification still say failed, `rivet state` says success and keeps the reason.
  When `--validate` or `--reconcile` fails too, the exit is theirs. `rivet apply --pool --split` that cannot
  write the marker of the whole prefix now exits by that code; it used to warn and exit 0. `rivet repair
  --execute` no longer says then that the repaired parts are untracked, and running it again writes the
  marker. **What to do:** restore write access to the destination and run again.
