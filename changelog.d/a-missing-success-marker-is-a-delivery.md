- **Behaviour change: a run whose parts are named by its own manifest has delivered its data.** A run ends
  with three writes: its manifest copy `manifest-<run id>.json`, `manifest.json` and `_SUCCESS`. When one of
  them failed, the run was handled as if it had delivered nothing: the incremental cursor stayed, and a CDC
  first snapshot was not recorded done, so the next run took the same rows again. But a manifest that said
  `success` was already there, and `rivet load` counted the rows twice. **Now** the copy is written first and
  decides. If it cannot be written, no manifest names the rows and the next run takes them again, as before
  (`RIVET_DEST_MANIFEST_NOT_WRITTEN`). If only `manifest.json` or `_SUCCESS` cannot be written, the cursor
  moves, the snapshot is recorded done, the load spec is recorded, and the next run into that prefix writes
  what is missing, a run that finds nothing new under `skip_empty: true` included. That run still exits
  non-zero, by the new code `RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN` (it was `RIVET_DEST_MANIFEST_NOT_WRITTEN`,
  or no code on a CDC stream); its summary and notification still say failed, `rivet state` says success and
  keeps the reason. When `--validate` or `--reconcile` fails too, the exit is theirs. `rivet apply --pool
  --split` that cannot write the marker of the whole prefix now exits by that code; it used to warn and exit
  0. `rivet repair --execute` no longer says then that the repaired parts are untracked, and running it again
  writes the marker. **What to do:** restore write access to the destination and run again.
