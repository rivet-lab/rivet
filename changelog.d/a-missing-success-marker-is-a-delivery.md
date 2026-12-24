- **Behaviour change: a run whose parts a manifest names has delivered its data.** A run ends with three
  writes: `manifest.json`, its copy `manifest-<run id>.json` and `_SUCCESS`. When the second or the third
  failed, the run was handled as if it had delivered nothing: the incremental cursor stayed, and a CDC first
  snapshot was not recorded done, so the next run took the same rows again. But a manifest that said `success`
  was already there, and `rivet load` counted the rows twice. **Now** the cursor moves, the snapshot is
  recorded done, the load spec is recorded, and the next run of the export first writes what is missing, a run
  that finds nothing new under `skip_empty: true` included. If the copy still cannot be written, that next run
  stops before it reads anything. The failed run still exits non-zero, by the new code
  `RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN` (it was `RIVET_DEST_MANIFEST_NOT_WRITTEN`, or no code on a CDC
  stream); its summary and notification still say failed, `rivet state` says success and keeps the reason.
  When `--validate` or `--reconcile` fails too, the exit is theirs. When `manifest.json` itself cannot be
  written, nothing changes: the next run takes the rows again. `rivet apply --pool --split` that cannot write
  the marker of the whole prefix now exits by that code; it used to warn and exit 0. `rivet repair --execute`
  no longer says then that the repaired parts are untracked, and running it again writes the marker. **What to
  do:** restore write access to the destination and run again.
