- **`run --validate` printed `validated: pass` and exited 0 on a prefix `rivet validate` fails (behaviour change).**
  A `_SUCCESS` marker with no `manifest.json`, or a manifest or marker that could not be read back, left the run's
  verdict as passed because no manifest had been parsed. **Now** such a run prints `validated: FAIL`, records
  `validated = 0`, and exits as `rivet validate` does on that prefix: `RIVET_VALIDATE_FAILED` (exit 3) for the marker
  without its manifest, `RIVET_VALIDATE_UNVERIFIED` (exit 1) when the manifest or marker could not be read, or the
  destination could not be opened for the check. A prefix with neither file is unchanged. The failure message no longer
  says the manifest is written. **What to do:** nothing for a run that passes; on a new failure run `rivet validate`
  and follow its code (restore read access to the destination, or restore `manifest.json` from the
  run's own copy, `manifest-<run_id>.json`, beside it). `validated = 1` recorded by an earlier release is not re-graded; re-check such a prefix with `rivet validate`.
