- **`run --validate` printed `validated: pass` and exited 0 on a prefix `rivet validate` fails (behaviour change).**
  A `_SUCCESS` marker with no `manifest.json`, or a manifest or marker that could not be read back, left the run's
  verdict as passed because no manifest had been parsed. **Now** such a run prints `validated: FAIL`, records
  `validated = 0`, and exits as `rivet validate` does on that prefix: `RIVET_VALIDATE_FAILED` (exit 3) for the marker
  without its manifest, `RIVET_VALIDATE_UNVERIFIED` (exit 1) when the manifest or marker could not be read, or the
  destination could not be opened for the check. A prefix with neither file is unchanged. The failure message no longer
  says the manifest is written. **What to do:** nothing for a run that passes; on a new failure run `rivet validate`
  and follow its code (restore read access to the destination, or restore `manifest.json` from the
  run's own copy, `manifest-<run_id>.json`, beside it). `validated = 1` recorded by an earlier release is not re-graded; re-check such a prefix with `rivet validate`.
- **`run --validate` now fails a run that wrote no part over a damaged prefix (behaviour change).** An incremental run
  with nothing new exited 0 with no verdict while `rivet validate` failed the same prefix: a part removed or renamed
  after delivery, a `_SUCCESS` without its manifest, an unreadable manifest. **Now** a finished run that wrote no part
  prints `validated: FAIL`, records `validated = 0` and exits as above; where the prefix passes or holds nothing it
  records no verdict, and an empty source still exits 0. With `skip_empty: false` (the default) the run writes its own
  manifest before the check, so a missing or unreadable `manifest.json` alone is repaired by that write and the run
  exits 0. A scheduled job with nothing new keeps exiting 3 (1 when the prefix could not be read) until the prefix is
  fixed. A run that writes rows exits 0 and brings back no lost part: with `skip_empty: false` the next run with nothing
  new fails again, with `skip_empty: true` later runs and `rivet validate` pass although an earlier run's part is still
  missing. A scheduled incremental job whose consumer moves or deletes
  delivered parts and leaves the manifests will exit 3 on every run (`RIVET_VERIFY_PART_MISSING`), as `rivet validate`
  already did. **What to do:** put the parts back; or, if they are consumed for good, remove them together with
  `manifest.json`, every `manifest-<run_id>.json` and `_SUCCESS` (what `load.cleanup_source: true` does), after which
  `run --validate` passes again. With `skip_empty: true`, `rivet validate` then reports the recorded delivery as absent
  (`RIVET_VERIFY_DELIVERY_ABSENT`).
- **A parallel chunked run that wrote no part no longer records `validated: pass` (behaviour change).** It printed
  `validated: pass` and recorded `validated = 1` with no file to check; like every other runner it now records no
  verdict. `validated = 1` rows already stored are left as they are.
- **Fix**: a `skip_empty: true` run with nothing new whose `--validate` fails over the prefix (a part lost, `_SUCCESS` without a manifest, an unreadable manifest) now removes the prefix's `_SUCCESS`, as a run that writes rows already did, so a sensor polling the marker no longer reads a prefix that failed verification as complete. A temporary read error on an object store while checking such a run's prefix exits 1 (`RIVET_VALIDATE_UNVERIFIED`) and withdraws the marker the same way.
