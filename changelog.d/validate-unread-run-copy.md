- **`rivet validate` said `PASSED` when it could not read the manifest of an earlier run.** Behaviour change. Every run
  leaves its own `manifest-<run_id>.json` beside `manifest.json`. When the store did not return one (no read access, an
  outage), `rivet validate` left it out: for an incremental export whose last run had no new rows it checked no part at
  all, printed `PASSED` and exited 0, even with a part of the earlier run gone. **Now** it prints `FAILED`, names the copy
  (`RIVET_VERIFY_MANIFEST_READ_ERROR`) and stops with `RIVET_VALIDATE_UNVERIFIED` (exit 1), as it already did for a CDC
  export. A `run --validate` that delivered rows fails the same way (`validated: FAIL`, no `_SUCCESS`, exit 1, or 2 when the
  store may answer on a retry) and keeps its cursor, so the next run delivers those rows again. **What to do:** give the
  key read access to the whole prefix, use `rivet validate --depth light`, which reads `manifest.json` and `_SUCCESS`
  only, or run without `--validate`.
