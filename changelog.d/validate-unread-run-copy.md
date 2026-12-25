- **`rivet validate` said `PASSED` when it could not read the manifest of an earlier run.** Behaviour change. Every run
  leaves its own `manifest-<run_id>.json` beside `manifest.json`. When the store did not return one (no read access, an
  outage), `rivet validate` left it out: for an incremental export whose last run had no new rows it checked no part at
  all, printed `PASSED` and exited 0, even with a part of the earlier run gone. **Now** it prints `FAILED`, names the copy
  (`RIVET_VERIFY_MANIFEST_READ_ERROR`) and stops with `RIVET_VALIDATE_UNVERIFIED` (exit 1), as it already did for a CDC
  export. `run --validate` is unchanged: it judges the run it ends and does not fail over the copy of an earlier one.
  **What to do:** give the key read access to the whole prefix, or use `rivet validate --depth light`, which reads
  `manifest.json` and `_SUCCESS` only.
