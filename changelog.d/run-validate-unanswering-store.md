- **`run --validate` said `validated: pass` when the store did not let it read the manifest back.** Behaviour change. When
  S3, GCS or Azure took the parts and then refused or dropped the read of `manifest.json` (a key that may write and not
  read, an outage), the run printed `validated: pass`, wrote `_SUCCESS` and exited 0, while `rivet validate` failed the same
  prefix. **Now** such a run prints `validated: FAIL`, writes no `_SUCCESS` and stops with `RIVET_VALIDATE_UNVERIFIED`
  (exit 1, or 2 when the store may answer on a retry), as `docs/reference/cli.md` already said. Like every run that does not
  pass `--validate`, it leaves the incremental cursor where it was, so the next run delivers the same rows again. **What to
  do:** give the key read access to the destination, or run without `--validate`.
