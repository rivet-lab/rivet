- **Behaviour change: a run that does not pass `--reconcile` is a failed run everywhere.** Until now it
  exited 3 (or 1 when the count could not be taken) but was recorded a success: `_SUCCESS` was
  written, the manifest, `rivet state` and notifications said `success`, and `rivet load` took the run and
  refused (`RIVET_LOAD_SOURCE_FILE_MISMATCH`). **Now** it is recorded failed, leaves no `_SUCCESS`, and
  `rivet load` keeps to the runs that passed. `rivet repair --execute` that brings the rows to the
  count the run failed on makes its manifest a success that `rivet load` reads; `rivet state` keeps the failure. **What to do:** nothing for new runs. If you loaded such
  runs with `allow_source_drift: true`, run without `--reconcile`: the option now reaches only manifests that
  earlier versions wrote. A manifest an earlier version wrote after a
  failed `--reconcile` still says `success`: run the export again.
- **Behaviour change: `--reconcile` no longer counts the snapshot of a CDC export.** The count was
  taken after the snapshot was read, so on a table that is being written the first run failed (exit 3), and
  the next was refused (exit 5). **Now** the run warns that nothing is counted there and goes on to the change
  stream, which delivers the rows written meanwhile. **What to do:** nothing; to check the
  captured parts use `rivet validate`.
