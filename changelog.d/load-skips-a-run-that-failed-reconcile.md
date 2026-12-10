- **Behaviour change: a run that does not pass `--reconcile` is not loaded.** Until now its manifest
  said `status: success`, so `rivet load` selected it and refused (`RIVET_LOAD_SOURCE_FILE_MISMATCH`);
  for a CDC first snapshot it did so on every load, the good run's included, and only
  `allow_source_drift: true` got past it. **Now** the run rewrites its manifest as `status: failed`,
  and it is treated like a run that failed during extraction: no load selects it, with or without
  `allow_source_drift`, and `rivet validate` does not pass it. The next good run loads with default
  settings. A `full` export whose newest run failed `--reconcile` loads the newest earlier run under
  the prefix that passed, and the load says nothing about the run it skipped; when no run passed, it
  says nothing has been loaded. A manifest that cannot be rewritten fails the run with a message
  saying `rivet load` still selects it. A run that fails only `--validate` keeps its `success`
  manifest. If you ran with `--reconcile` over a table that is being written and loaded the
  mismatched runs with `allow_source_drift: true`, run without `--reconcile` instead.
  **What to do:** for new runs, nothing. A manifest an earlier version wrote after a failed
  `--reconcile` is still `success` and the load still refuses it: in the manifest under the prefix
  whose `run_id` is the one the refusal names (`manifest-<run_id>.json`, and `manifest.json` if it
  carries the same `run_id`; a CDC snapshot's are under `snapshot/`), change `"status": "success"`
  to `"status": "failed"`, then load.
