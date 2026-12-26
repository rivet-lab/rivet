- **`rivet check --strict` refused a MongoDB account that `rivet run --strict` delivered for.** Under
  `source.columns_from: grants` the type report of `check` read the base collection, which an account granted
  only a view may not read, so the check ended `RIVET_CLI_PREFLIGHT_FAILED` (exit 1) while the run read the view
  and exited 0. **Now** the report reads the view the run reads. An account that can also read the base
  collection is refused by both commands, as before. **What to do:** nothing.
