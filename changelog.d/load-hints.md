- **Three hints of `rivet load` could not be followed as written.** After a run that stopped, `load`
  said "run `rivet run` first" although that run stops again; it printed "not up to date" and "up to
  date" side by side; and it advised to rename a view, which some warehouses refuse and which leaves
  the view reading a table by its old name. **Now** it says that the stopped run's message names the
  way on, prints "nothing to load, no staged run is Success", and tells to drop such a view and then
  its change log. Exit codes and the `--summary-output` document are unchanged. **What to do:**
  nothing.
