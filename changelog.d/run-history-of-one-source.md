- **A run history belongs to one source, not to every config that uses the same export name.** Two configs that
  read two databases, share one state and name an export alike saw each other's runs. `rivet validate` reported a
  lost delivery (`RIVET_VERIFY_DELIVERY_ABSENT`, exit 3) for a database that never delivered to that prefix;
  `rivet check` and `rivet plan` estimated rows, and `apply --pool` durations, from the other table; a refused
  first CDC run kept its replication slot and checkpoint because the other database had delivered; `metrics`,
  `state files` and `journal` listed both. **Now** each of them reads the runs of the source the config names. A
  run whose source an older release did not record still counts for every source, and a state with runs of one
  source answers as before. A host written another way, such as `localhost` for `127.0.0.1`, is another source,
  as it already is for cursors: after the first run under the new name the older runs are no longer listed.
  **What to do:** nothing; the older runs stay in the state and are listed under the old host name.
