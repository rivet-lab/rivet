- **`rivet check` said good over `RIVET_STATE_URL=sqlite:<new file>` while the file beside the config held the state,
  and `rivet run` then refused it.** `rivet doctor` printed the reason and failed with the general
  `RIVET_CLI_PREFLIGHT_FAILED`, exit 1. **Now** both end with `RIVET_STATE_URL_LEAVES_STATE_BEHIND`, exit 5, as `plan` and
  `run` do. **What to do:** copy the state to the new file as the message says, or unset `RIVET_STATE_URL`.
