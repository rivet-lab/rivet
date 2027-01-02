- **`rivet load` replaced a table that was not rivet's when the state database dropped its connection.**
  Behaviour change. A `load` that could read its config's types from the state and then failed to open the
  state again printed `state store unavailable ... loading without a ledger` and went on: a `mode: full`
  load overwrote a table it had no record of, an incremental one merged into it, exit 0. **Now** `rivet
  load` and `rivet compact` stop before the first write when the state cannot be opened, with exit 2 when
  trying again can help. A load whose workers all lose the state is told the same way, and no longer as an
  internal error with exit 6. **What to do:** nothing; run the command again when the state database answers.
