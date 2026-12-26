- **`rivet check`, `rivet doctor` and `rivet plan` said good over stored progress that `rivet run` then refused.**
  They were a state database the run cannot write, a stored cursor past the last value the destination's manifest
  names, a cursor of another key under `keyset_incremental`, an interrupted chunked run whose settings changed or
  whose stored windows are broken, an interrupted sequential run under `parallel:`, and a prefix that holds the
  manifest of the other kind of export, batch or CDC. A stored cursor of another type ended with
  `RIVET_SOURCE_QUERY_FAILED` and exit 1 there, where `run` names the cursor. **Now** the four commands give one
  answer, one error code and one exit code; nothing is written by the first three. **What to do:** nothing; a CI
  job that passed over such a state now fails at `check`, and the error names the command that repairs it.
- **A destination that names `{partition}` without `partition_by:` passed `check`, `doctor` and `plan`.** **Now**
  they refuse it with `RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED`, as `run` does. **What to do:** add
  `partition_by:` or remove the token.
