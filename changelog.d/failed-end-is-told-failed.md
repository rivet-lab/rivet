- **Behaviour change: a run that exits non-zero is told failed.** A run was reported before its last checks.
  When `--validate` failed, or the state database did not store the cursor or clear the resume point, the
  exit was 3 or 1 while the card, the run report and `--summary-output` said success (`failed_count: 0`) and
  the `failure` notification was not sent. With `--parallel-export-processes` such an export was counted a
  success too. **Now** the verdict comes first and all of them say failed, with the code of the exit.
  `rivet metrics` still counts the delivery as a success, because the data is there, and keeps the reason.
- **Behaviour change: a run refused before it began is recorded and notified.** A refused `--resume`, a
  second run beside a live one, a plan that does not build, or a state database that cannot be opened ended
  with an exit code and nothing else. **Now** the refusal is a failed row in `rivet metrics` with an empty
  mode (when the state can be written) and a `failure` notification; a run stopped before any export began
  sends one. A recorded refusal does not count as an unfinished run, so a refused `--resume` stays refused.
  **What to do:** nothing; a schedule whose runs overlap now sends a message for each refused run, so give it
  a longer interval, or `--no-notify` where the scheduler alerts by itself.
