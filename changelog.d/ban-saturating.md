- **A number at its limit could be stopped there without a word.** Seven places kept such a number and went on.
  **Now** they say so: `tuning.lock_timeout_s` past 9223372036854775 is refused when the config is read
  (`RIVET_CONFIG_VALUE_OUT_OF_RANGE`), as `tuning.statement_timeout_s` already was, and so is
  `destination.oneshot_budget_mb` past 8796093022207 and a chunked export with `tuning.max_retries` 4294967295; a load into BigQuery or
  Snowflake whose table holds fewer rows after the append than before it stops with
  `RIVET_LOAD_COUNT_MISMATCH` and says that something else removed rows, where it used to count zero rows
  added; a source validation names a column that the source holds fewer non-NULL values of than the run wrote
  as NULL, where it used to pass; a MongoDB checkpoint whose `ord` has no next value is refused
  (`RIVET_SOURCE_CDC_CHECKPOINT_INVALID`), where two changes used to get one place. **What to do:** nothing.
- **A resumed chunked run could be tried again after it had written new parts.** When a resume set aside
  parts of the earlier run, rivet still counted them as adopted, so the guard against a second try that would
  write the same rows twice saw fewer new parts than there were. **Now** a part that is set aside leaves both
  counts. **What to do:** nothing.
- **`rivet init` sampled a key of almost the full bigint range over half of it.** The width of the range was
  cut at the largest 64-bit number. **Now** the density probe reads its windows from the first key to the
  last one. **What to do:** nothing.
