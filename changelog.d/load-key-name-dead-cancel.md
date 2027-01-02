- **A wider `load.pk` on a change stream left old versions of rows in the table.** After
  `pk: [id]` was changed to `pk: [id, code]` by hand, an UPDATE of `code` that had been read by
  the old key left both versions in the table, and the load exited 0. Seen with Snowflake in both
  layouts and with ClickHouse when all the runs waited for one load; BigQuery shares the code.
  **Now** each run records the key it was read by, and `rivet load` and `rivet compact` stop with
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) and write nothing when `load.pk` names a column the
  rows were not read by. A narrower key still loads. **What to do:** put the old key back, or
  deliver the table again; the message says how. Runs made by an older release carry no record and
  are loaded as before.
- **A Snowflake name written in another letter case was taken for another table.** After
  `schema: SC` became `schema: sc`, the load refused rivet's own table as not created by rivet,
  and two loads could write it at once. **Now** the load history and the table lease follow
  Snowflake's own rule for unquoted names. Nothing in the stored history is rewritten.
- **A load whose process died stayed `writing` in the history for good.** **Now** the next load
  or compact of that table records it as `failed`.
- **A BigQuery job or Snowflake statement that outlasted the four hour wait kept running.**
  **Now** rivet asks the warehouse to cancel it and says whether the cancellation took effect;
  a job that finished just before it counts as done. **What to do:** if the message says the job
  may still be running, check it in the warehouse before the next load.
