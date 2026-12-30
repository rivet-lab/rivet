- **Batch exports of Oracle and MongoDB had no check of the built values against the source.** PostgreSQL,
  MySQL and SQL Server compare every batch with a second read of the source cells before it is written; on
  Oracle and MongoDB a value changed while the batch was built would have been delivered at exit 0, and
  `run --validate`, `--reconcile` and `validate --depth full` would not have seen it. No such change is known
  to have happened. **Now** Oracle reads every cell a second time, by code of its own, and MongoDB compares
  the texts with the built columns; a difference stops the run with `RIVET_INTERNAL_VALUE_CONVERTER`, exit 6.
  A nanosecond `timestamp_ns` column is still outside the check, as on the other engines. An Oracle batch
  export takes longer for it, 4.1 s instead of 3.2 s for a million rows of a local server; MongoDB takes
  the same time as before. **What to do:** nothing.
- **New `source.mongo.verify_json`, off by default, reads every MongoDB document back from its JSON text.**
  The always-on check starts from the finished text; with `verify_json: true` rivet also reads each text
  back and compares it with the document, in batch and in `mode: cdc`, and stops the run on a difference,
  naming the `_id` and the field. A million small documents of a local server take 11.8 s
  instead of 6.6 s with it. **What to do:** set it where the time is worth the check.
