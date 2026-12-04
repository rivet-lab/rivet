- **Behaviour change: a run that does not pass `--validate` no longer advances the incremental cursor.**
  Until now the cursor (incremental, `keyset_incremental`, MongoDB `source.mongo.resume`) was stored
  before the verdict, so a run that exited 3 or 1 on `--validate` was never read again: rows whose
  parts were lost or wrong stayed missing while later runs exited 0. **Now** the cursor stays where it
  was and the next run exports the same window again into new parts (at-least-once: parts the failed
  run left behind hold the same rows). An export whose `--validate` fails on every run re-delivers a
  growing window each time. After a held cursor the rerun reads the window again, so the warehouse raw
  `<table>__changes` log holds those keys twice; the current-state view dedups by primary key (observed on
  ClickHouse and BigQuery: 50 rows for 45 keys). **What to do:** fix what the verdict names. A cursor an earlier version already advanced past
  a failed run stays advanced: `rivet state reset --config <file> --export <name>` makes the next run
  export the whole table again (rows already delivered are delivered twice). A CDC table's initial
  snapshot is covered by the `_SUCCESS` entry.
