- **MongoDB `parallel: N` could not continue a run.** `source.mongo.resume: true` with `parallel: N` was
  refused by the config check, so an export that continues past its last `_id` read on one connection, and a
  parallel export that was interrupted read the whole collection again. **Now** the two work together: a run
  splits only the new documents over the workers, records every finished range, and after a crash the next run
  adopts the finished ranges and reads the rest, each document once. A plain `parallel: N` export also records
  how far it read, as `parallel: 1` already did, so `resume: true` added later continues instead of reading
  the collection again. **What to do:** nothing; to use it, set both. A run interrupted at `parallel: 1` is
  finished at `parallel: 1` before `parallel` goes up (`RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED`).
- **A MongoDB run opens one driver client.** Each worker opened its own client with its own pool and monitoring
  connections: `parallel: 4` made 21 connections. **Now** one process shares one client per connection URL, and
  a run opens `parallel` connections and two more: 6. `maxPoolSize` in the URL therefore caps the whole process
  and no longer each worker; without it the driver's cap of 10 is not applied. **What to do:** if the URL sets
  `maxPoolSize` below `parallel`, raise it, or the workers wait for each other.
- **Behaviour change: parts of a parallel MongoDB run are named as on the SQL engines.** The name is
  `<export>_<run id stamp>_pk_w<range>_<page>.<fmt>`; it was
  `<export>_<ms-timestamp>_<pid>_<nonce>_w<worker>_keyset<page>.<fmt>`. **What to do:** nothing unless a script
  matches the old names; read the parts `manifest.json` lists.
