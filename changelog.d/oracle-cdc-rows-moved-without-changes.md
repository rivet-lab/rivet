- **Oracle CDC passed over rows written by a direct-path insert.** `INSERT /*+ APPEND */`, a `MERGE` with that hint and
  `FORALL` with `APPEND_VALUES` are filed by LogMiner under a name of their own, which rivet did not read: the run exited 0
  and its checkpoint moved past them. **Now** they are delivered as inserts. **What to do:** if a captured table is loaded
  this way, re-baseline the stream.
- **Oracle CDC passed over DDL that moves rows without row changes.** After a `DROP PARTITION`, an `EXCHANGE PARTITION`, a
  `MOVE ... INCLUDING ROWS`, a `TRUNCATE ... CASCADE` of a parent, a `TRUNCATE CLUSTER`, or a captured table dropped and created again, the run
  exited 0 and the destination kept rows the source no longer had. **Now** the run stops with `RIVET_SOURCE_CDC_TRUNCATED`
  (exit 5), as after a `TRUNCATE`, and an operation LogMiner names that rivet does not know stops it with
  `RIVET_SOURCE_CDC_UNDECODABLE`.
