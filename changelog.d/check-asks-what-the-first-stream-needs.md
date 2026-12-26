- **`rivet check` and `rivet doctor` passed a PostgreSQL change stream that its first `rivet run` refused.** Behaviour
  change. The first run creates the replication slot and its publication, and only then learned that it may not: the table
  has no primary key and no replica identity (or a deferrable key, or `REPLICA IDENTITY NOTHING`), the publication named by
  `cdc.publication` lacks the table or an operation, or the account may not publish the table or read a slot. **Now**
  `check` and `doctor` ask the same questions, read only, and stop with the same `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1),
  also for a table added later to a stream. A `run` whose account lacks `REPLICATION` stops with that code too; it had
  none. **What to do:** nothing for a stream that already runs; for a new one follow the statement in the message.
