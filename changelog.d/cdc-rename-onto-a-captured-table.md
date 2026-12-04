- **A rename that replaced a captured collection or table was delivered as if nothing had
  happened.** MongoDB `renameCollection` of another collection onto a captured one with
  `dropTarget: true`; on MySQL without `columns_from: grants` a `RENAME TABLE` or
  `ALTER TABLE ... RENAME` whose old or new name is a captured table; on PostgreSQL and Oracle a
  captured table renamed away or dropped and another table renamed or created under its name.
  The run ended with exit 0. The destination kept the rows the replaced table held and never
  received the rows of the table now under the name (#1356). **Now** the run stops with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), naming the collection or table, and the checkpoint
  stays before the change. PostgreSQL records the relation each captured name resolves to (schema, table, oid, keyed by
  the configured name) in the checkpoint (`relations`) when `cdc.checkpoint:` is set, and
  compares it at every open; it also writes the same record into the WAL as a `rivet_relations`
  logical message of the slot (past a bounded run's bound, or when an unbounded run ends while
  the catalog still agrees), and re-reads the catalog after every batch. Without
  `cdc.checkpoint:` the WAL record is the only one between runs, so a replacement after an
  unbounded run that was killed, on a standby (which cannot write a logical message), or under a
  role that may not call `pg_logical_emit_message` is seen only if a run reads while it happens:
  set `cdc.checkpoint:`. A `rivet cdc` run without `--table` captures every table and records none. Oracle records the
  `OBJECT_ID` of each captured table in the checkpoint (`objects`); a checkpoint from an
  earlier release has none and is given them on the next run, so a replacement made before
  that first run is not seen. On PostgreSQL a role that may not call
  `pg_logical_emit_message` writes no record (a warning says so), and a replacement between
  two runs is then seen only if it happens while a run reads. On PostgreSQL the message also
  names the `pg_replication_slot_advance` that gets the slot past the record. SQL Server
  already stops: the capture instance follows the renamed table, so the next run is refused
  with `RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH` (exit 1). **What to do:** re-baseline the export as the
  message says. A rename between collections or tables the export does not capture is read as
  before.
  **Behaviour change:** an online schema change tool's cut-over on MySQL (gh-ost,
  pt-online-schema-change: `RENAME TABLE t TO _t_old, _t_gho TO t`) and a MongoDB `$out` or
  `mapReduce` that replaces a captured collection now stop the stream the same way; re-baseline
  after such a migration. Under `columns_from: grants` MongoDB's server-side filter now also
  passes a rename whose target is a captured collection.
