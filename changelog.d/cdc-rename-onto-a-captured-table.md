- **A rename that replaced a captured collection or table was delivered as if nothing had
  happened.** MongoDB `renameCollection` of another collection onto a captured one with
  `dropTarget: true`; on PostgreSQL and Oracle a
  captured table renamed away or dropped and another table renamed or created under its name.
  The run ended with exit 0. The destination kept the rows the replaced table held and never
  received the rows of the table now under the name (#1356). **Now** the run stops with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), naming the collection or table, and the checkpoint
  stays before the change. PostgreSQL records the relation each captured name resolves to (schema, table, oid, keyed by
  the configured name) in the checkpoint (`relations`) when `cdc.checkpoint:` is set, and
  compares it at every open; it also writes the same record into the WAL as a `rivet_relations`
  logical message of the slot (past a bounded run's bound, or when an unbounded run ends),
  and re-reads the catalog after every batch. Without
  `cdc.checkpoint:` the WAL record is the only one between runs, so a replacement after an
  unbounded run that was killed, on a standby (which cannot write a logical message), or under a
  role that may not call `pg_logical_emit_message` is seen only if a run reads while it happens:
  set `cdc.checkpoint:`. A `rivet cdc` run without `--table` captures every table and records none. Oracle records the
  `OBJECT_ID` of each captured table in the checkpoint (`objects`); a checkpoint from an
  earlier release has none and is given them on the next run, so a replacement made before
  that first run is not seen. On PostgreSQL the message also
  names the `pg_replication_slot_advance` that gets the slot past the record. SQL Server
  already stops: the capture instance follows the renamed table, so the next run is refused
  with `RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH` (exit 1). **What to do:** re-baseline the export as the
  message says. A rename between collections or tables the export does not capture is read as
  before.
  **Behaviour change:** a MongoDB `$out` or `mapReduce` that replaces a captured collection now
  stops the stream the same way; re-baseline after such a migration. Under `columns_from: grants`
  MongoDB's server-side filter now also passes a rename whose target is a captured collection.
- **MySQL: `cdc.on_table_rename: fail` stops at a rename that replaces a captured table.** A
  `RENAME TABLE` or `ALTER TABLE ... RENAME` that moves a captured table away or another table
  onto its name has no row events; without `columns_from: grants` it is read on, as before
  (`cdc.on_table_rename: continue`, the default). With `fail` the run stops with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), naming the table, and the checkpoint stays before the
  statement, except at a gh-ost or pt-online-schema-change cut-over (`_t_gho` or `_t_new` renamed
  onto `t` in the same statement that renames `t` away), which reads on: rivet trusts that such
  a table is a complete copy of `t` the tool kept in step, and a table that is not such a copy
  makes the destination silently diverge. A two-step gh-ost cut-over, a copy under another name
  or in another database, and `ALTER TABLE ... RENAME` stop. So does any statement with an
  executable comment (`/*! ... */`) that names a captured table: MySQL 8.4 runs
  `ALTER TABLE /*!080000 t */ RENAME TO t_old` with its six-digit version and rivet reads
  five, so it cannot tell what the comment renames (a mysqldump
  `/*!40000 ALTER TABLE t DISABLE KEYS */` on a captured table stops too, an over-stop).
  Without `fail` and without `columns_from: grants`, a six-digit comment on 8.4 hides a
  `TRUNCATE`, `DROP`, partition statement or statement-format write from the reader, as in
  0.34.1 (unchanged). The key is refused on other
  engines (`RIVET_CONFIG_CDC_SHAPE_INVALID`), which always stop. **Remove the key before
  rolling back:** earlier releases refuse an unknown `cdc` key at config load.
- **MySQL under `columns_from: grants`: an `ALTER TABLE ... ADD INDEX` on a captured table
  stopped the stream.** Every statement naming a captured table stopped it with
  `RIVET_SOURCE_CDC_UNDECODABLE` and needed a re-baseline. **Now** ADD INDEX, INSTANT ADD
  COLUMN and grant changes that keep the readable set no longer stop the stream: the run
  compares each named table with a catalog record (InnoDB table id and count of instant
  column changes, and each readable column's position, type, generation expression and
  instant-add mark) kept in the checkpoint (`tables`), and reads on when they match. It needs
  `PROCESS`, MySQL 8.0.29 or later and a checkpoint written by this release; rebuilds,
  type/ordinal/expression changes, renames and drops still stop, as does the gh-ost or pt-osc
  cut-over. An `ALTER TABLE` of a captured table that drops, changes or modifies a column, or
  carries any specification other than `ADD INDEX`, `KEY`, `UNIQUE`, `FULLTEXT` or `SPATIAL`,
  `ADD [COLUMN] name type`, `ALTER`, an index, key or constraint drop or rename, `ALGORITHM`,
  `LOCK`, `FORCE` or a lone `COMMENT [=] '...'`, or whose `ADD` holds a `FOREIGN` or
  `REFERENCES` word, stops at once: a column dropped and added again under its name
  (`ALGORITHM=INSTANT`, in one statement or two) keeps the table id, its position, type and
  grant, while every value it held becomes NULL; a foreign key with `ON DELETE CASCADE` added
  under `foreign_key_checks=0` keeps the table id, and the parent's later deletes then remove
  captured rows with no row event. `ADD CONSTRAINT`, `ADD PRIMARY KEY`, `ADD CHECK`,
  `ADD PARTITION`, `ADD (...)` and a table option after `COMMENT` with no comma stop at once
  too. On a table whose readable
  columns include one that was itself added instantly, any later instant column change stops
  too (an over-stop). **What to do:** nothing to keep the earlier behaviour. To read on past benign DDL,
  `GRANT PROCESS ON *.* TO` the replication account (it can then read other sessions'
  statement text in the process list, which may hold hidden values: an opt-in trade-off). A
  checkpoint from an earlier release gets the record on the first run that reads the binlog
  through its open and saves a position. Only these statements wait for the compare: an
  `ALTER TABLE` whose every specification is in the list above, `CREATE` or `DROP INDEX`,
  `GRANT`, `REVOKE`, `CREATE`, `ALTER` or `DROP USER`, `CREATE` or `DROP ROLE`, and `ANALYZE`
  or `OPTIMIZE TABLE`, told by their leading words and holding no executable comment
  (`/*! ... */`). Every other statement that names a captured table stops at once with
  `RIVET_SOURCE_CDC_UNDECODABLE`, as in 0.34.0: a statement-format write the reader cannot
  place (a multi-table `UPDATE` or `DELETE`, `WITH ... UPDATE` or `DELETE`, an `INSERT` or
  `REPLACE ... SELECT` into a view of the table, a write inside `/*!080000 ... */` on 8.4)
  changes rows without a row event and leaves the catalog unchanged, so it must not wait.
  A statement with any byte above 0x7F also stops at once unless its client character set is
  utf8mb3, utf8mb4 or ascii: rivet does not decode other character sets. Under `SET NAMES gbk`
  (also sjis, cp932, big5, gb18030, euckr) a second byte `\` can hide an
  `ADD CONSTRAINT ... FOREIGN KEY ... ON DELETE CASCADE` inside what rivet reads as a string,
  and under `SET NAMES latin1` (also latin2, latin5, latin7, cp1250, armscii8, dec8, geostd8,
  greek, hebrew) the server reads 0xA0 as a space (0xFF in cp852, cp866, keybcs2), so
  `FOREIGN<0xA0>KEY` is two words to the server and one to rivet. Under utf8mb3 and utf8mb4
  every non-ASCII character, a Unicode space included, is part of a name on 8.0.46 and 8.4.13,
  to the server and to rivet, so an `ALTER TABLE` specification with such a character outside
  quotes stops at once. Under swe7 the ASCII bytes `[ ] ^ { } ~` are letters (no other client
  character set reads ASCII punctuation as a letter), so an all-ASCII statement under swe7, or
  with no or an unknown character set in the event, stops at once too. An all-ASCII statement
  in any other character set, and a non-ASCII one in utf8mb4, utf8mb3 or ascii, waits as above.
  A `RENAME INDEX` or `KEY` waits only when it is exactly `RENAME INDEX|KEY <name> TO <name>`
  with plain ASCII or quoted names. Under `cdc.on_table_rename: fail` an `ALTER`, or any
  statement holding the letters `rename`, that names a captured table stops when it has a byte
  above 0x7F in another character set, or is all-ASCII under swe7 or no or an unknown
  character set; and an `ALTER TABLE` of a captured table stops at a `RENAME INDEX`, `KEY` or
  `COLUMN` that is not exactly `RENAME INDEX|KEY|COLUMN <name> TO <name>`. So
  `ALTER TABLE t RENAME INDEX<U+00A0>x`, which renames `t` to `index x`, and
  `SET NAMES swe7; ALTER TABLE t RENAME KEY[x`, which renames it to `key[x`, both stop. Without the policy the reader of `TRUNCATE`, `DROP`,
  partition statements and statement-format writes keeps the high-byte blind spot of 0.34.1
  (`TRUNCATE<0xA0>TABLE orders` under latin1 is not read as a `TRUNCATE`): existing behaviour,
  unchanged.
  Not seen, as in 0.34.0: a `DELETE` or `UPDATE` of an uncaptured parent that cascades into a
  captured table through a foreign key that existed before the record logs no statement
  naming the captured table. Not seen either, as in 0.34.1: a statement-format write to a
  table that is not captured, whose trigger or stored function writes the captured table,
  does not name it and reads on. A DDL statement inside a stored routine is logged with the
  session's character set but was parsed in the routine's creation character set; the
  `CREATE PROCEDURE` that holds it names the table and stops at once under the policy.
