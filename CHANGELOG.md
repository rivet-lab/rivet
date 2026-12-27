# Changelog

## Unreleased

- **An Oracle CDC run asks the source's dictionary for less.** Builds after 0.34.0 list, up to three times per run, which rights to mine the redo log the login holds, and that list reads more of the dictionary than all the other questions of an idle run. **Now** the server is asked to compile a block that names what the capture mines with, which it does only for a login that holds every right; the rights are listed only when one is missing, to name it. The read of a table's keys also starts from the table instead of from all constraints of the database. The same logins are refused, with the same message.

- **A PostgreSQL CDC run over many tables asks the source's catalog for less.** Builds after 0.34.0 looked each captured table's name up in the catalog six times per run (0.34.0: once), and two checks read the list of all tables of the database once per connection, so a run over 20 tables read about 1.7 times the catalog rows 0.34.0 read, and more still in a database with many other tables. **Now** each of the run's looks at the catalog resolves all its names in one statement, and those checks read the captured tables only. The same tables are captured or refused, with one exception: a schema named like `pgatemp1` is no longer taken for a temporary one, so its tables can be captured.

- **An Oracle export survives a signal that arrives while it waits for rows.** A process stopped and continued (`SIGSTOP` and `SIGCONT`, Ctrl-Z and `fg`) had its socket read broken off, and the run ended with `oracle: stream operation failed: Interrupted system call (os error 4)`, exit 1, without the rows of that read. **Now** the read goes on where it was and delivers every row once, also in an export that has already written files. Oracle only; exports from the other engines and CDC runs were not affected.

- **An Oracle CDC run over many tables starts sooner and asks the source's dictionary for less.** Every run asks the dictionary about each captured table, and each question carried the table's name in its text, so the server parsed every one anew: an idle run over 20 tables took about 20 seconds in 0.34.0 on a server whose statement cache does not keep them. **Now** the name is a bind value and the server parses one statement for all tables, 6 to 10 seconds on the same server. A run over one table on such a server is 1 to 4 seconds slower than in 0.34.0, because it also asks which parent tables a cascading TRUNCATE could reach it from; on a server that keeps the statements both take 0.3 seconds. **What to do:** nothing.

- **A quiet MySQL or MongoDB source is no longer refused as a log gap when nothing was lost.** A CDC run kept its checkpoint at the last change it had read, so on MySQL binlogs with no row change, and on MongoDB writes to other databases only, left it behind; once the server dropped that older log the next run stopped with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) and asked for a re-baseline. **Now** a bounded run (`until_current: true`, the default) that read the log to its end moves the checkpoint there: on MySQL when the log has moved to a newer binlog, on MongoDB on every run. SQL Server and Oracle already did. A gap is still refused when the log dropped had not been read by a run, whether it held a change or not, because rivet cannot know: keep the retention above the run cadence. On MySQL such a checkpoint records when its binlog was started (`file_started`) and is refused with `RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT` when a `RESET MASTER` put another file under that name. **Upgrade:** old checkpoints resume as before, and 0.34.0 reads the new ones.

- **A PostgreSQL CDC run no longer leaves its slot short of the last transaction it read.** When a run read a change, then a logical message (every CDC run of the same database writes one), then a transaction with no row for the export, its slot and checkpoint stopped at the message, and the server kept that WAL until the next run. **Now** both stop at the last transaction read. No row was lost or repeated before, and the rows delivered are the same.

## 0.34.0 — 2026-12-07

- **A PostgreSQL CDC session open reads the catalog rows of the captured tables' column types, once, and its cost no longer grows with the other tables of the database.** Behaviour change (small). Before, each reader open read `pg_type` three times (domains, built-in array types, whether a user type takes a built-in name); one `rivet run` of a `mode: cdc` export opens twice, so the tuples the source returned per run rose over v0.33.0. **Now** one statement, joined to the captured relations, returns the domain and array types their columns use (and the base and element types those reach), so the cost depends on the captured tables only. **Upgrade:** no state, checkpoint or table written before is touched, and a stream resumes where it stopped. **Differences you can see:** a user type named like a built-in type (`text`, `regclass`, `int2`, `inet` and so on) first on the search path no longer stops a CDC open or a batch export and no longer drops a batch table's primary key (every catalog statement now names `pg_catalog`); a column added after the open with a domain or array type is read the first time its label appears and is delivered as the catalog holds it now, so an array of a composite type created after the open arrives as the server's text, as a batch export delivers it; the values of a table the export does not capture are no longer type-checked; the throwaway session that fixes the stream's start position names no table and reads no type at all. A change written while its column was a domain and read after `ALTER COLUMN ... TYPE <base>` (a `bytea`, `boolean`, `timestamp`, `date`, `uuid` or integer domain) is decoded through the domain's base exactly as before: a label the captured columns no longer carry is asked of the catalog by name, once, and a label the catalog does not hold keeps the decoding it had; a one-dimensional `inet[]` change read after its column became `text[]` is delivered as the list of its texts, where it stopped the run before with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5). **Behaviour change, some values become a refusal (the owner decision of 2026-12-06 keeps it, and it may still be changed):** a change is written with the NAME of its column's type and nothing else, so a value written under a type that no catalog type bears under that name now (dropped, renamed, or moved to another schema after the write) cannot be read from the log alone. When its column now holds a type delivered as text (`text`, `varchar`, an enum, a composite, a range, a text domain, any type the server prints as its text), the value is delivered as the server's text, exactly as v0.33.0 delivered it: a dropped or renamed enum, a renamed composite, a dropped custom range, a dropped text domain and a dropped domain over an array of a domain are unchanged. A list written under an unresolved label (`mood[]` after `mood` was renamed or dropped) whose column now holds a list of text elements (`mood[]` under another name, `text[]`, `varchar[]`) is delivered element by element as v0.33.0 delivered it (`["a",null,"b"]`, NULL elements kept). An array written under an unresolved label whose column now holds an array the server prints as text (`d_t[]` over a text, varchar, integer or bytea domain after the domain was renamed, or a citext domain array moved to `citext[]`) is delivered as the server's array literal (`{a,NULL,b}`, `{ab,NULL,"c,d"}`, `{1,NULL,2}`, and `{"\\x0102ff",NULL,"\\x","\\x5c22"}` for a renamed bytea domain array, equal to what psql prints), where it stopped the run in the build before this fix and on main. When its column now holds any other type, the cell stops the run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5), naming the table, the column and the label, when the sink routes the row. **The exact cases that refuse where v0.33.0 delivered (each run on PG14, PG16 and PG18):** (1) a `bytea` domain dropped, renamed or moved to another schema after the write, and an array of a `bytea` domain whose column was retyped to `bytea[]` with the domain dropped (v0.33.0 delivered the eight or more ASCII bytes of its text, `\\x0102ff` for the bytes 01 02 ff, which is wrong data; a renamed `bytea` domain array is not in this list, it is delivered as the server's text above); (2) an integer, `float8` or `uuid` domain renamed or dropped after the write, which v0.33.0 delivered only because the sink parses text into the column type; (2b) an array of a `uuid` domain whose column was retyped to `uuid[]` with the domain dropped, which v0.33.0 delivered as the `UUID[]` the column holds; (3) under `REPLICA IDENTITY FULL`, an UPDATE or DELETE whose old-key image carries an integer domain value under such a label (the old key is read the same way; an enum under a text column is delivered); A list under an unresolved label whose column now holds a non-text list (a dropped `d_int[]` domain over an `int[]` column) stopped the run on v0.33.0 too, and still does. **Known gap, closing in 0.34.1 (#1410):** a renamed domain over `text[]` (`CREATE DOMAIN d AS text[]`, then `ALTER DOMAIN d RENAME TO d2`) still refuses although its column is a list of text and its snapshot delivers `VARCHAR[]`; v0.33.0 and main refuse it too. **A refused table stops the whole export run:** the other tables of the same export get nothing until the remedy below is done, where v0.33.0 delivered them; the exit is 5 on every run. A NULL under such a label is delivered, and rows under any label the catalog does bear are untouched. Delivery of these values by the column's type is tracked separately (#1405). The refusal names its own remedy, and the remedy works from the refused state. A PostgreSQL stream resumes from its slot, not from a checkpoint file, so deleting the checkpoint changes nothing and a re-baseline that keeps the slot reads the same log from the same position and refuses again. The order is: first drop the stream's slot (`SELECT pg_drop_replication_slot('<slot>')` on the source), then move every file out of the export's destination, delete the export's `cdc_snapshot` rows, truncate its `<table>__changes` table if a warehouse load consumes the stream, give the export `cdc.initial: snapshot`, and re-run. If a re-baseline already ran before the slot was dropped, it wrote a snapshot into the destination and `cdc_snapshot` rows and then refused, and dropping the slot now ends in `RIVET_SOURCE_CDC_LOG_GAP` with empty tables: move those files out and delete those rows again, then re-run. The new snapshot reads the table as it is now, under the column's current type, and the rows arrive as their real bytes (both orders verified from the refused state on PG14, PG16 and PG18, rows read back equal to the source). A domain dropped and recreated under the same name as another type cannot be told from the new type by name and is read as the new type. A domain renamed or moved while a session is open is read by both names: a change already in that session's open read decodes by the name it was written under, and one written under the new name decodes by it. A change written under the old name that a session first meets after the rename is refused as above, because the log keeps only the old name. A column retyped from an array of a domain, composite, range or inet type to another array type (`d_bin[]` to `bytea[]`, `inet[]` to `text[]`) is delivered as the list the column holds now, where the build before this fix delivered the array literal as text bytes for `bytea[]` and main stopped the run; a column retyped from such an array to `text`, or to another array type the batch export delivers as the server's text (`cidr[]`, `macaddr8[]`, an array of another domain), is delivered as the server's text literal, as on main. **Upgrade:** nothing written before is rewritten; the refusal is raised on the next read of a change written under an unresolvable label, and the remedy above clears it.

- **SQL Server batch exports read the catalog hints once per relation on each connection, not once per chunk or keyset page.** Behaviour change in the statements rivet sends, none in the data. Since 0.34 every `export()` call (one per chunk, one per keyset page) sent three `sys.columns` reads (decimal precision and scale, `datetime2` / `datetimeoffset` scale, `time` scale) where 0.33.0 sent one: a 10-chunk export sent 87 statements against 59 in 0.33.0. **Now** the three reads run on the first export of a table over a connection and the answer is reused for the rest of the run (each parallel worker reads its own once); a lookup that failed is not remembered and is retried by the next chunk. The delivered types and values are unchanged. A column re-typed in the source while a run is open is read with the types the run started with. **What to do:** nothing.

- **`rivet check` reads the first row of an export with a `columns:` override once, on the connection its plan already holds.** Since the planner began running `check` (after 0.33.0) the override's first-row probe ran twice per overridden export, each time on a connection of its own: once while planning, once in the preflight. A PostgreSQL `check` of one overridden export now sends the probe once and opens two source connections (the plan's and the preflight's), where the build before this change sent it twice on four connections. The refusal is unchanged: an export the plan did not admit still meets the preflight's probe and the same coded stop (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` or `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, same exit), an export that shares its name with a `partition_by` child, or is itself a `partition_by` export, keeps the preflight's probe, a CDC export keeps its stream probe, and `rivet doctor` and `rivet run` plan on one connection with no second probe. No state, table or config written before the upgrade is read differently.

- **A stale documentation GIF failed the whole release gate.** Release tooling only; the product is unchanged. Before, `gifs: N GIF(s) are STALE` was a FAIL, so a CLI output change turned the full gate, the hosted half and the Nightly Gate red until the GIFs were re-rendered. **Now** a GIF whose `--help` surface moved since it was rendered, or that has no recorded surface, is a visible non-blocking line (`gifs: NON-BLOCKING — ...`, a DESIGN skip row, shown in the Nightly Gate table), and a tape that shows a command the binary rejects is still a FAIL. `release.py` refuses the tag while any GIF is stale and prints the commands that re-render and bless it. **What to do:** re-render before the gate run: run `python3 -m dev.pytools.render_gifs NAME...` then `python3 -m dev.release_oracle.gifs --bless NAME...` and merge the result; `python3 -m dev.release_oracle.gifs` reports the currency of every tape.

- **A MySQL CDC run under `columns_from: grants` shares one grants re-read across the privilege and DDL statements of a backlog that has writes to other tables between them.** After a privilege or DDL statement outside a transaction the run re-reads the grants as the run's account, one connection per re-read. Consecutive statements already shared one, but the re-read was also taken at the next `BEGIN`, table map, row event or commit it met, so each statement followed by a write to a table the export does not capture got its own (a nightly log of about 40 such statements opened 60 connections against 22). The re-read is now taken before the next row event of a captured table or at the end of the stream, and waits past the events that carry no row: writes to other tables, `Rows_query` (`binlog_rows_query_log_events`), user-variable, `INSERT_ID` and `RAND` events. The connection is opened at most once per privilege or DDL statement outside a transaction before and after; writes alone open none. Nothing is delivered under grants other than the ones read last: a captured row is still preceded by the re-read, and a changed readable column set still stops the run with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2). State and tables written before the upgrade are untouched; nothing to do.

- **Behaviour change: `run --validate` writes `_SUCCESS` only after the verification passes.** Until
  now the marker was written before the verdict and stayed after a failed one, so a CDC table whose
  initial snapshot failed `--validate` counted as snapshotted: later runs skipped it and exited 0, and
  a first run left that way was refused (`RIVET_SOURCE_CDC_LOG_GAP`,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`). **Now** a run that does not pass leaves no `_SUCCESS`, an
  earlier run's in the same prefix included, and the next run takes the snapshot again. A process that
  dies during the verification leaves none either, and a sensor polling `_SUCCESS` sees it only
  after the verification, which re-reads the parts. The failed run's parts and `success` manifests
  stay, and `rivet load` reads manifests, not `_SUCCESS`. A CDC export whose `--validate` fails on
  every run takes the snapshot every time and never reaches the change stream.
  A first CDC run that fails `--validate` this way keeps the anchor it created (the PostgreSQL slot, which holds WAL until a
  run succeeds or you drop it, or the checkpoint file), so a row deleted at the source before the retry is delivered as a delete.
  This gate is `--validate`'s alone: a `--reconcile` count mismatch is judged after `_SUCCESS` is
  written, so a CDC snapshot leg that fails it still leaves the marker, and a first run still releases
  its anchor; this change does not touch that path.
  **`--resume` after a failed `--validate`** is no longer refused as complete
  (`RIVET_DEST_ALREADY_COMPLETE` needs `_SUCCESS`). `--resume` acts only on a range-chunked export
  with `chunk_checkpoint: true`: that one has nothing to resume and stops
  (`RIVET_CLI_OPTION_UNSUPPORTED`, run without `--resume`). On any other export, a keyset one with
  `chunk_checkpoint: true` included (sequential or parallel), it has no effect (the run warns so):
  it runs as a plain run, beside the failed run's parts, and, without `--validate`, exits 0 and
  writes `_SUCCESS` with nothing verified, in a prefix that then holds both runs' parts and `success`
  manifests while `manifest.json` describes only the new run, as a plain re-run after a failed
  verdict already did.
  **What to do:** fix what the verdict names. A CDC table whose snapshot an earlier version left after
  a failed `--validate` stays as it is, and moving the snapshot's files out is not enough: 0.31.x and
  earlier exited 0 there and recorded the snapshot as done in the state DB, so the next run delivers
  only changes. For each such stream: "Re-baseline the stream in one run: delete the checkpoint file
  if there is one; move every file out of the export's destination (for a `tables:` export, every
  table's directory under it): the parts there still hold rows the source may no longer have, and each
  table's snapshot/_SUCCESS marker goes with them; delete the export's `cdc_snapshot` rows (one per
  table) from the state DB; give the export `cdc.initial: snapshot` if it has none; and if a warehouse
  load consumes this stream, truncate its `<table>__changes` table before the next load. That run
  anchors FIRST and re-reads every table after, so nothing falls between the two. A separate
  `mode: full` export does not re-baseline the stream." The rows are
  `DELETE FROM cdc_snapshot WHERE export_name = '<export>';` in the state DB (`.rivet_state.db` beside
  the config, unless `RIVET_STATE_URL` names another).
- **`RIVET_SOURCE_CDC_LOG_GAP` no longer says a prior run completed the snapshot.** For a missing
  PostgreSQL slot the refusal says the export's snapshot is on record.

- **Known limitation, and a clearer `RIVET_VERIFY_CONTENT_UNMET`: under `verify: content` on GCS or Azure, a part too large to
  upload in one request cannot be verified.** Such a part streams, the store lists no MD5 for it, and `rivet run --validate` /
  `rivet validate` exit 3; an incremental cursor now advances only on a passing `--validate`, so each next run exports the
  same window again. It is not refused up front. **What to do:** raise `destination.oneshot_budget_mb` (default 64) above the size of the
  parts uploading at once, or lower `max_file_size`, and run the export again; or set `verify: size`. The message now says this
  instead of suggesting `max_file_size` alone.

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

- **Behaviour change: `verify: content` on a local or S3 destination is now refused before the work instead of failing after it.**
  Neither listing carries a part MD5, so validating the parts of such an export could never pass.
  Changed stops, all with `RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE` and exit 1: `rivet run
  --validate` / `--reconcile` stops before anything is extracted (and before a CDC stream with a
  pending first snapshot anchors); it used to extract, write the parts and exit 3. `rivet validate`
  (`--depth sample` or `full`) stops before verifying any export of the config selected; it used to
  exit 3. Two cases that used to pass are refused too: `run --validate` over an export that delivered
  no part, and `rivet validate` over a prefix nothing was ever delivered to. `rivet check` now warns
  about such an export. A run without `--validate` / `--reconcile`, `--resume`, `rivet validate
  --depth light` and GCS / Azure / stdout destinations are unchanged. **What to do:** set `verify:
  size` on the export, or drop `--validate` / `--reconcile`; `rivet validate --export <name>`
  validates the other exports of the config.

- **The MongoDB CDC capture line now says what an update of a deleted document delivers (message fix, no change to delivered data; refs #913).** Through the previous release the line printed at every run and by `rivet doctor` on MongoDB 6.0+ said rivet "refuses that event rather than writing NULL". It never did: an update whose document was deleted before the change stream looked it up is written as an update row with a NULL `document`, and the delete event that follows it supersedes that row. **Now** the line on every server version says so, and says the supersession holds only when that delete lands in the same run: a delete in a later run leaves `(_id, NULL)` as current state until the next run, and a drop or rename of a captured collection after the update produces no delete and the run stops with `RIVET_SOURCE_CDC_TRUNCATED`. A rename that moves another collection onto a captured name with `dropTarget: true` is not detected: the run exits 0 with the destination out of step with the source (see #1356). The tier hint on MongoDB below 6.0, carried in `rivet doctor --json` (the text line shows only the tier, since that check passes), now asks only for DELETE pre-images: update documents are current-state lookups on every version, and rivet does not open the stream with point-in-time post-images. State and tables written before the upgrade are untouched and nothing changes in what a run delivers. **What to do:** nothing; a consumer that reads the change log as events reads a NULL `document` on an update row as "the document was gone when it was read", and one that reconstructs current state by keeping the last row per `_id` by `__pos` already gets the delete.

- **A `columns: {c: json}` override over a value that is not JSON now stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) instead of writing it (behaviour change).** The override only retagged the column as `arrow.json`; a `VARCHAR` such as `abc` on PostgreSQL, MySQL, SQL Server or Oracle, or a PostgreSQL `jsonpath`, `numrange`, `tstzrange` or multirange whose text is not JSON, was delivered unvalidated with exit 0, DuckDB then could not open the file, and `validate --depth full` also passed. A run, batch or CDC, now reads every non-null value of such a column as one RFC 8259 JSON document (nesting depth and number range are not limited) and stops at the first value that is not one; a full or incremental run stops before any write, a chunked run (`chunk_column`) keeps the parts of its earlier chunks, without `_SUCCESS`; the message names the column and never prints the value. A MySQL `BLOB` or `GEOMETRY` under `json` stays refused by type with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1). A native `json`, `jsonb` or `JSON` column without an override is delivered as before; declared `json`, a PostgreSQL value holding a lone surrogate escape (`"\ud800"`, accepted by PostgreSQL, stricter than RFC 8259 in serde) is now refused with exit 5, and undeclared it is delivered but DuckDB cannot read it. **Remedy:** declare the column `text` (`columns: {c: text}`) and rivet delivers the server's own text of it; a run that was exit 0 before the upgrade and writes a column no reader can open is now refused at its first such value, its earlier parts stay as written, and after the declaration is changed an incremental run continues from the same state, while a chunked `--resume` of the refused run gives `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5). The incremental continuation, the chunked `--resume` refusal and the parts kept without `_SUCCESS` are documented behaviour, not covered by a test cell (`tests/live/live_json_override_text.rs` covers the MySQL remedy only). `rivet check` reads the first row through the wire-mismatch probe but does not run the JSON validator, so it still exits 0 for such a declaration; the refusal is at run.

- **`rivet validate --depth source` reads a delivery back against the source.** New opt-in depth; the default `full` is unchanged and still grades the files alone. For a SQL source's `mode: full` Parquet export it asks the source server for the row count and each column's non-NULL count over the export's query, up to 100 counts in one statement, and compares them with the delivered parts, after the cells the run recorded as written NULL; a disagreement is `RIVET_VERIFY_SOURCE_READBACK` (exit 3). An export the read-back did not cover (other modes, `partition_by` — also one partition directory named by `--prefix` —, CSV, MongoDB, or no passing delivery to read) gets a `RIVET_VERIFY_SOURCE_READBACK_NOT_AVAILABLE` failure naming why, and the run exits `RIVET_VALIDATE_UNVERIFIED`. A `stdout` destination keeps nothing to read back: the export is listed under errors and the run exits `RIVET_VALIDATE_UNVERIFIED`. So is a `partition_by` export whose query returns no rows: it expands to no partition, whatever its destination still holds, so an empty partitioned source exits `RIVET_VALIDATE_UNVERIFIED` at `source` depth until rows arrive, unlike an unpartitioned export (other depths print `no partition to validate` or skip it, unchanged). `--depth source` never exits 0 over an export it did not read back. Behaviour change at every depth and in `run --validate`: a warning (`RIVET_VERIFY_UNTRACKED_OBJECT`, `RIVET_VERIFY_VALUE_CHECK_NOT_AVAILABLE`, `RIVET_VERIFY_CELLS_WRITTEN_AS_NULL`) no longer counts as a failed check, so a verdict that could not be verified and also carries a warning exits 1, not 3. The columns rivet appends (`meta_columns`) are not counted at the source, and a re-run split export is read back from its latest generation only. Columns a server will not `COUNT` (SQL Server `ntext`/`text`/`image`, Oracle `CLOB`/`NCLOB`/`BLOB`/`LONG`/`LONG RAW`) are counted through a `CASE`, SQL Server counts with `COUNT_BIG`, and a SQL Server `query:` with a top-level `ORDER BY` is counted with `OFFSET 0 ROWS` appended. A SQL Server `query:` that starts with `WITH` or carries `OPTION (...)` cannot be counted this way: the export is not read back and the run exits 1. It counts values, it does not compare them, and a source that changed since the run reads as a disagreement (#914).
- **`run --reconcile` counts a SQL Server `query:` with a top-level `ORDER BY`, and counts past 2^31-1 rows.** Such a query ended the run with `RIVET_RUN_RECONCILE_UNVERIFIED`; the source count is now `COUNT_BIG(*)` with `OFFSET 0 ROWS` appended after a bare `ORDER BY`. Other sources are unchanged.

- **An Oracle change-stream run no longer delivers a wide row's change twice.** LogMiner returns a change whose reconstructed SQL exceeds 4000 bytes as several `V$LOGMNR_CONTENTS` rows (`CSF = 1` on every piece but the last), and the contents query, which selects `SQL_REDO` for DDL, read each piece as a change of its own: an UPDATE or INSERT of a row holding a `CHAR(2000)` beside other populated columns came out as two identical events, so a table of wide rows delivered one more change than the source committed. The query now reads only the last piece of a row change (`CSF = 0`); DDL text, whose first piece names the statement, is read as before. Found by the Oracle type-ledger parity cell, which saw `id 4 read twice` on the stream.

- **`rivet check --type-report` refuses an Oracle table the change stream cannot capture, as `run` does.** A table holding a CLOB, NCLOB, BLOB, JSON, INTERVAL, BOOLEAN, VECTOR or another column type LogMiner does not mine, a name past its limit, or more columns than it handles was refused by the stream run with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED` (exit 1) while the type report listed it and `check` exited 0. The type report now asks the source for the same catalog verdict before it probes a stream unit and stops with the same code; a batch unit and a table the catalog does not show are unchanged. Only that code stops the check; any other failure while building a type report stays a warning, as before. `rivet load` after a run does not ask the question again.

- **Every Oracle type in the type ledger now names its delivery.** Documentation and release-gate change, no behaviour change. The 40 Oracle rows that carried edges only (the `NUMBER(p,s)` widths, `FLOAT`, `INTEGER`, `SMALLINT`, `DECIMAL`, the `CHAR`, `VARCHAR2`, `NCHAR` and `NVARCHAR2` widths, `CLOB`, `NCLOB`, `BLOB`, `RAW(2000)`, `LONG`, `LONG RAW`, `TIMESTAMP(0)`/`(3)` and their zoned forms, the four `INTERVAL` types, `ROWID`, `UROWID`, `JSON`, `XMLTYPE`, `BOOLEAN` and the three `VECTOR` types) now declare the Arrow type batch delivers, the change-stream verdict and the ClickHouse, BigQuery and Snowflake column each one loads as, and `docs/type-delivery-table.md` lists them. LogMiner mines only `NUMBER`, `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE`, `DATE`, `TIMESTAMP`, `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR` and `RAW`, so a CDC run over a table that holds any other type of the list is refused whole with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`; the ledger records that verdict with a dated reason.

- **Harness (nightly live)**: the `E2E (1/4)` leg was cancelled by the e2e job's 60 min timeout in Nightly Live run 47071459196 and the E2E matrix census went red (`the E2E legs ended cancelled`) with no test failing; the same tests run 30 to 60 min per leg with 1.5x to 2x runner variance (leg times over four runs: 1/4 = 60 cancelled, 57, 39, 43; 2/4 = 58, 42, 32, 44; 4/4 = 41, 54, 32, 54), so the e2e job's `timeout-minutes` is 90.

- **`rivet check` and `rivet validate` refuse a `sqlite:` state whose directory does not exist with `RIVET_STATE_NOT_WRITABLE`, as `rivet run` and `rivet plan` do.** Behaviour change. In 0.33.0, `RIVET_STATE_URL=sqlite:/no/such/dir/s.db` made `check` exit 1 with `RIVET_CLI_CHECK_REPORTED_ERRORS` after an ERROR line naming the directory. **Now** `check` (plain and `--json`) stops with `RIVET_STATE_NOT_WRITABLE` (exit 1; the code changes, the exit does not), and the message names the missing directory and the remedy. `validate`, which opened no state and exited 0 for such a URL, is refused the same way; `doctor` keeps its `[FAIL] State` line and now also fails its run-plan step with the same code. A `sqlite:` URL whose directory exists is unchanged, whether or not the file exists yet, as are the PostgreSQL, corrupt-file, unreadable-file and unsupported-scheme refusals. Nothing is written or migrated by the upgrade. **What to do:** create the directory the URL names, or unset `RIVET_STATE_URL` to keep the state beside the config.

- **A `columns: {c: json}` override over a PostgreSQL type with no Arrow mapping whose text is never JSON is refused at `check` and `run`, before any write.** Released 0.33.0 refused every such type under `json` at `check` (exit 1); the unreleased main, since the server-text delivery of these types, accepted all of them, so `check` passed and the run wrote `10.0.0.1` (`inet`), `10.0.0.0/8` (`cidr`), `(1,2)` (`point`), `(1,x)` (a composite) and the like under a Parquet JSON column no receiver can read (exit 0). **Now** `check` and `run` stop with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column and saying its text is never JSON, on batch and on a `mode: cdc` export (snapshot and stream legs), for `inet`, `cidr`, `macaddr`, `macaddr8`, `timetz`, `point`, `line`, `lseg`, `box`, `path`, `polygon`, `circle`, `int4range`, `int8range`, `daterange`, `tsvector`, `tsquery`, `pg_lsn`, `tid`, `money`, `aclitem`, `pg_node_tree`, `gtsvector`, `pg_mcv_list`, the `pg_brin_*_summary` types, `hstore`, `cube`, `isbn`, `isbn13`, `issn`, `ismn`, `ean13`, PostGIS `geometry`, `geography`, `box2d`, `box3d` and `raster`, `sparsevec`, `record`, `txid_snapshot`, `pg_snapshot` and every composite type. Every other PostgreSQL type with no Arrow mapping (those whose text can be JSON for some values, such as `jsonpath`, `numrange`, `tsrange`, `tstzrange`, the multiranges, bare `numeric`, `bit`, `"char"`, `xid`, `xid8`, `regclass`, `regtype`, `unknown`, and an extension type the list does not name) was refused by 0.33.0 and stays accepted under `json` at `check` as it has been since #1144: it is delivered as the server's text, and a value that is not JSON there is not caught at `check`; the value-level refusal of #1257 (open, not merged) refuses it at run with exit 5, and until it lands the value is delivered. This is a regression since 0.33.0 that this change does not close: `jsonpath`, `numrange`, `tsrange`, `tstzrange` and the multiranges under `json` still deliver non-JSON rows with exit 0 on main and on this branch alike, where 0.33.0 refused them at `check`; only #1257 closes it. A PostgreSQL `xml` under `json` is refused (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, exit 1). **A changed stop on a CDC stream:** a `json` override over a PostgreSQL column of a type named above was accepted by the stream leg of a `mode: cdc` export and wrote that text under a JSON column (exit 0); the stream now stops with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) at `check` and `run`, as the batch export and the CDC baseline do (the stream stops for dates, times and timestamps are in their own entry). A `json` override over a column whose text can be JSON (an integer, `boolean`, `real`, `double precision`, `numeric` on PostgreSQL; `int`, `bit`, `numeric`, `money`, `float` on SQL Server; `number` and `binary_double` on Oracle) stays accepted on the stream and is delivered as before, although a batch export refuses some of those pairs; a PostgreSQL array under `json` is refused at `run` on a stream as before. No state or table written by 0.33.0 is touched. **What to do:** declare `columns: {c: text}` to deliver the column as the server's text (the message names it), or remove the override.

- **Behaviour change**: a `mode: chunked` export with no `chunk_count`, `chunk_by_days` or `chunk_checkpoint` is run as one unchunked pass (`Strategy: full-scan` in `check`) only when a read of at most `chunk_size + 1` rows of the table confirms it fits one chunk, instead of on the catalog row estimate alone. A stale estimate (MySQL `TABLE_ROWS` sampled by InnoDB, PostgreSQL `reltuples` or Oracle `NUM_ROWS` last gathered over fewer rows) no longer turns a table of several chunks into one pass, and `check` and `run` agree on it between two runs. A table that does fit one chunk, an estimate of 0 or above `chunk_size`, a `chunk_by_key` export and an export with an explicit chunk shape plan as before; the confirmation costs one bounded read of the table, and nothing written before the upgrade is touched: parts, tables and state of an earlier run stay as they were; a table of several chunks that earlier ran as one pass now writes one `_chunk` part per chunk.

- **A keyset or incremental export over a PostgreSQL `date`, `timestamp` or `timestamptz` key, or an Oracle `DATE` / `TIMESTAMP` key, that holds a BC value failed after its first page, and a parallel keyset over such a key failed at its first page.** Behaviour change for a run that used to stop. The seek value of the next page was text the engine refuses (PostgreSQL `invalid input syntax for type date: "-0001-04-26"`, Oracle `ORA-01841`). **Now** a PostgreSQL BC seek value is written as the engine reads it (`0002-04-26 BC`), and an Oracle BC seek value is bound as a timestamp, so the export delivers every row once. The seek value is chosen from the key's column type: a text key (`TEXT`, `VARCHAR2`) is rendered byte for byte as before on every engine, even when its values look like dates. The one exception is the parallel sampler, which reads the text of the sampled cut points (see Parallel keyset). The Oracle session formats (`NLS_DATE_FORMAT`, `NLS_TIMESTAMP_FORMAT`, `NLS_TIMESTAMP_TZ_FORMAT`) are unchanged, so `TO_CHAR(date)` and `date || ''` text, and every cursor stored over it, read as before. A date or timestamp from year 1 to 9999 is rendered as before; MySQL and SQL Server hold no BC value and are unchanged.
  **Parallel keyset:** when the sampled cut points of a `parallel > 1` keyset fall before year 1, the key range is read in one range, with a WARN (`parallel keyset cannot cut a key range at a date before year 1`), and the data is complete with fewer workers; a range whose cut points are all from year 1 on is cut as before. The test is on the text of the cut points, so a `TEXT` or `VARCHAR2` key whose values look like BC dates also runs in one worker with the WARN (measured: data complete, 70 of 70 rows).
  **Existing state:** a stored Oracle cursor over a BC key (`-0002-04-11T00:00:00.000000`) failed on the previous binary with `ORA-01841`; it resumes on the new binary (verified: 10 new rows delivered after a run of the previous binary, and after a run of the new one). A stored PostgreSQL cursor over a BC key (`-0002-04-11`) was written by the previous binary and still fails with `invalid input syntax for type date` on the new one, as on the previous one. **What to do:** `rivet state reset --config <file> --export <name>`, empty the destination prefix of the export, and run again. Going back to the previous binary: a PostgreSQL cursor the new binary wrote (`0003-04-11 BC`) is read by it, an Oracle one fails with `ORA-01841` as the previous binary's own did. **Not changed:** `chunk_by_days` over a BC date, an Oracle composite keyset over a BC date, and a parallel `keyset_incremental` over a BC key (its anchor and cut points go through the inline literal path) still fail as before (PostgreSQL `invalid input syntax for type date`, Oracle `ORA-01841`); the same config without `parallel` runs.

- **Harness (nightly live)**: the `live-full` job was cancelled by its own 180 min timeout on 2026-12-01 with 3154 of 3241 tests passed and none red: the build and stack take 47 min, the suite 137 min on 2026-11-29 (115 min on 11-27), and the four `property_no_debris_after_stop` cells, which nextest dealt last, then ran 13 to 26 min on a mostly idle runner. The job timeout is 300 min, the long cells (`no_debris` x4, `every_seeded_oracle_table_exports_every_row`) carry nextest `priority = 100` so they start first and overlap the rest, and a `Job budget` step (`.github/scripts/job_budget.py`) reads the job's own `timeout-minutes` and fails the night when the job used more than 70% of it, so the next squeeze is a red check with headroom left, not a cancellation. The evidence-ledger step no longer runs after a cancelled suite (no junit exists then), so it stops adding a second failure to a cancelled night.

- **`rivet check`, `rivet check --strict`, `rivet doctor` and `rivet plan` refuse a stored cursor that `rivet run` refuses.** Behaviour change. Before, these four commands exited 0 over an export whose stored progress belongs to another column or another destination, and the first `rivet run` after them then stopped with exit 5. **Now** they stop with the same code and exit as the run: `RIVET_STATE_CURSOR_OWNER_MISMATCH` when the cursor was written for another `cursor_column` or another export, `RIVET_STATE_CURSOR_DESTINATION_MISMATCH` when it was delivered to another destination, and the unfinished-run refusals. The read is a rehearsal inside a transaction that is always rolled back: nothing is written to the state. A config that has no stored progress, a `mode: full` export, and the config that wrote the cursor pass as before. `check` and `doctor` now open the state kept beside the config when it exists, which upgrades its schema the way `run` does (with the pre-migration copy); with no state file `doctor` creates nothing, while `check` and `plan` create it at the current schema as before. **What to do:** a refusal names its remedy; to keep the new column or destination, reset the export's cursor with `rivet state reset`, or point the config back at the column and destination that wrote it. A lost CDC checkpoint is still passed by `check` and `doctor`: `rivet run` refuses it with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`.

- **A `columns: {c: json}` override over a MySQL `bit`, `binary`, `varbinary` or blob column, or an Oracle `RAW`, `LONG RAW` or `BLOB` column, is refused at `check` and `run`, before any write.** Behaviour change. Before, these pairs were accepted under `json`, `check` passed, and the run wrote the raw bytes (MySQL `bit`: one byte on a batch run, `true` or the number on a CDC stream; MySQL `binary` family and Oracle `RAW`: raw bytes; Oracle `LONG RAW` and `BLOB`: hex on a batch run) into a Parquet JSON column a receiver cannot read. **Now** `check` and `run` stop with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column and saying its text is never JSON: on batch, and for a MySQL `bit`, a MySQL `binary` family column and an Oracle `RAW` on the CDC baseline and the CDC stream too. An Oracle `LONG RAW` and `BLOB` are refused on batch only, because every CDC run of a table holding one stops with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED` before any override is read. The message says to declare `c: text` to deliver the column as text for the MySQL `binary`, `varbinary` and blob types and for Oracle `LONG RAW` and `BLOB`; over a MySQL `bit` and an Oracle `RAW` it says to remove the override, because a CDC export spells `text` differently on its two legs. A blob column that held JSON text under a `json` override is refused too: declare `c: text`, which delivers the same bytes as a string column. SQL Server `bit` and every text column are unchanged. State and files written before the upgrade are untouched; a config that declared `json` over these columns now stops at `check`, and the declared remedy is run over the state the refusal leaves.

- **A ClickHouse password written in the `load.url` userinfo is masked in the Basic header a server echoes back.** Before, a `load.url` such as `https://rivet:<password>@host:8443` was left to the URL scanner, which masks the userinfo where it is written in a URL; the HTTP client decodes that userinfo and sends `Authorization: Basic <base64 of user:password>`, and a ClickHouse endpoint or proxy that answered a failed `rivet load` with the request it got (a 401 body that lists the headers) had that base64 printed verbatim in stderr and in `--summary-output` (the nightly gate's `no_secret_in_output` `load:url-userinfo` hostile cell, 2026-12-01). The password of a `password_env` was masked in this form since the base64 fix before it. **Now** a `Secret` that holds a URL also registers the password of its userinfo, as written and percent-decoded, so every form the masking already covers (raw, percent-encoded, base64 at each byte alignment) applies to it. Behaviour change: the password of a URL userinfo is now masked as free text too; a text that held it outside a URL (an echoed password in a server error) printed it before and prints `***` now. A text that holds the URL, a URL without a password, a password shorter than 8 bytes, a query secret or a keyword DSN prints as before. **What to do:** nothing; if an earlier failed `rivet load` printed that header to a log, rotate the password.

- **Behaviour change: `rivet check` and `rivet doctor` refuse a CDC export where `run` refuses its capture prerequisites, and `run` asks them before it writes the baseline.** A SQL Server capture instance that does not carry every column of the table (judged by column name, so a column added after another was dropped, which kept the count equal and passed as whole, is refused too), and a MySQL `binlog_row_image` other than `FULL`, used to be refused only when the stream opened, so `check` and `doctor` exited 0 and an export with `initial: snapshot` had already written its baseline when `run` stopped with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1). The question is now one function (`refuse_unmet_prerequisites`) that `run`, `check` and `doctor` ask, for a stream-only export and for one with a baseline, before the first write. Remedy, unchanged: re-enable the SQL Server table with the full column list (omit `@captured_column_list` in `sys.sp_cdc_enable_table`) or set `binlog_row_image = FULL` on MySQL; the refusal text names it. Tables and checkpoints written before the upgrade are untouched: a baseline an older `rivet` wrote and a later stop left behind stays where it is and is not rewritten. Doctor's separate `CDC run prerequisites (export '<name>')` check is gone; the same refusal appears as the failed `Run plan <name>` check.

- **`rivet doctor` no longer reports an existing SQL Server capture instance as missing while its minimum LSN is NULL, and no longer blames the capture job when the login cannot read the instance.** Right after `sp_cdc_enable_table` or an `ALTER TABLE ... DROP COLUMN`, and for as long as the capture job is stopped, `sys.fn_cdc_get_min_lsn` returns NULL for an instance that `cdc.change_tables` holds, and doctor failed the check with `the capture instance does not exist` and the hint to enable it again. Doctor now reads the catalog row and the login's rights in the same ask and tells three states apart. An instance the login may read and whose first scan is outstanding is asked again for up to 10 s, then fails with the true state (the capture job has not completed its first scan) and the remedy `EXEC sys.sp_cdc_start_job @job_type = N'capture'` or starting the SQL Server Agent service. An instance the login may not read (outside the gating role, or without SELECT on a captured column) fails at once with `this login cannot read it`, naming the role and the grants to give or an instance over exactly the readable columns. A name `cdc.change_tables` does not hold fails at once with `cdc.change_tables has no capture instance with this name` and the `sp_cdc_enable_table` hint. Nothing is written to state or tables.

- **Behaviour change (PostgreSQL, SQL Server CDC)**: a stream-only CDC export (no `initial: snapshot`, no `backfill:`, or a baseline already done) that declares `text` under `columns:` over a PostgreSQL `date`, `time`, `timestamp`, `timestamptz` or non-`numeric` array column, or over a SQL Server `date`, `uniqueidentifier`, `datetime`, `datetime2`, `datetimeoffset` or `smalldatetime` column, is now refused `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) by `run`, `check` and `check --type-report` before a row is delivered, as the baseline leg refused it before: batch delivers the server's text for these columns while the change stream renders the same cell in its own form, so one `__changes` log would hold two spellings of it. Remedy: remove the column from `columns:`; the stream then delivers the column's own type; over a SQL Server `datetime2(7)` or `datetimeoffset(7)` that holds a value outside 1677-09-21..2262-04-11, declare `timestamp` or `timestamp_tz` instead (microseconds, full range). This is a changed stop (exit class 1, `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`) for a SQL Server stream-only export that declared `text` over a date-time: before, it ran and delivered the change stream's rendering of the cell (a `datetime2(7)` with nine fraction digits, a `datetime` as `.996667`, a `datetimeoffset` shifted to UTC with its offset dropped), and its `__changes` log kept that spelling; after, it stops before a row is read, and a log written before the upgrade is not rewritten. Parts written by an earlier run keep the text column they were written with, and a warehouse table loaded from them keeps its text column; those parts and tables are not rewritten. A column with no override and a `text` declaration over any other column (`numeric`, `varchar`, `text`, an integer) are unchanged.
- **Behaviour change (PostgreSQL)**: a `uuid` column declared `text` is written by the change stream as the server's canonical lowercase hyphenated text (`550e8400-e29b-41d4-a716-446655440000`), the spelling the baseline leg and a batch export write, where it wrote `\x550e8400e29b41d4a716446655440000`. Rows already in a `__changes` log keep the `\x` spelling; an undeclared uuid column is unchanged.
- **Behaviour change (PostgreSQL)**: a `numeric[]` column declared `text` is no longer refused on a CDC baseline leg: the baseline leg, a batch export and the stream write the server's own text of the array, which the two-leg live cell compares value by value. A CDC export that was refused over it before now runs; remove nothing. The same exemption admits a `numeric[]` column declared `text` as an incremental `cursor_column`, which was refused with `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5) before; a date, time, timestamp, timestamptz or other array cursor declared `text` stays refused.
- **Behaviour change**: `rivet doctor` now asks the source for every CDC export that declares `columns:`, on every engine, whether or not its baseline leg is still pending (it reads the source's catalog for it, where it skipped a stream-only export before), so it reports the same refusal as `check` and `run` as a failed `Run plan <export>` check (exit 1).
- **Behaviour change (PostgreSQL)**: a `json` override over a PostgreSQL `uuid` column now names `declare `col: text` to deliver the column as text` in its refusal, since the baseline leg and the stream deliver `text` alike for it.
- **Behaviour change (PostgreSQL, SQL Server)**: a `text` declaration under `columns:` over a PostgreSQL `boolean`, `smallint`, `integer`, `bigint`, `oid` or integer domain, or over a SQL Server `bigint`, `int`, `smallint`, `tinyint`, `decimal`, `numeric`, `money` or `smallmoney` column is no longer refused `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) on a batch export or a CDC baseline leg, where a stream-only export already ran it: the batch export, the baseline leg and the change stream deliver the server's own text of the value (`true`, `-32768`, `12.3400`), compared with the server's text read back through a second client. A config that was refused before now runs; remove nothing. No state or table is touched: a refused config wrote nothing, and a stream-only export that already declared `text` over these columns delivers what it delivered, so its parts and tables keep their text column. Adding a `text` declaration to a column an earlier run delivered as an integer changes that column's type from the next part, so load it into a new table. Still refused on a batch export and a CDC baseline leg, because the stream renders the cell in a form that differs from the server's text: PostgreSQL `bytea`, `real`, `double precision`; SQL Server `bit`, `float`, `real`, `time`, `binary`, `varbinary`, `image`; the remedy is to remove the override (the column keeps its own type) or to `CAST` it in the export's `query:`. A stream-only export that declares `text` over those columns still runs and delivers the stream's own form of them.

- **A chunked export's peak memory no longer grows with the table on Linux x86_64, most visibly on Oracle.** Behaviour change. jemalloc, rivet's allocator, kept every freed page for 10 s before returning it to the operating system. A paged read frees a full page of row and Arrow buffers every few seconds, so the process kept pages from several pages at once and its peak resident memory rose with the number of pages read: an Oracle `mode: chunked` run of 5 million rows peaked up to 2.0 times a 1 million row run (171 to 220 MiB against 111 to 170 MiB on a hosted x86_64 runner), while the same run under a 250 ms return peaked 101 to 116 MiB at 5 million rows and 96 to 116 MiB at 1 million. **Now** the binary returns freed pages after 250 ms (`dirty_decay_ms:250`). Peak memory of a chunked Oracle read stays flat from 1 to 5 million rows; the CPU cost was not measured. Tables, state and output written before the upgrade are untouched. **What to do:** nothing; to keep jemalloc's own timing set `_RJEM_MALLOC_CONF=dirty_decay_ms:10000` in the environment, which still overrides the built-in value.

- **Cloud live cells (BigQuery, GCS, Snowflake) ran outside the release gate whenever a branch touched `src/load/`, `tests/harness/` or a warehouse's code, and `make property-no-silent-null-load-cloud` always ran them.** Each run billed the warehouse (Snowflake kept a warehouse awake). **Now** only the full and island release gates fill the cloud env on their own; `make test-live`, `make release-oracle`, every other run outside the gate print `bigquery legs SKIP: runs only in the release gate, set RIVET_WAREHOUSE_LIVE=bigquery to force` (and the same for `snowflake`), whatever paths changed, and use the local oracles (DuckDB, ClickHouse). `make property-no-silent-null-load-cloud` grades its cloud targets only when a warehouse is named. **What to do:** to run cloud cells outside the gate, set `RIVET_WAREHOUSE_LIVE=bigquery`, `snowflake`, `bigquery,snowflake` or `all` for that run. Gate satellites (the full gate on the devbox, the island on Linux) are part of the release gate and still fill the cloud env. The same rule now covers every other entry point: the Rust live-cell seam no longer falls back to the registry's project and bucket (a machine with a gcloud token ran BigQuery cells with no switch), `make sweep-test-cloud`, `make test-types-bigquery`, `make test-types-snowflake`, `make property-cloud-legs`, the real-GCS `cloud_exports gcs`, `same_name`, the scenario artifacts, the GIF renderer and the upgrade matrix run only with the switch or inside the gate, and `dev/pytools/cloud_entries.py` registers every such file so a new one fails `python -m dev.release_oracle --self-test` until it is classified.

- **A `columns: {c: json}` override over a PostgreSQL `xml` or an Oracle `XMLTYPE` column, and over a PostgreSQL `bytea` column on a stream-only `mode: cdc` export, is refused at `check` and `run`.** Behaviour change. Before, PostgreSQL `xml` and Oracle `XMLTYPE` were accepted under `json` on a batch export and the run wrote the document text, which is not JSON, under a Parquet JSON column; a PostgreSQL `bytea` under `json` was refused on a batch export and on the CDC snapshot leg but delivered as hex by a stream-only `mode: cdc` export. **Now** `check` and `run` stop with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column; the `xml` and `XMLTYPE` message says its text is never JSON and names the remedy ``declare `c: text` to deliver the column as text``. SQL Server `xml` was already refused and is unchanged. Unchanged and verified against main: PostgreSQL `text`, `numeric` and `jsonb`, MySQL `enum`, `set`, `binary`, `bit`, `char`, `year` and numbers, and Oracle `RAW`, `BLOB`, `CLOB`, `VARCHAR2` and numbers are delivered under `json` as before (a value that is not JSON in the column is the value-level refusal of #1257, not part of this change). Verified: a PostgreSQL `xml` and an Oracle `XMLTYPE` declared `json` ran green on main and wrote `<a>1</a>` under a JSON column; the same config now stops at `check` and at `run`, and `xml: text` delivers `<a>1</a>` as a string. A `mode: cdc` run of a table holding an Oracle `XMLTYPE` column is unchanged: it stops with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED` on every leg whatever `columns:` declares, so the override refusal reaches an `XMLTYPE` column on batch only. `rivet check` of a `mode: cdc` export over a table LogMiner cannot capture (an `XMLTYPE`, a LOB, a virtual column and the other columns the CDC reference lists) now stops with that same code and message as the run; before, `check` said `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` over a `json` declaration and exited 0 without one. `rivet plan` of a `mode: cdc` export is unchanged: it already stops with `RIVET_PLAN_NOTHING_TO_PLAN`. Files and tables written before the upgrade are not touched: the non-JSON text they hold stays. **What to do:** declare `columns: {c: text}` for an `xml` or `XMLTYPE` column, or remove the override; for a `bytea` stream, remove the override or declare `text`.

- **Behaviour change: a SQL Server CDC delete over a `text`, `ntext` or `image` column is refused by code instead of landing in `__changes` with NULL.** SQL Server's change table holds no value for these three legacy types in a delete row, so the stream used to write NULL over a value the source held and exit 0. Now the run stops at the first such delete with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1), names the table and columns, and the checkpoint stays before the delete. Inserts and updates of the same table, deletes over tables without these types, and deletes over `varchar(max)`, `nvarchar(max)`, `varbinary(max)` and `xml` are unchanged. Existing streams over such a table stop at their next delete after the upgrade; rows written before the upgrade are not touched. **What to do:** convert the column to `varchar(max)`, `nvarchar(max)` or `varbinary(max)`, create a new capture instance with `sys.sp_cdc_enable_table` and a new `@capture_instance`, set the export's `cdc.capture_instance` to it, and re-baseline as the refusal says. The remedy delivers the values of deletes made after it; the refused delete itself is never delivered (it stays in the old capture instance, and the re-baseline's snapshot holds the rows the source holds at that time). The type ledger rows of `TEXT`, `NTEXT` and `IMAGE` gain `cdc_delete: refuse:RIVET_SOURCE_CDC_PREREQUISITE` in place of the `cdc_caveat` text, and the `no_silent_null_cdc[mssql]: SILENT_NULL` known-red entry is removed.

- **A `columns: {c: json}` override over a SQL Server `xml`, `geometry`, `geography`, `hierarchyid` or `sql_variant` column is a new stop at `check` and `run`, before any write.** Behaviour change. v0.33.0 refused only `xml`, and only when the column held a non-NULL value; it delivered a CLR UDT (`geometry`, `geography`, `hierarchyid`) and a `sql_variant` under `json` as text that is not JSON by type (the lowercase hex of the UDT bytes such as `e6100000`, a `date` base value as `1999-01-02`; an `int` base value `5` happens to parse as JSON, and the type is still never JSON). **Now** these types are refused by type: `xml` also when the column is empty or all NULL, and a UDT and a `sql_variant` where v0.33.0 delivered them, including a `sql_variant` that holds JSON text (`{"a":1}`), because the type holds any base type and the override cannot tell which. `check` and `run` stop with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column and saying its text is never JSON, on a batch export, the CDC baseline and the CDC stream alike. `nvarchar`, `varchar`, `char`, `text` and `ntext` under `json` are accepted as before. Files and tables written before the upgrade are not touched. **What to do:** declare `columns: {c: text}`: the column is delivered as text (the XML document, the lowercase hex of the UDT bytes, the `sql_variant` base value as text), alike on a batch run, the CDC baseline and the CDC stream (verified live on SQL Server); without any override these columns are already delivered as text. Or remove the override.

- **A ClickHouse password echoed back as a Basic `Authorization` header is masked in rivet's output.** Before, a ClickHouse endpoint (or a proxy in front of it) that answered a failed `rivet load` with the request it had received, `authorization: Basic <base64 of user:password>`, had the base64 text printed verbatim in stderr and in `--summary-output`, and anyone could decode it to the password. **Now** every credential held as a `Secret` is also masked in the base64 text it leaves inside a longer string, at each of the three byte alignments, in the standard and the URL-safe alphabet, so a `user:password` pair encoded by any client is covered whatever the user name's length. Nothing else in the output changes; no state or table written before the upgrade is affected.

- **The 30 SQL Server rows that only the edge matrix graded now deliver, and the oracle grades them through the whole path.** No product change. Before, 30 `mssql` rows of `docs/type-capability-matrix.yaml` (TINYINT, SMALLINT, INT, DECIMAL, REAL, the CHAR, VARCHAR, NCHAR, NVARCHAR, BINARY and VARBINARY families, TEXT, NTEXT, IMAGE, XML, DATETIME2, DATETIMEOFFSET and TIME) had no `delivery`, so no batch, CDC or warehouse leg read them back. **Now** each declares its delivery, `cdc: exact` and the ClickHouse, BigQuery and Snowflake column types; the batch grid, the CDC grid and the ClickHouse and BigQuery load grids grade them, and the Snowflake types are declared from the offline resolver and were not run against Snowflake. DECIMAL(38,38) declares `refuse:RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED` for Snowflake, the coded refusal its load makes. The `sql_variant` row names a server-side render, so DuckDB's SQL Server scanner no longer closes its connection reading it. The TIME(7) cells that BigQuery loads as an INT64 of nanoseconds are declared as that form instead of reading as a wrong value. The CDC grid raises `max text repl size` for the run and puts the stand's value back, so a 100000-character TEXT row is inserted and the setting does not drift. SQL Server holds NULL for TEXT, NTEXT and IMAGE in delete rows of its change table, so a delete of such a row is refused with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) and never delivered as NULL; the ledger rows declare `cdc: exact` with `cdc_delete: refuse:RIVET_SOURCE_CDC_PREREQUISITE` and a dated `cdc_reason`, which `docs/type-delivery-table.md` prints and `type_capability_matrix_guard` checks.

- **A Snowflake load of a decimal whose scale is past 37 is refused by rivet before any write, as `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED` (exit 1), and `rivet check` marks the column as failing.** Behaviour change. Snowflake `NUMBER` holds a scale of 0 to 37, and rivet built `NUMBER(38,38)` for a `decimal(38,38)` (PostgreSQL `numeric(38,38)`, SQL Server `decimal(38,38)`, Oracle `NUMBER(38,38)`), which the warehouse rejects at load (`RIVET_LOAD_WAREHOUSE_REJECTED`). **Now** `rivet load` stops before the write, naming the column and the limit, and `check` reports the column the same way. Tables and state written before the upgrade are untouched: such a load never landed a table, so nothing written earlier is wrong, and every decimal with a scale of 37 or less builds exactly as before; BigQuery, ClickHouse and DuckDB are unchanged. **What to do:** declare the column `text` under the export's `columns:` to deliver it losslessly as text, or narrow its scale at the source.

- **The type ledger no longer lists any MongoDB BSON type as matrix-only, and the release gate now grades the Mongo change stream.** Gate and harness change, no change to what rivet delivers. Every one of the 20 Mongo rows of `docs/type-capability-matrix.yaml` now declares the one `document` blob it ships in (`arrow.json`, `cdc: exact`, `Nullable(String)` in ClickHouse, `JSON` in BigQuery, `VARIANT` in Snowflake) and carries a sample, so the batch grid, the load grid and a new Mongo change-stream grid (snapshot, update, delete and insert legs, parquet and CSV) read back every BSON type's value from the blob; the batch grid leaves out the long-string literals, so the 16 MB document is graded in the load grid and the change-stream grid only; the `na` row field is gone from the ledger and its guard.

- **Every MySQL type in the type ledger now names its delivery.** Documentation and release-gate change, no behaviour change. The 37 MySQL rows that carried edges only (the unsigned integers, `BIGINT`, `BIT(n)`, the `TINYINT(1) UNSIGNED` boolean, the wide `DECIMAL(p,s)` up to `DECIMAL(65,30)`, `FLOAT`/`DOUBLE` variants, `TIMESTAMP(0)`/`(3)`, `TIME`, the text and blob widths) now declare the Arrow type batch delivers, the change-stream verdict and the ClickHouse, BigQuery and Snowflake column each one loads as, and `docs/type-delivery-table.md` lists them. `DECIMAL(39,0)`, `DECIMAL(65,0)` and `DECIMAL(65,30)` are `Decimal256` and CSV writes them as their plain decimal text. BigQuery and Snowflake refuse `DECIMAL(39,0)` and `DECIMAL(65,0)` with `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`, and Snowflake refuses `DECIMAL(65,30)`; BigQuery loads `DECIMAL(65,30)` as `BIGNUMERIC`.

- **`rivet check` refuses a `load:` block whose BigQuery dataset, ClickHouse database, or Snowflake database or schema the warehouse does not show or refuses to the load's credential, where it exited 0 and `rivet load` then stopped at its first statement (behaviour change).** Before, `rivet check` never contacted the warehouse: a config whose `load:` named a missing place passed `check` and failed in `rivet load` (`RIVET_LOAD_WAREHOUSE_REJECTED` with `Not found: Dataset` on BigQuery, `RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND` with `UNKNOWN_DATABASE` on ClickHouse, `RIVET_LOAD_WAREHOUSE_REJECTED` on Snowflake). **Now** `check` asks the warehouse read-only (BigQuery `datasets.get` once per distinct destination credential of the checked exports; ClickHouse one `system.databases` count with the load's user, and for a database the user cannot see `SHOW TABLES FROM` and `EXISTS DATABASE`; Snowflake `SHOW DATABASES` and `SHOW SCHEMAS` with the load's login, no warehouse resumed) and stops, exit 1, with the code `rivet load` stops with, naming the place and the remedy. A place that exists and refuses the credential is told from a missing one by the server's typed answer, not its text: a BigQuery dataset that answers `accessDenied` and a ClickHouse database that answers `ACCESS_DENIED` (exception code 497) end with the code `rivet load` gets for the same answer (a BigQuery dataset: `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED`, exit 1, the code of the 403 that `tables.get`, the load's first request, gets; a ClickHouse database: `RIVET_LOAD_WAREHOUSE_REJECTED`, exit 1, on a server that answers HTTP 500, `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED` on one that answers 403) and a grant remedy, never advice to create what exists; only `UNKNOWN_DATABASE` (81) and a 404 dataset ask the operator to create it. Snowflake shows only what the role may see, so a missing and a refused place answer alike and its message names both remedies. An answer that cannot say (no credential, 401, a 403 that is not `accessDenied`, a transport failure) is a warning on stderr with exit 0 and no code, never a refusal, so a machine that may run `check` but not read the warehouse still passes it, and `rivet load` is the first to see an unreachable warehouse. All the questions of one `check` share one budget of 30 seconds, so a warehouse that never answers costs `check` at most 30 seconds in all, and a question that finds it spent is skipped with a warning; a config with no `load:` block asks the warehouse nothing. Nothing written before the upgrade changes: no state, file or table is read or written by the new question. The code `check` gives equals the code `rivet load` gives for the same answer on BigQuery and ClickHouse (BigQuery: a unit test sends the load's `tables.get` the same 403 and compares the code and exit class with `check`'s; ClickHouse: a live cell with a created user that holds no grant asserts the server answers the load's `CREATE TABLE` HTTP 500 with exception code 497, that `check` ends `RIVET_LOAD_WAREHOUSE_REJECTED`, exit 1, then runs the `GRANT` the refusal prints, verbatim, and shows `check` exit 0, a successful `rivet load` and the rows and sum read back from ClickHouse; the cell does not run a failing `rivet load`, whose failed run would leave a `load_run` row the rig oracle counts); on Snowflake it is the code of a statement error (HTTP 422) and is not yet compared against a live `rivet load`. `rivet doctor` does not yet ask the warehouse. **What to do:** create the place (`bq mk -d <project>:<dataset>`, `CREATE DATABASE <database>`, `CREATE SCHEMA <database>.<schema>`) or, when it exists, grant the load's user or role access to it, as the message says, then re-run `rivet check`; a place that exists and is visible passes as before.

- **A `columns: {c: json}` override over a source column whose text is never JSON is refused at `check` and `run`, before any write.** Behaviour change. Before, these pairs were accepted under `json`, `check` passed, and the run wrote a Parquet JSON column a receiver cannot read (DuckDB: "Malformed JSON at byte 0"): PostgreSQL `uuid` and `interval` (batch and `mode: cdc`); MySQL `date`, `datetime` and `timestamp` (batch and `mode: cdc`); Oracle `DATE`, `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP WITH LOCAL TIME ZONE` and `INTERVAL` (batch and `mode: cdc`); and on the `mode: cdc` stream leg only, PostgreSQL `date`, `timestamp`, `timestamptz` and `time`, MySQL `time`, and SQL Server `uniqueidentifier`, `date` and `datetime2`. On a batch export PostgreSQL `date`, `timestamp`, `timestamptz` and `time`, MySQL `time` and SQL Server `uniqueidentifier`, `date`, `time`, `datetime2` and `datetimeoffset` were already refused (the stop is unchanged). **Now** `check` and `run` stop with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column and saying its text is never JSON, on every engine, batch and CDC. `validate` is unchanged: it reads config only. The message names `declare `c: text` to deliver the column as text` only where a `text` declaration is delivered alike on every leg of the export: PostgreSQL `interval`, MySQL `date`, `datetime` and `timestamp`, Oracle `DATE`, `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP WITH LOCAL TIME ZONE` and `INTERVAL`. For the other pairs (PostgreSQL `date`, `timestamp`, `timestamptz` and `time`, SQL Server `datetime2` and `datetimeoffset`, and the pairs that were already refused) the message says only to remove the override, because a CDC export refuses `text` there or renders the stream in another spelling than the baseline. **Open gap:** a column of a type that can hold JSON but is not JSON (MySQL `enum`, `set`, `binary`, `bit`, `char`) under `json` is still accepted and delivered as the server's text; the value-level refusal at the sink is #1257 and is not part of this change. A column of a type that can hold JSON (text, JSON, numbers, booleans, `year`) is delivered as before. Verified against the released v0.33.0 binary: a PostgreSQL `uuid` declared `json` passed `check`, `run` wrote it under an `arrow.json` column, and BigQuery loaded that column as `BYTES`; the same config now stops at `check` and at `run` with the coded refusal, and on a batch export `uuid: text` loads as a `STRING` holding the canonical uuid on BigQuery and ClickHouse. Files and tables written before the upgrade are not touched: the non-JSON text they hold stays. **What to do:** remove the override, or follow the remedy the message names: declare `columns: {c: text}` where it is offered, otherwise remove the override.

- **Behaviour change**: a SQL Server `sql_variant` column now carries `rivet.text_form: server_text` and the fidelity `logical_string`, where it carried no label and `exact`. The delivered values are unchanged byte for byte, in batch and in CDC: the base value as text, which the server parses back as the stored base type to the stored value (integers and exact decimals as digits, `money` with 4 decimals, `date` and `time` as `YYYY-MM-DD` and `hh:mm:ss`, `datetime2` and `datetimeoffset` with their declared fraction, `datetime` with 3 fraction digits and `smalldatetime` with none, uuid upper-case, binary as lowercase hex, `float` and `real` in plain notation, so `1.7976931348623157E+308` is 309 digits; the text is not `CAST(v AS nvarchar)`, which gives `money` 2 decimals and `float` in exponent notation). The label shows in the Parquet field metadata only, not in the manifest, and `rivet check --type-report` reports the fidelity `logical_string`; the Arrow type stays `Utf8`, so no schema drift is reported and a table written before the upgrade needs no change (a column written by 0.33.0 runs under `on_schema_drift: fail` with no drift, and a second and every later run prints no schema-drift line). The text does not name the base type: an `int` 42 and a `varchar` '42' both arrive as `42`, and a `varbinary` and a `varchar` holding the same hex digits arrive alike. **What to do:** to keep the base type, select it beside the column in the export's `query:`, `SELECT id, v, CAST(SQL_VARIANT_PROPERTY(v, 'BaseType') AS varchar(30)) AS v_base FROM ...`; a `columns: {v: text}` declaration delivers the same text and carries no label. The type reference now says plain notation for `float` and `real`; it said the shortest round-trip form, which the delivered text never was.

- **A MySQL spatial column (`GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION`) declared `text` or `string` in `columns:` is delivered as the lowercase hex of its standard WKB, and one declared `json` or any other type is refused, instead of both being delivered as MySQL's raw internal bytes.** Behaviour change. Before, such a declaration was accepted and every value reached the file as the 4-byte SRID followed by the WKB, with NUL and control bytes inside a text column (a `json` column held text that no JSON reader parses), and `rivet validate` exited 0 over it; a value whose bytes were not valid UTF-8 stopped the run `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5). **Now** `text` and `string` give the same `Utf8` column labelled `rivet.text_form: hex_wkb` that an undeclared column has, equal to `LOWER(HEX(ST_AsBinary(col)))`, on a batch export and on a CDC snapshot and stream, and `binary` is unchanged (MySQL's internal bytes). A `json`, number, date or any other declaration stops `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) at plan time, before any write, naming the column; a number declaration over a spatial column stopped at the first value with exit 5 and now stops at plan time with exit 1, and a spatial column with no value to convert (all NULL, or an empty table) declared `json`, `int64`, `float64`, `bool`, `date` or `uuid` exited 0 and now exits 1 at plan time, before any write. A value whose SRID is not 0 is still refused `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) under `text`. **Upgrade:** rows and tables written before the upgrade keep the raw bytes they hold; an incremental or CDC export appends hex rows to the same column and the schema records the same `Utf8` type, so no drift is reported under `on_schema_drift: fail` (proven by running the previous release on a CDC stream declared `text`, then this build on the same state: exit 0, the row written before is not rewritten, the row streamed after is the standard hex). A table that must hold one form rewrites the old rows (the raw form is the 4 SRID bytes followed by the WKB; the new form drops the 4 SRID bytes and hex-encodes the rest). **What to do:** a column declared `json` over a spatial column: declare it `text` for the WKB hex, or `binary` for MySQL's internal bytes, or remove the override.

- **Three message and doc corrections; no delivered value changes.** (1) The Oracle refusal of an object or collection column (`RIVET_TYPE_UNSAFE_MAPPING`) now names the `query:` forms that read it: an object type's scalar attributes (`t.col.attr`), a collection's elements through `TABLE(t.col)`, or leaving the column out, and the functions Oracle documents for `SDO_GEOMETRY` (`SDO_UTIL.TO_WKBGEOMETRY`, `SDO_UTIL.TO_WKTGEOMETRY`); the Spatial functions were not run, because the stand's Oracle image has no Spatial. (2) The SQL Server nanosecond refusal (`RIVET_SOURCE_VALUE_UNREPRESENTABLE`) over a `datetimeoffset` now says what `timestamp_tz` keeps: it keeps microseconds and drops a finer part silently (`2299-12-31T22:00:00Z`), and `text` is for a batch export, because SQL Server refuses it on a `mode: cdc` export, on the baseline leg and on a stream-only export alike; a `mode: cdc` export declares `timestamp_tz`. The refusal over a `datetime2` is unchanged. (3) `docs/reference/config.md` no longer says a PostGIS `geometry` or `geography` is refused before the run: rivet reads any PostgreSQL type with no Arrow mapping as the server's text, and PostGIS is covered by an offline test only. Nothing is stored differently; no state or table written before the upgrade is affected.

- **Behaviour change**: a SQL Server `geometry`, `geography` or `hierarchyid` column (every CLR user-defined type) now carries `rivet.text_form: hex_bytes` and the fidelity `logical_string`, where it carried no label and `exact`. The delivered values are unchanged byte for byte: the lowercase hex of the CLR serialization, equal to `CAST(c AS varbinary(max))`, with the SRID inside the bytes, in batch and in CDC. The label shows in the Parquet field metadata and `rivet check --type-report` reports the fidelity `logical_string`; the Arrow type stays `Utf8`, so no schema drift is reported and a table written before the upgrade needs no change. The hex is not WKB. **What to do:** to deliver WKB, select it in the export's `query:`, `SELECT id, g.STAsBinary() AS g_wkb, g.STSrid AS g_srid FROM ...` (`STAsBinary()` drops Z and M, `AsBinaryZM()` keeps them, `STCurveToLine().STAsBinary()` turns a curve into plain WKB; these apply to geometry and geography, not to hierarchyid, whose path text is `h.ToString()`); a `columns: {g: text}` declaration does not change the bytes delivered and carries no label. A second behaviour change follows from the label: a `hierarchyid` column named by `chunk_by_key:` is now refused before the first write with `RIVET_PLAN_CHUNK_KEY_UNUSABLE` ("Column 'h' is delivered as text, which does not sort as the stored value"); the earlier release admitted it: a hierarchyid key that worked on a table smaller than `chunk_size` is now refused, and it failed with `SqlHierarchyId.Parse failed` from the server once the table reached `chunk_size`. **What to do:** key the keyset on an integer, text, uuid, date or timestamp column, range-chunk an integer `chunk_column:`, or use `mode: full`.

- **A SQL Server `xml` column is now delivered as the server's text, not refused (behaviour change, 2026-11-25).** Through the previous release a batch export of an `xml` column and a CDC export with an initial snapshot stopped before any file was written with `RIVET_TYPE_UNSAFE_MAPPING`, and a stream-only CDC export stopped with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (`no decoder for a captured Xml`) on the first captured window that held a non-NULL `xml` value. **Now** the column is a `string` column (`Utf8`) holding exactly `CAST(col AS nvarchar(max))`, NULL where the source is NULL, with the same text from batch, the CDC baseline and the CDC stream. A batch or snapshot export that was refused wrote nothing, and an export that declared the column in `columns:` reads and delivers it as declared. A stream-only export whose first windows held only NULL `xml` values could have delivered those windows before it refused on a later valued cell; those rows carry the column as NULL and stay as written. No test covers a `__changes` table written before the upgrade by a stream-only export that had delivered such windows, so that case is not verified. **What to do:** nothing; to keep a refusal, or to get another type, declare the column in `columns:`; a downstream table that expected no such column reads it as a string.

- **A SQL Server `datetime2`, `datetimeoffset`, `datetime` or `smalldatetime` column declared `text` (or `string`) under `columns:` is now delivered as the server's own text, for every year from 0001 to 9999.** Behaviour change. Before, the declaration was refused at plan time with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, so a `datetime2(7)` or `datetimeoffset(7)` value outside 1677-09-21..2262-04-11, which the nanosecond default refuses with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, had no remedy that kept its seventh digit. **Now** the declaration is read and the column lands as `Utf8` holding `YYYY-MM-DD hh:mm:ss[.fraction]` at the type's scale (`datetimeoffset` adds ` +hh:mm`); the refusal for an out-of-range value names `<column>: text` as the first remedy. The `datetime2(7)` / `datetimeoffset(7)` default is unchanged: it stays `Timestamp(ns)` and still refuses a value outside the nanosecond range. Tables, state and exports written before the upgrade are untouched: no config that ran is read differently, and only a config that declared `text` over these types (refused before) now runs. **Unchanged stop:** a `mode: cdc` export whose pending baseline leg declares `text` over these types stays refused with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1, before any row), because the change stream renders the same cell in its own form (a `datetime2(7)` as `.000000100`, a `datetimeoffset` shifted to UTC with the offset dropped, a `datetime` as `.996667`) and one `__changes` log would hold two spellings; the message names the column and says to remove it from `columns:`, after which the baseline and the stream both deliver the column's own type (for a `datetime2(7)` or `datetimeoffset(7)` that holds a value outside 1677-09-21..2262-04-11, the message names `timestamp` or `timestamp_tz` instead: microseconds over the full range, on the baseline and on the stream). A stream-only export declared `text` over these types is refused the same way by the same code and the same remedy (a changed stop for a SQL Server stream-only export that ran with it, see the CDC text-declaration entry), and a baseline already written is unchanged. **What to do:** to carry an out-of-range value as the server's own text in a batch export, add `columns: {<column>: text}` to the export (a `mode: cdc` export refuses it, with a baseline or stream-only); for a `mode: cdc` export, declare the column `timestamp` (or `timestamp_tz`) instead, which delivers the full range at microseconds on the baseline and the stream, and remove a `text` declaration only when the column holds no value outside the nanosecond range; to keep the previous behaviour, change nothing. The `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) text names the same split. **Also changed:** the `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) refusal of an Oracle nanosecond timestamp (`TIMESTAMP(7..9)`) value outside 1677-09-21..2262-04-11 now names `<column>: text` under `columns:` as a remedy, ahead of the `timestamp` / `timestamp_tz` declarations and the `query:` CAST it already named, and says nothing about SQL Server or a CDC baseline; the exit code and the code are unchanged. On a SQL Server `mode: cdc` baseline leg that declares `text` under `columns:`, a catalog that cannot be read (no connection, or the describe fails) no longer passes the check silently: a WARN names the export, the step that failed, the credential-masked cause and that the check did not run, the same as for PostgreSQL, and nothing is refused.

- **`rivet load` into BigQuery refuses a part holding a NULL list, before it writes anything.** Behaviour change. Before, a NULL in a PostgreSQL array column (`TEXT[]`, `INTEGER[]`, `DOUBLE PRECISION[]`, `DATE[]`, `TIMESTAMP[]`, `TIMESTAMPTZ[]`, `TIME[]`, `BYTEA[]` and the rest) was loaded as `[]`, because a BigQuery `REPEATED` field cannot be NULL: NULL and an empty array became the same value, silently. **Now** a part whose list column holds a NULL list is refused with `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` (exit 5, a refusal) naming the column; nothing is written, for a full load, an incremental load and a change log alike. An empty array, an array holding NULL elements (BigQuery keeps them as `item` NULL), a column the plan does not declare an array and a change-log delete, whose non-key columns are NULL by construction, load as before. A table loaded before the upgrade is not touched: the `[]` it already holds stays, and no new load of the same data succeeds. **What to do:** for a batch export, in the export's `query:` read the column as `COALESCE(a, '{}') AS a` to load `[]` on purpose, or as `a::text AS a` to keep the NULL in a `STRING` column, or correct the value at the source. A `mode: cdc` export has no `query:`, and the part that holds the NULL stays staged, so fixing the source alone does not lift the refusal on the next load: give every row a list in the source, then re-baseline the stream (the refusal prints the recipe); a `columns:` override does not help, since PostgreSQL does not convert a list to text (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` at the run). The earlier documentation said `columns: {col: string}` keeps the NULL; it does not for an array column. To find the rows an earlier load emptied, compare the table's `[]` rows with the source rows where the array is NULL.

- **A ClickHouse load now lands PostgreSQL `uuid`, `uuid[]` and SQL Server `uniqueidentifier` as a native `UUID` (`Array(Nullable(UUID))` for a list) instead of `FixedString(16)` raw bytes (behaviour change).** A `mode: full` load builds a new table and swaps it in, so the first run after the upgrade replaces a `FixedString(16)` table with a `UUID` one; a query that read the bytes with `hex(col)` or `UUIDNumToString(col)` now reads the `UUID` (`hex` and `toString` give the same text). An incremental or CDC load into a `<table>__changes` that already holds the column as `FixedString(16)` stops before writing with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5) and prints the remedy, verified from that state: `ALTER TABLE <changes> ADD COLUMN <col>__uuid Nullable(UUID)`, `UPDATE <col>__uuid = toUUID(UUIDNumToString(<col>)) WHERE 1 SETTINGS mutations_sync = 2`, `DROP COLUMN <col>`, `RENAME COLUMN <col>__uuid TO <col>` (not possible for a key column), or drop `<table>__changes` and `<table>` and load again.

- **A BigQuery access token echoed back by the warehouse is masked in rivet's output.** Before, a token held in `RIVET_BQ_ACCESS_TOKEN` or obtained through ADC was masked only where a call site registered it, and the BigQuery path did not: a server that returned the `Authorization` header in its error body (a 401 from a proxy or a misconfigured endpoint) had the token printed verbatim in stderr and in `--summary-output`. **Now** a credential held as a `Secret` (the BigQuery token, a database or ClickHouse password from `password`, `password_env` or `password_secret`) is registered for masking when it is read, and prints as `***` wherever it appears in an error text, `--summary-output` or a log. Not registered: a value shorter than 8 bytes; a value that contains `://`, or `=` together with a space or `;` (a connection URL, a keyword DSN, a service-account JSON read as one value, which holds `https://`), which only the URL and keyword scanners mask, by their password; the `private_key` of a service-account JSON is its own `Secret` and is registered unless its PEM holds `=` with a space; and a password that is exactly the word `password` in any case, because masking that word in free text would rewrite rivet's own remedy hints (`referenced by password_env`). Any other credential that equals an ordinary word of rivet's messages is masked in those messages too. The URL, keyword and query scanners read the text as it was, never with a registered value already replaced, so what they mask is what they masked before this change, and a registered value is masked beside it: a registered `postgres` over `postgres://rivet:OtherPw@db/x` prints `postgres://REDACTED@db/x`, as the scanner alone prints it, and the same word elsewhere in the text prints `***`. Where a registered value and a scanner's mask overlap or touch in the text, they print as one `***` (`REDACTED` for a URL userinfo). A text that holds no registered value prints exactly as before: the scanners' output, byte for byte, and a registered value that only the scanners' own tokens would form (`pwd=***&QZ` over `x ?pwd=K9&QZ y`, `REDACTED@hostQZ` over `pg://u:K9@hostQZ`) is not looked for there. A text that holds a registered value is masked so that no registered value remains in the output, including one that a mask or the word `REDACTED` forms with its neighbours, whichever order the values registered in. Tested by 112000 exhaustive short texts and 400000 seeded random ones (values and texts that include tab, newline and `*`): no output of a text holding a registered value holds one, and none shows a byte of a credential that the scanners alone, or a plain replace of the value followed by the scanners (the order before this change), hid. Masking an already masked text a second time never exposes a value. A registered value is masked raw and percent-encoded in each of three forms (every non-alphanumeric byte, the URL userinfo set rivet writes into a generated source URL, and form encoding with `+` for a space), each in upper-case and in lower-case hex; an escape that mixes both cases in one text is not matched. Registered values that overlap in a text are masked as one. The cost is linear in the text for every registered value except one that itself contains `***`: for such a value the cost also grows with its length; a credential is not that long. The registry lives for the process and is never wiped. **What to do:** nothing; if an earlier failed BigQuery load printed a token to a log, rotate that token.

- **Harness only: every live-suite test gets the pr profile's 1200 s nextest budget in the default profile the hosted gate runs.** No behaviour change; a load-stretched cell is no longer cut at 240 s one test name at a time.

- **A MySQL spatial column (`GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION`) is delivered as the lowercase hex of its standard WKB, in batch and CDC, instead of being refused with `RIVET_TYPE_UNSAFE_MAPPING`.** Behaviour change. Before, a batch export, `rivet check` and a CDC snapshot of such a column stopped before any write. **Now** the column is a `Utf8` column labelled `rivet.text_form: hex_wkb`, equal to `LOWER(HEX(ST_AsBinary(col)))`; a warehouse recovers the geometry with BigQuery `ST_GEOGFROMWKB`, Snowflake `TO_GEOMETRY` or ClickHouse `readWKB*(unhex(x))` (25.8 or later). WKB holds no SRID, and a geographic SRS stores its axes in the other order than `ST_AsBinary` writes them, so a value whose SRID is not 0 is refused `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column and its SRID; it is never delivered without its SRS. A full or incremental export writes no part before that stop; a `mode: chunked` export has already written the parts of the chunks it read before the refused one (a probe wrote 4 parts), so re-run it after the remedy. In a batch export and in the CDC snapshot, `tuning.max_value_mb` is read on the bytes MySQL holds, as for a `binary` column, not on the doubled hex; a binlog event carries no value ceiling for any column, which this change does not alter. A column declared `string` or `binary` in `columns:` is unchanged, except that the Parquet field metadata `rivet.native_type` of a `binary` override reads `geometry` where it read `unknown` (the values are unchanged). **Upgrade:** a batch export, `rivet check` and a CDC snapshot refused a spatial column, so they wrote no rows. A CDC stream did not refuse it: 0.32.2 and 0.33.0 wrote each spatial change as the text `\x` followed by the hex of MySQL's internal bytes, the 4-byte SRID then the WKB (`\x000000000101...`). Rows written before the upgrade keep that form; rows streamed after it are the standard WKB hex (`0101...`) in the same column, with no warning, so a table fed by a stream across the upgrade holds both forms until the old rows are rewritten (drop the leading `\x` and the 8 hex digits of the SRID). A run that refused a spatial column did record the column as `unknown` in the schema baseline; the first run after the upgrade rewrites it to the delivered `Utf8` without reporting drift, under `on_schema_drift: fail` (no exit 4) and under the default `warn` (no warning), proven by running the previous release and then this build on the same state. A CDC baseline written by 0.32.2 or 0.33.0 already holds the spatial column as `Utf8` and reads no drift either; a spatial column added to a CDC stream after the upgrade is a new column and drifts like any other (exit 4 under `fail`, `added: g` under `warn`). **What to do:** for an SRID other than 0 declare the column `binary` in `columns:` to carry MySQL's internal bytes (4-byte little-endian SRID, then WKB), or in a batch export select `ST_AsBinary(col)` and `ST_SRID(col)` in the `query:`; in a CDC stream declare it `binary` or leave the column out of the capture.

- **A CDC baseline leg whose text-declaration check could not run now says so.** On a PostgreSQL source, `rivet run`, `check` and `doctor` refuse a baseline leg that declares `text` under `columns:` over a date, time, timestamp or array column, because the change stream renders that cell in its own form (see the refusal added with the PostgreSQL text remedy). When the check could not read the source, it was skipped with no word. Now a WARN names the export, the step that failed (`connect` or `describe`), the credential-masked cause, and that the check did not run; the guard itself still refuses nothing and no exit code changes. The WARN does not say the leg is admitted. Where it appears: on an unreachable source `rivet check` draws it and then stops with `RIVET_SOURCE_CONNECT_FAILED` (exit 2), `rivet doctor` fails its connectivity check with `RIVET_CLI_PREFLIGHT_UNVERIFIED` (exit 2) before it plans the leg and draws no WARN, and `rivet run` refuses at connect with `RIVET_SOURCE_CONNECT_FAILED` (exit 2) and draws no WARN; a describe that fails on a reachable source draws the WARN on any of the three and does not stop the leg. A leg whose `columns:` declare no `text` column draws no WARN. When the caller already holds a source connection, the guard reads on it instead of opening a second one. A source that is reachable, a leg that declares no `text` column and a source other than PostgreSQL and SQL Server are unchanged and print nothing new. Nothing written before the upgrade changes. **What to do:** none for a WARN; restore the source connection and re-run `rivet check`.

- **A PostgreSQL CDC session no longer reads the built-in array types of `pg_catalog` when it opens (behaviour change).** Each reader session read every array type of the server's type catalog, about 1800 source tuples, whatever tables the export captures, so a run that polls often paid that on every session. **Now** the open reads the domains, the array types of the database's own schemas and the array types of the built-in `information_schema` (about 80 rows), and each array type of `pg_catalog` is asked of the catalog once per session, the first time a change carries it. A database whose user-defined types are few opens on about 1600 tuples where it used to open on about 3100, and a session that meets a `pg_catalog` array type pays one catalog lookup for it. **The win exists only while the user-defined types are few:** the open grows with their number, and the check for a user-defined type that bears a `pg_catalog` name reads the user-defined types once. Measured on one server whose catalog had no gathered statistics, a catalog of 615 type rows opens on 1625 tuples against 3135 before, one of 1215 rows on 4325 against 5535, one of 5215 rows on 22325 against 21535 and one of 21215 rows on 94325 against 85535, so with thousands of user-defined types the open is not cheaper than before and is up to 10% dearer; on a catalog whose statistics were gathered the difference measured was within 1.5%. **What a stream delivers is the same as before** for every array column the open knew: each label is decided as the open decided it, so a type, schema or table renamed, a type moved to another schema or a type dropped after the open leave the delivered lists and server text as they were, and so do the arrays of `information_schema` domains such as `cardinal_number[]` and `sql_identifier[]` under a search path that names `information_schema`. When a user-defined type bears the name of a `pg_catalog` one (an `inet` type in `public` under a search path of `public, pg_catalog`), the open reads every array type as before. A label the catalog does not hold is asked once per session and stays a list, as before, and only a label that can name a `pg_catalog` type is asked at all, so a CDC role with no USAGE on a schema whose array column changes is read past as it was before, not stopped by `permission denied for schema`. No state, checkpoint or slot is touched, so nothing needs repair after the upgrade; **what to do:** nothing.

- **Harness only: the live cells that grade a PostgreSQL value refusal read its remedy sentence from the product's `text_remedy` and run the declared-text remedy.** No behaviour change; `rivet::types::text_remedy` is now public so the cells and the product share one sentence.

- **Behaviour change (PostgreSQL)**: a `columns:` override that declares a `date`, `time`, `timestamp`, `timestamptz` or array column `text` is now read through the server's own text (`col::text`, timestamps rendered in UTC) instead of being refused `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, so a value the native column cannot hold (`infinity` and `-infinity`, a date of 5874897-12-31, `24:00:00`, a multi-dimensional array, an array element of those) is delivered losslessly as that text on every row. The refusal that names such a value (`RIVET_SOURCE_VALUE_UNREPRESENTABLE`, exit 5) now ends with the remedy: declare the column `text` under `columns:`, or project it in the export's `query:`. A column with no override, and every other override pair, behaves as before; nothing written before the upgrade changes, and a `text` override that was refused before the upgrade now runs. A PostgreSQL CDC export with a pending baseline (`initial: snapshot` or `backfill:`) still refuses that declaration for those columns, `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) from `run`, `check` and `doctor` before a row is delivered, because the change stream renders the same cell in its own form and one `__changes` log would hold two spellings of it; remove the column from `columns:`. A stream-only export and a baseline already done are refused alike since the entry cdc-text-override-one-spelling.
- **Behaviour change (PostgreSQL)**: an incremental export whose `cursor_column` is a `date`, `timestamp` or `timestamptz` column declared `text` under `columns:` is refused `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5) by plan, `check`, `doctor` and `run` before a row is delivered, because the text order is not the time order; remove the column from `columns:`. A `text` cursor column and an undeclared temporal cursor are unchanged.

- **An undeclared Oracle `TIMESTAMP(7..9)` column, plain, `WITH TIME ZONE` or `WITH LOCAL TIME ZONE`, is delivered as nanosecond text on batch and on CDC instead of being refused.** Behaviour change. Before, a run, `rivet check` and a CDC stream over such a column stopped with `RIVET_TYPE_UNSAFE_MAPPING` until a `columns:` entry declared it. **Now** the column is a `Utf8` string `YYYY-MM-DDTHH:MM:SS.fffffffff` with all nine fraction digits in any year (an astronomical year past 9999 or before year 1 keeps its sign), a trailing `Z` and UTC for the two zoned types, and the type report shows it as `Utf8` with fidelity `logical_string`. The batch snapshot, the CDC snapshot and the CDC stream print the same text for the same value. A declared `timestamp_ns` or `timestamp_tz_ns` still delivers a native nanosecond timestamp (years 1677 to 2262 only), a declared `timestamp` or `timestamp_tz` still reads microseconds and is `lossy` (refused under `--strict`), and `columns: {COL: string}` is unchanged. A `TIMESTAMP(7..9)` incremental cursor and a keyset key are still refused, and an Oracle `WITH LOCAL TIME ZONE` value outside 4712 BC to 9999 is still `RIVET_SOURCE_VALUE_UNREPRESENTABLE`. A keyed load over such a column as its `pk:` is no longer refused as landing at microseconds, because the text keeps every digit. An export that already declares the column keeps its declared type. Under 0.33.0 the run stopped before writing, so that release left no file of this column. Under 0.32.x the column was delivered as a microsecond `Timestamp(us)` with a warning and exit 0, so an existing table or file set from 0.32.x holds `Timestamp(us)`; after the upgrade the same undeclared column is `Utf8`, and the default schema-drift policy is `warn`, so the run reports the changed column type and continues. **What to do:** to keep the 0.32.x microsecond column, declare `timestamp` (or `timestamp_tz`) under `columns:` for the export, or cast it in the export's `query:` (for example `CAST(col AS TIMESTAMP(6))`); to take the nine-digit text, reset the export and reload its table; to land it as a native nanosecond timestamp, declare `timestamp_ns` (or `timestamp_tz_ns`).

- **Behaviour change: a run that is refused no longer replaces the stored schema baseline of its export.** Before, `on_schema_drift: warn` (the default) and `continue` wrote the schema a run observed into `export_schema` at the drift check, before the quality gate, a coded stop (an Oracle `RIVET_SOURCE_CDC_UNDECODABLE`, a `load.pk` naming a missing column) or any later failure could refuse the run; the next run then compared against a schema the refused run never delivered and reported no drift, so the change was warned about once and lost. **Now** a batch run (single, chunked, keyset, incremental) and a CDC run (PostgreSQL, MySQL, SQL Server, Oracle, MongoDB) hold the observed schema and store it only when the run ends clean; a refused run leaves `export_schema` as it found it, and the retry warns about the same drift again and stores it once it succeeds. `on_schema_drift: fail` refuses with the same text and exit code as before, and the warning text is unchanged. A baseline written before the upgrade, including one a refused run had already rewritten, is read as stored: the file format is unchanged and nothing is migrated. A first run that fails still records its first baseline (the `export_schema` row of a never-succeeded export, a known defect). **What to do:** nothing; a script that read `export_schema` after a refused run to find the observed schema must read it after the run that succeeds.

- **`format: csv` stops by `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) on a date or microsecond timestamp outside the years -262143..+262142, where it wrote an empty cell.** Behaviour change. Before, the CSV writer wrote nothing for a Date32 or microsecond timestamp that chrono cannot name (a bare empty field, or `""` inside a list), and an empty field reads as NULL, so the value was lost silently. **Now** the run stops naming the column and the value, and writes no part. No source rivet reads can deliver such a value today (PostgreSQL `infinity` and years past 262142 are refused at the source by the same code, MySQL, SQL Server and Oracle stop at year 9999, MongoDB dates are millisecond instants inside the range), so no existing export changes; the refusal guards a future or hand-built source. A date in range, including `+10000-01-01` and `-262143-01-01`, are written byte for byte as before. Remedy for a refused column: select it as text with a `CAST` in the export's `query:`, or use `format: parquet`.

- **`format: csv` now delivers a flat array, a decimal of precision above 38 and a nanosecond timestamp as text, where it used to stop with `RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED`.** Behaviour change. Before, an export or CDC stream in CSV that held a PostgreSQL `text[]`, `int[]`, `date[]`, `timestamp[]`, `uuid[]`, `bytea[]` or `numeric(60,10)`, a SQL Server `datetime2(7)` or `datetimeoffset` column was refused before any read while the same export in Parquet delivered it (a SQL Server export in `time_window` mode refused every column set, as its time column is `datetime2`, which is `datetime2(7)` when written bare). **Now** a flat array is one JSON array text in one quoted field (`["a,b",null,""]`: a NULL element is `null`, an empty list is `[]`, a NULL list is the empty field, a non-finite float is the string `"NaN"` or `"inf"`), a `Decimal256` is its exact plain decimal text, and a nanosecond timestamp is ISO 8601 with nine fraction digits and a trailing `Z` for an instant. A nested array and non-UUID fixed binary stay refused by the same code, naming the column. Nothing was written by a refused run, so there is no state or file to migrate; an export that was moved to `format: parquet` to get past the refusal keeps working, and one switched back to CSV delivers from the next run. A CSV consumer that parses the new columns reads JSON text for an array and nine fraction digits for a nanosecond timestamp. Every column the previous release already delivered in CSV is written byte for byte as before: a `datetime2(0..6)`, `datetime`, `smalldatetime`, `datetimeoffset(0..6)`, `date` and `time(6)` keep their six fraction digits (`2026-01-15T13:45:30.123456`, `...123456Z`), proven by the same table exported by the previous release and by this one (identical md5) and pinned by a live cell. A SQL Server `datetime2(7)` or `datetimeoffset(7)` was written in CSV with six digits by 0.32.x and earlier (the 100 ns tick dropped) and refused by 0.33.0; it is now written with all nine digits (`2026-01-15T13:45:30.123456700`), so an export that went back to CSV after 0.33.0 refused it reads the seventh digit for the first time. The ledger `docs/type-capability-matrix.yaml` records `csv: text` with a dated reason on each of the 12 rows. An Oracle `TIMESTAMP(9)` is not among them: an undeclared one is refused at extract (`RIVET_TYPE_UNSAFE_MAPPING`) before the format matters, and a declared `timestamp_ns` or `text` override is written as nine digits.

- **`rivet doctor` could report `[FAIL] Destination ... No such file or directory (os error 2)` for a healthy destination when another `rivet doctor` ran at the same time on the same machine.** Every doctor staged its write-probe at one fixed temp path, so a parallel doctor removed the file between another's write and copy; 81 of 720 runs of 12 parallel doctors failed, none of 60 serial ones. **Now** each doctor stages the probe in its own temp file, so parallel doctors never share it; the probe object at the destination keeps its name `.rivet_doctor_probe`, and a doctor's result no longer depends on another. No config, state or destination written before the upgrade changes. **What to do:** nothing.

- **A PostgreSQL `numeric` delivered as text dropped its display scale: `1.50` landed as `1.5`, `0.00` as `0`, `1000.000` as `1000`.** Behaviour change. A `numeric` read through the binary wire as text, that is a `numeric` under a `columns:` string override (bare or `NUMERIC(p,s)`), was rebuilt at the natural scale of its digits while the server's text carries the column's scale; exit 0, no warning. **Now** the text is the server's text for the same value: `1.50`, `0.00`, `1000.000`, `NaN` unchanged. A `numeric` read as a decimal, and a bare `numeric` with no override (already the server's text), keep their bytes; no other engine is affected. A PostgreSQL CDC export with `columns: { n: text }` on a `numeric` also changes in its snapshot leg (`1.5` becomes `1.50`, `10` becomes `10.00` for `NUMERIC(18,2)`): the snapshot leg read through the binary wire while the stream leg already delivered the server's text, so equal values were different strings in one `__changes` table and now match. Rows and tables written before the upgrade keep the shortened text, so a key column holding such a text (`10` before, `10.00` after) is two keys downstream, and the `row_hash` of those rows differs from the hash of the same rows written after. **What to do:** re-export the affected tables (a full export, or an incremental load deduplicated on the key; for CDC, a re-baseline of the table) when downstream code compares the text, parses its scale, joins on it or compares `row_hash`; nothing otherwise.

- **`rivet check`, `doctor` and `plan` refuse a `columns:` override they could not admit because the source connection failed.** Behaviour change. `check`, `doctor` and `plan` read the source catalog to decide an override (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, `RIVET_TYPE_UNSAFE_MAPPING`) before any row is written. When that connection failed (for example Oracle's listener refusing it with ORA-12516 while several checks run at once), the export was planned without the catalog and `check` exited 0, then `run` refused the same override by code. **Now** an export that declares `columns:` and could not be admitted for want of a connection stops with `RIVET_SOURCE_CONNECT_FAILED` (exit 2) naming the export and the driver's own words. An export with no `columns:` override is planned as before, and a `columns_from: grants` export still stops on the connect failure. State, files and tables written before the upgrade are untouched. **What to do:** rerun `check` once the source accepts connections (lower the number of concurrent checks against a listener that limits them).

- **An Oracle `TIMESTAMP WITH LOCAL TIME ZONE` value stored outside Oracle's own 4712 BC to 9999 range is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` instead of being delivered a year off (behaviour change).** A session whose zone is ahead of UTC that writes a local-zone value within its offset of `9999-12-31 23:59:59` (or behind UTC, within its offset of 4712 BC) makes Oracle store a year past that end of its range, and it cannot print the value either (ORA-01877, ORA-01841); rivet read it through `SYS_EXTRACT_UTC` and delivered `10000-12-31 23:59:59` UTC as an exact instant, Parquet `253433923199000000` against `253402300799000000` for the same literal in a `TIMESTAMP WITH TIME ZONE` column, exit 0. **Now** a batch run that reads such a value, under the default mapping or under a `text`, `json`, `date` or `timestamp_ns` override, stops with exit 5 before any part is written and names the column; a CDC snapshot stops the same way, and the change stream stops with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) because LogMiner cannot decode the change; a local-zone value inside the range is delivered as before, and so is a real instant just past 9999 (`TIMESTAMP '9999-12-31 22:00:00 -05:00'` from any session, stored as 10000-01-01 03:00), exactly as a `TIMESTAMP WITH TIME ZONE` column holds it; at the 4712 BC floor every stored value before the range is refused, because the bytes Oracle keeps there do not tell a shifted value from an instant; and a `TIMESTAMP`, `DATE` or `TIMESTAMP WITH TIME ZONE` value is delivered as before when it lies within 9999 or is a real instant in the 1 January 10000 window (a zoned value whose offset carries it past 9999 in UTC is still delivered exactly). Oracle can also STORE a `DATE`, `TIMESTAMP` or `TIMESTAMP WITH TIME ZONE` value past that window (for example a column filled from `ADD_MONTHS(CAST(SYS_EXTRACT_UTC(z) AS DATE), 1)` over a value stored on 10000-01-01, or a copy of a shifted local-zone value); such a stored value is refused too, where main delivered it, deliberately and in the safe direction, because it cannot be told apart from a shifted one. The refusal covers any timestamp or date value read past 9999 outside the 1 January 10000 window, whatever produced it: a `CAST` to `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE` or `DATE`, a view that casts, `TRUNC`, `ADD_MONTHS` (including `ADD_MONTHS(l, -11)` over a shifted row, which main delivered as 10000-01-31), `FROM_TZ`, `COALESCE`, `UNION ALL`, and the `text`, `json`, `timestamp_ns` and `date` overrides; this includes a value Oracle computes in a `query:` from a real year-10000 instant (for example `ADD_MONTHS(CAST(SYS_EXTRACT_UTC(z) AS DATE), 1)` over a `TIMESTAMP WITH TIME ZONE` value stored on 10000-01-01, which main delivered exactly and is now refused, because a computed value past the window cannot be told apart from a shifted one). **Limit:** `SELECT TRUNC(l, 'YYYY')` over a shifted row lands inside the delivered 1 January window and is delivered a year off with exit 0, on this version and on main alike; it cannot be told apart from `TRUNC` of a real instant. **Remedy**, each verified from the refused state: leave the column out of the export (list the other columns in a `query:`; a predicate on the column fails in Oracle itself); or keep a value Oracle computes within 9999 in the `query:` (`LEAST(ADD_MONTHS(CAST(SYS_EXTRACT_UTC(z) AS DATE), 1), DATE '9999-12-31')` delivers 253402214400000000); or rewrite the stored local-zone value from a UTC session (`ALTER SESSION SET TIME_ZONE = '+00:00'` then `UPDATE`). Files an older rivet already wrote keep their shifted instants; rivet does not rewrite them.

- **`rivet load` into ClickHouse refuses a part holding a NULL array, before creating a table or inserting anything.** Behaviour change. Before, a NULL in a PostgreSQL array column (`TEXT[]`, `INTEGER[]`, `DOUBLE PRECISION[]`, `DATE[]`, `TIMESTAMP[]`, `TIMESTAMPTZ[]`, `TIME[]`, `BYTEA[]` and the rest) was loaded as `[]`, because a ClickHouse `Array` cannot be NULL: NULL and an empty array became the same value, silently. **Now** a part whose list column holds a NULL list is refused with `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` (exit 5, a refusal) naming the column; nothing is created or inserted, for a full load, an incremental load and a change log alike. An empty array, an array holding NULL elements and a column without NULL arrays load as before, and so does a change-log delete, whose non-key columns are NULL by construction. `rivet check --type-report --target clickhouse` names the refusal in the list column's note. A table loaded before the upgrade is not touched: the `[]` it already holds stays, and no new load of the same data succeeds. **What to do:** for a batch export, in the export's `query:` read the column as `COALESCE(a, '{}') AS a` to load `[]` on purpose, or as `a::text AS a` to keep the NULL in a `String` column, or correct the value at the source. A `mode: cdc` export has no `query:`, and the part that holds the NULL stays staged, so fixing the source alone does not lift the refusal on the next load: give every row a list in the source, then re-baseline the stream (the refusal prints the recipe: delete the checkpoint, move the destination's files out, delete the export's `cdc_snapshot` rows, set `cdc.initial: snapshot`, truncate `<table>__changes`, run); a `columns:` override does not help, since PostgreSQL does not convert a list to text. To find the rows an earlier load emptied, compare the table's `[]` rows with the source rows where the array is NULL.

- **`rivet check` says which refusals a value it did not read can still raise.** Before, `rivet check` exited 0 on an export whose run then refused a value with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` or `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE`, with no hint that check reads at most the first row of an export that declares `columns:`. **Now**, for an export whose `columns:` map is not empty, check prints `note[values-unread]: rivet check reads at most the first row of an export that declares `columns:`; a run may still refuse a value it did not read with RIVET_SOURCE_VALUE_UNREPRESENTABLE, RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` on stderr; its exit code and stdout are unchanged. `docs/reference/errors.md` lists these codes under "Decided by a value". **What to do:** nothing; a script that parses check's stderr should skip lines starting with `note[`.
- **Behaviour change, exit 1 to exit 5: a value an override cannot hold is refused with the value code on SQL Server, Oracle, and on a CDC snapshot and stream, as MySQL and PostgreSQL do; MySQL text under an integer override is refused instead of cut to its leading digits.** Before, a `columns:` override refused by a value it could not hold (an Oracle `DATE` or `TIMESTAMP` with a time of day under `date`, an Oracle `RAW` of the wrong length under `uuid`, SQL Server text that is not a uuid under `uuid`, a SQL Server decimal whose digits a narrower scale would drop; and on a CDC snapshot or stream, an integer past the declared width, text that is not an integer, or a decimal with more fraction digits than the declared scale, on the SQL Server stream) stopped with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1, a usage error), while the same case on MySQL and PostgreSQL batch stopped with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5, a refusal); an Oracle CDC export gave exit 5 on its snapshot leg and exit 1 on its stream leg for the same value. MySQL batch read a text cell such as `1.5` under an `int32` override as `1`. **Now** every engine and every leg uses `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) for a value-decided refusal, and a text cell is an integer only when the whole cell is one, on MySQL batch and on every CDC leg through the same function (`1.5`, `1.0`, `1e3`, `12abc`, empty, `-`, and a cell with a leading or trailing space are refused; a MySQL CDC stream used to deliver `1.0` and ` 1` as `1`). `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) stays for a pair the reader cannot build (numeric, float or text under an integer override on PostgreSQL, SQL Server and Oracle; DECIMAL and DOUBLE on MySQL). Only the code and exit change; what a run writes before it stops does not: a chunked export refused at a later chunk keeps the parts of the chunks it finished and a manifest whose run is `failed`, as before, and `rivet check` still exits 0 when the refusing value is not in the first row. No state or table written before the upgrade changes. **What to do:** a script that matched `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` or exit 1 for these cases must match `RIVET_SOURCE_VALUE_UNREPRESENTABLE` and exit 5; a scheduler that retries on exit 1 and stops on 5 now stops, which is right, since the value will not change on retry; a MySQL export that relied on text being cut to its leading digits, or on a CDC stream reading `1.0` as `1`, must declare the column `decimal` or `float64`, or clean the text.
- **Behaviour change, stream-only CDC export: a numeric, float or text column under an integer `columns:` override is refused at plan time on every engine where the batch run refuses it.** Before, a `mode: cdc` export that had no baseline leg (`initial` not `snapshot`) never read the override table: a PostgreSQL `numeric(10,2)` declared `int8` delivered `43.00` as `43`, and a PostgreSQL, SQL Server or Oracle text column declared `int64` delivered `'2'` as `2`, while the baseline leg of the same config, `rivet check` and a batch run stopped. **Now** the run, `rivet check` and `rivet check --type-report` read the same table on the stream and on the baseline leg, and the stream stops before any change is read with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column, its native type and the declared type; a stream refused for a value (`RIVET_SOURCE_VALUE_UNREPRESENTABLE`, exit 5) is only a value the table reads but the type cannot hold. MySQL text under an integer override is read by the table and stays value-decided. A CDC checkpoint, part or table written before the upgrade is unchanged. **What to do:** remove the override and let the column keep its decimal, float or text type, or declare the type the column is (for a numeric with a scale `decimal(p,s)`), then run `rivet check`; a `mode: cdc` export has no `query:` to CAST in.

- **A `columns:` time override that keeps fewer fraction digits than the column the query returns is reported lossy, not exact, on batch and on CDC (behaviour change under `--strict`).** Before, declaring `timestamp` or `timestamp_tz` over an Oracle `TIMESTAMP(7..9)`, a SQL Server `datetime2(7)` or `datetimeoffset(7)` truncated the digits below a microsecond while `rivet check`, the type report and the run said fidelity `exact`, and `rivet validate --depth full` passed. **Now** such a column is fidelity `lossy` with a warning that names the cause and the remedy. The verdict follows the column the query returns, read from the source for the query as written: an alias (`d7 AS x`, `x: timestamp`) and a join are `lossy`, a `CAST` to a coarser type (`CAST(d7 AS datetime2(3)) AS d7`) or a column that is not finer than a microsecond stays `exact`. When SQL Server cannot describe the query, or the source cannot answer, the column is graded `lossy` with the cause in the warning, never `exact` in silence. The CDC run reads its columns the same way, so a `--strict` CDC run sees what `check` reports; the same grading now reaches a CDC export that declares a decimal narrower than its source. Under the default policy the run still exits 0 and the column reads `lossy` in `rivet check --type-report`; **`--strict` now refuses** such a config with `RIVET_TYPE_UNSAFE_MAPPING` before any row is read, where it ran before. **What to do:** to keep the digits, drop the override on SQL Server (`datetime2(7)` and `datetimeoffset(7)` keep nanoseconds by default) or declare `timestamp_ns` on an Oracle `TIMESTAMP(7..9)` and `timestamp_tz_ns` on an Oracle `TIMESTAMP(7..9) WITH TIME ZONE`; to accept the truncation, run without `--strict`. A `date` over such a column was and stays refused by code (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`). Data already delivered is unchanged: only the label and the `--strict` verdict move, nothing is re-exported.

- **The release oracle reported a PostgreSQL tsvector column under a text override as delivered without its lexeme quotes, and `validate --depth full` as blind to it; rivet delivered the server's text.** The oracle read the delivered CSV through DuckDB with a sniffed dialect, which picked the apostrophe as the quote character for a file whose only quoted cell was `'a' 'b' 'c'` and stripped it to `a b c`. **Now** the oracle reads the CSV with the dialect rivet writes (quote and escape `"`), the TSVECTOR and TSQUERY rows of the type ledger carry positions, weights, an escaped quote and an empty value, and the two ledger entries for the cell are deleted. No rivet output changes. **What to do:** nothing.

- **An Oracle change-data-capture run now delivers every fractional digit of a `TIMESTAMP(7..9)` column declared `timestamp_ns` / `timestamp_tz_ns` or `text`, as batch does, and refuses a value past the nanosecond range with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5).** Behaviour change. The stream leg read the LogMiner text at microseconds, so `.123456789` arrived as `.123456` in a nanosecond or text column while the snapshot leg and batch delivered the nine digits, with exit 0; a value outside 1677-09-21..2262-04-11 under a nanosecond column stopped the stream as `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) where batch exits 5. **Now** the stream keeps the nine digits and the refusal is the batch one, naming the column and the remedy. A column declared `timestamp` still delivers microseconds on batch and on the stream, and an undeclared `TIMESTAMP(7..9)` is still refused by both (`RIVET_TYPE_UNSAFE_MAPPING`). Tables written before the upgrade keep their truncated stream rows: rows the stream delivered earlier are not rewritten. **What to do:** to repair them, re-run the snapshot (`initial: snapshot` with a fresh `__changes` table) or re-export the table in batch; rows delivered after the upgrade are exact. A run that stopped on the out-of-range value with exit 1 now stops with exit 5, so a wrapper keyed on exit 1 for that stop should read the code.
- **A change-data-capture run now writes a timestamp or date column declared `text` in the same text the batch export and the snapshot write, on Oracle and MySQL.** Behaviour change. The stream printed the instant in one form for every engine (a space between date and time, the fraction cut at its last non-zero digit or absent), so one column held two texts for one instant: Oracle `2024-02-29T13:14:15.500000` on batch and snapshot against `2024-02-29 13:14:15.500` on the stream, and MySQL `2024-02-29 13:14:15.500000` against `2024-02-29 13:14:15.500` (and `...15` for a whole second). **Now** the stream writes Oracle's `SYYYY-MM-DDTHH24:MI:SS.FF6` (nine digits when finer) and MySQL's `YYYY-MM-DD HH:MI:SS.ffffff`, from the same functions batch calls. A column with a typed override or none is unchanged, and so is every other engine: SQL Server refuses `text` over a timestamp on every leg, and a PostgreSQL stream keeps its text. **Three disagreements of batch and stream under `text` remain, each an open defect recorded in `dev/release_oracle/known_red.py` and not fixed here:** a PostgreSQL `timestamp` is refused by batch with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) while the stream writes chrono's text; a MySQL zero datetime (`0000-00-00 00:00:00`) is `0000-00-00 00:00:00.000000` on batch and NULL on the stream; an Oracle DATE only the Julian calendar holds (`1500-02-29`) is delivered by batch and refused by the stream with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`. Every other value is the batch text. Rows the stream wrote before the upgrade keep the old text and are not rewritten. **What to do:** a consumer that parsed the old stream text should read the batch form; to repair rows already written, re-run the snapshot (`initial: snapshot` with a fresh `__changes` table) or re-export the table in batch.

- **A parallel keyset export over a skewed uuid key now balances its ranges by density (refs #1059, #1066).** Through the previous release the seek path recut ranges by density only for integer keys; a uuid key (a UUIDv7 or a uuid with a dense block and a gap above it) kept its key-space cuts, so one worker could read most of the table while the rest idled. **Now** a uuid key on PostgreSQL, MySQL and Oracle is probed and recut the same way: a heavy range is split where its density changes, a cut already passed by the previous snapped boundary is skipped instead of stacking one-row ranges, the recut keeps trying through three non-improving rounds and up to eight rounds so UUIDv7 bursts far apart in time end up in balanced ranges, and a probe over fewer than 200 rows counts them instead of estimating 200. The 10M-row catalog threshold no longer applies to such keys: an integer or uuid key takes the seek and recut path at any table size, so the start of the export no longer waits for a COUNT and OFFSET scan. Only a key with no axis (a string, a SQL Server `uniqueidentifier`, whose order differs from the byte order of the text) keeps exact row percentiles under 10M catalog rows. The run log names the path (`seek+recut`, rounds and ranges). Ranges and parts written by an earlier run are untouched: a resumed run reuses its stored boundaries. **What to do:** nothing; a uuid-keyed export under `parallel: N` may now run in more ranges than before, and the extra statements are index seeks bounded to 200 entries.

- **A PostgreSQL `numeric` with no declared precision and an array of `numeric` are now delivered by a batch export as the server's text, not refused with `RIVET_TYPE_UNSAFE_MAPPING` (behaviour change).** Through the previous release a batch export (every mode) of a bare `numeric` (an ad-hoc expression, or a column whose precision the catalog hint cannot carry such as `numeric(1000,0)`), of `numeric[]` or of `numeric(10,2)[]` stopped before any file was written, asking for a `columns:` declaration, while the change stream of the same column already carried the server's text, so one column was refused by one path and delivered by the other. **Now** both paths deliver a `string` column (`Utf8`, `rivet.text_form = server_text`) holding what the server prints (`1.50`, `NaN`, `-Infinity`, `{1.5,NULL}`), NULL where the source is NULL. A `numeric(p,s)` column of a table, which the catalog types, is unchanged and keeps its decimal. A refused first run of the previous release wrote no data file but did store the column's native name (`numeric`, `_numeric`) as the table's schema-drift baseline in `.rivet_state.db`; the first run after the upgrade reads that name as the same column now delivered as server text and rewrites the baseline to `Utf8` without reporting drift, in every batch mode (full, incremental, chunked by range or keyset) and in the CDC initial snapshot, under `on_schema_drift: fail` and the default policy alike, delivering each row once. A baseline that names a different column type is still drift. `rivet check --strict` no longer exits 1 for a bare `numeric` (it is not a refusal any more, the report says `logical_string`); it still exits 1 for a type that is refused, such as a `numeric(10,2)` read through a `float8` override. **What to do:** nothing; a downstream table that expected the column typed reads it as a string, and a typed column comes from a table column declared `numeric(p,s)`. A PostgreSQL `tsvector` declared `text` is unchanged and delivers the server's text (`'a' 'b' 'c'`).

- **A MySQL `VARBINARY`, `BLOB` or `GEOMETRY` column declared `string` in `columns:` was exported with U+FFFD in place of every byte that is not UTF-8, exit 0, and a MySQL text value that is not valid UTF-8 was written the same way (behaviour change).** A WKB point whose byte is `0xf8` was delivered as `ef bf bd`, so the delivered value was not the one the source holds and nothing said so. **Now** such a value stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column, the byte count and the offset of the first bad byte, and nothing is written for it; a value that is valid UTF-8 is delivered as before. **What to do:** declare the column `binary` in `columns:` to deliver the bytes, or select a text form in the query (`HEX(col)`, `ST_AsText(col)`); a stream or table that already holds U+FFFD from an earlier run is not repaired by the upgrade and is rewritten by a full run after the change.

- **A `columns:` override that declares a source decimal `float8` is no longer labelled `exact`, and a value the double would round now stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (behaviour change).** MySQL `DECIMAL`, SQL Server `money`, and Oracle `NUMBER`, declared `float8`, were delivered rounded to the nearest double with exit 0 (`922337203685477.5807` arrived as `922337203685477.6`, `9007199254740993` as `9007199254740992`), and `rivet check` reported the pair as fidelity `exact`. **Now** `check` reports a `float8` override over a decimal of precision above 15 as `lossy`, and a batch or CDC run delivers a decimal only when the double prints back the same digits (always for up to 15 significant digits, and for the integers up to 2^53), otherwise it stops before any part is written with exit 5 naming the column and the value; PostgreSQL still refuses the pair, and a MySQL text column declared `float8` follows the same rule. An export whose values fit (cents, ids below 2^53) is unchanged and its output bytes are the same as before. Remedy for an export that now stops: declare `decimal(p,s)` for the column in `columns:` (the digits are kept) or remove the override; no state or table written before the upgrade needs a repair, and a table that already holds rounded doubles is only cured by a re-export of the column as `decimal(p,s)`.

- **The release gate now grades the change stream of every type against a verdict the type ledger carries.** Gate and harness change, no change to what rivet delivers. Every delivering row of `docs/type-capability-matrix.yaml` holds `cdc: exact` (CDC delivers what batch does) or `cdc: refuse:CODE` with a dated reason. The CDC release-oracle grid reports a column that stops although the ledger says `exact`, and one that delivers or stops by another code although it says `refuse`, as `CDC_VERDICT_DIFFERS`; a row without a verdict fails the offline ledger guard.

- **PostgreSQL CDC now delivers `bit`, `bit varying` and arrays of types with no Arrow mapping as the server's text, as batch does, and an Oracle CDC run that meets NUMBER infinity stops with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (behaviour change).** A PostgreSQL CDC run used to stop with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) on a `bit` or `bit varying` column, and on an `inet[]`, `cidr[]`, `macaddr[]`, `point[]`, `int4range[]`, `tstzrange[]` or `bit(n)[]` column, where batch delivers the server's text. **Now** the stream writes `110` for `B'110'` and the server's array literal for such an array, in one text column; a stream that was refused on such a column is run again after the upgrade; dropping the slot and changing the column to text, as the earlier refusal advised, stays valid but is no longer needed. An Oracle CDC run that read NUMBER infinity (LogMiner prints `~` or `-~`) stopped under `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`; it is now `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, the code batch gives the same value (both are refusals, exit 5; the code and the remedy text changed; the value is still never delivered).

- **A PostgreSQL column of a type with no Arrow mapping is now delivered as the server's text, not refused with `RIVET_TYPE_UNSAFE_MAPPING` (behaviour change).** Through the previous release a batch export of `inet`, `cidr`, `macaddr`, `macaddr8`, `bit`, `varbit`, `money`, `"char"`, `timetz`, `xml`, `tsvector`, `tsquery`, a geometric type, a range or multirange, `regclass`, `regtype`, `xid`, `pg_lsn`, `tid`, a composite, an extension type, or an array of any of them stopped before any file was written, naming the column and asking for a `columns:` declaration. **Now** such a column is a `string` column (`Utf8`, labelled `rivet.text_form = server_text`) holding the text the server prints for the value (for example `10.1.2.3`, `[1,10)`, `(1.5,-2.25)`, `$1,234.50`), NULL where the source is NULL, in every batch mode and under `--strict`; CDC already delivered these columns as the server's text. The batch session is fixed to `datestyle ISO, MDY`, `TimeZone UTC`, `extra_float_digits 3`, `intervalstyle postgres` and `bytea_output hex` while it reads such a column, so the text does not change with the role's settings; `money` is printed in the server's `lc_monetary`. A bare `numeric` is still refused, and a column declared in `columns:` keeps its declaration. `bit` and `bit varying` in a CDC export are delivered as the server's text too (`B'110'` from `test_decoding` becomes `110`). Tables and state written before the upgrade are untouched: an export that was refused wrote nothing, and an export that declared the column in `columns:` reads and delivers it as declared. **What to do:** nothing; to keep a refusal, or to get a typed column, declare the column in `columns:`; a downstream table that expected the column typed reads it as a string. `rivet load` takes such a column as a string on ClickHouse, BigQuery, Snowflake and DuckDB; before this change the load planner refused it with `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`, because it read the type without its text delivery.

- **A PostgreSQL, SQL Server or Oracle stream delivered every non-zero integer under a `bool` override as `true`; it is now refused.** Behaviour change. A `columns: { c: bool }` override over a PostgreSQL integer, a SQL Server `int` or an Oracle `NUMBER` column was read by a CDC run as `value != 0`, so 2, 5 or -1 became `true` with exit 0, where MySQL's stream and every batch export refuse a value outside 0 and 1. **Now** the stream refuses such a value on every engine `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column, the value and its row, before any part of that batch is written and before the checkpoint moves; 0, 1 and NULL are delivered as before, and a MySQL integer, `TINYINT(1)` or `BIT(1)` flag keeps its reading. Two MySQL readings change with it: a `BIT(n)` with n above 1 under a `bool` override now refuses a value other than 0 and 1 where it delivered `true`, and the value a refused signed `MEDIUMINT` names is the signed one (-1, not 16777215). Parts and tables written before the upgrade are untouched; rows a stream already delivered as `true` keep that value. **What to do:** declare the column `columns: { c: int64 }` to carry the number, or correct the values to 0 and 1; after a refusal, follow the re-baseline step it prints.

- **SQL Server `MONEY` and `SMALLMONEY` are delivered exact over their whole range, on batch and CDC.** Behaviour change. The driver decoded money as a 64-bit float, so a value of 9e11 or more (`MONEY` runs to ±922337203685477.5807) was stopped by rivet: a batch export exited 5 with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` and a CDC run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`. The pinned driver now decodes money as a decimal at scale 4, so those values are written as `Decimal128(19, 4)` exactly, and an export or CDC run that stopped on one resumes and delivers it with no change to the config. Two neighbours change with it: A `columns:` override of `decimal(p,s)` with fewer than four decimals over a money column used to round the value silently (`123.4567` as `123.46` under `decimal(19,2)`); it now refuses a value it would round, `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1), and delivers a value that fits, so declare `decimal(19,4)` (the default) or leave the override out, or round in the query. A `sql_variant` holding a money value of 9e11 or more is written exact (it was rounded to one decimal). A money column used as an incremental cursor is unchanged: the stored cursor is the same text before and after. Parts already written by an earlier run are unchanged.

- **A PostgreSQL `json[]`, `jsonb[]`, `interval[]`, `oid[]` or enum array column now delivers; an Oracle `NUMBER` or `FLOAT` of infinity and an Oracle `INTERVAL DAY TO SECOND` with a sub-microsecond fraction now stop the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) instead of writing a changed value (behaviour change).** Through the previous release a one-dimensional array of those PostgreSQL element types was refused with the message that blames multi-dimensional arrays, so the column could not be exported; it is now delivered as a list of the element texts (`json`/`jsonb` as JSON text, `interval` as an ISO 8601 duration, enum as its label, `oid` as an unsigned `Int64`), and a genuine multi-dimensional array is still refused with the same message. Through the previous release an Oracle `NUMBER` or `FLOAT` holding infinity (what `FLOAT` arithmetic that overflows 9.99E125 stores) was delivered as the finite number `1E125` with exit 0, and an `INTERVAL DAY TO SECOND(7..9)` value was written at microseconds with a per-column warning; both now refuse the run, naming the column. An exact `1E125` is refused too, because the client prints it with the same bytes as infinity. Nothing written before the upgrade changes: a part already delivered keeps its values, so re-export a table whose Oracle `FLOAT` or `INTERVAL` column held such values. The remedy for a refused column (verified on Oracle 23ai Free): select `TO_CHAR(col) AS col` in the export query, which delivers the server's own text (infinity prints as `~`, an interval as `+000000001 02:03:04.000000005`); a column without such values, and an interval that holds only microseconds, export as before. A run that used to exit 0 on a `FLOAT` or `INTERVAL DAY TO SECOND(7..9)` column holding these values now exits 5, and the interval's warning (`fidelity=lossy`) is gone, as the mapping no longer loses digits.

- **A BigQuery load of a date or timestamp outside BigQuery's range is refused by rivet before any write, as `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` (exit 5).** Behaviour change. BigQuery holds `0001-01-01` to `9999-12-31` in `DATE`, `DATETIME` and `TIMESTAMP`, and fails the whole load job on a value outside it. Before, rivet staged the part and BigQuery rejected the job (`RIVET_LOAD_WAREHOUSE_REJECTED`), for example a MySQL `DATE '0000-01-01'`. **Now** `rivet load` reads the footer statistics of each staged part of a plan holding a date or timestamp column and stops before the write, naming the column, the value and the range, in every load mode. The check applies to BigQuery only: Snowflake delivers such years as text forms and ClickHouse keeps its own check. A part whose footer holds no statistics is not refused for BigQuery, which fails such a load itself. Tables and state written before the upgrade are untouched: a config that loaded is not refused, one BigQuery rejected is now refused earlier by a coded stop and a partitioned BigQuery load reads each footer twice. **What to do:** cast the column to text in the export's `query:` to keep the value, or correct it at the source, then re-export.

- **Behaviour change**: a SQL Server `time` column of scale 7 (the bare `time` default) is delivered as a nanosecond time of day (`Time64(ns)`, ClickHouse `Decimal(18, 9)`, BigQuery INT64 nanoseconds of day, Snowflake recovered with `TIME_FROM_PARTS`) on batch and on CDC, so the 7th digit (the 100 ns tick) is kept instead of dropped to microseconds. `time(0..6)` is unchanged. A CDC value with a 100 ns digit into a microsecond column is refused instead of truncated. Parts and warehouse tables written before the upgrade keep `Time64(µs)` (ClickHouse `Decimal(18, 6)`): the first run after it reports the column once as `type changed: <column> (Time64(Microsecond) → Time64(Nanosecond))` under the default `on_schema_drift: warn`, and stops under `on_schema_drift: fail`. **An upgraded export that loads such a column into a BigQuery table, or into ClickHouse in `incremental` or `cdc` mode, now stops before writing anything** (`RIVET_LOAD_COLUMN_UNIT_CHANGED`, exit 5) when an earlier run recorded the column at microseconds. **What to do:** declare the column `time` under the export's `columns:` to keep microseconds (the 100 ns digit is dropped, as before; verified from a 0.33.0 state on ClickHouse incremental and CDC); `CAST(<column> AS time(6))` in the export query does the same; `time_ns` takes nanoseconds, and a warehouse table that already holds the microsecond column is then loaded into a new table, or dropped and recreated. Under `on_schema_drift: fail`, run once under `warn`. A MySQL `TIME` takes neither declaration: `time` and `time_ns` over it are refused (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`) at `check` and `run`, batch and CDC; it is delivered as text, with no override.

- **MySQL: the value checksum of a flag column (`TINYINT(1)`, a `bool` override, `BIT`) read a cell by its own any-nonzero rule while delivery reads 0 and 1 only.** A text `0` was checksummed as true, and a value delivery refuses (`2`, `-1`, `255`, `BIT(8)` 5) was checksummed as true, so integrity would have been graded against a value the file does not hold. The checksum, delivery and the stream now read a flag by one rule: 0 is false, 1 is true, any other value is no flag. Delivery and the exit code are unchanged; no state or table written before the upgrade is affected.

- **`rivet load` into ClickHouse refuses a part holding a `DATE` outside 1900-01-01 to 2299-12-31, before inserting anything.** Behaviour change. Before, the load read the footer of a timestamp column only, so a `Date32` column was never checked: the date 2300-01-01 (PostgreSQL, MySQL, SQL Server `DATE`) was stored by ClickHouse as 2299-12-31, silently, and any other date outside the range (`0001-01-01`, `9999-12-31`, `1899-12-31`, a PostgreSQL BC date) was refused by ClickHouse as `RIVET_LOAD_WAREHOUSE_REJECTED`. **Now** a part, pushed or pulled through a named collection, whose `Date32` column holds a value outside the range, or whose footer has no min/max statistics for it, is refused by rivet with `RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE` (exit 5, a refusal) naming the column and the value, as for a timestamp; nothing is inserted. A script that matched `RIVET_LOAD_WAREHOUSE_REJECTED` (environment, retried by cause) for such a date must match the new code. `rivet check` now grades a ClickHouse `Date32` column `warn` with the range, as it does a timestamp. A table loaded before the upgrade is not touched: a 2300-01-01 it already holds as 2299-12-31 stays so, and no new load of the same data succeeds. **What to do:** cast the column to text in the export's `query:` (for example `CAST(d AS CHAR)` on MySQL, `d::text` on PostgreSQL) to keep the value, or correct it at the source; to check a table loaded earlier, count the source rows `>= '2300-01-01'` against the table's `2299-12-31` rows.

- **A MySQL `TINYINT(1)` flag holding a value outside 0 and 1 was delivered as `true`; it is now refused.** Behaviour change. A `TINYINT(1)` (or `TINYINT(1) UNSIGNED`) column read as a boolean delivered 2, 5, -1, 127 or 255 as `true` with exit 0 in a batch export and in a CDC stream. **Now** a `TINYINT(1)` column (also under a `bool` override) delivers 0 as `false`, 1 as `true` and NULL as NULL, and refuses any other value `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column and the value, before a part is written and before a stream's checkpoint moves; the column stays `Boolean`, and `BIT(1)` is unchanged. Parts and tables written before the upgrade are untouched; rows already delivered as `true` keep that value. **What to do:** correct the values to 0 and 1, or declare the column `columns: { c: int64 }` to carry the number as it is; after a stream refusal, follow the re-baseline step the refusal prints.

- **Behaviour change: a MySQL `TIME` column is delivered as `Utf8` text (`[-]hh:mm:ss.ffffff`, `rivet.text_form: time_beyond_day`), where it was `Time64(µs)`, so a duration of 24 hours or more, or a negative one, is kept instead of stopping the run.** A MySQL `TIME` is a signed duration from `-838:59:59` to `838:59:59`; a value outside `00:00:00..24:00:00` (for example `25:30:15`, `838:59:59` or `-00:00:01`) was refused `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) by batch and CDC, because `Time64(µs)` is a time of day. **Now** every `TIME` value is delivered, batch and CDC, as text with the sign, at least two hour digits and six fraction digits (`25:30:15.000000`, `-838:59:59.000000`, `14:30:00.123456`). A `columns: { <column>: text }` override on a `TIME` is refused as before. Parts and warehouse tables written before the upgrade keep `Time64(µs)`; the first run after it reports the column once as `type changed: <column> (Time64(Microsecond) → Utf8)` under the default `on_schema_drift: warn`, and stops under `on_schema_drift: fail`. **What to do:** under `on_schema_drift: fail`, run once with `on_schema_drift: warn` (the run reports the retype and stores the new schema, the next run under `fail` passes); a warehouse table that already holds the `Time64` column is loaded into a new table or dropped and recreated, as for any column retype.

- **Behaviour change: a MySQL `BIT(64)` column is delivered as `UInt64`, where it was `Int64`, so a value with bit 63 set is kept instead of stopping the run.** A `BIT(64)` holding a value of `2^63` or more (for example `b'1000000000000000000000000000000000000000000000000000000000000000'`) was refused `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) by batch and CDC, because `Int64` holds half of the 64-bit values. **Now** every `BIT(64)` value is delivered, batch and CDC, in a column typed `UInt64` (`u_int64`, as `BIGINT UNSIGNED`); `BIT(1)` stays `Boolean`, `BIT(2)` to `BIT(63)` stay `Int64`. A `columns:` override on a `BIT(64)` column is read as before: `int64` still refuses a value past `i64::MAX`. Parts and warehouse tables written before the upgrade keep `Int64`; the first run after it reports the column once as `type changed: <column> (Int64 → UInt64)` under the default `on_schema_drift: warn`, and stops under `on_schema_drift: fail`. **What to do:** under `on_schema_drift: fail`, run once with `on_schema_drift: warn` (the run reports the retype and stores the new schema, the next run under `fail` passes), or write `columns: { <column>: int64 }` to keep `Int64` (a value past `i64::MAX` is then refused as before).

- **The MySQL type mapper had no table that pinned what each native type becomes.** The PostgreSQL, SQL Server and Oracle mappers each have one, and a refactor of the MySQL mapping could change a delivery form, a fidelity or the override pairs a type reads with no offline test naming the type. **Now** `the_mysql_type_table_is_pinned` pins, per MySQL wire type, the Rivet type, the Arrow type, the delivery form, the fidelity and every source-to-target override pair `override_table` reads, through the shared helper in `src/types/characterization.rs`. Rows that are known reds carry their `known_red.py` class (`# red:CLASS`); rows another change is moving (`TINYINT(1)`, `BIT`, `TIME`) carry `# under-change` and pin today's behaviour. No product code changed.

- **Behaviour change**: a nanosecond zoned timestamp column (SQL Server `datetimeoffset(7)`, or a `timestamp_tz_ns` override) now lands in BigQuery as INT64 UTC nanoseconds since the epoch, as the naive nanosecond timestamp already did. Before, the load declared TIMESTAMP over the Parquet nanosecond column: BigQuery read every value as microseconds (1970-01-02 03:04:05 came back as 1973-02-01 20:03:20) or rejected the load with `RIVET_LOAD_WAREHOUSE_REJECTED`. A table written before the upgrade holds those wrong TIMESTAMP values and is not rewritten: drop it and reload, or declare the column `timestamp_tz` under the export's `columns:` to keep a microsecond TIMESTAMP (sub-microsecond digits dropped). Other targets and `datetimeoffset(0..6)` are unchanged.

- **The PostgreSQL, SQL Server and Oracle type mappers had no table that pinned what each native type becomes.** A refactor of how native types map to Rivet types could change a delivery form, a fidelity or the override pairs a type reads, and no offline test would name the type. **Now** one table per engine (`the_postgres_type_table_is_pinned`, `the_mssql_type_table_is_pinned`, `the_oracle_type_table_is_pinned`) pins, per native type, the Rivet type, the Arrow type, the delivery form (native, text form or unsupported), the fidelity and every source-to-target override pair `override_table` reads; one helper in `src/types/characterization.rs` renders the lines and prints every differing row. A row that is a known red carries its `known_red.py` class (`# red:CLASS`), checked against the ledger, so a renamed or removed class fails the test; a row another change is moving carries `# under-change`. No product code changed.

- **`rivet check` and `doctor` refuse a `mode: cdc` export whose first baseline run would be refused, before any row is read.** Behaviour change. The first `rivet run` of a CDC export with `initial: snapshot` (or `backfill:`) writes its baseline through a batch leg. Before, `check` and `doctor` exited 0 over an export whose baseline leg that run then refused: a column the export's `format:` cannot write (a `format: csv` export of a column typed `decimal(39..76, s)`, a nanosecond timestamp or a list: `RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED`, exit 1), a column no Arrow type carries and no `columns:` entry declares (`RIVET_TYPE_UNSAFE_MAPPING`, exit 1), and a `columns:` override the source reader cannot build (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, exit 1). **Now** `check` (with and without `--type-report`) and `doctor` stop at the same point with the same code while the baseline is pending, that is while the destination's `snapshot/_SUCCESS` marker is absent. `check` never opens the state database; once the marker is present the baseline is done and is not admitted again, so an export that already ran its baseline is not refused. `rivet plan` does not plan a CDC export and is unchanged. A refusal `run` raises only after it has read rows (`RIVET_SOURCE_VALUE_UNREPRESENTABLE`) or from the stream's own prerequisites (`RIVET_SOURCE_CDC_PREREQUISITE`) is unchanged. Files, state and tables written before the upgrade are untouched: a config `run` already refused is now refused earlier by `check` and `doctor`, and a config `run` ran is not refused. One divergence: when the state database records the baseline done but its `snapshot/_SUCCESS` marker is gone, `run` skips the baseline and `check` admits it again; restore the marker or run `rivet run` once. **What to do:** switch the export to `format: parquet`, or cast or drop the column in the query, or declare a type the reader can build under `columns:`.

- **A MySQL ENUM or SET label holding a character outside the Basic Multilingual Plane (an emoji, for example) was delivered as `?` by CDC.** Behaviour change. MySQL prints such a label as `?` in every catalog rendering (`information_schema.columns`, `SHOW COLUMNS`, `SHOW CREATE TABLE`), and the stream read the labels from the catalog, so the cell was a changed value with exit 0. **Now** the labels come from the binlog table map (`binlog_row_metadata = FULL`, which a CDC run already requires) for every column whose label the catalog cannot spell; a column whose labels the catalog spells exactly is read as before. When the table map carries no labels for such a column, a cell holding a `?` label stops the run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) naming the table, the column and `SET PERSIST binlog_row_metadata = FULL;`, never a `?`. An ENUM declared with a hex literal (`enum(x'..')`) that the catalog refused before is now delivered when the table map lists its labels. Rows and checkpoints written before the upgrade are untouched; a row already delivered as `?` stays so until the table is re-snapshotted (`cdc.initial: snapshot` after emptying the destination). **What to do:** nothing for a source on `binlog_row_metadata = FULL`; otherwise run `SET PERSIST binlog_row_metadata = FULL;` and re-run.

- **Behaviour change**: a SQL Server `datetime2(7)` or `datetimeoffset(7)` column (scale above 6) is delivered as a nanosecond timestamp (`Timestamp(ns)`, ClickHouse `DateTime64(9, 'UTC')`) on batch and on CDC, so the 7th digit (the 100 ns tick) is kept instead of dropped to microseconds. `datetime2(0..6)`, `datetime` and `smalldatetime` are unchanged. A nanosecond timestamp holds 1677-09-21..2262-04-11: a value outside it stops the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (before the upgrade it landed at microseconds over 0001..9999). A scale-7 column that the keyset or chunk key refusal (`RIVET_PLAN_CHUNK_KEY_UNUSABLE`) used to stop is now admitted, and `rivet init` scaffolds it. Remedy for the old landing: declare the column `timestamp` (or `timestamp_tz`) under the export's `columns:`. Warehouse tables written before the upgrade are not rewritten, and BigQuery lands every nanosecond timestamp column, naive or zoned, as INT64 nanoseconds since the epoch (verified live), so a BigQuery table written before the upgrade as TIMESTAMP changes type: declare the column `timestamp` or `timestamp_tz` to keep it. **An upgraded export that loads such a column now stops before writing anything** (`RIVET_LOAD_COLUMN_UNIT_CHANGED`, exit 5, also from `check`, `plan`, `doctor` and `apply`): it applies to a `load:` block into BigQuery, or into ClickHouse in `incremental` or `cdc` mode, whose earlier run recorded the column at microseconds. **What to do:** declare the columns the message names `timestamp` / `timestamp_tz`, then run and load as before (verified from a 0.33.0 state on BigQuery incremental and CDC and on ClickHouse incremental); `timestamp_ns` / `timestamp_tz_ns` takes nanoseconds into a warehouse table you build anew. ClickHouse `full` replaces its table and is not stopped. `rivet apply` of a sealed plan whose config does not load reads the source and refuses only when a column the state records at microseconds is now delivered at nanoseconds and the config does not show that no warehouse table keeps its type: for an unset `${...}` variable the refusal (`RIVET_CONFIG_SECRET_UNSET`) names it, to be set in the environment of `apply`; for a missing or invalid config it carries that error and asks to repair or restore the file. A sealed plan is made again after a declaration. The check reads the load spec recorded in the state database, so a run on an empty state is not stopped.

- **`rivet check`, `plan` and `doctor` refuse a batch export whose column the run cannot write, before any row is read.** Behaviour change. Before, `rivet check`, `plan` and `doctor` exited 0 over two kinds of export that `rivet run` then refused: (1) a column the export's `format:` cannot write, that is a `format: csv` export of a column typed `decimal(39..76, s)` (a PostgreSQL `NUMERIC(60,10)` or a `columns:` override to one), a nanosecond timestamp or a list, and a `format: parquet` export of a negative-scale decimal; (2) a column no Arrow type carries and no `columns:` entry declares (PostgreSQL `cidr`, `inet`, `money`, an unbounded `numeric` or a `numeric[]`, and the unmapped types of MySQL, SQL Server and Oracle). **Now** `run`, `check`, `plan` and `doctor` stop at the same point, under `--strict` and without it, with the coded refusal `run` already gave: `RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED` (exit 1) for (1) and `RIVET_TYPE_UNSAFE_MAPPING` (exit 1) for (2). The text of the (2) refusal changed: it reads ``N column(s) need a `columns:` declaration`` followed by the column, its source type and the reason, where `run` used to print `N column(s) have no safe Rivet mapping`; a script that matched the old text must match the code. A refusal `run` raises only after it has read rows (a value that does not fit a declared narrower type, `RIVET_SOURCE_VALUE_UNREPRESENTABLE`) cannot be decided before reading and is unchanged. Files, state and tables written before the upgrade are untouched: a config `run` already refused is now refused earlier by the other commands too, and a config `run` ran is not refused. **What to do:** for (1) switch the export to `format: parquet` (or to `csv` for a negative-scale decimal), or cast or drop the column in the query; for (2) cast the column in the query (PostgreSQL `net::text AS net`), or declare its type under `columns:` where the engine accepts that override (a PostgreSQL `cidr` does not accept `string`, so cast it).

- **`source.columns_from: grants` is now accepted on SQL Server, batch and CDC (behaviour change; closes #713, part of #711; supersedes #1050).** Through the previous release a SQL Server config carrying the key was refused at load with `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`, and a login granted `SELECT` on some columns of a table (`GRANT SELECT ON dbo.t (id, name)`) was refused by the server at `SELECT *`. **Now** a SQL Server source with `columns_from: grants` delivers only the columns the server says the login may `SELECT` (`HAS_PERMS_BY_NAME(..., 'COLUMN')`): batch reads and the baseline snapshot select only them, and the change stream is read from a capture instance made of exactly them. SQL Server enforces the stream itself: the capture instance's change function returns nothing to a reader that may not `SELECT` every column it captures, so an instance that holds a column the login may not read, or leaves a readable one out, is refused with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) naming the columns and the `sys.sp_cdc_enable_table ... @captured_column_list` statement that fixes it. An unreadable key, or no readable column, is refused with `RIVET_SOURCE_COLUMNS_UNREADABLE`. A grant change while a run is open is seen at the next batch read and refused with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) with nothing of that batch delivered. **What to do:** create an instance over the readable columns, point `cdc.capture_instance` at it, grant the login `SELECT ON SCHEMA::cdc`, and re-baseline the export with `cdc.initial: snapshot` (a checkpoint taken on the old, wider instance cannot resume on the new one and is refused as a log gap); verified by the `live_cdc_column_grants_mssql` cells. No state or table written before the upgrade changes: configs that carried the key were refused before, and configs without it read as they did.

- **A MySQL DATE, DATETIME or TIMESTAMP column whose zero or partial dates were written as NULL claimed `rivet.fidelity: exact`, and `validate` and `--reconcile` passed without saying so (#994).** Behaviour change. The #951 decision stands: the value is NULL and the run warns with the per-column count. **Now** the field metadata of every MySQL `date`, `datetime` and `timestamp` column (batch and CDC) is `rivet.fidelity: compatible`, because a zero date can sit in any such column and the label is written before the first row is read; the run records the per-column count in its manifest as the additive field `nulled_cells`, `rivet validate` prints it as the warning `RIVET_VERIFY_CELLS_WRITTEN_AS_NULL` (the verdict and the exit code are unchanged) and the `reconcile` row of a run summary names it after the counts. Parquet written before the upgrade keeps `exact` in its metadata and manifests written before it carry no count; nothing is rewritten. **What to do:** a consumer that read `rivet.fidelity: exact` as "no value was changed" should read `compatible` on these columns as "a zero or partial date may be NULL" and take the count from the run warning or `rivet validate`; `--strict` does not refuse `compatible`.

- **A `query:` export keyed on a SQL Server `datetime2(7)` or an Oracle `TIMESTAMP(9)` column, and a CDC export checked before its load, were admitted by `rivet check` and the run where `rivet load` refuses (behaviour change; refs #964).** A `query:` export that selects a SQL Server `datetime2(7)` or an Oracle `TIMESTAMP(7..9)` column as its `pk:` recorded no sub-microsecond fact (the fact was read from a table catalog a query has none of), so `check` exited 0 and the load collapsed rows that differ below a microsecond; and `rivet check` of a CDC export exited 0 where `rivet load` exits 5 with `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`. **Now** the fact is read from the query's own result description (`sys.dm_exec_describe_first_result_set` on SQL Server, the cursor on Oracle) and `check` admits the keys of a CDC export by the same function as `load`. **Changed stop:** a `query:` export or a CDC export keyed on such a column that `check` passed is now refused `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5. **What to do:** declare the column `timestamp_ns` under `columns:` (or name a `pk:` that does not depend on it), `rivet state reset --export <name>`, run and reload; tables already loaded keep their column type, so drop the change log and view first. **Upgrade:** `rivet check` reads the source live and refuses at once; `rivet load` reads the spec the last run recorded, so it refuses after the next `rivet run` of the export re-records it.

- **`rivet state copy --to` names a corrupt SQLite source as corrupt (behaviour change; see #917).** Through the previous release a source file that is not a SQLite database was refused as `RIVET_STATE_COPY_SOURCE_EMPTY` ("holds no state to copy"), which sent the operator to name another file while the one named was damaged. **Now** it is refused as `RIVET_STATE_FILE_CORRUPT` (same exit 1) with the remedy to restore it from a backup or name the file that holds the state; an empty, missing or table-less source keeps `RIVET_STATE_COPY_SOURCE_EMPTY`. No state or table written before the upgrade changes: the copy refuses before it reads or writes any row. **What to do:** restore the file from a backup, or point the copy at the config whose `.rivet_state.db` holds the state.

- **SQL Server: a parallel keyset export keyed on a `datetimeoffset` column up to `datetimeoffset(6)` no longer stops with `RIVET_SOURCE_QUERY_FAILED` (error 241).** With `parallel:` above 1 and a `chunk_by_key` of type `datetimeoffset(0..6)`, the sampler read each split point as a driver debug dump (`DateTimeOffset(Some(...))`), so every range query failed `Conversion failed when converting date and/or time from character string`. **Now** a split point is read as the same ISO text with its offset (`2024-01-01 00:01:00.000000 +00:00`) that a delivered row carries, and SQL Server casts it back to the key's own type. A `datetimeoffset(7)` key is admitted since it is delivered at its own nanosecond precision, and reads the same text; one declared `timestamp_tz` (microseconds) over `datetimeoffset(7)` stays refused by `RIVET_PLAN_CHUNK_KEY_UNUSABLE`; every other key type reads the same text as before. No state, table or config changes.

- **A MySQL stream delivered every non-zero value of an integer column declared `bool` as `true` (#995).** Behaviour change. A `columns: { c: bool }` override over a SMALLINT, MEDIUMINT, INT, BIGINT, BIGINT UNSIGNED or TINYINT other than `TINYINT(1)` was read by a CDC run as `value != 0`, so 2, 300 or 18446744073709551615 became `true` with exit 0 where the batch export already refused any value outside 0 and 1. **Now** the stream refuses such a value `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5) naming the column, the value and its row, before any part of that batch is written and before the checkpoint moves; 0, 1 and NULL are delivered as before; the same refusal now applies on PostgreSQL, SQL Server and Oracle streams. Parts and tables written before the upgrade are untouched; a stream that already delivered a non-flag value as `true` keeps those rows. **What to do:** remove the `bool` override for the column (or correct the values to 0 and 1), then follow the re-baseline step the refusal prints.

- **`source.columns_from: grants` is now accepted on PostgreSQL (behaviour change; refs #712).** Through the previous release a PostgreSQL config carrying the key was refused at load with `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`, and a CDC run without it read `SELECT *` and every column of every decoded row. **Now** a PostgreSQL source with `columns_from: grants` delivers only the columns the account may `SELECT` (column-level and table-level grants, judged by the server with `has_column_privilege`): a batch read selects only them, and the change stream drops the others from every row of a captured table while the slot output is parsed, before it is buffered, spilled or written (data minimisation, not access control: logical decoding does no column privilege check, so the values still reach the rivet process; `rivet check` and the run log say so). The readable set is read once before the anchor; a grant change seen at the next batch read, or between that read and the stream open, is refused with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) with nothing of the batch delivered, and a re-run resumes under the new grants. An update of hidden columns only is not delivered under `REPLICA IDENTITY FULL`; under the default identity it is delivered with the readable columns, because the slot carries no old image. An unreadable key or no readable column is refused with `RIVET_SOURCE_COLUMNS_UNREADABLE`. State and tables written before the upgrade are untouched: a config without the key reads and delivers every column as before, and a config that carried the key never ran. **What to do:** nothing for configs without the key; to use it grant the account `SELECT (<columns>)` on the table and `REPLICATION`, and set `REPLICA IDENTITY FULL` on the table if an update of hidden columns only must not be delivered.

- **`source.columns_from: grants` is now accepted on MongoDB (behaviour change; refs #715).** Through the previous release a MongoDB config carrying the key was refused at load with `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`. **Now** a MongoDB source with `columns_from: grants` delivers only the fields of a view of the collection whose single stage is a `$project`: a batch read goes through the view and is refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` when the account can read the collection itself, no view or two views expose it, the view is not a single `$project` or drops `_id`, or the connection holds no credentials; a CDC run watches the collection and removes the hidden fields inside the server's change-stream pipeline (data minimisation, not access control; `rivet check` and the run log say so), delivers no row for an update of hidden fields only and still advances the checkpoint. A batch read of a view no longer sets `noCursorTimeout`, which the server refused with code 168. State and tables written before the upgrade are untouched: a config without the key reads and delivers every field as before, and a config that carried the key never ran. **What to do:** nothing for configs without the key; to use it on MongoDB create `db.createView('<view>', '<collection>', [{$project: {<field>: 1}}])` keeping `_id`, grant the account `find` on the view and `listCollections` on the database, and (batch) no `find` or `changeStream` on the collection itself. The `mongo-auth-rs` compose profile (port 27021) is the new stand of the cells.

- **Behaviour change: `source.columns_from: grants` is accepted on Oracle sources (it was refused at config load) (refs #714).** Oracle has no column-level SELECT privilege (`GRANT SELECT (col)` is ORA-00969), so the readable set of a table is every column the account may `SELECT *` (INVISIBLE columns are left out, as `SELECT *` leaves them) or none: a table the account may not read is refused with `RIVET_SOURCE_COLUMNS_UNREADABLE` and the remedy "GRANT SELECT on the table to the account" instead of a raw ORA-41900, an unreadable key is refused naming `load.pk`, and `rivet check` and the start of a change-stream run state that the policy is data minimisation, not access control (the capture account's LogMiner views and the redo carry every column). Remedy for an existing Oracle config that wants the old refusal: remove `columns_from:` from `source:`; configs without the key are unchanged.

- **`tuning.statement_timeout_s` did not reach the parallel keyset range sampler: its `COUNT(*)`, `OFFSET`, catalog, `MIN`/`MAX` and snap-seek reads ran with no statement timeout on every engine, so a run with `statement_timeout_s: 10` saw one sampler `COUNT(*)` run 14 s on PostgreSQL.** **Now** each sampler read is cancelled at the run's budget (PostgreSQL `SET LOCAL statement_timeout` in its own transaction, MySQL `max_execution_time`, SQL Server a cancelled batch, Oracle a call timeout), and `statement_timeout_s: 0` leaves it unbounded as before. A seek that times out (`MIN`/`MAX`, a snap seek, a density probe) takes the existing path: a warning, every row still delivered, fewer workers. A `COUNT` or `OFFSET` read that times out on the row-percentile path (catalog estimate under 10M rows) fails the run with `RIVET_SOURCE_STATEMENT_TIMEOUT` naming `tuning.statement_timeout_s`.
- **Behaviour change, `parallel: N` over a table the catalog puts under 10M rows:** a sampler read that takes longer than `statement_timeout_s` (300 s under the default `balanced` profile, 120 s under `safe`, none under `fast`) used to finish and now fails the run before any row is written, exit 1, with no checkpoint or part left behind. **What to do:** raise `tuning.statement_timeout_s` above the longest sampler read (the statement log shows it as `SELECT COUNT(*) ... _rivet_pk_cnt`), set it to 0 for the export, or index the key so the sampler seeks. Verified: the same export, first with the budget below the read and then with `statement_timeout_s: 0`, fails with the code and then delivers every row. State, checkpoints and parts written before the upgrade need nothing: the sampler's reads write none.

- **Behaviour change: SQL Server CDC refuses a captured `char`/`varchar`/`text` column whose codepage differs from the database's.** The capture job stores such a column in the database codepage, so a character outside it (Cyrillic in a Latin1 database, any non-ASCII in a UTF8-collated column) reached the warehouse as `?` with exit 0. **Now** `rivet run` stops at open with `SOURCE_CDC_PREREQUISITE`, naming each `schema.table.column`; `nvarchar` columns and columns sharing the database codepage are unaffected. **What to do:** change the column to `nvarchar` (or give it the database collation), re-enable the capture instance, and run again; rows already delivered as `?` stay in the warehouse and must be re-read with a fresh snapshot.

- **A `columns:` override the source reads fine was refused as `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` after the override table landed.** SQL Server `smallint`/`int` declared `decimal`, Oracle `DATE`/`TIMESTAMP` declared `date`, and Oracle `BOOLEAN`/`INTERVAL` declared `string` were missing from the table although the readers convert them, and a CDC export was graded against the batch table although a stream builds its cells through the CDC cell builder (MySQL `BIT(64)` as `decimal(20,0)`, MySQL `TIME` as `string`, PostgreSQL `int` as `string`). **Now** those pairs are read again, and a stream override is refused only when the cell builder cannot build the declared type. `check` also stops on a text value declared `uuid` with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, as `run` does. **Changed stop:** an Oracle `NUMBER` with a scale declared `float4` or `int`, a `double` declared `float4` and a MySQL `DOUBLE` declared `float4` stay refused by the table on every engine. **What to do:** declare `float8` or the column's own decimal type, or CAST in the export's `query:`.

- **Parallel keyset (`chunk_by_key` + `parallel: N`) counted every row of the source and then skipped through the key index to each percentile before the first worker started, so setup cost grew with the table: on a 4M-row PostgreSQL table it read 4M rows sequentially and 10M index entries on top of the export itself (since 0.23.0, #1059).** **Now** rivet reads the table's row estimate from the catalog (PostgreSQL `reltuples`, MySQL `TABLE_ROWS`, SQL Server `sys.partitions`, Oracle `NUM_ROWS`; never a count). Under 10M rows the ranges are the same exact row percentiles as before. At 10M rows or more, or with no estimate, the sampler reads the key's MIN and MAX, splits that span evenly by value (integer, float, uuid, date, timestamp or text) and snaps each cut to the next existing key by an index seek: no count and no offset skip at any table size. An integer key is cut into 16 ranges per worker (at most 256), at most N running at once. Every row is still read exactly once and every row of one lead value stays in one range; resume and checkpoints are unchanged.
- **Incremental parallel keyset on a PostgreSQL `uuid` key failed with `function max(uuid) does not exist`.** The run's upper bound is now read by an index seek (`ORDER BY key DESC`), which works for every key type the cursor reads.
- **`apply --pool --split` on a keyset key the catalog puts at 10M rows or more now cuts its units by key value**, from the same seeks, instead of counting the table.
- **Behaviour change, above 10M catalog rows or with no estimate (a `query:` export, an unanalyzed table):** the ranges are balanced by key value, not by row count, so a skewed key gets uneven ranges, down to a single worker with the existing warning; an integer key now writes up to 16N range part files (`pk_w0` … `pk_w255`) instead of N, with at most N source connections at a time. If the server cannot read a split point back, the keys above the last good cut stay in one range with a warning instead of failing the run. **What to do:** nothing for an evenly spread key (a sequence, a random or time-ordered uuid) or a table under 10M rows; for a skewed key above 10M rows, run it with `parallel: 1` or a range `chunk_column`. Exports written before the upgrade need nothing: the range layout is planned per run and stored with the run's ranges.

- **A PostgreSQL CDC export pointed at a slot created with another output plugin failed on the first line it could not parse.** Behaviour change. A `cdc.slot` that already existed with the `pgoutput` or any non-`test_decoding` plugin was read as `test_decoding` text and stopped with an uncoded parse error. **Now** the open stops before any read with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) naming the slot and its plugin; a `test_decoding` slot, the only kind rivet creates, is read as before. `cdc.publication` is accepted on PostgreSQL exports (default: the slot name), refused on other sources, and refused when two exports resolve to the same name; the stream does not read it yet. Existing slots, checkpoints and tables are unchanged. **What to do:** nothing for a slot rivet created; for a slot another tool created, drop it (`SELECT pg_drop_replication_slot('<slot>')`) and re-baseline, or set `cdc.slot` to a new name.

- **Nightly Recall named the pinned carrier releases in `GATE_ENV` but never downloaded them, so every control that runs beside an older rivet failed with "names no file: the pinned release was not downloaded" and its seed read NO-CONTROL; the previous release was never passed at all, so the cells that run beside it recorded a skip.** **Now** `make seeded-recall` passes `RIVET_PREV_RELEASE_BIN` from the one `PREV_RELEASE_BIN` the gate recipes already use, and the recall job runs `make release-oracle-prev-bin` before its shard. The two `pg_edge_decimal_negative_scale_*` cells pin the refusals the override table and the type policy give (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, `RIVET_TYPE_UNSAFE_MAPPING`, exit 1, column named) instead of a Parquet writer message neither path reaches.

- **Behaviour change: the flat `_id` column of a MongoDB export was labelled `rivet.native_type = objectid` and `rivet.fidelity = exact` over int, string and mixed `_id` values (#996).** Every batch and CDC part carried that label in its Parquet field metadata since the first release, whatever the collection held. **Now** the label follows the lowest and highest `_id` of the collection: all ObjectId keeps `objectid` / `exact`; one other BSON type is named (`number (int, long, double or decimal)`, `string`, `date`, ...) with `logical_string`; more than one type is `mixed` with `logical_string`. The value of every cell, the column's Arrow type, the schema-drift check and the state are unchanged. **What to do:** a reader that keys on `rivet.native_type = objectid` for a collection that does not hold ObjectIds must read the new name; nothing else changes.

- **`rivet check`, `rivet doctor` and `rivet plan` passed configs that `rivet run` refuses.** Behaviour change. Each pre-run command kept its own copy of a run decision (override admission, missing relation, settle and strict columns, the `{partition}` token of a `partition_by` export), so a config could pass `check` and stop at `run`. **Now** one planning module plans and admits every batch export exactly as `run` does, and `check`, `doctor` and `plan` call it and stop before the first write; they refuse with the code `run` would raise. `rivet plan --output <file>` on a `partition_by` export now refuses to seal with `RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED` (it used to write an artifact that `rivet apply` then refused). Files and tables written before the upgrade are unchanged. **What to do:** run `rivet check` on every config; for a `partition_by` export run `rivet run` or `rivet apply <config.yaml>` instead of sealing a plan.

- **The edge-value type matrix was hand-run, one engine and one warehouse at a time, and its tables went stale the day they were written.** Every native type of every source engine, its edge values and today's expected verdict lived in `dev/type_edge_matrix` markdown, apart from the ledger the seeds were built from. **Now** `docs/type-capability-matrix.yaml` holds every native type of PostgreSQL, MySQL, SQL Server, Oracle and MongoDB with an `edges:` list per row; an edge is a SQL literal or `{v, x, bigquery, snowflake, clickhouse}` with a verdict of `exact`, `null`, `form:TEXT` or `refuse:CODE@stage`, and a defect carries `NAME!` in front. One module (`type_matrix.py`) builds the seed tables and grades every cell from that row, so the seed path and the expected verdict can no longer drift. `property_no_silent_null_load` grades the cells read back from ClickHouse and DuckDB (the stand lane) and from BigQuery and Snowflake (the new `no_silent_null_load_cloud` lane), each against the source and a second reader, never rivet's own validate line; the lane is census-graded, so an unreachable warehouse is a skip and never a pass. The known defects of the hand-run are accepted reds in `known_red.py`, dated and named by class, so the gate is green today and turns red when behaviour changes either way. Also fixed: `gcp.bq_rows` stopped at the first result page, and the temporal grader ignored digits past the microsecond.

- **A zero `batch_size`, an empty or NUL destination `path`, an export name over 200 bytes and a source URL of another engine's scheme are refused when the config is read.** Behaviour change. Before, `rivet check`, `validate`, `metrics` and `journal` accepted them (exit 0), `batch_size: 0` ran as 1, and `plan`, `load`, `compact`, `reconcile` and `repair` stopped at their own precheck before naming the config error; MongoDB accepted all four. **Now** every command stops with `RIVET_CONFIG_VALUE_OUT_OF_RANGE`, `RIVET_CONFIG_PATH_UNSAFE` or `RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH` (exit 1) before it connects. The URL scheme is checked at load for an inline `url:`, a set `url_env` and a readable `url_file`; an unset variable is still reported when the run resolves it. Files, state and tables written before the upgrade are untouched. **What to do:** write `batch_size: 1` or more (or drop it), give `path:` a directory, shorten the name, and make `source.type` match the URL scheme.

- **Two refusal remedies named commands that do not exist, and the oversized-value stop opened with a code the registry does not hold.** Behaviour change in the words only. `RIVET_CLI_REPORT_INVALID` now says to pass the report `rivet reconcile --format json --output <file>` wrote (it named `rivet reconcile --report`); `RIVET_PLAN_ARTIFACT_STALE` now says to apply the plan as it is with `rivet apply --force` (it named `--force` after `rivet plan`); the oversized-value stop (`RIVET_SOURCE_VALUE_TOO_LARGE`, exit 1) no longer prints a second `RIVET_VALUE_TOO_LARGE:` prefix in its text. A script that matched `RIVET_VALUE_TOO_LARGE` in the text matches `RIVET_SOURCE_VALUE_TOO_LARGE` instead. Files, state and tables written before the upgrade are untouched. **What to do:** nothing.

- **An unreachable source stopped with no code.** Behaviour change. A run whose source host does not resolve, refuses the port, times out, or refuses the login stopped with the driver's words and no `RIVET_*` code on PostgreSQL, MySQL, SQL Server, Oracle and MongoDB. **Now** every such stop is `RIVET_SOURCE_CONNECT_FAILED`, with the same words after the code. The exit class is unchanged for these stops (exit 2 when the cause is transient, otherwise 1); a scheduler that matched the words can match the code. Files, state and tables written before the upgrade are untouched. **What to do:** nothing; match `RIVET_SOURCE_CONNECT_FAILED` instead of the driver text.

- **A SQLite state file that cannot be opened stopped with no code.** Behaviour change. A `RIVET_STATE_URL=sqlite:<path>` (or a state beside the config) whose file or directory cannot be opened stopped with a bare `unable to open database file` and no `RIVET_*` code. **Now** the stop is `RIVET_STATE_NOT_WRITABLE`, naming the path and the driver's reason; the exit class follows the code (exit 1, retry decided by the cause). State written before the upgrade is untouched. **What to do:** make the state file and its directory writable, or point `RIVET_STATE_URL` at a writable path.

- **Security**: `rivet validate` (and the `--validate` gate of a run) masks the credentials the object store put in its own error text before it writes a failure's detail, so an Azure SAS token spelled without `sig=` no longer reaches the `--output` file or the terminal through the OpenDAL error's `uri:` field when the manifest, `_SUCCESS` marker or listing read fails. Behaviour change: the detail line of a `manifest read error`, `_SUCCESS read error` or `destination listing error` now shows `***` where the token stood; nothing persisted before the upgrade changes, and the exit code and error code are the same.

- **The nightly delta graded `nightly[crash|compile error]` NEW from a child's own refusal: the gate echoes a failed read of an old field release (`error: unexpected argument '--clickhouse-url' found`) into its stderr, and the crash marker matched every line that starts with `error: `.** **Now** a compile error is read by cargo's own shapes (`error[Exxxx]: `, `error: could not compile`, `aborting due to`, `failed to run custom build command`, `linking with`), so a child's refusal no longer reads as a crash. **What to do:** nothing.

- **The release gate's `fix_cells` stage went red with 54 STALE rows the moment the baseline moved from v0.32.2 to v0.33.0, because its three hand-kept ledgers (`GREEN_ON_PREV`, `FIX_SCOPE`, `NO_LIVE_CELL`) still named fixes the new baseline already contains.** **Now** every ledger entry is keyed by its fix commit and an entry whose commit is in the baseline tag's history is inert, so a release bump never turns the stage red and no ledger needs a hand edit at the bump; the 53 stale entries are removed and the one fix since v0.33.0 that credits no live cell (`29e487eb`, the S3 signer) names the offline test that sees its defect. **What to do:** nothing; a `GREEN_ON_PREV` entry now carries its fix commit as `(sha, reason)`.

- **Harness (hosted gate)**: the live slices of the hosted half are cut by the measured minutes of each module (`dev/release_oracle/module_minutes.json`, refreshed from a run's nextest logs with `python3 -m dev.release_oracle.module_minutes refresh RUN_ID`), not by test count, so one slice no longer takes 79 minutes while another takes 47, and a test added to one module no longer moves unrelated modules between slices. A module missing from the table is priced at its test count times the slowest measured rate and is dealt after every measured one. The planner still refuses a slice whose estimate is over `SLICE_CEILING_MIN`, now 70 on the re-measured basis.

- **The paired gate report marked every live red NEW and moved a red between runs when the slice cut moved it.** A live cell red in a slice collapsed into one key per slice (`nightly[gate|live/-] FAIL`), and gate-history keyed an exit by its slice number, so the same red in a different slice read as a new one. **Now** a red is keyed by its cell (`module::test`) in `paired_report`, `nightly_delta`, `gate_history` and the ledger (`known_red.cell_of`, `cell_key`, `cells`); the ledger match on that key alone decides KNOWN or NEW, a NEW red that the previous run held in another slice is MOVED (`--prev-run-id`, default the run before it), and a warning heading a cell's first line no longer changes its key. The first gate-history line after this change differs from the one before it in every live red key.

- **A cursor's nullability was read by the column's output name, so `COALESCE(c, d) AS c` over a nullable `c` was refused `RIVET_PLAN_CURSOR_NULLABLE` on SQL Server and Oracle, and a PostgreSQL view over a nullable column was admitted (#947, see #966).** **Now** SQL Server and Oracle claim a column nullable only when the query selects a table column as it is (`c`, `t.c`, `c AS x`, `*`) and that table column is nullable in the catalog; an aliased expression is not claimed either way, so `CAST(c AS BIGINT) AS c` over a nullable `c` is no longer refused there (behaviour change against unreleased #947; the remedy for a NULL-holding expression is `incremental_cursor_mode: coalesce`). PostgreSQL follows a view column through the view's definition to its base column, so a view over a nullable column is refused and one over a NOT NULL column runs as before. **What to do:** nothing.

- **Security**: an Azure SAS token (and the other credentials rivet reads from an environment variable for Azure and S3 destinations) is registered when it is read and masked by value as `***` in every log line and error text, so a SAS spelled without `sig=` no longer reaches the retry WARN on stderr or the validate output file through the OpenDAL error's `url:` field.

- **Behaviour change (S3 destinations)**: the S3 signer uses only the configured identity. Static keys (`access_key_env` / `secret_key_env`) are signed with the configured `session_token_env` only, never an ambient `AWS_SESSION_TOKEN`; `allow_anonymous: true` sends unsigned requests and ignores every ambient `AWS_*` identity. `allow_anonymous: true` beside `aws_profile` or any key field, and `session_token_env` without `access_key_env` + `secret_key_env`, are now refused with `RIVET_CONFIG_DESTINATION_AUTH_INVALID` (exit 1) at config load. Remedy: remove `allow_anonymous` to sign with the configured keys, or remove the key fields to go anonymous; add the missing key fields beside a session token. (see #920)

- **Harness**: the two never-recovers GCS token-endpoint tests (`gcp_auth::token_endpoint_tests`) run on a paused tokio clock, so the production backoff (rivet's mint loop, the `retry_layer` and opendal's own credential retry) is no longer slept through; they drop from ~79 s to 0.02 s with the same call counts (`/token` asked 6 times). `tokio` gains the `test-util` feature as a dev-dependency only.

- **An `oracle://` service name or a `sqlserver://` database written percent-encoded reached the driver with its `%XX` bytes, and a `sqlserver://` bracketed IPv6 host without a port was refused (#705, #706).** `oracle://u:p@h/ORCL%2Edomain` connected to a service literally named `ORCL%2Edomain`, and `sqlserver://u:p@h/Sales%20DB` to a database literally named `Sales%20DB`, so a URL built by an encoder failed with a listener or `Cannot open database` error; `sqlserver://u:p@[::1]/db` stopped with `mssql url port not a number: 1]`. **Now** both parsers share one percent-decode and one bracket-aware host/port split: the service and the database are decoded like the user and password, and a bracketed host without a port defaults to 1433. **Changed stop:** an Oracle service name that holds `/` after decoding (`a%2Fb`) is refused with `RIVET_CONFIG_SOURCE_URL_INVALID` as a raw `/` already was. **What to do:** nothing for a service or database written plain; a name that really holds a literal `%` must now be written `%25`.

- **A `columns:` override the source cannot convert was written as NULL, ignored, or stopped with no code.** Behaviour change. Since the override feature, a pair such as a MySQL text column declared `int64` with a non-numeric value wrote NULL, a MongoDB `_id`/`document` override was silently ignored, and many pairs stopped with an uncoded driver error, while `rivet check` passed the same config. **Now** one table per engine decides, before any row is read, whether the source converts each overridden column to its declared type; `rivet check` and `rivet run` both read it, on every mode including `cdc` and on MongoDB, and an unconverted pair stops with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) naming the column, its native type and the declared type. A value the converter cannot represent in a pair it does convert stops with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` instead of NULL. Files and tables written before the upgrade are unchanged; a config that relied on the old NULL or on an ignored MongoDB override now stops at `check`. **What to do:** run `rivet check`; for each refused column remove the override, or CAST the column to the declared type in the export's `query:`.

- **Harness: the slowest offline tests no longer dominate the shard clock.** The four opendal GCS token tests in `src/gcp_auth.rs` run their write on a paused tokio clock, so the load-retry and export-retry backoffs of the real opendal and production retry layers elapse at once (42 to 87 s each down to under 0.1 s; the `/token` call counts they assert are unchanged). The `property_refusal_names_true_cause` matrix runs its cells as independent jobs on a bounded pool and reads each `--help` text once (474 s down to 127 s on a loaded 10-core Mac; the verdict file keeps its cell order and content). The `flat_rss` release-oracle cell seeds a decimal column on the SQL engines so a decimal-handling regression moves the memory curve.

- **`rivet init` wrote configs that depended on state it did not hand over, and a one-table CDC baseline that no timeout could survive.** For an incremental `query:` export `init` wrote `pk: auto`, which `rivet load` could not resolve against any state other than init's own (`RIVET_LOAD_PRIMARY_KEY_MISSING`); and `init --mode cdc` over one table wrote `initial: snapshot`, one full `SELECT` that `statement_timeout_s` stops on a large table. **Now** `init` reads the source primary key and writes `pk: [..]` explicitly when it scaffolds an incremental `query:` export loaded into a warehouse, and a one-table MySQL or PostgreSQL `public` CDC export whose table can be paged by a key gets `backfill: auto` with a paged batch export beside it, as two or more tables already did; a one-table export that cannot be paged keeps `initial: snapshot`. **What to do:** nothing for existing configs; regenerate with `rivet init` to get the new shape, or write `pk: [..]` by hand.

- **Harness**: the Rust test-data seeder (`src/bin/seed`, the `dev-seed` feature and `RIVET_SEED_I_KNOW`) is deleted. Fixtures are native files per engine (`seeds/fixture/{postgres,mysql,mssql}.sql`), deterministic formulas over the row number, applied and verified by `python3 -m dev.pytools.seed_fixture`; `make seed-postgres|seed-mysql|seed-mssql|seed-release` call it.

- **The hosted half of the release gate only ran when somebody started it, and left no record of the nights between runs.** **Now** `.github/workflows/gate-hosted.yml` also runs on a schedule on the head of main (a night with no new commit is skipped), and a `history` job appends one line per graded run to `history.jsonl` on the `gate-history` branch (verdict, test counts, self-skips, minutes per slice, red keys, and the new and fixed red keys against the previous line of the same ref) with the run's own token; only that job holds `contents: write`, nothing is ever pushed to main, and a failed write never fails the run the tag reads. Every line names the ref it was graded under (`ref`, `ref_name`, `ref_type`, `event`, `run_id`, `run_url`, and `workflow_sha` when it is not the graded sha), its key is sha + ref + run id, and `gate_history.py show --ref X|--sha Y` prints the lines; the run name, every check run of the hosted half, the verdict artifact (`hosted-verdict-<ref>`) and the verdict job summary carry the ref. **What to do:** nothing; a hosted run made before this change is not read by `release.py --halves` (its job and artifact names carry no ref), dispatch a new one.

## 0.33.0 — 2026-11-13

**Upgrading from 0.32.2 — read these first:**

- **State migration v38 → v39** (the table `run_shape`, the byte-shaping settings a run was opened with). The first run of 0.33.0 migrates the state and leaves the v38 copy beside it; 0.32.2 refuses a v39 state (`RIVET_STATE_SCHEMA_NEWER`), so the way back is that copy (`docs/reference/state.md`, "Rolling back an upgrade"). The v39 migration only adds the table; a rollback leaves it in place and the previous release ignores it.
- **An export reached under another source address is refused with `RIVET_STATE_CURSOR_SOURCE_RESPELLED` instead of re-reading the table.** **What to do:** `rivet state accept -c <config> --export <name>` moves the progress to the key the config names.
- **A first load that failed no longer makes the target rivet's own, so a retry onto that existing table is refused with `RIVET_LOAD_TARGET_NOT_RIVETS`.** **What to do:** if the table is what that first load left, drop it and re-run.
- **A named destination credential stops the run instead of falling back to another credential.** A GCS `credentials_file` that is not a service-account key, an S3 `aws_profile` with no static keys, and one chooser for every leg of a run (#829). **What to do:** point `credentials_file` at a service-account key or remove it; give the profile static keys or remove `aws_profile`.
- **A CDC stream whose checkpoint file is gone is refused instead of re-anchored at the current position.** **What to do:** restore the checkpoint file, or `rivet state reset -c <config> -e <export>` to accept the gap, or re-baseline with `cdc.backfill:` or a fresh `initial: snapshot`.
- **A CDC checkpoint that another stream owns is refused with `RIVET_SOURCE_CDC_CHECKPOINT_SHARED`; `rivet cdc` now writes an owner record beside its checkpoint.** **What to do:** give the command a `--checkpoint` of its own; if the command is finished and the export should continue from where it stopped, delete `<checkpoint>.owner` and run the export again.
- **A Snowflake config that names `load.connection:` stops at config load.** **What to do:** write the connection lines under `load:` instead of `connection:` (the Snowflake entries of this section).
- **A `mode: cdc` export on Snowflake that names neither `cdc.backfill:` nor `cdc.initial: snapshot` is refused at config load (`RIVET_CONFIG_LOAD_BLOCK_INVALID`).** **What to do:** add one of the two, or write `load.layout: log_view` (the Snowflake entries of this section).
- **Snowflake's default layout changed: an incremental or CDC export that writes no `load.layout:` gets a base and a buffer, where it got a changelog and view.** **What to do:** write `load.layout: log_view` to keep the view (the Snowflake entries of this section).
- **`load.layout: log_view` (changelog + current-state view) is deprecated: it keeps working unchanged in 0.33, including as the BigQuery default for incremental exports and CDC streams without a backfill; a later release moves these to base + buffer with a way to convert existing tables. New configs should use the base + buffer layout (add `cdc.backfill:` or `cdc.initial: snapshot` to a CDC stream).**
- **`rivet compact` on a Snowflake `log_view` table reports `skip_reason: log_view`, not `warehouse_never_compacts`.** **What to do:** key scripts on the JSON `skip_reason` (the compact entry of this section).
- **`rivet init --snowflake-role ""` is refused with `RIVET_CLI_VALUE_INVALID` (exit 1).** An empty `--snowflake-role` names no role. **What to do:** leave the flag out to use the user's default role.
- **A stored composite cursor that is not a value tuple of its `chunk_by_key` is refused with `RIVET_STATE_CURSOR_INCOMPARABLE` (exit 5), and nothing is read.** **What to do:** `rivet state reset -c <config> --export <name>` starts the cursor over with a full pass.
- **A malformed secret name is refused with `RIVET_CONFIG_SOURCE_CONNECTION_INVALID` (exit 1).** A `url_secret` or `password_secret` that is not `projects/<project>/secrets/<secret>` (optionally with `/versions/<n>`) is refused, and so are two of `password`, `password_env` and `password_secret` set together. **What to do:** name the secret in that form and set one password source.
- **`RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE` (exit 6, internal) is new in 0.33.** `rivet load` and `rivet compact` raise it when Snowflake or BigQuery answers in a shape rivet does not read, when an object-kind probe returns a code outside 0, 1, 2 and 4, or when a compaction range bound has a type the key cannot read. **What to do:** report it with the message.
- **Changed stops: a run that exited 0 before now stops by code.** Each has its entry below with the remedy:
  - `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT` (exit 5), an incremental load whose cursor lands as text or whose key column lands finer-collapsed (#938);
  - `RIVET_SOURCE_ID_TYPES_MIXED` (exit 5), a MongoDB CDC export with a keyed load over `_id` values of more than one BSON type, with an explicit key (#939) or the default `pk: auto` (#968);
  - `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5), a PostgreSQL CDC table with a `bit` or `bit varying` column (#950);
  - `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5), a resume, `reconcile` or `repair` of an unfinished run after an edit of `compression`, `columns`, `meta_columns`, `max_file_size` or another byte-shaping setting (#954);
  - `RIVET_PLAN_CURSOR_NULLABLE` and `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5), an incremental `cursor_column` that can hold NULL or cannot be rendered (#947); `rivet doctor` now stops with the same codes (#984);
  - `RIVET_CONFIG_REMOTE_PLAINTEXT` (exit 1), a remote `http://` ClickHouse `load.url`, Slack webhook or BigQuery endpoint (#953, #971);
  - `RIVET_VERIFY_DELIVERY_ABSENT` (exit 3), `rivet validate` over a prefix whose recorded delivery is gone (#956).
- **Also in this release, not a stop: a MySQL zero or partial date written as NULL now prints a WARN and a `fidelity` row in the summary (#951); the value is still NULL at exit 0.** See the known issues below. A `redact` panic on a percent-encoded query key that decodes to a multi-byte character is fixed (#973).

**Known issues in 0.33.0 — accepted for this release, each closes in 0.34** (each is a GitHub issue named below; the type-override ones are also entries of the release gate's known-red ledger with a dated reason):

- **A value can change or become NULL while the run exits 0 (silent):**
  - a MySQL zero or partial date (`0000-00-00`, `2026-00-00`) is written as NULL, and `validate` and `reconcile` do not see it (#994); select the column as text (`CAST(col AS CHAR)`) to keep the value;
  - a MySQL `BIT(64)`, `TIMESTAMP NULL` or `BIGINT UNSIGNED` column under a type override is delivered as NULL or as a changed value (#995);
  - a non-NULL source value is written as NULL by a converter arm of a type override: MySQL text, binary, bit or decimal under a date, timestamp, int or float override (#913);
  - an override reported `fidelity: exact` while the value changed: an integer to a narrower decimal wraps, text or integer to bool, an Oracle `NUMBER` `1E125` to `float4` becomes `inf`, a negative-scale decimal is scaled the wrong way (#913);
  - `rivet validate --depth full` exits 0 over such a cell, because it answers from rivet's own fingerprint and not from the source (#914);
  - a type override on a MongoDB `_id` or `document` column is accepted and the column is delivered as VARCHAR (#915);
  - the MongoDB flat `_id` column is labelled `objectid` and exact for int, string and mixed `_id` values (#996); a keyed Mongo CDC load refuses mixed `_id` types and does not yet keep documents whose `_id` differs only by BSON type (#926);
  - a SQL Server CDC character outside the column codepage reaches the warehouse as `?` (#963);
  - a graceful stop of a SQL Server run at `FirstPartStaged` exits 0 (#965);
  - a stop leaves a staged `.tmp` file, and a re-run after a fault duplicates rows (#919).
- **A pre-run check disagrees with the run:** `check`, `doctor` and `plan` pass type overrides that `run` then refuses or fails on (#912, #918); a run refused for a wrong-type override can carry the wrong exit class or no code (#916); `check` exits 0 where `rivet load` exits 5 for a CDC load key, and a `query:` export skips the sub-microsecond key check (#964); the cursor nullability check does not yet cover aliased expressions on Oracle and SQL Server or PostgreSQL views (#966).
- **Secrets:** an Azure SAS token reaches stderr and the `validate` output file through the OpenDAL error (#922); an endpoint with an `@` in its userinfo passes the loopback check and reaches a LAN host (#921); the S3 signer uses the ambient AWS identity and `allow_anonymous` still signs requests (#920); a BigQuery server that echoes the `Authorization` header in a 401 body gets it printed in stderr and `--summary-output`, because warehouse error text is not masked.
- **Oracle CDC does not load into a warehouse yet** (ADR-0037; the release gate's known-red ledger, 2026-11-12).

- **Thirty-two more seeded-defect classes were source patches that needed their own build of rivet.** **Now** they are `seeded!` switches in the one `seeded` build, and the shipped binary holds none of that code; behaviour of rivet is unchanged. **What to do:** nothing.

- **The pre-push commit-message rules refused every branch cut from an integration branch.** The hook graded each commit after `merge-base origin/main HEAD`, so a closing keyword in a commit already merged into `pre-0.34.0` blocked every later push. **Now** the hook grades only the commits no remote branch holds, and `commit_violations` passes a multi-word range to git as separate arguments (self-tested). **What to do:** nothing.

- **`dev/pytools/release.py` could tag only the exact commit the gate graded, so a harness-only commit after a green gate needed a new full gate.** **Now** `--graded-sha A` tags a descendant whose diff touches only harness, test and docs paths and whose release binary has exactly the SHA-256 the gate recorded for A (`binary_sha256` in `timings.jsonl`); a record without the hash, another path or a different hash keeps the refusal. `docs/release-checklist.md` also states which reds block a tag. **What to do:** nothing; build the descendant with `RIVET_GIT_SHA` set to A's stamp when using the flag.

- **Behaviour change: `rivet doctor` now stops with the cursor refusals `run` gives, instead of exiting 0 over an incremental export `run` refuses.**
  Before, `rivet doctor` passed (exit 0) for an export whose `cursor_column` can hold NULL or has a type the cursor cannot render, while `rivet run`, `check`, `plan` and `apply` ended `RIVET_PLAN_CURSOR_NULLABLE` or `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5). A pre-run check did not name what `run` would do.
  **Now**, once the source answers, `doctor` asks the source about the `cursor_column:` of each `mode: incremental` export, through the one admission `run` uses, and prints an `Incremental cursor <export>.<column>` line (in the text report and in `--json`): `[FAIL]` with the refusal message and exit 5 `RIVET_PLAN_CURSOR_NULLABLE` or `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` for a refused cursor; `[OK]` for an admitted one; `[OK]` naming the cause for a source that cannot be asked about the column, as `run` warns about it. Configs with no incremental export print and exit as before.
  **What to do:** the same as for `run`: make the cursor column NOT NULL, or set `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:` and run `rivet state reset -c <config> --export <name>` once; for an unrenderable type use an integer, text, date, timestamp or uuid column, or `mode: chunked` / `full`. A CI step that ran `rivet doctor` over such a config and passed will now fail until then.

- **Twenty-four more seeded-defect classes were source patches that needed their own build of rivet.** **Now** they are `seeded!` switches in the one `seeded` build, and the shipped binary holds none of that code; behaviour of rivet is unchanged. **What to do:** nothing.

- **Every seeded-defect class was a source patch that needed its own build of rivet.** **Now** eleven of them are `seeded!` switches compiled only under the cargo feature `seeded`, and the shipped binary holds none of that code; behaviour of rivet is unchanged. **What to do:** nothing.

- **`rivet validate` exited 0 on a prefix whose delivery the state records and the destination no longer holds.** A prefix with no `manifest.json` and no `_SUCCESS` was read as a legacy run (`legacy_run`, exit 0) even when the state held a successful run of that export at exactly that destination, so a gate `rivet validate && deploy` passed over a delivery that had been removed or a destination that had moved. **Now** a batch export whose prefix holds neither file fails with `RIVET_VERIFY_DELIVERY_ABSENT` (exit 3) when `run_status` records a `success` run of that export at that destination, and the message names the remedy. **Behaviour change:** a state written before the upgrade counts, so `validate` can now exit 3 on a prefix that exited 0 before; it is the same prefix the earlier run delivered and the destination lost. A prefix never delivered (no `success` run of the export at that destination), a prefix with no state file (none is created), a `failed`, `interrupted` or `running` run, another export's run, another `{date}` and a CDC export are unchanged: `legacy_run`, exit 0. A state that cannot be read cannot prove a prefix was never delivered, so `validate` refuses with `RIVET_STATE_FILE_CORRUPT` instead of exiting 0, and only when the prefix holds no manifest. **What to do:** restore the prefix from a backup, or deliver it again with `rivet run --export <name>` (for an incremental or chunked export run `rivet state reset --export <name>` first, so the run starts over instead of continuing from its stored progress). A `{date}` prefix removed on purpose (a retention sweep) also exits 3 under `validate --date <that day>`, because the state still records its delivery; validate the days that are kept. A `_SUCCESS` without a manifest still fails (`RIVET_VERIFY_MANIFEST_MISSING`, exit 3), as before.

- **Redacting text that held a percent-encoded URL query key could panic.** A key such as `?%FFn=` decodes to a multi-byte character, and the password-keyword check sliced it by byte. **Now** the check compares bytes, so any text is redacted without a panic. **What to do:** nothing.

- **The remote-plaintext and cloud-endpoint gates now read a URL the way the HTTP client does.** They decided by the text of the URL, so `http:/host:8123`, `http:host:8123`, `ht<TAB>tp://host:8123` and `http://host\@127.0.0.1:8123` passed as non-`http://` or as loopback while the client sent the ClickHouse loader password and every row, the Slack webhook secret, the BigQuery OAuth bearer token or the uploaded rows to `host` in cleartext. **Behaviour change (changed stop):** these URLs are now refused: a ClickHouse `load.url`, a Slack `webhook_url` and `RIVET_BQ_API_ENDPOINT` with `RIVET_CONFIG_REMOTE_PLAINTEXT`, an S3/GCS/Azure `destination.endpoint` with `RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE`; so is a plaintext-gated URL that does not parse (an empty `load.url`, `http://[::1`, a port above 65535, a comma host list), with `RIVET_CONFIG_REMOTE_PLAINTEXT` and a message that does not print the URL. The refusal names the host the client dials (lowercased, port omitted when it is the default 80, non-ASCII as punycode). A loopback the client normalises (`http://127.1`, `http://0x7f.1`) is now accepted, and `http://127.0.0.1\@host` is accepted because the client dials `127.0.0.1`. Exit codes are unchanged (1). **What to do:** write the URL as `https://host:port` (ClickHouse: `load.ca_file:` for a private CA; `load.allow_plaintext: true` on a path you already trust), or `http://127.0.0.1:port` for a local emulator; fix a URL the refusal says does not parse. State and tables written before the upgrade are not touched.

- **Behaviour change: a MongoDB `mode: cdc` export whose `load:` leaves `pk` at its default now stops with `RIVET_SOURCE_ID_TYPES_MIXED` (exit 5) over `_id` values of more than one BSON type, as an explicit `pk: [_id]` does.** The `_id` type guard ran only for a `load:` that spelled its key columns, while `pk: auto` (the default) resolves to the source key `_id` at load, so a collection holding `{_id: 1}` and `{_id: "1"}` collapsed to one view row at exit 0. **Now** the guard reads the same answer the load plan does: `auto`, an omitted `pk` and explicit key columns are keyed, only `pk: none` or no `load:` block is not. The snapshot, the stream open, the change of a second type, `rivet check` and `rivet load` refuse, and the checkpoint records `idt` for these exports too (an older checkpoint without it reads as none and gains it with its next save). **What to do:** nothing for a collection of one `_id` type or an export with `pk: none`. Otherwise load the collection with `mode: full`, or make its `_id` values one BSON type, drop the change-log table, delete the CDC checkpoint and run again for a fresh snapshot.

- **Behaviour change: a MySQL zero or partial date (`0000-00-00`, `0000-00-00 00:00:00`, `2026-00-00`) written as NULL left no trace.** Batch and CDC runs wrote NULL for such a DATE, DATETIME or TIMESTAMP cell since the first release, with no log line and nothing in the summary, so a column that lost values looked the same as one that never had them. **Now** the value is still NULL and the exit code is still 0, and the run prints a WARN naming the column and the count (``column `d`: 2 MySQL zero or partial date value(s) written as NULL``) and the batch summary gains a `fidelity` row with the same counts. Tables and files written before the upgrade are unchanged, they already held NULL. **What to do:** nothing; to keep the original value, select the column as text in the export query (`CAST(col AS CHAR)`).

- **Behaviour change: an incremental `cursor_column` that can hold NULL, or whose type the cursor cannot render, is now refused at plan time on PostgreSQL, MySQL, SQL Server and Oracle.**
  Before, a nullable `cursor_column` without `incremental_cursor_mode: coalesce` exported the rows whose cursor was NULL on the first run and never again: a row inserted later with a NULL cursor was lost, with exit 0. A cursor column of a type the cursor cannot render (boolean, time of day, binary, array, a timestamp unit other than microsecond or nanosecond) logged a warning, exited 0 and re-exported the whole table on every run.
  **Now** `rivet check`, `validate`, `plan`, `run` and `apply` (and every partition child) stop before any read: a nullable cursor ends `RIVET_PLAN_CURSOR_NULLABLE` (exit 5), an unrenderable one `RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED` (exit 5); the message names the column and the cause. Nullability is the server's own description of the export query (the catalog `NOT NULL` of the base column on PostgreSQL, the column flag on MySQL, `sp_describe_first_result_set` on SQL Server, the describe metadata on Oracle, confirmed against the catalog of the one table the query reads on SQL Server and Oracle); a column it cannot trace to a table column (an expression over NOT NULL columns, a view column on PostgreSQL, a SQL Server or Oracle query over a join or a subquery) is not claimed either way, and a source that cannot be reached for the check is warned about and not refused. A NOT NULL cursor of a supported type, a nullable primary under `coalesce`, and decimal, text, date, uuid and timestamp cursors run as before.
  **What to do:** make the cursor column NOT NULL (`ALTER TABLE ... SET NOT NULL` once no row holds NULL), or set `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:`; changing the mode changes the progress identity, so run `rivet state reset -c <config> --export <name>` once (the next run re-exports the table). For an unrenderable type use an integer, text, date, timestamp or uuid column, or `mode: chunked` / `full`.

- **The remote-plaintext refusal now covers every place rivet sends a secret, not only the source and state connections.** A ClickHouse `load.url`, a Slack `webhook_url` / `webhook_url_env` and the `RIVET_BQ_API_ENDPOINT` override accepted `http://` on any host, so the loader password and every loaded row, the webhook secret, or the BigQuery OAuth bearer token crossed the network unencrypted. **Behaviour change:** `rivet check`, `rivet run` and `rivet load` refuse such a ClickHouse `load.url`, and a literal Slack `webhook_url`, at config load with `RIVET_CONFIG_REMOTE_PLAINTEXT` (exit 1); a `webhook_url_env` that resolves to a remote `http://` URL is logged as `slack notification not sent` and the run is unaffected; a remote `http://` `RIVET_BQ_API_ENDPOINT` stops the BigQuery load with the same code. Loopback hosts (`localhost`, `127.0.0.0/8`, `::1`) stay allowed. **What to do:** use an `https://` URL (ClickHouse: `load.ca_file:` for a private CA); on a ClickHouse network path you already trust, write `load.allow_plaintext: true`; unset `RIVET_BQ_API_ENDPOINT` or point it at an `https://` or loopback endpoint. Slack and the BigQuery override have no opt-in. The code is new, so no earlier exit changes; `rivet validate` exits are unchanged.

- **A crashed checkpointed run resumed under an edited `compression`, `columns` or `meta_columns` finished with one manifest, one schema fingerprint and `_SUCCESS` over parts of two shapes.** The resume check pinned only the query and the chunk settings. **Now** a run records the byte-shaping settings it was opened with (state schema v39, table `run_shape`) and `run --resume`, the next run over an unfinished run, `reconcile` and `repair` compare them: `query`, `format`, `compression`, `compression_level`, `max_file_size`, `skip_empty`, `meta_columns`, `columns` and `parquet` are pinned, and a plan field added later is pinned by default. **Changed stop (behaviour change):** a resume after such an edit now stops with `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5) instead of exiting 0, on range-chunk, keyset and parallel-keyset runs; so does `reconcile` or `repair` of a run left unfinished under another shape. **What to do:** restore the setting the message names and run once to finish the run, or abandon it with `rivet state reset-chunks -c <config> --export <name>` (range chunks) or `rivet state reset` (keyset) and run again. **Upgrade:** a run left unfinished by an older release has no recorded shape; its first continuation adopts the config as it is then, with a warning, and every later edit is refused. Rolling back to the previous release restores the v38 state from the copy the migration leaves; the `run_shape` table stays and is ignored.

- **Behaviour change: a MongoDB `mode: cdc` export whose `load:` keys the view (key columns, or the default `pk: auto`, which resolves to `_id`) now stops with `RIVET_SOURCE_ID_TYPES_MIXED` (exit 5) when its collection holds `_id` values of more than one BSON type.** Until now such a run exited 0 with only a warning, and the current-state view merged documents whose `_id` render to the same text (int `1` and string `"1"`, an ObjectId and its hex): eight source documents read back as four view rows, and a delete of one removed the other. **Now** the snapshot is refused before it writes, a stream is refused at its open when the collection already mixes types and at the change that would add a second type, and `rivet load` is refused before it appends when the checkpoint records two types. The message lists the types seen. The checkpoint gains a key `idt` (the `_id` types delivered per collection); a checkpoint written by an older release has none, reads as none, and gains it with its next save, and the delivered `_id`, `document` and `__pos` bytes are unchanged. **What to do:** nothing for a collection of one `_id` type, an export with no `load:` block or `pk: none`, or a `mode: full` export. Otherwise load the collection with `mode: full`, or make its `_id` values one BSON type, drop the change-log table, delete the CDC checkpoint and run again for a fresh snapshot. Loading mixed-type `_id` under a keyed load is tracked in #926.

- **Behaviour change: on SQL Server a text key holding a non-ASCII value lost or repeated rows at a page boundary, exit 0.** A boundary literal was typed from the value (`N'...'` for non-ASCII), so a `varchar` key was ordered by the column collation but sought in Unicode rules (`k > N'é''z'` skips rows the `ORDER BY` puts after it). It hit `chunk_by_key` (sequential and parallel), `mode: incremental` on a text cursor, `keyset_incremental` and `--split`. **Now** a non-ASCII boundary is rendered as `ISNULL((SELECT TOP 1 <key> FROM (<query>) WHERE 1 = 0), N'...')`, so the server converts it to the key's own type, code page and collation; an ASCII boundary and every other engine render the same SQL as before. A stored cursor longer than a since-narrowed column is cut to the column length. **What to do:** nothing for new runs; re-run an export that delivered a SQL Server text key with non-ASCII values through `chunk_by_key`, a text `cursor_column` or `--split` with `rivet state reset -c <config> -e <export>` followed by a run, because earlier parts may lack rows.

- **A PostgreSQL CDC change was dropped, or its cells shifted, when a schema, table or column name held the decoder's own separators.** The `test_decoding` reader cut each line at the first `: ` and read column names up to the first `[` and `]:`. A schema called `s: x` made every change of the table vanish: the slot advanced, the run exited 0 with `rows: 0`. A column called `a[b]:c` or `x]: y` was read under the wrong name, with the wrong value, or as a NULL key on a delete. **Now** one quote-aware reader cuts the line once: the relation at the operation, each quoted name at its closing quote. Every change is delivered under the name the source gave it, and a render-then-parse property with hostile names and values pins it. **What to do:** nothing for new changes. Rows a run already dropped are not in the slot any more; re-baseline the stream to recover them (the Recovery steps in docs/cheat-sheet.md, which the refusal also prints).
  **Changed stop:** a `bit` or `bit varying` column on a captured table now stops the run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) before the slot, the snapshot or any file is written; before, the run exited 0 and delivered the decoder's literal `B'110'` where the server's text is `110`. Batch refuses these columns with `RIVET_TYPE_UNSAFE_MAPPING`. **What to do:** change the column to text (`ALTER TABLE <schema>.<table> ALTER COLUMN <column> TYPE text USING <column>::text`), drop the export's slot on the source (`SELECT pg_drop_replication_slot('<slot>')`, the export's `cdc.slot`), then re-baseline the stream (the Recovery steps in docs/cheat-sheet.md, which the refusal also prints): changes already in the slot keep the bit type and refuse again until the slot is dropped, and the re-baseline creates it again at the current position with a snapshot of every row. Tables that hold no bit column are unaffected.

- **Behaviour change: an incremental load whose cursor lands as text, or whose primary-key column lands finer-collapsed, is now refused (exit 5) instead of loading a wrong current-state view with exit 0.** A bare Oracle `NUMBER` cursor lands as text, which a warehouse orders as `99` after `100`, so a row updated across a digit boundary kept its stale version in the view; a SQL Server `datetime2(7)` primary-key column lands at microseconds, so two rows that differ only below a microsecond became one row of the view. **Now** `rivet load`, `rivet compact` and `rivet check` stop with `RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT` (exit 5, that table only) before any warehouse statement, naming the column, its source type and the remedy; no delivered byte changes. **What to do:** declare the column under the export's `columns:` (`VER: int64` or `decimal(p,s)` for the cursor, `timestamp_ns` / `timestamp_tz_ns` for the key, or cast it in the export's `query:`), run the export again and reload; for the key column run `rivet state reset --export <name>` before that run, because parts already extracted hold microseconds (verified on SQL Server into ClickHouse: declaring `timestamp_ns` and running on kept one view row, with the reset both rows). A table already loaded keeps its column type: drop its change log and its view and run `rivet state reset --export <name>` before the run (verified on Oracle into ClickHouse: the old binary left `2 | 99` after `99 -> 100`; the branch refuses, and after the drop, reset and rerun the view holds `2 | 100`, then `2 | 101` after the next update). A spec recorded by `rivet run` before this upgrade does not carry the sub-microsecond fact: run the export once more before the first `rivet load` for the SQL Server key check to see it (`rivet check` reads the source and needs no run). `rivet run` itself is not refused: the stop lands at the load.

- **A credential was held as plain text, so any `Debug` or `Display` of the value that held it printed it.**
  Every credential slot (source `url` and `password`, the CDC and state URLs, the ClickHouse `load.url`,
  the Slack `webhook_url`, `--source`, `--to`, `--clickhouse-url`, Secret Manager values, S3 and Azure keys,
  Google and Snowflake tokens and keys) was a `String` the text scanner had to recognise after the fact.
  **Now** each is a `Secret` that formats as `REDACTED`; its value is read out only where it is sent, and a
  test fails if a new credential field, config property or URL argument is a plain string. `rivet schema
  config` marks every credential property `"writeOnly": true`. Config files and state databases written by
  earlier versions read unchanged. **What to do:** nothing.

- **A relative `url_file` was read under the working directory while state and destination resolved beside the config, so a run from another directory delivered a different database into the config's destination with exit 0.** One config with `url_file: db.url` read whichever `db.url` sat in the directory rivet started from and wrote to the destination and state beside the config: a run from a directory holding its own `db.url` delivered that database's rows under the config's export, exit 0, and `run_status` held two successes for one export from two different source URLs. The same split held for `tls.ca_file`, the Snowflake `load.private_key_path` and the ClickHouse `load.ca_file`. **Behaviour change.** **Now** every relative file a config names (`url_file`, `tls.ca_file`, `load.private_key_path`, `load.ca_file`, `credentials_file`) is resolved once, at config load, beside the config file, from every directory and every command. **Changed stop:** a relative path whose file only the working directory holds (where earlier releases read it) is refused with `RIVET_CONFIG_SECRET_UNSET` (exit 1) naming both places, so an upgrade never reads another file or switches database silently. **What to do:** move the file beside the config (the refusal names the place), or make the path absolute. A cron job that started from the directory holding the file keeps working when that directory is the config's directory. State and tables written before the upgrade are not touched.

- **MongoDB CDC on a sharded cluster of 4.4 or 5.0 failed to open its change stream.** rivet asked every stream for pre-images (`fullDocumentBeforeChange: WhenAvailable`), and a sharded cluster before 6.0 refuses that option with error 51771 (`the 'fullDocumentBeforeChange' option is not supported in a sharded cluster`), so every run on such a cluster stopped before reading a change. **Now** the request goes out only when the server reports 6.0 or later (or when its version could not be read); on 4.4 and 5.0 the stream opens without it and runs in the current-state tier the docs describe (deletes carry `_id` only). Servers 6.0 and later, and replica sets of any version, deliver exactly what they delivered before. **Changed behaviour:** a sharded 4.4 or 5.0 cluster that could not run CDC now runs it; nothing that worked changes. **What to do:** nothing; for pre-images on delete, upgrade to 6.0 and enable `changeStreamPreAndPostImages` on the collection.

- **`rivet schema cli` had no machine-readable list of the commands and what each one must guarantee.** Test matrices kept their own hand-written lists of commands. **Now** every leaf command has one role in a single table, and `rivet schema cli --json` prints each leaf with its role, the executor a pre-run command pairs with, and which of the five product invariants apply to it; a new command without a role does not compile. The default Markdown output is unchanged apart from the new `--json` flag. **What to do:** nothing.

- **`rivet init` scaffolded a different table when a catalog name held a line break.** The export `query:` was a folded `>` block, and a folded block turns a line break plus the next line's indent into one space, so a table named `"nl<LF>      tab"` was scaffolded as the twin `"nl tab"`; a column name used as a bare map key (`#tag`, a trailing space, `&a x`) lost its decimal override or collapsed onto a twin column, and a name in a header or note comment could inject YAML keys. **Now** a query whose names hold a line break or a non-printable character is written as one double-quoted scalar, every other query keeps the folded block byte for byte, decimal override and stream-override keys and `capture_instance` are quoted like every other scaffolded value, and comment text is one line. Behaviour change for those names only: a config generated before by `rivet init` for such a name is unchanged on disk and still names the wrong table. **What to do:** re-run `rivet init` for the table and replace the old config; configs generated for ordinary names need nothing.

- **`rivet state copy` from a SQLite state whose path holds `#`, `?` or `%` copied nothing and reported success.** The copy attached the source as a `file:` URI built from the raw path, so `a#b/.rivet_state.db` was cut at the `#`: SQLite created an empty file `a` beside the directory, the copy reported `20 table(s), 0 row(s)` with exit 0, and the note told the operator to switch to the empty PostgreSQL state. A path holding `%41` read the file under `aAb` when that existed. **Now** the path is percent-encoded into the URI, so the attached file is the file the guard checked, and a source that holds no cursor and no run after the attach stops with `RIVET_STATE_COPY_SOURCE_EMPTY` (exit 1) before the target is touched. A copy from a path without those characters is unchanged. **What to do:** if you ran `rivet state copy` from such a path on an earlier release, the PostgreSQL state it filled holds no rows: drop it, run the copy again, and delete the stray empty file beside the directory.

- **Behaviour change, changed stop: a `columns:` override the source reader cannot build now stops with the coded usage refusal `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1), where it stopped as `RIVET_INTERNAL_TYPE_BUILDER` (exit 6, "report it as a type-support gap").** The internal code reads as a rivet bug and failed the release gate's run-integrity check, but the cause is the operator's declaration. It covered a nanosecond override (`timestamp_ns`, `timestamp_tz_ns`) on any MySQL column (MySQL DATETIME and TIMESTAMP hold at most microseconds), a SQL Server value whose wire type the declared type cannot read (for example a `tinyint` declared `bool`, an `int` declared `float8`, a `date` declared `timestamp`), and a `decimal(p,s)` override with precision above 38 on SQL Server and Oracle. **Now** the refusal names the column, the declared type and the remedy, and `rivet check` and `rivet check --type-report` give the same verdict as the run, except for a `mode: cdc` export, where `check` passes: the CDC plan refuses the nanosecond override, and builds a decimal past precision 38 as a 256-bit decimal. The MySQL, SQL Server decimal and Oracle decimal cases are decided from the column list before any row is read, so they also stop an export whose query returns no rows: an export with such an override over an empty result used to finish with exit 0 and now stops at once (the same export failed at its first non-empty run). **What to do:** declare `timestamp` or `timestamp_tz` on a MySQL column, the column's own `decimal(p,s)` with p <= 38 for a decimal past precision 38 (the refusal says its precision is above 38 and names this rule; it does not print a computed declaration, because only the source column's definition says which scale and integer digits hold its data), or the type the source column holds, or remove the override. Upgrade: nothing was written by the stops this replaces (they ended at the first batch, before any part), so no state or destination step is needed; checked on a MySQL export with `timestamp_ns` (main exit 6, this version exit 1), then the same export declared `timestamp` (exit 0 on both).

- **Behaviour change: a MySQL `columns:` override that the column's values do not fit now stops the run instead of writing NULL for every row.** An integer column (or primary key) declared `float4` or `float8` was delivered as all NULL: `check` exit 0, `run` exit 0, status success, type report `exact`. The same fallthrough wrote NULL for any value of a kind the declared type does not read (for example a `DOUBLE` under `int8`, a `TIME` under `text`). **Now** an integer under `float4`/`float8` is delivered with its values while the float holds it exactly (up to 2^24 and 2^53), and past that the run stops with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5); any other value the declared type cannot read stops with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1). Text that does not parse as the declared type is still NULL, as before. **What to do:** a run that now stops names the column and the remedy: declare `float8` or `decimal(20,0)`, remove the override, or `CAST` the column in the export's `query:`. Files written before the upgrade keep their NULLs and are not repaired: re-export an affected column after the upgrade.

- **A password written as a query pair of `RIVET_STATE_URL` (`?password=…`, `?sslpassword=…`) was printed in clear by `rivet doctor` and by `rivet state copy --to`; a percent-encoded key (`?pass%77ord=…`) was printed by every message that names the URL, error paths included.** The state backend masked only the `user:password@` part with a redactor of its own; the general redactor every log line goes through already masked query pairs. **Now** the state backend has no redactor of its own: every message that names a state URL goes through the general one, so a userinfo, keyword/value or query-pair password is masked in any spelling, and a percent-encoded query key is read decoded. **Behaviour change:** a state URL in a message now shows `postgresql://REDACTED@host/db` instead of `postgresql://user:***@host/db`, so the user name is no longer shown; the full URL stays in your environment. **What to do:** nothing; read the user name from `RIVET_STATE_URL` where you set it.

- **A resumed range-chunk run finalized a manifest declaring a chunk whose `file_log` row was never written.** A run that failed after a chunk's part was written, with the state database refusing the `file_log` insert (a full disk) while the chunk's own row still completed, left a failed manifest declaring that chunk. The resume over that manifest adopted the part without checking the ledger, and the finished run declared more parts than the ledger recorded; the rows were delivered, but the ledger the run is graded by was short. **Now** a resume reads a completed chunk again whenever the ledger holds no row, or a different row count, for the part the manifest declares, whether or not the manifest names it; the old part is left out of the manifest. **Behaviour change:** such a resume exports that chunk once more under a new file name and moves the old part, when the resume's manifest declared it, to `_quarantine/<run_id>/` in the destination, where it stays recoverable; the new manifest names the re-export. State and tables written before the upgrade need no step: only a run that is still unfinished when the new binary resumes it has its ledger repaired this way, and a run that already completed keeps the short ledger it finished with. This change does not clean the prefix of other leftovers: a part that an earlier resume left beside its re-export, and a part of a chunk the ledger never recorded that the resume's manifest did not declare, stay in the prefix on a resume with no manifest or another run's manifest as they did before; only the resume over the run's own manifest moves untracked parts to `_quarantine/`. Delete such a part by hand; `rivet validate` lists it as an untracked object. Resume after `rivet repair` of a failed run reads the repaired chunk again for the same reason (repair logs its part under its own run id), at the cost of one more file in `_quarantine/` when the manifest declared the repaired part.

- **Harness: the nightly live results are ready by 06:30 CET every day.** GitHub fires the `nightly-live.yml` cron 7-8 h late, so a devbox launchd job (`dev/launchd/ai.rivet.nightly-live.plist.example`) dispatches the workflow at 04:00 CET and the cron stays as the fallback. A new first job, `dedupe`, makes a scheduled run skip every other job when a dispatched run on the same commit within 20 h succeeded or is still running; a skipped run is not red and is no longer taken for the last green nightly (the verdict job reads the newest run whose `Nightly verdict` job succeeded). `nightly_dedupe.py --self-test` also fails when a job does not wait on the new `start` job. **What to do:** nothing.

- **A resumed chunked export, or a chunk worker claiming its next chunk, could fail with `database is locked` beside another writer of the same SQLite state file in the same process (a replan, a claim, or a write by a sibling worker).** The in-process write queue let only one writer that had waited past its patience keep its place; a second such writer fell back to SQLite's unqueued busy wait and lost every gap to a sibling committing back to back until the 10 s busy timeout, and the chunk claim never joined the queue at all. **Now** every writer that waited past its patience keeps its place, and the chunk claim takes its turn like any other write, so a replan or claim beside another writer waits for its turn and lands. **What to do:** nothing; state files and exit codes are unchanged.

- **Harness: `make release-oracle-prev-bin` could not fetch a baseline on Linux x86_64.** The latest release came from `gh release list`, and the three pinned carriers from `gh release download --pattern "*aarch64-apple-darwin*"` into hard-coded Darwin file names, so the measuring island (`make release-oracle-island`) ran only on the one machine and OS the Makefile was written on. The baseline and every carrier now go through `dev/release_oracle/field_state.py`, the fetcher the field releases already used (`--fetch-release <dir> <tag | latest>`): the asset for the machine's triple is downloaded from the public release, checked against the release's `SHA256SUMS.txt`, and unpacked where `$(TRIPLE)` (`field_state --triple`) puts it; `latest` is where the public `releases/latest` page redirects (the API answers 403 after 60 calls an hour per address), so `gh` is not needed. On Linux the `-glibc2.28` build is taken when the release publishes one (the default build needs glibc 2.38 and does not start on older hosts) and unpacked under the machine triple's name. A release with no asset for the machine, or one that does not start on it, fails its fetch by name; only the baseline's failure stops `release-oracle-prev-bin`, and a carrier that is missing fails the cells that run it, as before. `tests/offline/field_state_guard.rs` fails when the Makefile spells a triple, `uname` or `gh release` again, and the fetcher's self-test grades a whole, a tampered and an absent asset and the glibc choice. No product behaviour changes. **What to do:** nothing.

- **Harness: the E2E check (the `pre` leg and three live-sweep partitions) runs in the nightly workflow instead of on every pull request.** `E2E scope`, `E2E (pre)`, `E2E (1/3..3/3)` and `E2E matrix` leave `ci.yml` (branch protection no longer lists `E2E (pre)` and `E2E matrix`); `e2e-build`, `e2e` and `e2e-matrix` run in `nightly-live.yml` with the same censuses, and the new `nightly-verdict` job fails the run when any nightly job is red and prints the merges since the last green nightly. The path-scope and leg-planning scripts (`.github/scripts/e2e_scope.py`, `e2e_legs.py`) are removed; the engine ownership of live modules the release gate's `--engines` reads moves to `dev/release_oracle/live_owners.py`.

- **Behaviour change: `rivet state reset --export <name>` of a `partition_by` export now clears the progress of its partitions; before, it printed "State reset" and cleared nothing.** The cursor and progression of such an export are held per partition, under `<name>__<value>`; the reset looked for the declared name only, so the next run exited 0 with `_SUCCESS` and no parquet in every partition, and a destination emptied on the documented advice stayed empty with `validate` green. The refusals that print `rivet state reset --export <name>__2026-01-01` also ended in `RIVET_CLI_EXPORT_UNKNOWN`. **Now** a reset of the declared name clears the export's own rows and every stored partition's rows (cursor and progression), batch by batch of 16 partitions with the export's own rows last, and lists the partitions it cleared; a reset of one stored partition's name clears that partition only; a name whose suffix is no partition label (`events__typo`) is refused with `RIVET_CLI_EXPORT_UNKNOWN`, naming the known exports, and a label the state does not hold (`events__2026-01-02`) is refused with the same code: `state reset` names the partitions it does hold, and the inspect commands say the state holds nothing for it and point to `rivet state show`. Only names that carry a day, month or year label (`2026-01-01`, `2026-01`, `2026`) or `null` are partitions, whatever `partition_granularity` the export has now, so partitions stored before the granularity was changed are cleared by the reset of the export and shown by the inspect commands like any other; an undeclared `events__archive` in the same state directory is not touched by a reset of `events`. `rivet state show` lists the partitions of the declared exports, and `state progression`, `state files`, `state chunks`, `journal` and `metrics` with `--export <name>__<value>` show that partition, and `rivet state accept` on a partitioned export or one of its partitions is refused with `RIVET_STATE_ACCEPT_PARTITIONED`. This holds for an incremental export and for a chunked export with `partition_by` alike (the committed boundary of each partition goes with its cursor; a partition that holds a boundary only is cleared unless every chunk run recorded for it is of another source). The reset takes the run lease of the export and of every partition it clears: while a run holds one, it waits `--lock-wait` seconds (600 by default) and then stops with `RIVET_STATE_LOCK_TIMEOUT`, naming that export and saying `nothing was done` (under `--lock-wait 0` it stops at once with `RIVET_STATE_RUN_IN_PROGRESS`, naming that export and ending `then repeat this command`); a run that takes a partition's lease after that check stops the reset between two batches with the same code, naming how many partitions were already reset and saying the export kept its state, and repeating the command finishes it; it needs no more open files for a family of 1000 partitions than for 10. Partitions stored under another spelling of the source (the default port dropped) go with the reset, and a partition that exists only for another source is neither listed nor cleared. A mode `full` export with `partition_by`, a plain export and an export declared under the name of a would-be partition (`events__x` beside `events`) are unchanged. **What to do:** cursors that partitions already hold from earlier runs are cleared by the first reset after the upgrade; nothing in state needs a step; a reset stopped by a live run is repeated once the run has ended. A reset made before the upgrade that cleared nothing is repeated once, with the destination emptied first if the full pass lands in it too.

- **Behaviour change: a first CDC run that is refused after it created its anchor now releases the anchor (see #852).** `rivet run` creates the PostgreSQL replication slot (or the MySQL, SQL Server, MongoDB and Oracle checkpoint) and records the captured tables before the snapshot legs read anything, so a run refused after that point (a source override wire mismatch, a type builder refusal) left a slot that kept the source retaining WAL, or a checkpoint that a later run read as a stream already begun. **Now** a run that ends in an error on the first run of its stream, with no checkpoint, no baseline marked done and no delivered part recorded before it, drops the slot it created, deletes the checkpoint and forgets the captured-tables record, so the next run starts the stream clean. A slot or checkpoint that existed before the run, or that another stream owns, is never touched, and a run that delivered anything keeps its anchor. The exit code and the refusal code of the run do not change. If the release itself fails, the run keeps its exit and prints `RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED` with the object and the command that removes it. **What to do:** nothing. A slot or checkpoint leaked by an earlier version is treated as one that existed before the run and is kept: remove it by hand (`SELECT pg_drop_replication_slot('<slot>')`, or delete the checkpoint file) if the export never delivered.

- **A MySQL or PostgreSQL connection dropped while a row was being read ended the run instead of being retried.** The driver reports a peer that closes the socket in the middle of a packet as a codec error (MySQL) or a plain connection error (PostgreSQL) with `bytes remaining on stream`, which the retry classifier did not read as a lost connection: the export exited 1 with 0 rows and `retries` 0, while a cut between two queries retried. **Now** a cut inside a row is a lost connection on both engines and the export retries on a fresh connection, exactly as it does for a cut between queries. Genuine MySQL protocol errors (oversized or out-of-sync packets, a bad compressed header) keep their class. No state or table written before the upgrade changes.

- **Behaviour change: `rivet cdc` (with or without `--output`) and `rivet run` with `mode: cdc` refuse a change with a partial row image instead of delivering it.** On MySQL a change written under `binlog_row_image` = `MINIMAL` or `NOBLOB` (a session override counts) was printed to stdout as positional values with no column names (`"after":["C1x"]` for a four-column table), the run exited 0 and the checkpoint moved past it (0.32.2 and earlier); an SQL Server capture instance with fewer columns than its table did the same (`after=[1, 10, 1000]` for a four-column table), and without `--table` it did so with no check at all. A before image short of its column names under a whole after image (`NOBLOB` with only a `TEXT` column changed; `MINIMAL` with every column set) was delivered too: printed positionally on stdout, and written by `rivet cdc --output` and `mode: cdc` as the whole after image with exit 0, where a primary-key move under `MINIMAL` was written as a plain update because the old key could not be read from the short before image (the old key's row stayed live downstream). A partial after image was already refused by `--output` and `mode: cdc`. **Now** every sink stops with `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1, or exit 2 when its cause is transient) before the line or the row, naming the table and the counts, and the checkpoint does not move past it, so a repeat is refused the same way. **Changed stops:** (1) a stdout drain that meets a partial after or before image of a listed table; (2) a stdout drain opened while the MySQL global `binlog_row_image` is `MINIMAL` or `NOBLOB`, even when only unlisted tables were written; (3) a stdout drain of an SQL Server capture instance that omits a column of its table, now with or without `--table`; (4) `rivet cdc --output` and `rivet run` with `mode: cdc` that meet an update whose before image is short of its columns under a whole after image. Whole images, PostgreSQL key-only deletes, unlisted tables and `--max-events 0` are delivered as before. **What to do:** set `binlog_row_image = FULL` for every writer (and enable the SQL Server capture instance with the full column list), then follow the printed steps: for `rivet cdc` alone on MySQL, delete the checkpoint file and drain once to re-anchor; `rivet run` with `mode: cdc` follows the `Re-baseline the stream in one run:` steps the refusal prints (the checkpoint file if there is one, the export's destination files, its `cdc_snapshot` rows, `cdc.initial: snapshot`, and a consuming warehouse load's `<table>__changes` table), because deleting the checkpoint file alone is refused with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5); the open-time refusals print the setting to change instead; changes written before that anchor are not delivered again, so re-sync the consumer from the table. A checkpoint written before the upgrade stays valid and the previous binary resumes the new one's: a pre-upgrade run that already delivered a partial line or row is not repaired (nothing marks it afterwards), a pending partial change is refused on the first run after the upgrade; verified with a run of the previous binary followed by this one on the same checkpoint, then the re-baseline, a FULL update delivered whole and the previous binary resuming the checkpoint.

- **A stop's exit code was read from the words of its message and of the names inside it, so a table called `login_timeouts` or `dns_zones` exited 2 (retryable) on SQL Server, Oracle and MongoDB where PostgreSQL and MySQL exit 1, and a typed transient failure behind a wrapper exited 1.** The exit of an environment stop that carried no typed class was decided by matching words (`timeout`, `dns`, `connection reset`, `temporarily`) in the message, and the message holds the operator's own object names. A MySQL server shutdown (1053) or a SQL Server lock wait that timed out (1222) behind `RIVET_SOURCE_QUERY_FAILED`, a `recoded` stop or `rivet doctor` lost its typed verdict on the way and exited 1. **Now** every environment code declares what decides its exit: a fact (exit 1 whatever the message says), a run-again remedy (exit 2 whatever the message says), or the typed verdict of the failure it wraps (a driver error number, an `io` kind, a SQLSTATE; SQL Server 1205 and 1222 are now decided by the driver number instead of a word in the message: the exit of 1205 is unchanged, but its extra in-run backoff, 1000 ms from the word "deadlock", is now 0, because the number puts it on the same-connection retry with the standard backoff). The numbers that name an object, a column or a privilege the operator chose are typed permanent too, so a column or table called `login_timeout` or `dns_cache` exits 1 on every engine: SQL Server 102, 156, 207, 208, 229 and 230, MySQL 1051, 1052, 1054, 1142 and 1143, and the `ORA-` number the Oracle driver reports for a database error 900, 904, 933, 936, 942 and 1031 (read from the driver's own error number, not from the text). A number rivet does not type, and a wrapper code raised without its cause, still read the words of the message as before. `rivet doctor` exits by the typed verdict of the probe that failed, and the CDC setup hint is chosen by the stop's code and then by an engine `cdc` segment of the message (`cdc:`, `pg cdc:`, `oracle cdc:`) wherever it stands in the chain, not by a `cdc:` echoed inside a driver message. The CDC setup hint is no longer appended to coded stops of class Never, Always, Usage or Refusal. **Changed stop (exit 1 to 2):** `RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ`, `RIVET_DEST_OBJECT_NOT_FOUND`, `RIVET_DEST_UPLOAD_CORRUPTED` and `RIVET_LOAD_RUN_LANDED_DURING_LOAD` now exit 2, because their registry remedy is to run again; a scheduler that retries exit 2 retries them. **Changed stop (exit 2 to 1):** `RIVET_SOURCE_TABLE_NOT_FOUND`, `RIVET_SOURCE_COLLECTION_NOT_FOUND`, `RIVET_CONFIG_FILE_UNREADABLE`, `RIVET_CONFIG_SECRET_UNSET`, `RIVET_DEST_CONTAINER_NOT_FOUND`, `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED`, `RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND`, `RIVET_SOURCE_STATEMENT_TIMEOUT`, `RIVET_CLI_EXECUTABLE_UNRESOLVED` and `RIVET_STATE_FILE_CORRUPT` exit 1 whatever words their message holds; `RIVET_CONFIG_FILE_UNREADABLE` also exits 1 when the read timed out on a network filesystem, where the `io` kind gave 2 before. `RIVET_CLI_CHECK_REPORTED_ERRORS` is declared exit 1 and already exited 1. **Changed stop (exit 1 to 2):** a SQL Server read that waited past `tuning.lock_timeout_s` (1222; a deadlock victim, 1205, already exited 2) is retried in the run like any transient read failure and exits 2 once the retries are spent; on 1222 the first attempt still fails within `lock_timeout_s`, the retry reads again after the backoff. Nothing in state or in written tables changes. **What to do:** nothing, unless a scheduler's retry list was written around the old exit of these codes; docs/reference/errors.md lists the exit of every code.

- **`state reset-chunks` removed the chunk checkpoint of another source, and of a live run (behaviour change).** `reset-chunks` and `reset-chunks --stuck-checkpoints` took the run lease on the config's source, which is empty when the source does not resolve, and then deleted every checkpoint of the export name whatever source wrote it. With `url_env` unset, or from a config of the same export name on another source, a reset passed the lease check of a live checkpointed run and removed its checkpoint; that run ended with `RIVET_STATE_CHUNK_CHECKPOINT_GONE` (exit 5). **Now** both forms remove only the checkpoints of this config's source (plus those from a release before the source was recorded, which belong to no source, and those recorded under another spelling of the same source, such as the default port left out, which are re-keyed onto it first so no resume anchor is left behind), and take the lease on that source. **Changed stop:** `reset-chunks` and `--stuck-checkpoints` now refuse a source that does not resolve with its coded error (`RIVET_CONFIG_SECRET_UNSET` or `RIVET_CONFIG_SOURCE_CONNECTION_INVALID`, exit 1) and remove nothing, even when no checkpoint is stuck; `--stuck-checkpoints` no longer lists, or clears, the exports of another source. **What to do:** set the variable `url_env` names (or fix the source URL) and repeat the command; to abandon a checkpoint written by another config, run `reset-chunks` from that config.

- **A PostgreSQL or Oracle INTERVAL column was written as ISO 8601 text with no `rivet.text_form` label (#851).** The values were already the canonical duration text, but the part's field carried only `rivet.fidelity = compatible`, so a reader could not tell a duration from a free string. **Now** the column is delivered as `Utf8` with `rivet.text_form = iso8601_duration` and `rivet.fidelity = logical_string`, in PostgreSQL batch and CDC and in Oracle batch (Oracle CDC refuses INTERVAL by name). **Behaviour change:** the Parquet field metadata of an INTERVAL column differs from earlier parts (`rivet.fidelity` and the new `rivet.text_form`); the values, the column name, the Arrow type and the load spec's target type are unchanged, and `rivet run` over existing state reports `schema: unchanged`. **What to do:** nothing; parts written before the upgrade stay valid and load beside new ones, and a reader that keys on `rivet.fidelity = compatible` for an interval column should accept `logical_string`.

- **A SQL Server `datetime2` or `datetime` value outside 1677-09-21..2262-04-11 under a `columns:` override of `timestamp_ns` was written as NULL, with exit 0.** Arrow holds a nanosecond timestamp in an `i64`, so a year-1600 or year-2300 value cannot be stored; the converter wrote NULL for it and the run reported success, so a second client read a missing value where the source held one (found 2026-11-06, see #852). **Behaviour change, changed stop:** such a value now refuses the run with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5, was exit 0 with NULLs) naming the column and the value, before any part is written. The same condition on an Oracle `timestamp_ns` / `timestamp_tz_ns` column was already a refusal with the coded `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, exit 1; it now gives the same code and exit 5 as SQL Server, through one function. Values inside the range keep every digit (a `datetime2(7)` keeps its 100 ns tick); a real NULL stays NULL. **What to do:** declare the column `timestamp`, which keeps the full year range at microseconds, or remove the override; or CAST the column in the export's `query:`. Tables written before the upgrade are not changed: a Parquet file or warehouse table written from such a column under the override holds NULLs where the source held values, and is repaired by re-running the export with `timestamp` into a fresh destination (a `mode: full` run, or a `rivet state reset` of an incremental export).

- **Behaviour change: a 5xx, 429 or 408 from Google's token endpoint is retried and then stops as unavailable (exit 2), not as bad credentials (exit 1); a refused grant is asked once.**
  A BigQuery load, or a GCS destination (an export, or a Snowflake, ClickHouse or BigQuery load that reads GCS), whose
  token request to Google's OAuth endpoint was answered with HTTP 500/502/503, 429 or 408, or got no answer, stopped
  with `RIVET_DEST_CREDENTIALS_INVALID` ("ADC token request failed (HTTP 500 Internal Server Error)"), exit 1, no retry,
  and the next run with the same credential succeeded (0.32.2 and earlier). On GCS the stop was worse: opendal wrapped
  the loader's error, so the run stopped with no code at all, exit 1 or 2 by opendal's own flag, after about a minute
  of opendal's backoff and up to 144 asks of the endpoint for one answer. **Now** both token requests (service-account
  key and `gcloud auth application-default login` credential) retry such an answer and a lost connection with rivet's
  bounded backoff (5 retries, a WARN line per retry naming the endpoint and status), and when they run out the stop is
  `RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE`, kind `transient`, exit 2, naming the endpoint and the last status.
  HTTP 400, 401 and 403 (`invalid_grant`, a revoked or expired credential), a request that cannot be built and a
  200 answer that is not a token stay `RIVET_DEST_CREDENTIALS_INVALID`, exit 1. An error code a credential loader
  raises is now read through opendal's wrapper, so the GCS stop carries its code and exit, and the token endpoint is
  asked once for a refused grant and at most six times for an outage per five minutes and credential, under the export
  retry layer (5) and the load retry layer (3) alike. Not covered: a GCS `credentials_file` is exchanged by opendal's
  own signer, which keeps its own retries and codes. **What to do:** let the scheduler retry the same command (Airflow:
  set `retries` on the task); a script that reads exit 1 as final needs no change, and one that retries on 2 now
  retries these. State and tables written before the upgrade are unaffected.

- **Behaviour change: on MySQL and SQL Server, `tls.ca_file` trusted the system store as well as the file (#789).** With `mode: verify-ca` or `verify-full` and a `ca_file`, a server certificate signed by any CA the operating system trusts was accepted, so a config that pinned a private CA still connected to a server holding a public certificate (under `verify-ca` the host name is not checked, so any public certificate passed). **Now** the `ca_file` CA is the only trust anchor on MySQL and SQL Server as on Postgres and MongoDB, and a certificate it did not sign is refused with the TLS handshake error. The release binaries and the Docker image build against patched `mysql`, `tiberius` and `opentls` drivers (forks under rivet-lab, pinned by commit); `cargo install rivet-cli` from crates.io drops the `[patch]` and still trusts the system store beside `ca_file` on these two engines. **What to do:** a MySQL or SQL Server source whose server certificate was signed by a CA other than the one in `ca_file` stops connecting; name the CA that signed it in `ca_file` (MySQL accepts several certificates in one PEM file, SQL Server too), or drop `ca_file` to let the system store decide. Both were verified by the offline cells in `tests/offline/tls_ca_file_sole_anchor.rs`.

- **Behaviour change: on Postgres, `tls.ca_file` trusted the system store as well as the file (#789).** With `mode: verify-ca` or `verify-full` and a `ca_file`, a server certificate signed by any CA the operating system trusts was accepted, although libpq with `sslrootcert` trusts only that file; a config could pin a private CA and still connect to a server holding a public certificate. **Now** the `ca_file` CA is the only trust anchor on Postgres, and a certificate it did not sign is refused with the TLS handshake error. MongoDB already behaved this way. **What to do:** a Postgres source whose server certificate was signed by a CA other than the one in `ca_file` stops connecting; name the CA that signed it in `ca_file` (one certificate per file), or drop `ca_file` to let the system store decide.

- **A URL query password under a compound key reached logs, summaries and the journal in clear (#781).** The redactor masked a query pair only for a key named `password` or ending in `_password`/`-password`, while the keyword/value path masks every key ending in `password`, `passwd` or `pwd`. So `postgres://u:p@h/db?sslmode=require&sslpassword=…&SSLPassword=…` kept both values, and so did `db.password`, `x-passwd` and `MYSQL_PWD` in a query. **Now** one rule governs both paths: every key ending in `password`, `passwd` or `pwd`, in any case, is masked in a URL query. **Changed output:** a query key that merely ends in one of those words (for example `?mypwd=…`) is now shown as `***` in logs, `summary.json` and the journal; nothing delivered changes. **What to do:** nothing; rotate a password that an earlier version may have written to a log or summary under such a key.

- **A MongoDB export whose collection was dropped, or dropped and created again, while it ran ended exit 0 with a `_SUCCESS` marker over the documents read so far.** The collection was checked once, with `listCollections`, and then read with `find`; a `find` on a collection dropped in between returns no documents and no error, the keyset runner reads an empty page as the end of the collection, and a collection created again in between was read as the old one. A keyset, full-scan or parallel `_id`-range run therefore finished clean with the pages it had, and a full load then replaced the warehouse table with them. **Now** the collection is listed before and after every read, its UUID is pinned at the first listing (a parallel run pins it before it samples the `_id` ranges and hands it to every worker), and a collection that is gone or listed under another UUID is refused. **Changed stop:** a run whose collection is dropped, or dropped and created again, while it reads ends `RIVET_SOURCE_COLLECTION_NOT_FOUND` (exit 1) instead of exit 0, and writes no `_SUCCESS`. **What to do:** create the collection again with its documents and run again; state and files written before the upgrade are untouched, the check adds `listCollections` calls only. **Behaviour change, stored progress:** a resumable keyset or incremental export now records the collection's UUID with its progress, so the next run after the collection was dropped and created again with other ids is refused `RIVET_STATE_CURSOR_STREAM_MISMATCH` (exit 5, both incarnations named) instead of reading 0 rows past the old anchor and ending exit 0; the remedy is `rivet state reset` (read the new collection from the start) or `rivet state accept` (keep the progress). Progress written before the upgrade records no UUID: the first run after the upgrade adopts it once and binds it from then on, so a collection replaced before that first run is not caught. Only an `Unauthorized` listing lifts the check; any other `listCollections` failure stops the run.

- **The Airflow recipe published the Airflow web UI (port 8080) and Flower (port 5555) on every network interface.** Anyone on the same network could open them with the recipe's default credentials. **Now** `docs/recipes/airflow/docker-compose.2.10.yaml` publishes both on `127.0.0.1` only; the recipe still reaches the source databases and object stores through `host.docker.internal`. **What to do:** open the UI from the machine that runs the recipe; to reach it from another host, forward the port (`ssh -L 8080:127.0.0.1:8080 <host>`) or edit the `ports:` entry.

- **Harness: every image the stand and the release gate run is pinned as `tag@sha256:<index digest>`.** The tag names the version the gate host ran, the digest the exact build; a registry that moves a tag no longer changes what the gate grades. The pins are in `docker-compose.yaml`, `dev/stand/docker-compose.yaml`, `dev/release-oracle/matrix.yaml` and the `*IMAGE` constants of `dev/`. `tests/offline/compose_image_pins_guard.rs` fails when an image lacks its digest or one tag carries two digests, and keeps a dated ledger for the three repos pinned by digest alone (minio, pgbouncer, azurite). The gate now writes every running container's image and RepoDigest to `release-oracle-images.json` (`--images-file` names another path). No product behaviour changes. **What to do:** nothing; to move a pin, change the digest in one place per file and re-run `make test-offline`.

- **`rivet init` refuses a scaffold that would hold no export.** A MongoDB batch init where every collection name fails the `table:` identifier gate wrote a `rivet.yaml` with only `# SKIPPED` comments and an empty `exports:`, which rivet then failed to load as a config (0.32.2 and earlier). The unreleased Oracle CDC skip of tables LogMiner cannot mine (a LOB column, a name over 30 bytes, ...) did the same for `init --mode cdc`. **Now** init stops with `RIVET_INIT_NOTHING_EXPORTABLE` (exit 5), names each table with its skip reason, and writes nothing. **What to do:** fix what the reason names (an Oracle CDC skip clears with a batch `--mode`), or init the schema with `--include` naming a table it can export.
- **Behaviour change: `rivet init --mode cdc` leaves out a table whose name cannot be a `table:` shortcut, on every engine.** A CDC export reads its baseline through `table:`, and the config gate accepts at most two segments of letters, digits and `_` that do not start with a digit; a hyphen, a space, a leading digit or a non-ASCII name scaffolded a CDC export that `rivet run` then refused with `RIVET_CONFIG_EXPORT_SOURCE_INVALID` (MongoDB: init wrote it and the run failed; PostgreSQL, MySQL, SQL Server and Oracle the same). **Now** such a table gets a `# SKIPPED` comment naming the gate, beside a table that can run, and a CDC init of only such tables stops with `RIVET_INIT_NOTHING_EXPORTABLE` (exit 5) writing nothing. **What to do:** rename the table, or export it with `query:` in a batch mode (a MongoDB collection has no other form: rename it or export it with another tool). Configs written before the upgrade are unchanged on disk; re-run `rivet init --mode cdc` to see which tables are now left out.
- **The `# SKIPPED collection` comment that `rivet init` writes for a MongoDB collection beside an exportable one is re-wrapped at 100 columns.** Three lines where four were hand-wrapped; a script that matched the old line breaks must match the first line, `# SKIPPED collection <name>:`.

- **Behaviour change: the planner now accepts a keyset key only when the reader can advance it, on every engine and for every key shape.**
  Before, the check was a list of type names kept apart in each engine's catalog probe, and it did not match what the cursor can read and re-bind. A MySQL table with no integer primary key whose only unique key was `BINARY(16)`, `TINYINT(1)`, `TIME` or an `ENUM` was keyset-paged by that key by itself: one page ran as a snapshot with exit 0, more pages stopped with exit 5 after the first page was written. A SQL Server `datetime2`/`datetimeoffset` key with more than 6 fractional digits (a bare `datetime2` is `datetime2(7)`; a column declared through an alias type such as `CREATE TYPE ts7 FROM datetime2(7)` included) under `chunk_by_key:` read microseconds from a column of 100 ns ticks: where the data held fractions finer than a microsecond and `chunk_size` was 2 or more, it delivered duplicate rows with exit 0; where every value was a whole number of microseconds, main exported correctly. A composite `chunk_by_key:` accepted the same sub-microsecond and `ENUM` columns; an Oracle composite key whose second column was a `TIMESTAMP(7..9)` paged on microseconds and delivered duplicate rows with exit 0 (53 rows for 40 distinct ids in the live probe).
  **Now** one function (`keyset_key_refusal` in `src/source/keyset_key.rs`) decides from the delivered type, the planner and the composite check both call it, and it runs at plan time, so a table that fits in one chunk is refused as well. The refusal names the column and the cause and ends with the remedy. A decimal key keeps its refusal and the message now names the cause too; the decimal probes of PostgreSQL, MySQL and SQL Server no longer hide the column, so the planner states the cause instead of "no safe shape". `rivet init` calls the same function: it reads the types the server delivers for the table (`SELECT * ... LIMIT 0` through the engine's own type probe, the call the planner makes) and no longer keeps a type list of its own, so it scaffolds a keyset key exactly when the planner would accept it, on PostgreSQL, MySQL, SQL Server and Oracle. A `datetime2`/`datetimeoffset` with more than 6 fractional digits (SQL Server, a bare `datetime2` and an alias type over one included) or a `TINYINT(1)` (MySQL) is no longer scaffolded as a keyset key. **Oracle:** a bare `NUMBER` (no precision or scale, delivered as exact text), `NUMBER(*,0)` and an integer `NUMBER(p)` key a seek, as on main: the one Oracle exemption in the seam lets a `NUMBER` delivered as `decimal_plain` text key a seek, and the cursor binds the text back through the column's own NUMBER comparison. The Oracle catalog probe reads the declared precision, scale and fractional-second digits of the table (`declared_wider_columns`) and hands the seam a typed fact (`Wider::FinerTimestamp` or `Wider::InexactNumber`); the seam applies it before it looks at the type `columns:` delivers, so a `columns:` override cannot lift it. A single-column key on a `NUMBER` with a scale (`NUMBER(12,2)`, `NUMBER(*,2)`, a negative scale such as `NUMBER(5,-2)` or `NUMBER(38,-5)`, `NUMBER(38,39)`) or on a `FLOAT` stays refused with the seam's cause, with or without a `columns: {K: int64}` or `{K: string}` override (main refused all of these; an earlier build of this change admitted them under an override and `NUMBER(12,2)` with fractions then failed uncoded in the run). A key on a `TIMESTAMP(7..9)` is refused on Oracle in a single or composite key, with or without `columns: {K: timestamp_ns}`; on Oracle that override does not help, because the reader delivers the column at microsecond precision for a cursor. A composite key whose second column is a `FLOAT` or a `NUMBER` with a scale still keys a seek exactly as on main (probed against main: 40 of 40 ids for a `FLOAT` in three value shapes, for a `NUMBER(12,2)` of whole numbers under an `int64` override or of fractions under a `string` override, and for a `NUMBER(5,-2)` under `int64`; a `NUMBER(12,2)` or `NUMBER(*,2)` holding fractions under an `int64` override fails in the run on main and still does; a `NUMBER(12,2)` of fractions without an override is refused on main and still is). `TIMESTAMP WITH [LOCAL] TIME ZONE` and binary floats stay refused as on main. PostgreSQL `jsonb` keeps keying a seek, single and composite, as on main (probed: 8 value shapes, 40 of 40 ids each, byte-equal exit and ids on main and on this branch). `init` reads the delivered types of each table it scaffolds; in a schema scan, a table whose types cannot be read (no `SELECT`, a broken view) is scaffolded as before but never with a keyset key (`rivet init --table T` on such a table stops, see Changed stops), and the scan prints `rivet: WARN [RIVET_INIT_TABLE_UNREADABLE] ...` naming the table, the cause and the remedy (grant `SELECT` on the table or leave it out of `init`); the scan goes on with the other tables. Existing configs and state are unchanged, except for the stops listed next.
  **Changed stops:** MySQL, no integer primary key, auto-picked unique key of type binary, boolean, time, JSON or `ENUM`/`SET` (was exit 0 as a snapshot on one chunk, exit 5 after a partial write on many) now ends `RIVET_PLAN_CHUNK_KEY_UNUSABLE` (exit 1) at plan, check and run; the same for an explicit single-column `chunk_by_key:` on a MySQL `BINARY(16)`, `TINYINT(1)`, `TIME` or `ENUM`, a PostgreSQL `bytea`, `time` or `boolean`, and a SQL Server `varbinary`, `time` or `bit` (main: `check` exit 0 and the run exit 5 `RIVET_SOURCE_PROBE_UNREADABLE` after 4 of 10 rows, for `ENUM` and `bit` exit 0 or a `check` error; verified live), and for a composite `chunk_by_key:` over a MySQL `ENUM` or a SQL Server `datetime2(7)` (main: exit 0); an Oracle composite `chunk_by_key:` whose second column is a `TIMESTAMP(7..9)` (was exit 0 with duplicate rows, now exit 1 at plan, `check` and run); an Oracle single-column `TIMESTAMP(9)` key with `columns: {K: timestamp_ns}` is unchanged (exit 1 on main and now, with a message that no longer promises the override helps); SQL Server `chunk_by_key:` on a `datetime2`/`datetimeoffset` with more than 6 fractional digits, a bare `datetime2` (precision 7) or an alias type over one included (was exit 0: duplicate rows when the data holds fractions finer than a microsecond and `chunk_size` is 2 or more, correct rows when every value is a whole number of microseconds) now ends `RIVET_PLAN_CHUNK_KEY_UNUSABLE` (exit 1) even when the data would have exported correctly; `rivet init --table T` on a table the init user cannot `SELECT`, and `rivet init` over a schema in which the init user can `SELECT` none of the tables found (was scaffolded or skipped), now end `RIVET_INIT_TABLE_UNREADABLE` (exit 1); a schema scan with at least one readable table does not stop for an unreadable one: main scaffolded or skipped it, this release does the same with the warning and never offers a keyset key for it; a composite `chunk_by_key:` that names such a column ends `RIVET_PLAN_CHUNK_KEY_UNUSABLE` (exit 1). The text of the `RIVET_PLAN_CHUNK_KEY_UNUSABLE` stop for an explicit `chunk_by_key:` that is not a usable keyset key is reworded (same code, same exit 1): the sentence about `decimal`/`numeric` keys is replaced by the cause of the named column (`Column 'k' is a decimal, which the cursor cannot advance past exactly.`) and one remedy line, and the "no safe shape" stop lists each unique key refused with its cause; match on the code, not on the words.
  **What to do:** key on an integer, text, uuid, date or timestamp column; on Oracle key on a `TIMESTAMP(6)`, a whole-number `NUMBER` or a text column (no `columns:` override lifts the refusal of a `TIMESTAMP(7..9)`, a scaled `NUMBER` or a `FLOAT`); for a SQL Server `datetime2(7)` or `datetimeoffset(7)` key declare `columns: {col: timestamp_ns}` (`timestamp_tz_ns` for `datetimeoffset`) so the cursor carries 9 digits, or change the key to a `datetime2(6)` column, an integer key, or run `mode: full`; or range-chunk an integer `chunk_column:`. **BigQuery:** `timestamp_ns` lands as `INT64` there (BigQuery `TIMESTAMP` is microsecond, see `docs/type-mapping.md` known gap 4), so for a native `TIMESTAMP` column use the other remedies. Every key not named under Changed stops keeps its plan, pages and files unchanged (probed against main on 61 shapes of PostgreSQL, MySQL and SQL Server and 28 of Oracle: same exit, same code, same delivered ids). A plan sealed before the upgrade is not re-checked at apply: re-seal it with `rivet plan`.

- **An Oracle `TIMESTAMP(7..9)` column was delivered at microseconds, the sub-microsecond digits dropped, with a warning and exit 0.** A second client reading the target saw a different value than the source held, and nothing stopped the run. **Behaviour change, changed stop:** an undeclared `TIMESTAMP(7)`, `TIMESTAMP(8)` or `TIMESTAMP(9)` column, zoned or not, now refuses the run, `rivet check --type-report` and the change-data-capture run with `RIVET_TYPE_UNSAFE_MAPPING` (exit 1), with or without `--strict`, before any part is written. **What to do:** declare the column in the export's `columns:`. `timestamp_ns` / `timestamp_tz_ns` keep all nine digits (range 1677-09-21..2262-04-11); `timestamp` / `timestamp_tz` read microseconds, the old delivery, the same values. A change-data-capture export reads microseconds only, so there `timestamp` is the remedy. Tables written before the upgrade are untouched; a config that declares the column delivers exactly what it did.

- **The MySQL proxy probe reads its two global variables in one statement.** At connect time rivet 0.32.2 read `version_comment` and `proxy_version` with two `SHOW GLOBAL VARIABLES LIKE` statements. Each one scans the full variables table: about 634 rows on MySQL 8.0, about 1267 for the pair. The CDC perf gate saw that as `Handler_read_rnd_next` with no user table read. **Now** one `SHOW GLOBAL VARIABLES WHERE Variable_name IN (...)` reads both: 2 rows on MySQL 8.0.46. On MySQL 5.7 every form of this statement scans the table (1012 rows), so the probe's cost there halves. There is still no `@@` read, so ProxySQL keeps multiplexing the session.

- **`cleanup_source` now deletes a CDC stream's staged baseline when the baseline is loaded alone.** On a `layout: base_buffer` CDC load, only the change-stream leg cleaned its staged files; a first load whose stream had nothing to buffer (an idle drain) landed the baseline in the base and left `cdc/<table>/snapshot/...` at the destination until a later load buffered changes (0.32.2 and earlier). **Now** the baseline leg cleans under the same rules when no buffer leg follows: the finished runs already loaded (a baseline an earlier load left behind included), never a run still writing, under the prefix lease. The `CDC LOAD OK` line then ends `(source cleaned)`. **What to do:** nothing; a baseline an earlier version left behind is cleaned by the next load whose stream or re-baseline lands files; an idle stream, or a re-baseline of an emptied table, keeps it until then.

- **Behaviour change: a CDC run writes a `running` manifest for each table before its first part, so a `rivet load` with `gc_orphans` from another state DB no longer deletes the part of a run still writing** (all CDC engines; seen on the ClickHouse load cells over MySQL and PostgreSQL). Until now the first part of a CDC run was uploaded before any manifest named the run; a load started from a fresh state DB beside the config, with `gc_orphans: true`, saw only the bucket, took that part for an orphan and removed it, and the next load refused the run's manifest as declaring parts that are no longer under the prefix (0.32.2 and earlier). **Now** the run first writes `manifest-<run>.json` with `status: running` and no parts under its own run-unique name; the first roll rewrites it as `success`, and a run that fails before its first manifest removes it when no part of the table reached the store, or overwrites it as `failed` over the parts that did. While the run is writing, the canonical `manifest.json` and `_SUCCESS` are not written: the marker and each per-roll manifest go only to their run-unique copies, and the canonical pair is updated together by the terminal manifest write at the run's clean end (`src/pipeline/manifest_writer.rs`: "updated together only by the terminal `write_manifest` at clean end"). The marker is a new object under the CDC prefix of each table, written once per run per table. **What to do:** nothing for a run that ends. A run killed before its first manifest leaves its `running` marker, and a load keeps every part of that run until a newer CDC run of the same export succeeds, so run the export once more (`rivet run`) to its normal end: that run's manifest supersedes the stale marker. Upgrade: no state or destination step; a prefix written by 0.32.2 keeps its per-run manifests unchanged, and the first run of this version rewrites the canonical `manifest.json` at its end as every run does, appending its own per-run manifest beside them (checked: 0.32.2 runs, then this version's run onto the same prefix, exit 0 each time, every row delivered once).

- **Behaviour change: PostgreSQL `date[]`, `timestamp[]`, `timestamptz[]`, `time[]`, `uuid[]` and `bytea[]` columns are delivered as native lists in the batch export and in CDC.** The batch export refused these arrays ("temporal/uuid/bytea array elements are not yet supported"), and a CDC run carried them as the server's own text (`server_text`, a `{...}` literal in a string column). Both now write an Arrow list of the element type (`uuid[]` with the `arrow.uuid` item, so a reader sees native UUIDs), and a ClickHouse load graded against the source reads them back as `Array(Date32)`, `Array(DateTime64(6, 'UTC'))`, `Array(Decimal(18, 6))` (time of day in seconds), `Array(FixedString(16))` (uuid bytes) and `Array(String)` (bytea). `numeric[]`, `json[]` and `interval[]` are unchanged (the batch export still refuses them; CDC still carries `numeric[]` as text), and a multi-dimensional array is still refused. A ClickHouse array cannot be NULL, so a NULL `date[]`, `time[]`, `timestamp[]`, `timestamptz[]`, `uuid[]` or `bytea[]` cell loads as `[]`, as a NULL `text[]` already did. The ClickHouse load also checks each timestamp list by its own Parquet leaf instead of the leaf name `item`, so a table with two list columns no longer reads the wrong column's statistics. The refusal for an array that does not decode now also names the `infinity`, `-infinity` and `24:00:00` elements of a date, time or timestamp array and the remedy (map them to a real bound in the query). **Behaviour change, checked on a live run (old binary, then this one):** a CDC export that streams one of these columns writes its first part after the upgrade with the new type, and `rivet run` logs one `schema changed! type changed: <col> (Utf8 -> List(...))` warning and exits 0; the next run with no new changes is quiet. A ClickHouse table is declared `Array(...)` from the recorded type, so a part written by the old version (text in a string column) never loaded and still does not: the load stops with `Array does not start with '[' character`, the same stop the old version gave. Parts written after the upgrade load and read back equal to the source. Nothing in state or in a loaded table changes shape.

- **A batch export onto a destination prefix that holds a CDC manifest now refuses before it stores a plan, an anchor or a cursor.** The refusal `RIVET_DEST_PREFIX_MODE_MISMATCH` ("already holds a 'cdc' manifest ... refusing to overwrite") was raised by each runner after it had already stored its own progress: a parallel chunk-checkpoint run left an `in_progress` chunk run with pending tasks, and the keyset runners (sequential, parallel, incremental; MongoDB with `page_size` and `resume: true`) had already recorded their resume run id, their ranges or their anchor. **Now** the dispatcher raises the refusal once, before any runner starts, so a refused run leaves no plan, anchor or cursor behind (its run record and observed schema are still written, as for every refused run). **Behaviour change, two parts.** (1) The stop is the same code and exit; what differs is the state it leaves. A plan or anchor that a refused run wrote before the upgrade stays in the state database untouched; point the export at a prefix of its own and it runs as before. (2) A `skip_empty: true` export that finds no rows, run over a prefix that holds a CDC manifest, used to exit 0 as a skipped run; it now stops with `RIVET_DEST_PREFIX_MODE_MISMATCH`, exit 5, like every other batch run over that prefix. **What to do:** give the export a destination prefix of its own; a batch and a CDC export must not share one.

- **An Oracle `NUMBER` held as exact text carried no label saying so (ADR-0038 CP5).** A bare `NUMBER`, a `FLOAT`, and a `NUMBER` whose scale or negative scale no 38-digit decimal holds were written as plain decimal text in a `Utf8` column, in a batch part and in a CDC snapshot, stream and final image alike, but without the `rivet.text_form` field metadata that marks a canonical text (ADR-0038 CP2), so nothing downstream could tell the column was a number. **Now** those columns carry `rivet.text_form = decimal_plain`, `rivet check` lists them as `logical_string` (accepted by `--strict`), and the values are byte-for-byte the text they were. **Behaviour change.** The column stays `Utf8`, the stored schema baseline does not change, and the load spec recorded for the column changes only its fidelity word (`exact` to `logical_string`), so existing tables, state and `rivet load` targets keep working; the new field metadata appears in parts written after the upgrade. **What to do:** nothing; an explicit `columns:` override of the column is unchanged and carries no label.

- **A destination's named credential signed the object-store write only; the BigQuery load, its pin and the compaction ran as the ambient identity, and an S3 `aws_profile` beside env keys ignored the keys.** With `credentials_file:` naming a service-account key, every BigQuery request of `rivet load` still carried the token of the ambient ADC identity (the gcloud user), so the load wrote with an identity the config never named. An S3 destination naming `aws_profile` beside `access_key_env`/`secret_key_env` signed with the profile alone and `rivet check` exited 0. **Now** one reader of the destination's credential fields (`DestinationCredential`) serves the object-store write, the config check and the BigQuery load: the load signs as the named service-account key. **Behaviour change, three new stops:** (1) `aws_profile` beside `access_key_env`, `secret_key_env` or `session_token_env` is refused when the config loads with `RIVET_CONFIG_DESTINATION_AUTH_INVALID` (exit 1); (2) `RIVET_BQ_ACCESS_TOKEN` set beside a named `credentials_file:` is refused with the same code; (3) a named key that is not a `service_account` key (an `impersonated_service_account` or `external_account` file) stops a BigQuery load with `RIVET_DEST_CREDENTIALS_INVALID`, where the load used to run as ADC. **What to do:** for (1) remove `aws_profile` to sign with the env keys, or remove the env key fields to sign with the profile; for (2) unset `RIVET_BQ_ACCESS_TOKEN` to load as the key, or remove `credentials_file:` to load with the token; for (3) point `credentials_file:` at a service-account key, or remove it to load with ADC. A load that ran before the upgrade as the ambient identity wrote its tables under that identity; no state or table is rewritten, so give the named service account the BigQuery permissions the load needs before the first load after the upgrade.

- **A MySQL CDC row with a negative `TIME(1)` or `TIME(2)` value that has a fraction was decoded wrongly or crashed the run (TF-1).** The binlog decoder in `mysql_common` 0.37.3 subtracted from an unsigned fraction byte: a debug build panicked with `attempt to subtract with overflow`, and a release build wrapped to a duration of about 625 hours. The row of ANY table in the binlog could trigger it, captured or not, because rivet decodes every row event it reads. **Now** the build uses a patched `mysql_common` (the fix is submitted upstream as blackbeam/rust_mysql_common#200 and the patch is dropped once it is released), and `-00:00:00.50` is read as `-00:00:00.500000`. The fix ships in the release binaries and the Docker image; `cargo install rivet-cli` from crates.io builds against the unpatched `mysql_common` 0.37.3 (cargo drops `[patch]` when it packages a crate) and gets the fix only once upstream releases it. **What to do:** a stream or snapshot-plus-stream table with a `TIME(1)` or `TIME(2)` column that held negative values with a fraction before the upgrade may hold wrong text in a `string` column delivered by an earlier release; re-run its `initial: snapshot` leg (or a one-off `mode: full` export of the table) to replace those rows. Other TIME precisions and positive values were never affected.

- **A CDC run over a state that would not take its run-status row read its stream and wrote anyway, and a load that did not see the run's row recorded the run consumed while it was still writing.** A `mode: cdc` run opened its run-status row warn-only, so over a state that refused the write (a read-only or full state DB) it ran with no row, and a `rivet load` whose own state DB held no row for the run counted it finished: it loaded the parts of one roll and recorded the run consumed, so the parts the run wrote in later rolls were never loaded and the next load printed "up to date" with exit 0 (a ClickHouse table held ids 1..8 of 1..14). **Now** a CDC run opens its row through the same call a batch run does and stops before it reads its stream when the state refuses it, and a load treats a CDC run it holds no ledger row for as still writing until a newer CDC run of the same family exists. **Changed stops:** a CDC run over a state that refuses the run-status row ends `RIVET_STATE_NOT_WRITABLE` (exit 1, or exit 2 when its cause is transient) with nothing written, not exit 0. **Behaviour change in `rivet load`:** the newest CDC run with no ledger row in the load's state is loaded again on every cycle and not recorded consumed (at-least-once, which the current-state view absorbs): each cycle reads the manifest, downloads every part the run has written so far and appends all of their rows to the change log again (a 14-row stream rolling every 3 rows appended 3, then 6 rows on the next cycle), so a long-rolling run costs more on every cycle until a newer run of its family exists. The load prints a note that names the case: "N source run(s) in <prefix> cannot be shown finished from this state (still writing, or finished with no run-status row here)", which also appears for a load run from a state DB that never saw an export whose last run finished. `cleanup_source` and `gc_orphans` keep the parts of such a run and the unmanifested parts beside it; a newer CDC run of the same family ends the state. A load without a state DB, a batch run with no row, a run with a row (finished or running) and a `running` marker are read as before. **What to do:** after `RIVET_STATE_NOT_WRITABLE`, make the state DB writable and run again; to stop a load re-reading the newest run, point the load at the state DB the extract writes (or run the export once more). Nothing in the state or in earlier tables changes shape; runs a load recorded consumed before the upgrade stay recorded. **If a load already recorded a CDC run consumed while it was writing (0.32.2 and earlier):** the rows the run wrote in later rolls are not in the warehouse and the next load prints up to date. Check by comparing the key set of the source table with the key set of the current-state view with a second client; the load does not re-read a run it recorded, so the remedy is to re-extract the table (`initial: snapshot` on a fresh checkpoint, or a full export) and load again.

- **`docs/cloud-auth.md` recommended Workload Identity and the attached service account for the Secret Manager read**, which this edition does not mint in process. **Now** the page says they are part of rivet Pro and names the key file and gcloud ADC as this edition's credentials. **What to do:** nothing; a key file or gcloud ADC keeps working as before.

- **A MySQL CDC stream delivered an ENUM or SET label with a backslash, a line feed, a carriage return or a NUL as the catalog writes it, not as it is stored.** rivet maps the binlog's ENUM index and SET bitmask to a label through the column's `COLUMN_TYPE` text, and reversed only the doubled quote of the escaping MySQL applies there. A label such as `C:\temp` reached the destination as `C:\\temp`, one holding a line feed as `a\nb` (a backslash and an `n`), while the snapshot of the same row held the stored label, exit 0. **Now** every escape MySQL writes (`\\`, `\n`, `\r`, `\0`, `''`) is reversed. **Changed stop:** an ENUM column with a label that MySQL writes as a hex literal `x'..'` (a binary-character-set label holding bytes that are not utf8mb3 text) is refused with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5) when a row of it is decoded, with or without a `columns:` override of that column (an override raised `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, exit 1, telling the operator to drop the override, as did a stream index past the column's labels), where it delivered the literal's digits as the label before: MySQL writes those digits without zero padding, so the label's bytes cannot be recovered from `COLUMN_TYPE`. **What to do:** follow the refusal: leave that column out of the capture, then re-baseline the stream as `docs/reference/errors.md` lists for this code. Rows a CDC run delivered before the upgrade keep the doubled escapes in those columns: re-read the affected table with a snapshot (`initial: snapshot` on a new checkpoint, or a full export) to replace them; rows delivered by a snapshot or a batch export were never affected.

- **Every `make test-live` and dev release-oracle run billed BigQuery and Snowflake, even when no warehouse code changed.** **Now** a run outside the release gate fills a warehouse's env only when the branch changed that warehouse's loader, client or test code (or a shared load path) since `origin/main`; other runs print `bigquery legs SKIP` / `snowflake legs SKIP` with the reason. The full and island release gates always run both. **What to do:** set `RIVET_WAREHOUSE_LIVE=bigquery`, `snowflake`, `all` or `none` to override the choice outside the gate.

- **A composite-key export could only read one page at a time (#792).** `chunk_by_key: [id, kind]` refused `parallel: N`, so a very large table with a composite primary key was read by a single worker. **Now** `parallel: N` splits the table into ranges of the key's first column; each worker reads its range page by page on the whole key tuple, and every row of one first-column value stays in one range. With `chunk_checkpoint: true` a crashed run resumes only the ranges that had not finished. This works on PostgreSQL, MySQL, SQL Server and Oracle; `keyset_incremental` stays refused with a composite key. **What to do:** add `parallel: N` to a composite `chunk_by_key` export to read it with N workers.

- **The Oracle grade of a LOB-heavy table no longer runs into the oracle's 300 s timeout, and a grade that panics keeps rivet's own verdict.** The Oracle source reader fetched every LOB with its own network round trip (300000 for the 150000-row CONTENT_ITEMS); LOBs now arrive inline and the server's LOB length tells an empty LOB from a NULL one, so the grade of that table drops from minutes to under a minute with the same values compared. A panic inside the oracle's grade is raised again with rivet's exit, the last 40 lines of its stderr and the panic's own message. Harness only; no product change.

- **`python -m dev.release_oracle --engines mysql` narrowed the engine matrix but still ran every live module, so a one-engine re-check cost a full live stage and graded the other engines.** The live-modules stage now takes its engine ownership from text markers kept in `dev/release_oracle/live_owners.py`: only modules naming a selected engine run, plus modules naming none, and a test named for an unselected engine inside a shared module is dropped. The run prints the excluded engines with their module counts and the engine-less modules by name, records one REDUCED skip per excluded engine, and stays a reduced gate that `release.py` refuses; an engine name the gate does not have is now an error instead of an empty run. Harness only; no product change.

- **The self-oracle lint now reads the helpers a live test delegates to.** Until now `self_oracle_lint.py` graded a test by its own body, so a test that called a helper reading only rivet's own report (an `export_harm` reader, a scaffold-only `init` helper) passed as independently graded. **Now** each helper it calls (same file or `tests/common`) is classified once as external, self or neutral and the caller inherits the class; four delegated self-only cells and one delegated preflight-blind cell are ledgered, and one listed cell that a helper does grade independently is removed. Test-harness change only. **What to do:** nothing.

- **Behaviour change: a count, span or ratio knob outside its range is now refused by name, and a key range as wide as `bigint` plans instead of panicking.**
  Before, `chunk_size` of 2^63 or more wrapped to a zero window, planned no chunk and the run ended exit 0 with 0 rows; `chunk_count`
  (or a `chunk_size` near `i64::MAX`) over a key range as wide as `bigint` overflowed 64-bit arithmetic (a panic in a debug build, a refusal that blamed a knob already set in a release build); `rivet cdc --rollover 0` ran although `cdc.rollover: 0` is refused; Mongo `page_size: 0` was clamped
  to 1; and `quality.null_ratio_max` accepted NaN, infinity, a value above 1 and a value below 0 (a threshold that can never fire).
  **Now** one table (`src/config/quantity.rs`) holds the range of each knob and every reader goes through it, and the key span and the
  window are computed in 128-bit width.
  **Changed stops:** `chunk_size` or `chunk_count` above 9223372036854775807 ends `RIVET_CONFIG_VALUE_OUT_OF_RANGE` (exit 1) at
  validate, plan and run (a sealed plan too); `rivet cdc --rollover 0` ends `RIVET_CONFIG_CDC_ROLLOVER_INVALID` (exit 1) before the stream
  is read; Mongo `source.mongo.page_size: 0` ends `RIVET_CONFIG_VALUE_OUT_OF_RANGE` (exit 1); a `quality.null_ratio_max` threshold outside
  0 to 1 or not a number ends `RIVET_CONFIG_VALUE_OUT_OF_RANGE` (exit 1) at validate and at run. The existing zero refusals (`chunk_size: 0`, `chunk_count: 0`, `cdc.rollover: 0`) keep their codes and their text.
  **What to do:** set the knob inside its range (omit `chunk_size` and `rollover` for the default 100000; give `null_ratio_max` a share
  from 0 to 1; omit Mongo `page_size` to read with one cursor). A config that ran with a value inside the range keeps its windows,
  rows and files byte for byte; no state or table written before the upgrade changes shape.

- **`rivet check` accepted a `columns:` override the run refuses (audit defect 11).** `check` and `check --type-report` printed "Looks good" and exited 0 for a declared type the source's value cannot be read as (an int4 column declared `string` on PostgreSQL, a text value declared `uuid` on MySQL, an INT column declared `string` on SQL Server, a TIMESTAMP with a time declared `date` on Oracle), and `rivet run` then ended with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) on the first row. **Now** `check` reads the first row of each export that declares `columns:` through the run's own converter and ends with the same code and exit class before any run. **Changed stop (behaviour change):** a config that `check` used to bless and `run` refused now fails `check` with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1), at the cost of one extra one-row query per such export. **What to do:** remove the override, or CAST the column in the export's `query:` so the value matches the declared type. A zero-row source still passes `check`, as it passes the run.

- **A table with a composite primary key could not be exported in bounded pages (#792).** `chunk_by_key` took one column, so a primary key such as `uuid` + `varchar` left `mode: full` with one long read transaction as the only choice. **Now** `chunk_by_key: [id, kind]` names the primary key's columns in key order. Rivet pages by the key tuple, and `chunk_checkpoint: true` resumes a crashed run from the last stored tuple. This works on PostgreSQL, MySQL, SQL Server and Oracle. A list that is not the primary key in order, or that has a column of a type the cursor cannot read, stops the plan with `RIVET_PLAN_CHUNK_KEY_UNUSABLE`. `parallel: N` works with a composite key (#799), and `keyset_incremental` is still refused with it. **What to do:** nothing for existing configs; a single-column `chunk_by_key` is unchanged.

- **The release gate seeded MySQL with every non-ASCII literal double-encoded, and its golden held the mangled bytes.** `mysql` read the seed on stdin as latin1, so `'unicode: 日本語 🚀'` was stored as mojibake and `dev/release-oracle/golden/duckdb_type_matrix.json` was blessed from it. Every harness `mysql` argv now comes from one helper that sets `utf8mb4`, a lint refuses a hand-spelled one, and each SQL engine's seed is read back from the server (hex of the stored bytes against the seed text): a mismatch is a seed error for that engine and version, never a cell result. The mysql golden row was re-blessed. Harness only; no product change.

- **A chunked run that lost its checkpoint rows ended exit 1, or exit 0 with a partial delivery.** When the `chunk_run` or `chunk_task` rows of a running export were removed (a `state reset` on a live run, a hand delete), the run-end check counted what it still saw. A deletion still open on a Postgres state made the claim skip the locked rows and the count read the old ones, so the run ended `RIVET_RUN_UNITS_FAILED` (exit 1) with a `--resume` hint; when only the tasks vanished and the run row stayed, nothing was pending and the run finalized with exit 0 and a partial delivery. **Now** the run end reads the run's rows behind any open writer and compares them with the planned chunk count. **Changed stop:** a chunked run that loses its checkpoint rows ends `RIVET_STATE_CHUNK_CHECKPOINT_GONE` (exit 5), not exit 1 and not exit 0. **What to do:** run the export again; it starts a new chunk run. Nothing in the state or in earlier tables changes shape, and a chunk that genuinely failed still ends exit 1 with the `--resume` hint.

- **An S3 `aws_profile` was replaced by an ambient identity.** The profile was resolved with the environment layered over it: an `AWS_PROFILE` naming another profile selected that profile's keys, `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` replaced the named profile's keys, and a profile that did not exist or held no static keys (an SSO or login profile) fell through to environment keys or the EC2 instance-metadata service, so a run wrote under an identity the operator did not name, or hung off-EC2. **Behaviour change.** **Now** only the named profile is read from the shared AWS files, and the store stops with `RIVET_DEST_CREDENTIALS_INVALID` (before any request) when the profile is missing or holds neither static keys nor a `role_arn` + `web_identity_token_file`, or when the environment sets `AWS_PROFILE` to another profile; ambient access keys no longer override the profile's, and instance metadata is never asked. **Changed stops:** an `aws_profile` that only worked through ambient env keys or IMDS, and a run started with `AWS_PROFILE` set to another name, are now refused. **What to do:** add static keys to the profile, or export temporary keys with `aws configure export-credentials --format env` and use `access_key_env` / `secret_key_env` / `session_token_env`, or remove `aws_profile` to use the ambient AWS chain; run with `env -u AWS_PROFILE rivet ...` or set `aws_profile` to the `AWS_PROFILE` value.

- **`rivet cdc --checkpoint` read and acked a checkpoint a `mode: cdc` export owns, and the export then skipped those changes.** `rivet run` records which stream owns a checkpoint (`<checkpoint>.owner`) and refuses a second one with `RIVET_SOURCE_CDC_CHECKPOINT_SHARED`; the `rivet cdc` command never looked at that record, so it continued from the export's position, advanced it (and on PostgreSQL acknowledged the slot), and exited 0 while the export's next run missed everything the command had read. **Now** `rivet cdc --checkpoint` claims its checkpoint through the same record before it dials the source, with the file present or deleted. **Changed stop (behaviour change):** `rivet cdc --checkpoint <file an export owns>` now exits 5 `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` instead of reading; and a `mode: cdc` export is now refused (exit 5, same code) a checkpoint a `rivet cdc` command recorded, since the command now writes `<checkpoint>.owner` as `{"config":"","export":"rivet cdc"}`. **What to do:** give the command a `--checkpoint` of its own and keep the shared file, the export's position; if the command is finished and the export should continue from where it stopped, delete `<checkpoint>.owner` and run the export again. Checkpoints written before this version have no command record, so nothing is refused until the command runs with `--checkpoint` on this version; existing export owner records read unchanged.

- **A GCS `credentials_file` that is no usable key fell back to the machine's own identity.** A `credentials_file` naming a directory, an empty file, malformed JSON or a JSON that is no service-account key passed config; the GCS store then dropped the named key and used the VM metadata identity or the ambient Google credentials, so on GCE or GKE the run wrote under an identity the operator did not choose, and elsewhere `validate` failed with a `metadata.google.internal` line. A relative `credentials_file` was also read under the working directory, so one config passed from one directory and failed from another. **Behaviour change.** **Now** the file is read once, beside the config for a relative path, and a directory, an unreadable, empty or malformed file, or a JSON that is no service_account, impersonated_service_account or external_account key stops the load with `RIVET_DEST_CREDENTIALS_INVALID` naming the field and the path; the store never reaches another identity. A missing file stays `RIVET_CONFIG_SECRET_UNSET`. **Changed stop:** an `authorized_user` file from `gcloud auth application-default login` named as `credentials_file` used to be ignored in favour of the ambient identity and is now refused; a relative `credentials_file` that only the working directory holds is refused naming both places. **What to do:** point `credentials_file` at a service-account key JSON, or remove the field to use the ambient Google credentials; move the key beside the config or make the path absolute.

- **Behaviour change: on Postgres state, `cleanup_source` and `gc_orphans` no longer decide a live run is not there when its destination prefix holds a backslash.** The run-status ledger matched prefixes with `LIKE`, and Postgres reads a backslash in a `LIKE` pattern as an escape: a run live on `gs://b/vN/a\b/` was not found by its own per-table child `.../a\b/orders/`, so a CDC run's unmanifested part could be collected as crash debris (a partition run under `.../p\q/d=1/` was missed the same way). **Now** the ledger compares the prefix text itself (equal, or one under the other at a `/`), so backslash, `%`, `_` and letter case mean the same on SQLite and Postgres state. **Behaviour change on both backends:** a prefix that only looks like the live one (`a_b` against `aXb`, `a%b` against `aXYb`) is no longer treated as live, and on SQLite state a prefix that differs only in letter case (`Up/` against `up/`) is no longer treated as live, so gc and `cleanup_source` stop being held back by them; the one place that still differs is a local destination on a case-insensitive filesystem, where `Up/` and `up/` are one directory. Nothing stored changes shape, so the upgrade needs no step and the state written by the previous release is read as it is. **What to do:** nothing. A NUL byte in a prefix is not handled by this change (Postgres state cannot store one).

- **`rivet check --type-report --target clickhouse` said a load pulled through a named collection stores an out-of-range timestamp as the nearest end, silently.** It does not: `rivet load` reads every part's footer first and refuses such a part whether it sends it or ClickHouse pulls it. **Now** the note says the refusal covers both and that only another reader of the Parquet gets the nearest end. The report's type-recovery header for ClickHouse and Snowflake no longer names BigQuery's `--autodetect`, `BYTES` and `RECORD`; it says the statements are for Parquet loaded without `rivet load`. **What to do:** nothing.
- **A ClickHouse change-log refusal read "Set `partition:` back, or: Nothing was written. Drop it and …".** **Now** it says nothing was written, then names both ways out and the table to drop. The same holds for a changed engine, key or column type. **What to do:** nothing.

- **Behaviour change: a MySQL CDC export without `columns_from: grants` now stops on a TRUNCATE, DROP TABLE or statement-format write the server resolves to a captured table through its case fold, on `DROP DATABASE` / `DROP SCHEMA` of a database that holds a captured table, and on `ALTER TABLE ... TRUNCATE PARTITION`, `DROP PARTITION` or `EXCHANGE PARTITION` of a captured table.** Until now the statement reader compared names exactly, so on a server with `lower_case_table_names` other than 0 a `TRUNCATE TABLE SHOP.KINDS`, or a name spelled with the Kelvin sign (`U+212A` for `k`) or `U+0130` (for `i`), passed unseen, and the other two kinds of statement were not read at all. MySQL logs none of them as row events, so every row they removed stayed live in the destination while the run exited 0. **Now** the name is compared by the server's own fold (ASCII case, plus those two characters in the spelling the client character set gives them), on the bytes the statement was logged with, and the run stops before the statement with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), the checkpoint kept before it and nothing past it delivered. Under `columns_from: grants` the same statements now give `RIVET_SOURCE_CDC_TRUNCATED` where a partition operation gave `RIVET_SOURCE_CDC_UNDECODABLE` (both exit 5, same remedy), and `DROP DATABASE` of a captured database is stopped in the binlog as well, not only by the next run's column check. Tables whose names only resemble a captured one (another script, an accented letter) are not stopped on. **What to do:** nothing changes in the files or state written before the upgrade: no checkpoint or state format moved. A backlog that already holds such a statement stops at it on the first run after the upgrade, and the stop prints the way out: delete the checkpoint, move the export's destination files aside, clear its `cdc_snapshot` rows, keep `cdc.initial: snapshot`, then run again (verified by a live cell that follows it from a partition stop to a destination equal to the source; verified on the upgrade as well: the previous binary's checkpoint, read by this one, stops at a partition truncate the previous binary passed with exit 0). A statement the previous version already passed stays lost: the stop cannot see it after the fact, so re-baseline an export that may have met one. Empty a partition or a table with `DELETE` to avoid the stop.

- **A whole-config `rivet check` and `rivet doctor` treated a CDC backfill recipe as an export of its own.** `check` described the recipe (`Export: <recipe>`), planned it, counted its columns a second time in the `--target` note, and rejected a config over the recipe's unused `destination` (for example `RIVET_PLAN_REJECTED [stdout-no-keyset]`) that `plan` and `run` never use; `doctor` probed that destination too. **Now** `check`, its planner and `doctor` take the exports `run` runs (`config::declared_exports`), so a recipe is neither listed, planned, counted nor probed, and `rivet check --export <recipe>` still grades it alone. **Behaviour change:** a config that `check` refused only because of a recipe's destination or planner verdict now passes `check`; a `--target` note counts each refused column once per loaded table. Nothing written before the upgrade changes: `check` and `doctor` write no state. **What to do:** nothing; to grade the recipe's own read, run `rivet check --export <recipe>`.

- **`validate --depth full` failed a healthy split prefix, and a foreign export could tile a gap in a `--pool --split` range.** The value-checksum read of split unit manifests counted a `Failed` attempt, so a failed attempt superseded and gc'd made `rivet validate --depth full` exit 1 ("could not be verified") on a prefix whose successes were whole; the completed-unit tiling in `--pool --split` took manifests of any export family, so a foreign export sharing the prefix gave a false refusal or let a `_SUCCESS` stand over a gap. **Now** every reader of the run manifests under a prefix (the value-checksum re-read, the CDC position check, validate's sibling merge and the split tiling) goes through one census that keeps only `Success` runs of the export's own family. **Behaviour change:** a prefix that held a failed attempt's manifest used to fail `validate --depth full`; it now passes, and a split prefix shared with another export no longer counts that export's units. Nothing is written or migrated: manifests and tables written before the upgrade are read as before, and no config change is needed.

- **`rivet validate` of a `partition_by` export verified nothing and exited 0.** `validate` took the declared export list, so a `partition_by` export was read at the literal `{partition}` prefix, found no manifest, and passed as a legacy run even with partition directories deleted. `plan`, `check`, `reconcile`, `repair`, `state accept`, the dispatch batch plans and `load` check selected their exports through their own copies of the same lookup. **Now** every one of them takes its exports from the run set `rivet run` uses, and `validate` verifies every `<parent>__<bucket>` partition directory. **Behaviour change:** `validate` of a `partition_by` export now reads the source once for the partition list (the same min / max and NULL-count read `rivet run` makes), so it is no longer source-free for that export; a partition the source holds and the destination does not fails with `RIVET_VERIFY_PARTITION_NOT_DELIVERED` (exit 3), and a source that cannot be read is refused with `RIVET_SOURCE_PROBE_UNREADABLE`. **What to do:** re-deliver a missing partition with `rivet run --export <name>`; to verify one partition directory without the source, run `rivet validate --export <name> --prefix <partition directory>`. A source with no rows exits 0 with "partition_by found no rows in the source: no partition to validate". Exports without `partition_by` are unchanged.

- **arrow and parquet stay at exactly 59.0.0, the versions 0.32.2 shipped.** The unreleased move to 60 (#702) changed the bytes of the Parquet files written for the same rows (column pages ended on a different row grid for nullable columns without NULLs) and, on wide fixed-width columns (Oracle `NUMBER(19)`, `decimal(p>18)`, `uuid`) under `target_row_group_mb`, made the writer keep memory proportional to the row count. **Now** `arrow`, `arrow-schema` and `parquet` are pinned `=59.0.0`, the write-call splitting added for 60 (#704) is gone, and a test pins the bytes of ten writer shapes to the digests the v0.32.2 tag produced. The files are byte-identical to 0.32.2 and writer memory is flat as in 0.32.2. Parquet ZSTD pages go through zstd 0.13 again; `deny.toml` records why none of the zstd advisories is reachable there. **What to do:** nothing; a release that changes these bytes on purpose regenerates the digests (`dev/pytools/parquet_golden.py`) and marks the CHANGELOG entry as a byte change.

- **Two sources on different hosts shared one state key when their URL held an `@` after the host.** `postgresql://h1:5432/a?application_name=svc@corp` and the same URL on `h2` both keyed as `postgres://corp:5432`, so they shared one run lease, one resume progress and one load spec; on SQL Server the host was read from the query text. **Now** every reader of a connection URL (state key, run lease, host:port in errors, the SQL Server and Oracle parsers, the redactors and the plaintext-password warning) reads the userinfo and host from the authority only, the text up to the first `/`, `?` or `#`, through one reader in `url_text`. A URL with no `@` after the authority keeps the key it had. **Behaviour change:** an export that ran under the old key (`postgres://corp:5432` above) is refused on its first run after the upgrade with `RIVET_STATE_CURSOR_SOURCE_RESPELLED` (exit 5), nothing read or written. **What to do:** `rivet state accept -c <config> --export <name>` moves the progress to the new key and the next run continues from the same cursor (verified on PostgreSQL: the old binary wrote the cursor, the new one refused, `state accept`, the next run delivered only the new rows). Two servers that shared the old key: `rivet state accept` followed by `rivet state reset`. Also a SQL Server URL whose password holds a raw `/`, `?` or `#` is now refused with `mssql url missing user@host`: percent-encode the password (`%2F`, `%3F`, `%23`), as rivet-built URLs already do.

- **A failed first load counted as ownership of a table rivet never created (#613).** A first load that failed or died mid-write left a `failed` or `writing` ledger row, and that row alone made the target rivet's own. On BigQuery, ClickHouse and Snowflake such a load can fail before the target name exists, so a table someone else created before the retry was overwritten, or adopted as a change log, without the `RIVET_LOAD_TARGET_NOT_RIVETS` refusal. **Now** a table is rivet's own only after a load into it succeeded with runs consumed; a later failure does not disown it. **Changed stop:** a retry after a first load that never completed, onto a table that exists, now refuses with `RIVET_LOAD_TARGET_NOT_RIVETS` (exit 5) instead of loading. **What to do:** if the table is what that first load left, drop it and re-run; that load consumed no run, so the next load delivers its rows again.

- **`cleanup_source` no longer removes the `manifest.json` and `_SUCCESS` of a run that committed while the load was running.** The load read which run a directory's canonical `manifest.json` names before the warehouse jobs, then removed `manifest.json` and `_SUCCESS` after them without looking again. An extract that committed in between (its canonical manifest and `_SUCCESS` are written at the end of the run) lost both, so the directory read as not whole (0.32.2 and earlier, BigQuery, Snowflake and ClickHouse). **Now** each of the two is removed only if, at the moment of its own delete, the canonical manifest still names a run this load cleaned; otherwise it stays. The window shrinks to the single round trip between that read and its delete: GCS offers no conditional delete through rivet's store, so it is not zero, and the lease between a load and an extract that would close it is the open part of P9 in `dev/open-issues.md`. **What to do:** nothing; a directory that already lost its markers gets both written again by the next committed run of that export.

- **A CDC or incremental load into an existing ClickHouse change log was refused on ClickHouse 26.8 and later.** rivet creates the log `ORDER BY (`id`)`; ClickHouse 26 keeps those parentheses in `system.tables.sorting_key`, and rivet read `(id)` as another key than `load.pk`, so every load after the first stopped with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` ("collapses versions by ((id))"). **Now** a key wrapped whole in one pair of parentheses is read without them. **Changed stop:** that refusal no longer happens for an unchanged key; a log whose key really differs is still refused. The release gate's ClickHouse load cells run on the stand's default server, 24.8 (`RIVET_CLICKHOUSE_TAG` picks the version, `docker-compose.yaml`); `dev/clickhouse/version_matrix.py` runs the same cells on 24.8, 25.8, 26.3, 26.8 and 26.10 only when it is started by hand, and nothing in the Makefile, the workflows or the gate calls it.

- **Behaviour change: a MongoDB `mode: cdc` run against a sharded cluster (mongos) no longer ends before it has read every write committed before it started.** Until now the run stopped on the first idle poll whose resume token was ahead of the token taken at open, and on mongos that token can come from a shard with nothing to say while another shard still holds events committed before the run began; the last write or two of the window (observed: the final delete) reached the destination one run late. **Now** the run stops only once the resume token has also moved past the cluster time recorded when the stream was opened (a token at that very tick can come from one shard while another shard still holds a write of the same tick), so every write committed before the run started is in that run's output. A replica set behaves as before. On a sharded cluster with no traffic a run now waits for the shards' periodic no-op advance (observed 15 to 25 s), capped at 120 s: past that the run logs a WARN naming the cause, stops with exit 0 as it did before this change, and the writes still pending arrive on the next run from the checkpoint. **What to do:** nothing; the late write arrives in the same run, and a run that was already late delivered it on the next one, so no re-load or state reset is needed.

- **The ClickHouse named-collection pull from real GCS had never been run.** Until now it was measured only through MinIO and Azurite. **Now** a live cell stages a CDC stream on a real GCS bucket, and ClickHouse reads its parts through an HMAC-key named collection. The cell checks the view against the source after the snapshot and again after an insert, an update and a delete. **What to do:** nothing.

- **A naive timestamp loaded into ClickHouse read back shifted on a server outside UTC.** `rivet load --target clickhouse` declared a timestamp without a zone as `DateTime64(p)`, which ClickHouse shows in the server's time zone: on an Asia/Tokyo server `2024-06-30 23:30` read as `2024-07-01 08:30`, date included, while the load reported success (0.32.2 and earlier). **Now** rivet declares such a column `DateTime64(p, 'UTC')` in every table it creates, so it reads back as written; an incremental or CDC change log created earlier keeps loading as it is, with a warning naming the `ALTER TABLE ... MODIFY COLUMN` that declares the column in UTC. **What to do:** run the `ALTER` from the warning on each older change log (the stored instants do not change); a full load recreates its table with the new type by itself.

- **ClickHouse `load.ca_file` is proven against a live `https://` server.** The stand ClickHouse now also serves HTTPS on port 8443 with a certificate signed by a test CA (`dev/clickhouse/tls_certs.py`); a load without `ca_file` is refused by its TLS cause and lands nothing, and the same load with `ca_file` lands rows equal to the source.

- **Behaviour change, `source.columns_from: grants` (MySQL, not yet released): any statement in the binlog
  that names a captured table stops the stream and needs a re-baseline, `ADD INDEX` and `ADD COLUMN`
  included; a privilege change is found by a re-read, not by reading the statement.** The stream used
  to read each statement to tell a rename, a drop or a privilege change from the rest, and a statement
  written behind a comment, a quote, a version comment or a client character set could be read wrongly.
  It no longer reads statements for this. Under `columns_from: grants`, a statement (other than the frame
  of a transaction) whose bytes contain the name of a captured table, in any case and in any database, is
  refused, naming the table, with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5) for a `TRUNCATE` or `DROP`
  spelled exactly as the configured name and `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) for every other statement; nothing past it is delivered.
  That covers `ALTER TABLE orders ADD INDEX ...` and `ALTER TABLE orders ADD COLUMN ...` as it covers a
  rename or a drop, and a table name inside a longer name or next to a multibyte character: an accepted
  over-stop. On a server with `lower_case_table_names` 1 or 2 a spelling the server folds to the table (capitals,
  the Kelvin sign for `k`, a multibyte character in `gb18030` or `ujis`) names it too and is refused the same way; text in another script cannot stand for a letter other than `k` or `i`, so it does not. Every other statement outside a transaction marks one re-read of the grants (consecutive ones
  share it; row changes inside `BEGIN ... COMMIT` cost none), and the stream stops with
  `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) only when a captured table's readable columns changed.
  Streams without `columns_from` are unchanged. **State written before the upgrade:** the feature is
  unreleased, so no released state holds it; a checkpoint written by an earlier build of this branch is
  read as before, and a backlog that already holds such a statement stops at it on the first run.
  **What to do:** after a stop, `GRANT SELECT` on the columns the export needs if they are missing, then
  follow the re-baseline the message prints (verified: the re-baselined stream delivers the table as it
  is now, and the statement is behind its new anchor). A cheaper path that lets a benign change such as
  `ADD INDEX` continue is a separate change.

- **Behaviour change: a MongoDB change log loaded into BigQuery or Snowflake is now ranked by the numeric clusterTime `ct`, then the numeric ordinal `ord`, then the resume token, instead of by the resume token alone.** The resume token is an internal MongoDB format, not a contract, and ClickHouse already ordered by `(ct, ord)`; now all three warehouses agree. The current-state view and `rivet compact` (the BigQuery MERGE and the Snowflake DELETE+INSERT) use the one order. The two columns are read as `NUMERIC` (BigQuery) and `NUMBER(38,0)` (Snowflake), which hold a clusterTime up to 2^64-1, and compared as numbers (ordinal 10 outranks 9). **What to do:** nothing for a log that is new or that already holds `ct` and `ord`; the view text changes and a `CREATE OR REPLACE VIEW` on the next load applies it. A `<table>__changes` written by a rivet older than the `ct` stamp keeps working with no refusal: its rows carry no `ct`, rank below every stamped row, and rank among themselves by the resume token as before. Snapshot rows carry `ct = 0, ord = 0`, so they rank below every change, as they did on ClickHouse. A re-snapshot into a `<table>__changes` that already holds changes is refused with `RIVET_LOAD_REBASELINE_OVER_CHANGES` on every warehouse, as before, so a snapshot row at `ct = 0` never ranks below older changes in a served view; the refusal prints the `TRUNCATE` that makes the re-baseline deliver the source.

- **Behaviour change: a MongoDB `mode: cdc` export under a ClickHouse `load:` is now accepted, and its change log is ordered by clusterTime and an ordinal.** Until now `rivet check` and `rivet run` refused that config (ADR-0035 CH7). **Now** every Mongo change's `__pos` carries `ct` (the event's clusterTime) and `ord` (its ordinal among the events sharing that clusterTime) beside the resume token, the ordinal is kept in the checkpoint, and the ClickHouse version is `((ct << 64) | ord) << 128`, so the events of one transaction or one bulk write keep the source order across a stop between them. A change event the server sends without a clusterTime stops the run (`RIVET_SOURCE_CDC_PREREQUISITE`) and the message names MongoDB 4.4 or later as the remedy. **What to do:** nothing for a stream that is new, or already loads into BigQuery or Snowflake. For ClickHouse, a part an older rivet staged carries a `__pos` without `ct` (for example a Mongo CDC export run without `load:` and given a `load:` afterwards). `rivet load` refuses it before it writes anything or creates a table, with `RIVET_LOAD_CDC_POSITION_UNORDERABLE` (exit 5). Re-baseline the stream as the message prints: delete the checkpoint file first (a legacy checkpoint stays the anchor of an idle stream, so a shorter remedy would write the same parts again), move the export's destination files aside, delete its `cdc_snapshot` rows from the state DB, keep `cdc.initial: snapshot`, truncate its `<table>__changes` table if one exists, then run and load again; verified by a live cell that walks it from a part the previous release wrote to a loaded table equal to the source. A checkpoint written before the upgrade is adopted: the first event after it is stamped `ord = 0`. For BigQuery and Snowflake the `__pos` column of a Mongo change row now holds two more keys (`ct`, `ord`), so its bytes differ from before; the order and the views, which read `_data`, are unchanged. For a MySQL, PostgreSQL or SQL Server stream, a ClickHouse change table created by this version has different DDL text for `__ver` with equal values; an existing table keeps its own.

- **Behaviour change: a CDC stream whose checkpoint file is gone is refused instead of re-anchoring at the current position** (MySQL, SQL Server, MongoDB and Oracle with `cdc.checkpoint:`; PostgreSQL anchors in its slot and is unchanged). A changes-only stream (`initial: none`) whose checkpoint file disappeared (a task landing on another worker, a recreated volume) anchored at the current binlog position, LSN, resume token or SCN, logged a warning and ended with exit 0, silently skipping every change committed since the lost position (0.32.2 and earlier). **Now** the run stops with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5) when the state DB records that the export wrote the checkpoint on an earlier run; `initial: snapshot` streams with a finished snapshot were already refused. **What to do:** restore the checkpoint file; or accept the loss of the changes in the gap and anchor at the current position with `rivet state reset -c <config> -e <export>`; or re-baseline (`cdc.backfill:` or a fresh `initial: snapshot`). A first run, and an export the state DB has never seen, anchors as before. Upgrade: the record is written by each run of this version that ends successfully with the checkpoint file in place, so a checkpoint already lost before the first such run is not detected; the destination and state need no step.

- **Behaviour change: a run whose manifest never landed is now recorded `failed` in `rivet journal` and on the run card; before, both said `success`.** When the destination refused the terminal `manifest.json` write (a directory in its place, a permission or quota stop), the run exited non-zero and its run-status ledger row, metrics row, report and notification said `failed`, but the journal row was written first and stayed `success` with no error, and the card of a multi-export or parallel run stayed `✓` (0.32.2 and earlier, `rivet run` and `rivet apply` alike). **Now** the manifest is written before the journal row, the card and the ledger row are finished, so all of them carry the same status and the journal's `error:` line names the manifest write. **What to do:** nothing for new runs. A journal row written before the upgrade for such a run still reads `success`; the run's `rivet metrics` row said `failed`, so read that for runs before the upgrade, and re-run the export to land the manifest.

- **A MySQL CDC checkpoint resumed into a binlog renumbered by `RESET MASTER` and skipped changes silently.** With `gtid_mode` off, a `RESET MASTER` followed by enough binlog rotations to reach the checkpoint's file name again left the checkpoint pointing at an offset in a different file: the next run read from there, exited 0 and never delivered the changes the new file held before that offset (0.32.2 and earlier). **Now** the checkpoint also records the commit it ends at (where the event starts and its xid or `COMMIT` text), a resume reads that event back with `SHOW BINLOG EVENTS`, and a different event stops the run before it reads with `RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT` (exit 5). A checkpoint written by an earlier release resumes on its coordinates with a warning until its next captured commit records one. **What to do:** nothing; after a refusal, re-baseline the stream as the message says.

- **Behaviour change, fourth review of `source.columns_from: grants` (MySQL, not yet released): a table
  rename of a captured table is refused, and the binlog does carry `sql_mode`.** An earlier note said the
  binlog does not carry `sql_mode`; it does (the QUERY event status variables hold it), and the reading of a
  statement now follows it. Under `NO_BACKSLASH_ESCAPES` a literal `'x\'` ended at the backslash for the
  server but not for rivet, so a `RENAME COLUMN` after it was never seen and the renamed column's later
  changes were lost with exit 0; under `ANSI_QUOTES` a `"x\"` name did the same. Both are now read as the
  server reads them, and the rename is refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5). The same
  refusal now covers `RENAME TABLE t TO t_old, t_new TO t` and `ALTER TABLE t RENAME [TO] t2` when either
  name is a captured table: MySQL keeps privileges with the name, so after a swap the grants read for `t`
  belong to another table. A rename between tables the run does not capture is read as before. A
  `TRUNCATE`, `DROP TABLE` or statement-logged write whose name is double-quoted (`ANSI_QUOTES`) or holds a
  backtick now names its table, so `columns_from` refuses it like the plain form; the `/*!NNNNN` version
  comment takes exactly five digits, as the server reads it. **What to do:** nothing for a config without
  `columns_from`; after a stop, `GRANT SELECT` on the columns of the table now under the name, then follow
  the remedy the message prints.

- **Behaviour change: `rivet load` of an incremental or `cdc` export whose source has a column named `__op`, `__pos`, `__seq` or `__is_deleted` is now refused with `RIVET_LOAD_RESERVED_COLUMN` (exit 1), on every load target and for `rivet compact`.** Until now the refusal was raised only when the load had no recorded run to type its columns from; the normal first load after a `rivet run` was typed from that run and loaded without it. The column then collided with rivet's own change-log columns: a source `__is_deleted` switched soft-delete on for rows the source controls, and a source `__op` lost its values in the merge, so rows could vanish from a base table after `rivet compact` (seen on Snowflake and BigQuery; BigQuery could also stop after its base was renamed to `<table>__changes`). **Now** the load stops before the first warehouse statement, on every attempt, and names the column. **What to do:** rename or exclude the column in the export's `query:`, or load the table with `mode: full`, where rivet builds no such columns (a source column called `__is_deleted` must be a boolean on Snowflake). A table loaded before this release from such an export may already have lost rows: reload it with `mode: full` or from a renamed column; nothing is read from or written to the warehouse by the refusal itself, and state written before the upgrade is not changed.

- **`cargo audit` failed on main, so every commit was blocked by the pre-commit hook.** libz-sys 1.1.30 has RUSTSEC-2026-0418 (build script leaks environment variables). **Now** the lock moves libz-sys to 1.1.31. The zstd-safe 7.3.0 advisories stay until `mysql_common` moves to zstd 0.14 (#724): they are on the MySQL binlog decode path only, and `deny.toml` records why each one is not reached. **What to do:** nothing.

- **New: `source.columns_from: grants` (MySQL) delivers only the columns the source account may `SELECT`.**
  With it, every export of the source (batch `table:` reads in every mode, CDC snapshots, `backfill: auto`
  recipes and the binlog stream) reads and delivers the columns the server lets the account read; a hidden
  column never reaches the destination by name or by value, and an update that changed only a hidden column
  is not delivered. A `GRANT`/`REVOKE` in the binlog of an open run re-reads the grants and stops the run
  with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) when the readable set changed. A table whose key or every
  column is hidden is refused with `RIVET_SOURCE_COLUMNS_UNREADABLE`. In binlog CDC the server still sends
  the full row to rivet's memory (a MySQL protocol limit). Other engines are refused for now (#711).
  **What to do:** nothing; without `columns_from` nothing changes. To hide columns, grant `SELECT (cols)`
  to the account and add `columns_from: grants` under `source:`.

- **`source.columns_from: grants` (MySQL) is refused on every other engine, and the MySQL projection no
  longer trusts a partial row image, an executable comment or a dotted table name.** A new key, so no
  existing config changes meaning: a PostgreSQL, SQL Server, Oracle or MongoDB source that writes it is
  refused by every command that loads the config (`run`, `check`, `plan`, `doctor`, `validate`, `load`,
  `state`; `apply` rejects a plan that carries it) with `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED` (exit 1, nothing connected or written);
  remove `columns_from:` from `source:` or point `source:` at a MySQL server. On MySQL, a change written
  with `binlog_row_image` = `MINIMAL` or `NOBLOB` is refused with `RIVET_SOURCE_CDC_PREREQUISITE` before
  it is projected (the remedy is the one the message names: `binlog_row_image = FULL`; the change is still
  in the binlog), and a `REVOKE` written as `/*!80000 REVOKE … */` stops an open run with
  `RIVET_SOURCE_CDC_GRANTS_CHANGED` like the plain form. **Behaviour change on every SQL CDC engine:**
  a qualified `table: schema.table` now matches only that schema and table; it no longer also captures a
  table literally named `schema.table` in another schema or database (its rows were delivered into the
  export). No working config is affected: a table literally named with a dot was already refused at the
  schema read (`cannot read`) on MySQL. A dotted MongoDB collection name is unchanged.
- **Behaviour change, review of `source.columns_from: grants` (MySQL, not yet released): the policy now judges
  the grants once per run and refuses, by code, what it used to deliver wrong or fail on with a driver
  error.** The readable columns and the key are read once before the anchor and shared by the snapshot legs,
  the stream open and the mid-run re-reads; a grant change in between stops the run with
  `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2, re-run). A change that touched only a hidden column, or a table
  the export does not capture, now moves the checkpoint as it does without the policy (it used to hold it
  back and re-read the same span). A column of a captured table renamed in the backlog is refused with
  `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5; column privileges do not follow a rename, so the old name's rows
  would be delivered without the column): GRANT SELECT on the new name, then follow the re-baseline the
  message ends with. The key is judged by the server: a declared `load.pk` the account reads is accepted
  while the primary key is hidden, a generated invisible primary key is accepted, and an unreadable key is
  refused before anything is written with `RIVET_SOURCE_COLUMNS_UNREADABLE`. A hidden `cursor_column`,
  `chunk_column`, `chunk_by_key`, `time_column` or `partition_by` column, a column revoked after the plan
  (a sealed plan applied later) and a table-level schema change under a table grant are refused by the same
  or the grants-changed code, each naming the column and the remedy (`rivet plan` again, or GRANT SELECT).
  A bare table name in a batch export reads the connection's own database, as the export's `SELECT` does.
  `rivet check` and the start of a change-stream run now say that the MySQL stream is a client-side
  projection (data minimisation, not access control). **What to do:** nothing for a config without
  `columns_from`; every export of that config is read as before (verified old binary, then this one, on one
  checkpoint). A stream stopped by the new refusals: GRANT SELECT or re-plan as the message says, or re-run.

- **Behaviour change, second review of `source.columns_from: grants` (MySQL, not yet released): the grants
  re-read is a fresh login, a rename written as a version comment is refused, and a snapshot leg that
  loses a column mid-run is a grant change.** The mid-run re-read used to reuse one session, which
  kept database-level and global privileges and login-time roles as they were when it opened, so a
  `REVOKE ... ON db.*` or a default role taken away never stopped the run; each re-read now logs in again,
  and consecutive privilege statements in the binlog share one re-read (taken at the next event that is
  not one, or at the end of the stream). A `/*!80000 ALTER TABLE t RENAME COLUMN a TO b */` is read as the
  statement the server runs and refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) like the plain form.
  A snapshot leg whose `SELECT` is denied because a column was revoked after the grants were read ends
  with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2) instead of `RIVET_SOURCE_COLUMNS_UNREADABLE` (exit 1).
  The partial-image refusal now ends with a remedy that works from the degraded state: set
  `binlog_row_image = FULL` for every writer of the table, then re-baseline the stream. On PostgreSQL CDC a
  relation whose name holds a dot is refused with `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` (exit 1) naming
  `table:` as `table` or `schema.table`, instead of a raw catalog error. **What to do:** nothing for a
  config without `columns_from`; after a stop, re-run (exit 2) or follow the remedy the message names.
- **Behaviour change, third review of `source.columns_from: grants` (MySQL, not yet released): a column
  rename or a privilege statement behind a comment is read as the server runs it.** The binlog keeps a
  statement as written, and the reading missed a `--` line, a `#` line, a plain comment inside a
  `/*!80000 ... */` body and double-quoted names (`ANSI_QUOTES`): `ALTER TABLE t -- note` then
  `RENAME COLUMN a TO b` delivered exit 0 with the renamed column's later changes lost, and
  `/*!80000 -- note` then `REVOKE SELECT (c) ...` did not stop an open run. Both now go through one
  reading of quotes and comments: the rename is refused with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5) and
  the revoke with `RIVET_SOURCE_CDC_GRANTS_CHANGED` (exit 2), as the plain forms are. **What to do:**
  nothing for a config without `columns_from`; after a stop, re-run (exit 2) or follow the remedy the
  message names.

- **Source credentials from Google Secret Manager.** `source:` takes `url_secret:` (the whole URL) or
  `password_secret:` (with structured `host`/`user`/`database`), each naming a secret as
  `projects/<project>/secrets/<secret>` (the latest version) or `.../versions/<n>`. rivet reads it with
  the Google credential it already uses for BigQuery and GCS (`GOOGLE_APPLICATION_CREDENTIALS` or
  gcloud ADC), once per process, so the database password is never stored on the machine. The
  credential needs `roles/secretmanager.secretAccessor` on the secret. A secret that cannot be read
  stops the run with the new `RIVET_CONFIG_GCP_SECRET_UNREADABLE` (exit 1, or exit 2 when its cause is transient), naming the secret and the
  role to grant; a sealed plan keeps the secret name, never its value. The name may be a `${VAR}`
  filled by `--param` or the environment, so a scheduler passes the name and never the value.
- **A config refusal raised while connecting to the source was relabelled a connectivity or auth
  error from words in its text** (0.32.2 and earlier). **Now** a `RIVET_CONFIG_*` refusal keeps its
  own hint in `rivet check` and `doctor`. **What to do:** nothing.

- **`rivet init --mode cdc` on Oracle wrote CDC exports the run refuses.** A table with a column LogMiner
  never decodes (BLOB, CLOB, …), a name over 30 bytes, a virtual column, an identity column before 23,
  or more than 300 columns got a `mode: cdc` export, and the first `rivet run` stopped with
  `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`. **Now** init asks the capture's own check (one predicate,
  `oracle::cdc::unmineable`, over the same catalog rows) and leaves such a table out with a `# SKIPPED
  <table>: <reason>` line and the stderr list of left-out tables, the way it already leaves out tables
  it cannot scaffold; the tables it can capture are scaffolded as before. **What to do:** export a
  left-out table in batch.

- **Behaviour change: an incremental export reaching its server under another address is refused instead of re-reading the whole table.** The progress of an export is keyed by its source (`engine://host:port/database`), so a config that reached the same server as `localhost` after `127.0.0.1`, by an IP after a DNS name, or from a container or a scheduler after a cron job, found no cursor under the new key and exited 0 after delivering the whole table again beside the rows already delivered (0.32.2 and earlier, see #690). **Now** a run of an incremental, `keyset_incremental` or MongoDB `resume` export that holds no progress on its source, while another source of the same export holds a cursor that delivers to the same destination, stops before reading with `RIVET_STATE_CURSOR_SOURCE_RESPELLED` (exit 5); `rivet plan` refuses the same way. Two sources that deliver to their own destinations keep their own cursors and are not refused. A cursor written before state v33 records no destination and is not compared. **What to do:** if both addresses are one server, `rivet state accept -c <config> --export <name>` moves the progress (cursor and checkpoint rows) onto the address the config names and the next run continues from the cursor; if they are two servers sharing a destination, `rivet state accept` followed by `rivet state reset -c <config> --export <name>` starts the new address over with a full pass (empty the destination first if the pass lands in it), or give the export a destination of its own. State written before the upgrade is read as it is: nothing is migrated.

- **A PostgreSQL CDC config written by `rivet init --mode cdc` was refused when another schema held a
  table of the same name.** `init` writes a `public` table unqualified, and every run stopped with
  `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` ("could mean 2 different relations"); a `TRUNCATE` of the other
  schema's table was also taken for this stream's (0.32.2 and earlier). **Now** a bare name means the
  relation the connection's `search_path` resolves, as every statement of the run reads it, when that
  relation can carry a change; the other schema's changes and truncates are not this stream's. A
  bare name the search_path resolves to a view, or to nothing, is elected as before. **What to do:**
  nothing; a config that was refused for this runs as generated.
- **Behaviour change: a bare PostgreSQL CDC table name that two schemas hold is no longer refused as
  ambiguous.** With `orders` in both the `$user` schema and `public` and `table: orders`, a run stopped
  with `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` (0.32.2 and earlier). **Now** rivet captures the table the
  connection's `search_path` resolves, without a refusal, as MySQL does since #677; the other schema's
  table is not captured. **What to do:** if the stream should read the other schema's table, write the
  name qualified (`schema.orders`); a config that relied on the refusal to catch a wrong search_path
  now reads the table the search_path names.

- **Behaviour change: a BigQuery job that fails with a transient error now exits 2 (retryable) instead of 1 (final).**
  A `rivet load` or `rivet compact` whose job BigQuery ended with `errorResult.reason` `backendError`,
  `internalError`, `jobBackendError`, `jobInternalError`, `rateLimitExceeded` or `jobRateLimitExceeded`
  ("Error encountered during execution. Retrying may solve the problem.") stopped with
  `RIVET_LOAD_WAREHOUSE_REJECTED`, exit 1, and a scheduler failed the task for good (0.32.2 and earlier;
  seen on a CDC compact MERGE under the Airflow provider). **Now** that stop is
  `RIVET_LOAD_WAREHOUSE_UNAVAILABLE`, exit 2, kind `transient`, with the job id, BigQuery's message and
  the reason in the text. The reason alone decides it, never the message; every other reason, including
  `quotaExceeded`, stays `RIVET_LOAD_WAREHOUSE_REJECTED`, exit 1. The same code also exits 2 now when
  BigQuery answers HTTP 429/5xx past rivet's retries (it exited 1 before). Nothing is re-submitted in
  process: a failed script may have run part of its statements, and the re-run recovers it (a compact
  merges the buffer a dead job left). **What to do:** let the scheduler retry the same command (Airflow:
  set `retries` on the load/compact task); a script that reads exit 1 as final needs no change, and one
  that retries on 2 now retries these. State and tables written before the upgrade are unaffected.

- **A CDC run that meets a column added to a captured table while it is open no longer checkpoints and
  acknowledges the change that carried the column before writing it** (PostgreSQL and MySQL; SQL Server
  stops by code, MongoDB and Oracle never roll for a column). The roll that closes the part under the old
  schema persisted the position of the very change that triggered it (an autocommit `INSERT` after the
  `ALTER TABLE`) and, on PostgreSQL, advanced the slot past it; a stop or crash between that roll and the
  part holding the change lost the row on the next run, with exit 0. The commit position is now recorded
  after the change is buffered, so the roll stops at the commit before it and a resume re-reads the change.
  Nothing in state or in written tables changes shape, so the upgrade needs no step. A row already lost
  this way before the upgrade is not brought back by it: if a run was killed while a column was being added
  to a captured table, re-baseline that table (`cdc.backfill:` or a fresh `initial: snapshot`) to recover it.

- **Behaviour change: Snowflake keeps a base table and a buffer by default, and `rivet compact` merges
  them.** On `target: snowflake`, an incremental or CDC export now lands `<table>` as a physical base
  and later deltas in a buffer `<table>__changes`, with no view and no MERGE: `rivet compact` renames the
  buffer to `<table>__changes__merging`, then in one transaction deletes the winning keys from the base,
  inserts their live rows and flags deleted keys (`__is_deleted`, when the base carries it), and drops the
  renamed table after the commit. A script that died before the drop is finished by the next compact;
  replaying it leaves the base unchanged. The buffer is a transient table with
  `DATA_RETENTION_TIME_IN_DAYS = 0` (no time travel, no fail-safe). `base_rows_after` is the base's
  `COUNT(*)` (Snowflake answers it from metadata). `load.layout: log_view` keeps the changelog and its
  current-state view; a `full` export is unchanged. `load.layout: log_view` (changelog + current-state view) is deprecated: it keeps working unchanged in 0.33, including as the BigQuery default for incremental exports and CDC streams without a backfill; a later release moves these to base + buffer with a way to convert existing tables. New configs should use the base + buffer layout (add `cdc.backfill:` or `cdc.initial: snapshot` to a CDC stream). **Behaviour changes, with the remedy:**
  - a Snowflake incremental or CDC export that writes no `load.layout:` now gets the base and the buffer
    where it got the changelog and view. To keep the changelog and view for a config, write `load.layout: log_view` (section, export
    or `load.tables.<t>`);
  - **a `mode: cdc` export on Snowflake that names neither `cdc.backfill:` nor `cdc.initial: snapshot`
    is refused at config load** with `RIVET_CONFIG_LOAD_BLOCK_INVALID` (exit 1, nothing runs), because
    its base would start empty and miss every row the stream never changes. The message prints the two
    remedies: add `cdc.backfill:` (or `cdc.initial: snapshot`) to build the base from a snapshot of the
    table, or write `load.layout: log_view`;
  - a load or `rivet compact` that meets a VIEW under the base name of a base-and-buffer table (the
    current-state view of a changelog+view table) stops with `RIVET_LOAD_TARGET_OBJECT_CONFLICT` (exit 5,
    nothing written) on every load leg and on compact. This holds on BigQuery too, where such a load
    used to append to the buffer behind the view and leave a buffer `rivet compact` refuses. The message
    names the two ways out: drop the view and `<table>__changes` and load again for a base, or write
    `load.layout: log_view` to stay on the view;
  - `rivet compact` on a Snowflake table that writes `load.layout: log_view` now prints
    ``compact [<table>]: skipped — a changelog + view table (`load.layout: log_view` is written); delete the key
    to give it a base to merge into``, where 0.32.2 printed ``...never compacts; nothing to merge``. Its `--json`
    result is `status: skipped` with `skip_reason: log_view`, where 0.32.2 gave `skip_reason:
    warehouse_never_compacts`: scripts must key on the JSON `skip_reason`, which changed for these tables, not on
    the text;
  - a Snowflake base loaded from a baseline file that carries no `__is_deleted` (a baseline staged under
    `load.layout: log_view`, then loaded under the default) now lands the flag FALSE on every row; read as
    NULL it hid every row from `WHERE NOT __is_deleted`. Nothing to migrate: no Snowflake base existed
    before this release;
  - `rivet init` for Snowflake no longer writes a `layout:` line (the default is the base and buffer); for
    a CDC stream with no baseline it writes `layout: log_view`;
  - the ClickHouse refusal of `load.layout: base_buffer` now reads "`base_buffer` needs `target: bigquery`
    or `target: snowflake` ... Drop the key to keep the changelog and its dedup view"; the code and exit
    are unchanged.

- **Behaviour change: the Snowflake load no longer drives the `snow` CLI; it talks to Snowflake's SQL API
  itself and signs in with a key pair.** `snow` is no longer needed on the machine that runs `rivet load`.
  **A config that names `load.connection:` now stops at config load** with
  `RIVET_CONFIG_LOAD_BLOCK_INVALID` (exit 1, nothing loaded), and the message prints the
  lines to put under `load:` instead of `connection:`:

  ```yaml
  load:
    target: snowflake
    account: myorg-myaccount        # was inside the snow connection
    user: RIVET_USER                # was inside the snow connection
    private_key_path: /path/to/rsa_key.p8   # an unencrypted PKCS#8 PEM, read once
    role: RIVET_ROLE                # optional; omitted, the user's default role
  ```

  The values are the ones `snow connection list` shows for the connection you used (`account`, `user`,
  `private_key_file`, `role`); the public half of the key must already be registered on the user
  (`ALTER USER … SET RSA_PUBLIC_KEY`), as it was for `snow`. `RIVET_SNOWFLAKE_ACCOUNT`,
  `RIVET_SNOWFLAKE_USER`, `RIVET_SNOWFLAKE_KEY` and `RIVET_SNOWFLAKE_ROLE` override the four fields
  (`RIVET_SNOWFLAKE_KEY` keeps its meaning: the key file). An encrypted key is refused with
  `RIVET_LOAD_WAREHOUSE_AUTH_FAILED` and the `openssl pkcs8 -nocrypt` remedy. `rivet init` takes
  `--snowflake-account`, `--snowflake-user`, `--snowflake-private-key-path` and an optional
  `--snowflake-role` in place of `--snowflake-connection`. State, tables and staged files written before
  the upgrade are untouched: the load spec does not record the login, so the next `rivet load` with the
  new fields continues from the same ledger. Rate limits (429) and 503/5xx answers are retried under the
  same request id, decided by the HTTP status and never by the message text.

- **Homebrew moved to `brew install rivet-lab/tap/rivet`** (the tap is now `rivet-lab/homebrew-tap`;
  `panchenkoai/rivet/rivet` keeps working through GitHub's redirect). **On Linux the formula installs
  the glibc 2.28 build:** the one it installed before needed glibc 2.38+ and exited on Ubuntu 22.04,
  the image Homebrew on Linux runs (0.32.2 and earlier; the published 0.32.2 formula is already
  fixed). The release pushes the formula as a GitHub App with a one-hour token instead of a personal
  token, and a failed push now fails the release job instead of being skipped.
- **The seeded-defect recall ran only on the stand machines, so a harness break showed up days later.** **Now** a nightly workflow runs it on GitHub in four shards and publishes one table per night. **What to do:** nothing.
- **The pre-release gate had no nightly run on GitHub.** Its parts ran only by hand on the devbox. **Now** a nightly gate grades the property matrices, open defects, oracle scenarios and previous-release compatibility in separate jobs and prints one table per night; the docker stand steps are one composite action shared with the nightly recall. **What to do:** nothing.
- **A closed loopback stub left its acceptor thread blocked on Linux.** One thread leaked per stub and a hosted runner ran out of threads in the secret-in-output matrix. **Now** the stub shuts the socket down before closing it, so the acceptor ends. **What to do:** nothing.
- **The release oracle could not start on a hosted CI runner.** The start floor was the devbox one (150 GiB free). **Now** `--hosted` sets it to 40 GiB; the full gate keeps 150 GiB, the island 60 GiB, and the mid-run watchdog floor is unchanged. **What to do:** nothing.

- **The seeded recall took about 250 of the devbox half's 387 minutes.** **Now** `.github/workflows/nightly-recall.yml` builds the `seeded` binaries once, deals every hosted seed into cost-balanced shards (the seeds whose cells need no docker stack get a shard without one), grades each on its own docker stand and ends with one verdict per sha (`python -m dev.seeded.verdict`: every expected seed in exactly one green clean shard, a seed no shard ran is a failure). The seeds that need a patch build, a macOS host or a cell only the devbox stand holds stay on the devbox, placed by the ledger and the Need seam (`dev/seeded/shards.py`), not by a list. The recall record names the seeds each line covers and `release.py` tags when the devbox lines and the hosted verdict together cover the whole ledger. **What to do:** nothing.

- **The no-debris, check-equals-run and seek-order live cells were graded up to four times a night, and the E2E leg that held no-debris was killed by the pr profile's 1200 s limit.** **Now** the three dedicated nightly-gate parts are gone (their live cells run in `live-full` and in the hosted gate), the E2E job skips the no-debris matrix as a named cut in `tests/offline/live_skip_policy_guard.rs` (and the guard now fails when a named cut is still run by E2E), and `.github/scripts/nightly_structure.py` fails when a nightly-gate part selects a live_suite module that `live-full` also runs, read from the workflow and the Makefile. **What to do:** nothing.

- **The nightly gate was red every night on classes the release gate already acknowledges, so a new red hid among them.** **Now** `.github/scripts/nightly_delta.py` grades the night against `dev/release_oracle/known_red.py` (the gate's own ledger, cut to matrix, engine and cause; no second list): red only on a class the ledger does not know, an expired entry, a lost part or an exit no class explains, with one table per night; the part names are read from the workflow's own matrix, and `make property-no-silent-null` now runs all four modules and keeps the worst exit instead of stopping at the first red one. **What to do:** nothing.

- **Harness**: 34 more patch-form seeded defects (`absent-old-cell-read-as-moved-key` through `transient-warehouse-code-exits-by-text`, alphabetical, minus the Cargo-patch rows) became `seeded!` switches graded in the one shared build.

- **Harness**: 33 more patch-form seeded defects (`load-key-landed-type-not-admitted` through `mysql-session-off-utc-read`, alphabetical) became `seeded!` switches graded in the one shared build; the Cargo-patch rows and `remedy-does-not-recover` (a `const` used as `&str` at about 100 sites) stay patches.

- **A tag could rest only on one `release-oracle-full` line from one machine, and the hosted half's verdict job went red whenever its slices had each built their own binary.** **Now** `python3 -m dev.pytools.release --halves` takes the gate from two halves: the devbox half's `release-oracle-full-devbox` line and the hosted half of a finished, wholly green `gate-hosted` run on main (fetched with `gh`, or `--hosted-record DIR`), each built from the same full sha, clean, together running every stage of the gate once; anything missing, stale, partial or from another workflow, fork or branch refuses with a `HALVES_*` code. Every gate record now names the stages it ran and its host, and the hosted verdict job writes one `hosted-verdict` artifact. Without `--halves` the tag path is unchanged. **What to do:** nothing.

- **The first hosted run of the release gate was red on tests that need what a hosted runner does not hold.** The hosted half placed a live test by the prose of its `#[ignore]` reason, so a test that needs a Google credential, a macOS disk image, the optional pg18 stand or a quiet clock ran hosted and recorded a skip (a vacuous skip, a red), and the pinned lease-era release was never downloaded where git tags are absent. **Now** a live test names what it needs in code (`Need` in `tests/common/mod.rs`, through `skip_needs` and `assert_wall_clock`), `dev/release_oracle/live_needs.py` reads the need of every live test from its call graph, and the gate places it in the devbox half by that; the pinned carriers are fetched by one Makefile macro and a missing one fails `release-oracle-prev-bin`. **What to do:** nothing.
- **Slice 0 of the first hosted run was red on four more harness causes.** The hosted stack had no `cargo deny` (release hygiene could not run), the dedicated `audit suspects` stage ran three BigQuery tests that need a credential hosted, the gate probed `mongo-auth` on `:27020` that no host started (reported as "the oracle's own read failed"), and the Oracle `no_silent_null` seed took the timezone of the host it ran on, so a UTC runner read 4 + 1 type pairs fewer than the accepted known-red keys. **Now** one composite action `.github/actions/cargo-deny` installs the pinned tool for CI, nightly deny and the live stack; a dedicated stage runs only the tests whose needs the half holds and the devbox part runs the rest; `mongo-auth` is a `gate_profiles` stand the gate starts on every host and `verify_auth` reads its port from the registry; an unexcused env skip is named per cell in the verdict; the Oracle seed runs in a fixed session zone. **What to do:** nothing.

- **Harness**: 63 patch-form seeded defects from the first half of the seed list (up to `mysql-session-off-utc-read`) became `seeded!` switches graded in the one shared build, so each costs a run instead of a build.

- **Harness**: 127 more seeded defects (the second half of the patch seeds, `mysql-session-set-per-chunk` onward) are `seeded!` switches in one build instead of source patches, each graded by the same cells; 3 stay patches.

- **The Oracle no-debris matrix was killed by nextest at 1200 s on three nightly E2E runs in a row.** The matrix needs about 1180 s, and its 7200 s budget was shadowed in the `pr` profile by a catch-all 300 s x 4 override, so the nightly shard cancelled the test while the same matrix passed in the Nightly Gate. **Now** the `pr` profile sets its own slow-timeout instead of an override, every per-test budget in the default profile applies to it, and a guard fails when a non-default override sets a slow-timeout or the matrix budget drops under 3x its measured run.

- **The hosted half of the release gate could only run on the devbox.** **Now** `.github/workflows/gate-hosted.yml` (started by hand for one commit) runs it on GitHub-hosted runners: the hosted stages in one slice and the live modules over three slices (`make release-oracle-hosted-half ARGS="--live-shard i/3"`), each restartable alone and each writing a `release-oracle-full-hosted-shard` record with its slice; the live modules whose `#[ignore = "..."]` reason names cloud credentials, the standby, replica, Oracle-latin1 or mongo-rs2 topologies run on the devbox in a new `live modules devbox` stage, and the tests the devbox's dedicated stages already run are read from source and not run twice. **What to do:** nothing.

- **Harness**: seeded recall now refuses a new seed in patch form. The 282 existing patch files are listed once in `dev/seeded/patch_seeds.py` (a ratchet pin that may only shrink); a new defect is a `seeded!` switch, and a converted seed must delete its ledger line.

- **One release-gate sha could only be graded on one machine, in one run of about 330 minutes or more.** **Now** `make release-oracle-full ARGS="--half hosted"` and `ARGS="--half devbox"` each run one half of the stages and write their own verdict line (`release-oracle-full-hosted`, `release-oracle-full-devbox`); a run without `--half` is the whole gate and still writes `release-oracle-full`. A tag still rests on the whole-gate line only. **What to do:** nothing.

- **CI**: the nightly recall shards log memory and the four biggest containers every two minutes, to tell an out-of-memory stop from a lost runner (all four shards were lost on 2026-11-14).

- **Harness**: the gate's `no_secret_in_output` stage prints its own phase header; its ~19 minutes were timed under "TLS downgrade refused", whose own six cases take about 6 seconds.

- **The nightly full live suite was cancelled at its 90-minute limit every night.** About a third of the release cells went ungraded and the nightly verdict stayed red with no defect behind it (1981 of 2894 tests ran in the last cancelled run). **Now** the job has 180 minutes, so the whole suite is graded.

## 0.32.2 — 2026-10-22

**Upgrading from 0.32.1 — read these first:**

- **State migration v37 → v38** (the load spec keyed by export, table and source). The first run
  of 0.32.2 migrates the state and leaves the v37 copy beside it; 0.32.1 refuses a v38 state
  (`RIVET_STATE_SCHEMA_NEWER`), so the way back is that copy (`docs/reference/state.md`, "Rolling
  back an upgrade").
- **A run now waits for a held lease** for up to `--lock-wait` seconds (default **600**, also
  `RIVET_LOCK_WAIT`) instead of refusing at once; when the wait runs out it stops with the new
  `RIVET_STATE_LOCK_TIMEOUT`, exit 2. Pass `--lock-wait 0` to keep the immediate refusal.
- **New refusals:**
  - two configs on one CDC checkpoint: `RIVET_SOURCE_CDC_CHECKPOINT_SHARED`, exit 5, before a change
    is read (a checkpoint 0.32.1 wrote is claimed by the first run of 0.32.2 that reads it);
  - `rivet init` over a CDC checkpoint or destination another config names: `RIVET_INIT_CDC_NAME_TAKEN`,
    exit 5, nothing written;
  - `rivet load` / `rivet compact` without a `load:` block: `RIVET_LOAD_BLOCK_MISSING`, exit 1 (was
    uncoded);
  - a whole-table pass over a base-and-buffer base that still holds uncompacted changes:
    `RIVET_LOAD_BUFFER_NOT_COMPACTED`.
  - a 0.32.2 command started while a 0.32.1 run holds a lease on the same state:
    `RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN`, exit 2, after waiting up to `--lock-wait`; the state is
    not migrated, so the 0.32.1 run and its next run go on (upgrade once it ends).
- **`rivet init --mode cdc -o <file>` names the slot, `server_id`, checkpoint and destination after
  the file** (`-o rivet.yaml` -> `./cdc/rivet_<table>.ckpt`, `./output/rivet/<table>_cdc/`). Existing
  configs are read as before.
- **The SQLite lease file is named by a hash of its key**; until 0.34.0 a run also holds the 0.32.1
  name, so a 0.32.1 run still going when 0.32.2 starts the same export is refused as before.
- **PostgreSQL CDC:** the first 0.32.2 run of a stream 0.32.1 left with its slot past its checkpoint
  takes the slot's position once (a warning names both); a slot another reader advanced is refused
  `RIVET_SOURCE_CDC_LOG_GAP` as in every 0.32.x.

- **Every MySQL run opened an extra source connection to detect a proxy.** The fix that keeps
  ProxySQL multiplexed (0.32.2, literal session SETs) detected the proxy on a connection dialled for
  that alone, so a batch run opened 4 MySQL connections instead of 2 and a CDC run 3 instead of 2.
  **Now** the proxy is detected once per source URL per process, on the pool's own first connection,
  by statements that keep a ProxySQL session multiplexed (`PROXYSQL INTERNAL SESSION`,
  `SHOW GLOBAL VARIABLES LIKE …` in place of `SELECT @@…`): a batch run opens 2 and a CDC run 2
  again. **What to do:** nothing.

- **A rivet with a newer state schema, started beside a live run of an older release, migrated the
  state under that run, even when it was then refused.** Every command opened and migrated the state
  before it took its lease, so a `rivet run` or `rivet load` refused as busy (`is writing`,
  `RIVET_STATE_RUN_IN_PROGRESS`) had already moved the state to the new schema, and the next run of
  the older release on that state was refused `RIVET_STATE_SCHEMA_NEWER` (every release with a state
  migration; found by the 0.32.2 pre-release gate on the v37 → v38 migration). **Now** a migration
  first asks whether another live process holds a lease on the state (a locked lease file beside a
  SQLite state; an unexpired `state_lease` row of a live holder on a PostgreSQL state). While one
  does, it waits up to `--lock-wait` and then stops with the new `RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN`
  (busy, exit 2), the state not migrated and nothing written. **Behaviour change:** the first command
  of a release with a newer state schema, started while a run of the older release holds any lease
  on the same state, waits for that run or stops by this code instead of migrating the state beside
  it; a state no live run holds is migrated as before, and state written before the upgrade is
  unchanged. **What to do:** nothing; a scheduler that retries exit 2 runs the upgrade once the older
  run ends.

- **A MySQL CDC config written by `rivet init --mode cdc` was refused when another database on the
  server held a table of the same name.** `init` writes the tables unqualified (`tables: [orders]`),
  and every stream run stopped with `RIVET_SOURCE_CDC_TABLE_UNRESOLVED` ("`orders` is unqualified …
  `<other_db>` also holds a table of that name"), at the catalog check or on the first foreign event
  in the binlog (0.32.1 and earlier). **Now** a bare name means the connection's own database when
  that database holds the table, and the same name's events from any other database are not
  captured. When the connection's database does not hold it and exactly one other database does,
  the stream captures that one (0.32.1 stopped there with MySQL error 1146 at the table probe).
  With none or several, it is refused as before. The catalog check, the table probe, the schema
  read, the baseline/backfill read and the binlog routing take that one rule, so the baseline and
  the stream read one table. The destination, the warehouse tables and the state of an existing
  stream are unchanged. **What to do:** nothing; a config that was refused for this runs as
  generated.

- **A first CDC load into a BigQuery base-and-buffer table reported nothing loaded.** The load landed
  the baseline in the base, but its `per_table[]` entry (`--json`, `--summary-output`) and its
  `CDC LOAD OK` line counted only the stream leg: `rows: 0`, `target: <table>__changes`, "no changes
  buffered" for a 6000-row baseline (0.32.0 and 0.32.1). **Now** `rows` is both legs' rows, `target`
  is the base when a baseline landed, `buffer` names the change log when the same load also
  appended changes (ADR-0039 D3, amended), and the line says what the baseline landed and where.
  **What to do:** nothing; a scheduler that read `target` of a CDC load as the change log now gets
  the base on a cycle that landed a baseline.

- **Harness / release process: a tag could be cut on a commit the full gate never graded, with seeded
  recall, `cargo audit` and the generated docs outside the gate.** Seeded-defect recall was opt-in, so
  24 seed patches had stopped applying to main unseen. **Now** `make release-oracle-full` runs the
  recall (a MISSED or STALE seed fails the gate), `cargo audit` and `docgen --check` are gate stages,
  the gate records its verdict with the full commit, its kind and whether the tree was clean at its
  start, and `dev/pytools/release.py` refuses to tag a commit without a clean RELEASE-READY
  `release-oracle-full` run of exactly that commit. The 24 patches are re-cut, and the offline
  self-test fails a PR whose seed no longer applies. **What to do:** release from a commit the full
  gate passed; pass `--gate-record FILE` when the gate ran on another machine.
- **Harness: the rig oracle read rivet's ledger from the first schema that held a table of its name.**
  A schema an older test left in the stand's PostgreSQL state (`rivet_wayback_nocreate`) came first
  for `file_log`, so every cell graded on that state read `file_log records 0 of this run's N declared
  part(s)` (the pool-ledger and state-ledger reds). **Now** the oracle resolves each table through the
  state connection's `search_path`, as rivet does, and the seeded recall's runs use its scratch state
  DB under every state knob, never the shared one. **What to do:** nothing.

- **`rivet init` scaffolded GCS and S3 destinations but not Azure.** **Now** `--azure-container <name>
  --azure-account <name>` writes `destination: type: azure` with the same `prefix: exports/<table>/`
  (`cdc/` for a CDC stream), `account_name:` and `account_key_env: AZURE_STORAGE_KEY`, never a key;
  `--azure-endpoint <url>` adds `endpoint:` (Azurite). It excludes `--gcs-bucket`, `--s3-bucket`
  (`RIVET_CLI_OPTION_UNSUPPORTED` / a clap conflict, as between those two) and `--discover`, and it is
  a bucket `--clickhouse-url` can stage in. **What to do:** nothing; set `AZURE_STORAGE_KEY` (or swap in
  `sas_token_env:`) before the first run.

- **Two CDC configs written by `rivet init -o` into one directory shared one checkpoint and one
  destination.** Through 0.32.1 `init --mode cdc` named the checkpoint after the table or schema
  (`./cdc/<name>.ckpt`) and the CDC destination `cdc/` / `./output/cdc/` (per table `<t>_cdc/`)
  whatever `-o` said, so a second config of the same source, written beside the first, resumed the
  first one's position: each stream skipped what the other had read, exit 0. **Now** `init -o
  <stem>.yaml` names the checkpoint `./cdc/<stem>_<name>.ckpt` and the destination
  `<stem>/cdc/` / `./output/<stem>/cdc/` (per table `exports/<stem>/<t>_cdc/`), and refuses
  `RIVET_INIT_CDC_NAME_TAKEN`, exit 5, writing nothing, when the checkpoint already exists or another
  config in the directory names the same checkpoint or destination. A run records which config and
  export own its checkpoint (`<checkpoint>.owner`) and refuses a checkpoint another config still
  reads, `RIVET_SOURCE_CDC_CHECKPOINT_SHARED`, exit 5, before it reads a change. A checkpoint written
  before 0.32.2 has no owner record and is claimed by the first run that reads it; one whose owner no
  longer names it is claimed too. **What to do:** nothing for one config per checkpoint; for two
  configs on one checkpoint, give one of them a checkpoint and destination of its own and re-baseline it.

- **Two exports whose names differ only in characters a file name cannot hold shared one run lease
  on a SQLite state.** Through 0.32.1 the lease file was named by a lossy token of its key, so
  `orders#1` and `orders-1` (or `orders x` and `orders-x`, or two Cyrillic names) locked one file, and
  with `--parallel-exports` one of them was refused `RIVET_STATE_RUN_IN_PROGRESS` beside no live run of
  its own. **Now** the file name carries a hash of the whole key after the readable part
  (`.rivet_state.db.lease-<token>-<hash>`). A PostgreSQL state was not affected. Until 0.34.0 a run
  also holds the 0.32.1 name of the file, shared, so a 0.32.1 run still going when the upgraded
  binary starts the same export is refused as before; that second take is removed in 0.34.0.
  **What to do:** nothing.

- **Fixed: the upgrade from 0.32.1 no longer stops a PostgreSQL CDC stream with a false log gap.**
  0.32.1 released a trailing span of uncaptured transactions by advancing its slot without saving the
  checkpoint, so its slot could sit past its checkpoint. The 0.32.2 guard against another reader of
  the slot (#649) read that as changes consumed by someone else and refused the first upgraded run
  `RIVET_SOURCE_CDC_LOG_GAP`, exit 5, with a re-baseline remedy, although nothing was lost. **Now** a
  checkpoint without the `confirmed_first` mark that every 0.32.2 checkpoint carries (one an older
  release wrote) is moved to the slot's position once, with a warning naming both positions, and
  rewritten in the new form; from then on a slot past the checkpoint is refused as before. 0.32.1
  still reads a checkpoint 0.32.2 wrote. **What to do:** nothing.

- **A SQLite state write could still be refused `database is locked` beside a busy sibling.** 0.32.1
  made the writers of one state file in one process take turns, but a writer that waited longer than
  its patience for a turn (a slow or descheduled holder) left the queue for SQLite's own busy wait,
  where a sibling committing back to back took the lock in every gap again: refused after the busy
  timeout, exit 1 (seen once under CI load). **Now** a writer that ran out of patience keeps its
  place: no later writer of the process is served before it has written. **What to do:** nothing.

- **A column added to a captured table while a CDC run was open lost its values, exit 0.** A
  continuous run (`until_current: false`) froze its schema when it opened, so a hot `ALTER TABLE …
  ADD COLUMN` left the new column out of every change the run read after it, and the run acked them
  (#644; PostgreSQL, MySQL, SQL Server). **Now** the first change that names the new column closes
  the table's part under the old schema, the table's columns are read again and judged by
  `on_schema_drift` (`fail` stops before the change is acknowledged), and the run continues in a
  new part with the column and its values; `rivet load` takes both schemas into one change log.
  SQL Server's capture instance cannot carry a column added after it was created, so a run that
  sees its table outgrow the instance now stops with `RIVET_SOURCE_CDC_PREREQUISITE`, the refusal a
  run opening on that instance already met, instead of ending clean. **What to do:** on SQL Server,
  re-enable the table with the full column list and re-baseline it; elsewhere nothing.

- **`rivet load` and `rivet compact` on a config without a `load:` block stopped with no code.**
  Through 0.32.1 they exited 1 with `config has no top-level \`load:\` block` and no `RIVET_*` code, so a
  scheduler could not tell the config mistake from any other failure. **Now** the stop is
  `RIVET_LOAD_BLOCK_MISSING` (usage, exit 1), raised by one function both commands call. **What to
  do:** nothing; add a top-level `load:` block to load or compact.

- **Two `rivet init` runs over one MongoDB database could list its collections in different orders.**
  `listCollections` has no order, and the SQL engines' listings followed each server's collation (SQL
  Server's is case-insensitive). **Now** every engine's listing goes through one ordering in rivet (byte
  order of the name), so the scaffold is the same on every run; on SQL Server a schema with mixed-case
  names may list its exports in a different order than 0.32.1 did. **What to do:** nothing.
- **The MongoDB reference said BigQuery loads `document` as `BYTES`.** Through `rivet load` it
  lands as `JSON` (only a schema-less autoload gives `BYTES`). `docs/reference/init.md` now names Oracle
  among the engines `rivet init` reads. **What to do:** nothing.

- **A second run of an export was refused at once while the first held its run lease.** Through 0.32.1
  two triggers of one schedule made one of them a failed task (`RIVET_STATE_RUN_IN_PROGRESS`; a load
  beside a load or compact, `RIVET_LOAD_TABLE_BUSY`). **Now** the run lease and a load's table lease
  are waited on for up to `--lock-wait <seconds>` (a global flag, or `RIVET_LOCK_WAIT`, default **600**, passed on to process
  children), with a log line naming the lease and its holder (pid and host on a PostgreSQL state); when
  the wait runs out the command stops with the new `RIVET_STATE_LOCK_TIMEOUT`, exit 2. `--lock-wait 0`
  keeps the immediate refusal. The staging cleanup still skips a busy prefix and never waits (ADR-0039
  D7). **What to do:** nothing; pass `--lock-wait 0` where a busy export must fail at once.

- **Behind ProxySQL every chunk sent its MySQL session SETs again, some of them expressions.** Through
  0.32.1 each read of a chunked export sent `SET time_zone`, `SET SESSION sql_mode = REPLACE(@@sql_mode, ..)`
  and `max_execution_time` before it and `@@global.*` resets after it; ProxySQL cannot parse the
  expressions, logs `Unable to parse unknown SET query`, and locks the session to its hostgroup. The
  values were already right on 0.32.x (measured through a default-config ProxySQL in front of a +03:00
  server: every TIMESTAMP and DATETIME equal to the server's UTC read, single and parallel-4; an off-UTC
  session is refused since 0.32.1). **Now** rivet sets the session by literal SETs only, once per pooled
  connection (`sql_mode` is the server's without `NO_BACKSLASH_ESCAPES`, read once with `SHOW GLOBAL
  VARIABLES`), and reads no `@@` variable on a reading session, so ProxySQL keeps multiplexing it and
  replays the tracked variables on whichever backend it picks; a later export with another
  `statement_timeout_s` sends that one literal again. **What to do:** nothing.

- **A SQLite state could only reach PostgreSQL by hand.** Through 0.32.1 the only way to move a config to
  a shared PostgreSQL state was a hand-written table copy; pointing `RIVET_STATE_URL` at an empty
  database started every export over and left the load journal behind. **Now** `rivet state copy -c
  <config> [--to postgresql://…]` copies every table of the config's SQLite state into an empty
  PostgreSQL state in one transaction, checks each table's row count before the commit, and only
  reads the SQLite file (a state of an older release, v31 of 0.30.0 included, is migrated on an
  in-memory copy). The next run continues its cursors and CDC streams, and `rivet load` keeps the
  tables earlier loads wrote. A target holding state is refused (`RIVET_STATE_COPY_TARGET_NOT_EMPTY`,
  exit 5). A CDC `cdc.checkpoint` file is not part of the state: it stays where the config names it,
  and the copy prints its path. **What to do:** to move a config, stop its runs, run `rivet state copy`,
  then set `RIVET_STATE_URL` for every command of it.

- **A scheduler could not turn rivet's own notifications off.** Through 0.32.1 a config's
  `notifications:` (an inline `webhook_url:` included) fired on every failed run, so a scheduler that
  alerts through its own channel sent each alert twice. **Now** the global flag `--no-notify` sends no
  notification from the process, and is passed on to every process child `--parallel-export-processes`
  starts (ADR-0039 D9). Every global flag is now either passed on to the children or declared
  parent-only, checked against the clap definition. **What to do:** nothing; a scheduler integration
  passes `--no-notify`.

- **The `rivet load` / `rivet compact` document said how many rows, not what the warehouse did with
  them or what it cost.** **Now** each `per_table[]` entry also carries `target` (the object the command wrote, named exactly as
  its loader addressed it: a load's table or `__changes` log, a compact's base) and `buffer` (the buffer a
  compact read), `rows_inserted`, `rows_updated`,
  `rows_deleted`, `rows_merged`, `base_rows_after`, `files`, `runs`, `warehouse_job_ids`,
  `bytes_processed` and `bytes_billed` (ADR-0039 D3). Every count is what the warehouse or the ledger
  returned: a compact's inserted / updated / deleted rows are its BigQuery MERGE jobs' `dmlStats` (a
  script's from its child jobs), the bytes are the jobs' `totalBytesProcessed` / `totalBytesBilled`, the
  job ids are BigQuery job ids or ClickHouse query ids, `files` / `runs` are what the load consumed from
  the ledger. A value nobody returned is `null`, never 0: the bytes on ClickHouse and Snowflake, the
  job ids on Snowflake, a load's updates and deletes, the deletes of a compact under `load.delete_flag`
  (BigQuery counts a flagged delete as an update). The only added read is one `jobs.list` per compact
  script (metadata, not billed). **What to do:** nothing; the keys are new.

- **A whole-table pass replaced an existing base-and-buffer base, and every row only the base held was lost.**
  Under `load.layout: base_buffer` (BigQuery), an incremental run with no cursor to resume from (the first
  run after `rivet state reset`, a lost state DB) and a CDC re-baseline (the remedy every CDC data-loss
  refusal prints) landed their whole pass OVER the base, exit 0: rows the source had since deleted, the
  tombstones, and any history copied into the base were gone (measured 3334 -> 2178 and 16681 -> 10772
  rows). 0.32.1 and earlier. **Now** the pass over an existing base is appended to `<table>__changes` and
  `rivet compact` merges it by key: a row the pass does not hold stays in the base. After a CDC
  re-baseline, a live base row the new baseline does not hold is flagged `__is_deleted = TRUE` (the
  baseline read the whole table after the stream's anchor, so the source no longer has it); a base
  without the delete flag keeps such rows as they are. Only an absent base is still created from the
  pass. A buffer that still holds older changes is refused (`RIVET_LOAD_BUFFER_NOT_COMPACTED`) before the
  pass joins it. **What to do:** nothing; a base replaced by 0.32.1 can be restored with BigQuery time
  travel within 7 days.

- **Two TLS advisories in the dependency tree.** `rustls-webpki` 0.103.15 could accept a distrusted
  intermediate (RUSTSEC-2026-0382) and `webpki-roots` 1.0.9 bundled roots that trusted the distrusted
  emSign intermediates (RUSTSEC-2026-0381); both reach rivet through `reqwest` (object stores, BigQuery,
  ClickHouse). **Now** they are 0.103.16 and 1.0.10; nothing else in the lock moved. **What to do:**
  nothing.

- **`rivet load` refused every table on a host without the source's variable.** Since the load spec
  became keyed by source (state v38, not released), the load read that key from the config's source,
  which does not resolve where `url_env:` is unset; a load task that runs without the source credential
  (the common shape, and every `rivet init` config) found no spec and stopped with
  `RIVET_LOAD_SPEC_MISSING`, exit 5. **Now** a load whose source does not resolve reads the one source
  that recorded a spec of the export and table on this state; when several did, it is refused with
  `RIVET_LOAD_SPEC_SOURCE_UNRESOLVED` (exit 1) instead of guessing. **What to do:** nothing; with
  several configs of one export name on one state, give `rivet load` the source's variable too.

- **`rivet load` and `rivet compact` told a scheduler what happened to each table only in prose.** Through
  0.32.1 a per-table outcome was a `LOAD OK` / `COMPACT SKIP` line, and both commands always took every
  table of the config. **Now** both take `--export <name>` and `--table <table>` to work on a subset, and
  `--json` (stdout) / `--summary-output <file>` print one object with `run_id` and `per_table[]`: each
  table's `export`, `table`, `status` (`loaded` / `compacted`, `skipped`, `failed`), `skip_reason`
  (`up_to_date`; `no_buffer`, `full_load`, `warehouse_never_compacts`, `log_view`), `rows` and, for a
  failed table, the error object (`code`, `kind`, `class`, `exit_code`, `retryable`, `action`, `message`;
  ADR-0039 D1/D3). Under `--json` the result lines go to stderr. A name the config does not load is
  refused, `RIVET_CLI_EXPORT_UNKNOWN` or the new `RIVET_CLI_TABLE_UNKNOWN`, exit 1. Two detail lines of
  `rivet load` (`run(s) produced no files`, `gc-orphans: removed`) moved from stdout to stderr.
  **What to do:** nothing; a scheduler can read the object instead of the lines.

- **Configs of one export name on one shared state loaded by each other's key.** The load spec
  (`export_load_spec`: columns and the key `rivet init` recorded) was one row per export name, so
  on a PostgreSQL state shared by configs reading different databases the last writer won: a
  `query:` export loaded by another source's key and failed `RIVET_LOAD_KEY_COLUMN_INVALID`, or
  keyed its dedup by the wrong column (0.32.1 and earlier). **Now** the spec is keyed by export
  name, table and source (state schema v38); a spec written before v38 stays the spec of any
  source of that name until the source records its own. **What to do:** nothing; the first run of
  this release migrates the state and leaves the v37 copy for the way back
  (`docs/reference/state.md`, "Rolling back an upgrade").

- **Two CDC configs `rivet init` wrote for one cluster named the same slot and `server_id`.**
  Every PostgreSQL scaffold named its slot `rivet_<table>` and every MySQL one `server_id: 4271`,
  so a second config (staging beside production) read the first one's stream (0.32.1 and
  earlier). **Now** `init --mode cdc -o <file>` names them after the file (`-o staging.yaml` ->
  slot `rivet_staging_public_cdc`, a `server_id` from a stable hash of the stem in 1000000 to
  1999999); a scaffold printed to stdout keeps the old names and marks them one per cluster.
  **What to do:** nothing for new configs; give an existing second config its own slot and
  `server_id` by hand.

- **A file error whose path read like a network word was retried as transient.** The retry
  classifier scanned the whole error text, paths included, so an unwritable `--summary-output`
  under a directory whose name contained `dns` (a temp dir such as `.tmprDnsA7`), `reset` or
  `broken pipe` exited 2 (retry) instead of 1 (0.32.1 and earlier). **Now** the kind of an
  `io::Error` in the chain decides first (a missing or unwritable path is permanent, a dropped
  connection transient), and the text is read only when no kind applies. **What to do:** nothing.

- **A PostgreSQL CDC export whose slot another config consumed continued past the lost changes.**
  Two configs of one cluster with the same `slot:` read in turn: the second took the changes the
  first had not read, and the first one's next run continued from the slot with exit 0, the
  changes between gone from its output (0.32.1 and earlier). **Now** rivet records its checkpoint
  before every advance of the slot it makes (the empty-span release included), and a run whose
  slot was confirmed past its checkpoint is refused `RIVET_SOURCE_CDC_LOG_GAP`, exit 5, naming the
  other reader. **What to do:** give every config its own slot, checkpoint and state (see "Copying
  a CDC config" in `docs/reference/cdc.md`), then re-baseline the stream the refusal names.

- **A SQLite state could only live beside the config.** `RIVET_STATE_URL` took only a PostgreSQL
  URL, so a deployment whose config directory is read-only, or that keeps several configs' state
  in one place, had no way to point rivet at a SQLite file (0.32.1 and earlier). **Now**
  `RIVET_STATE_URL=sqlite:<path>` names the SQLite file for every command, `init` included; a
  relative path is anchored to the config's directory. A move that would leave the state beside
  the config behind (it holds cursors or runs, the new file none) is refused
  `RIVET_STATE_URL_LEAVES_STATE_BEHIND`, exit 5. **What to do:** to move a state, copy it with
  every run stopped (`sqlite3 .rivet_state.db ".backup <new path>"`), then set the variable.

## 0.32.1 — 2026-10-19

**Upgrading from 0.32.0 — read these first:**

- **No state migration.** The state schema stays v37; 0.32.0 and 0.32.1 open each other's state.
- **New refusals (exit 5) where 0.32.0 went on or failed generically:**
  - a MySQL session still off UTC after rivet's `SET time_zone` (a proxy dropped it):
    `RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED`, before any row is read;
  - a remote PostgreSQL `RIVET_STATE_URL` without `sslmode`: `RIVET_STATE_URL_TLS_REQUIRED`
    (add `?sslmode=require`, or `?sslmode=disable` on a private network);
  - `rivet check` that logged an ERROR: `RIVET_CLI_CHECK_REPORTED_ERRORS` instead of `Looks good.`;
  - `rivet init` with a `RIVET_STATE_URL` that does not answer writes no config.
- **`rivet init` names a CDC export `<table>_cdc` with a sibling prefix** (new configs only; an
  existing config is read as before).

- **A state write beside a sibling writer in the same process could fail `database is locked`.**
  SQLite's busy wait has no queue: a writer that committed back to back (chunk workers, the lease
  keeper, a run's own store on one SQLite state file) took the lock in every gap, and the other
  store's `BEGIN IMMEDIATE` was refused after 15 s, past the 10 s busy timeout (0.32.0 and
  earlier; seen as a 1-in-1000 CI failure of a replan beside a writer). **Now** writers of one
  state file in one process take turns at its write lock, first come first served; another
  process still meets SQLite's busy wait. **What to do:** nothing.

- **A MySQL source behind a proxy that dropped `SET time_zone` delivered every TIMESTAMP shifted
  by the server's offset, exit 0.** rivet reads MySQL in a UTC session; a ProxySQL that answered
  the SET without forwarding it left the read at the server's zone (a pilot's Europe/Moscow:
  `12:00:00Z` written for `09:00:00Z`) (0.32.0 and earlier). **Now** rivet checks on the
  connection that reads, before the first row, that the session is at UTC, and refuses
  `RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED`, exit 5, naming the offset otherwise. **What to
  do:** set `default_time_zone = '+00:00'` on the server, keep rivet's session variables on one
  backend in the proxy, or connect directly; re-export what a proxied run delivered before.

- **A `skipped` entry of the run summary did not say why it was skipped.** `--summary-output`
  and `--json` of `rivet run` / `rivet apply` wrote `status: "skipped"` for a `skip_empty` run
  with no reason, while the console card and the metrics row had it (0.32.0 and earlier).
  **Now** every `per_export[]` entry carries `skip_reason`: the reason for a `skipped` entry ("no
  new rows since cursor 'updated_at'", "source returned 0 rows"), `null` for every other, on the
  sequential, thread and process runners. **What to do:** nothing; a scheduler may read it.

- **`rivet init` gave a table's batch and CDC exports one name and nested the CDC prefix in the
  batch one.** Both scaffolds named the export after the table, and the CDC one wrote
  `exports/<t>/cdc/` inside `exports/<t>/` (`./output/<t>/cdc/` locally), so the two exports shared
  a load spec in a shared state and a load of the batch prefix listed the stream's runs (0.32.0
  and earlier). **Now** a CDC scaffold names its export `<t>_cdc` and writes to the sibling
  `exports/<t>_cdc/` (`./output/<t>_cdc/`). **What to do:** nothing for new scaffolds; a config
  generated earlier keeps working, and `rivet load` already skips a nested CDC export's runs.
- **A schema-wide `rivet init` on SQL Server scaffolded the system tables SQL Server ships.** On a
  database with CDC enabled `dbo.systranschemas` became an export (0.32.0 and earlier). **Now**
  tables and views marked `IsMSShipped` are left out. **What to do:** delete such an export from a
  config generated earlier.
- **A SQL Server login without `VIEW SERVER PERFORMANCE STATE` filled the log with permission
  errors.** Each run sampled the server counters (`sys.dm_os_performance_counters` and the wait
  and query statistics) and the driver logged the server's refusal at ERROR, twice per run, on a
  run that otherwise succeeded (0.32.0 and earlier). **Now** rivet asks once per connection
  whether the login may read them and skips them quietly when it may not. **What to do:**
  nothing; grant `VIEW SERVER PERFORMANCE STATE` (2022) or `VIEW SERVER STATE` to keep the
  harm counters and the governor's pressure signal.

- **The rollback steps left the previous release refusing every table the newer release
  created.** After putting the state copy back, a warehouse table first loaded after the upgrade
  has no row in the restored load ledger, so the previous release's `rivet load` refused it on
  every cycle ("no record of rivet loading it", exit 1), and `docs/reference/state.md` did not say
  so (0.32.0). **Now** the rollback steps list those tables (`rivet state loads` before and after
  the restore) and drop them, and the previous release's next load lands them again from the runs
  still staged. **What to do:** when rolling back, follow steps 2, 4 and 5 of "Rolling back an
  upgrade".

- **`rivet init`, `rivet check` and `rivet doctor` were green over a state no run could open.**
  With `RIVET_STATE_URL` pointing at a state that does not answer, `init` warned "primary keys
  not recorded" and wrote the config, exit 0; `check` printed `Looks good.`, exit 0; `doctor`
  did not look at the state at all, so setup passed and every run after it failed (0.32.0 and
  earlier). **Now** `doctor` opens the state the config uses without migrating it and prints
  `[OK]  State (postgres …)` / `(sqlite …)` or fails; `check` exits non-zero
  (`RIVET_CLI_CHECK_REPORTED_ERRORS`) when it logged an ERROR line, including a state that does not
  answer; `init -o` with `RIVET_STATE_URL` set refuses before writing the config when that state
  does not answer. **What to do:** nothing; fix what the new failure names.

- **`rivet --version` printed `(unknown)` instead of the commit on the glibc 2.28 Linux assets.**
  The container that builds them checked the tree out without `.git`, so the build could not read
  the commit (0.32.0). **Now** they print `rivet <version> (<commit>)` like every other asset, and
  the release refuses to publish one that does not. **What to do:** nothing.

- **A PostgreSQL state on a remote host without TLS could not be used at all.** Every command
  with `RIVET_STATE_URL` naming a non-loopback host was refused `RIVET_STATE_BACKEND_FAILED`,
  exit 1, with a text that told the operator to add `source.tls`, a key the state does not
  have, and even `?sslmode=disable` was refused (0.32.0 and earlier). **Now** `?sslmode=disable`
  is honoured as the operator's opt-out with one warning line, and a remote URL that names no
  `sslmode` is refused `RIVET_STATE_URL_TLS_REQUIRED`, exit 5, naming the two state remedies.
  **What to do:** add `?sslmode=require` to `RIVET_STATE_URL` with TLS on the state server, or
  `?sslmode=disable` on a private network.

- **A batch `rivet load` read the runs of a CDC export nested inside its prefix.** `rivet init`
  puts a table's CDC export at `exports/<t>/cdc/` inside its batch export `exports/<t>/`, under
  the same export name, and the load lists its prefix recursively: the batch table received the
  stream's change rows, so a row deleted at the source stayed in it (a full load landed 7 rows
  for 5, an incremental one kept the deleted key), exit 0 (0.32.0 and earlier). **Now** a full or
  incremental load skips the CDC runs of its export that sit in a sub-directory holding none of
  its batch runs, and says in one line which directories it skipped; the CDC export's own load
  still loads them. **What to do:** nothing; reload a batch table that was loaded from such a
  prefix (`mode: full` replaces it on the next load).

## 0.32.0 — 2026-10-18

**Upgrading from 0.31.x or earlier — read these first:**

- **Exit codes follow the code's class.** A coded refusal exits 5, an integrity stop 3, an internal
  error 6, a usage error 1, an environment fault 2 when it is transient and 1 otherwise. Several
  stops that exited 1 now exit 5; each is named in its entry below. A scheduler that retries on any
  non-zero exit should stop retrying on 5.
- **The state schema moves from v32 to v37 on the first run.** Before migrating, rivet now leaves a
  copy of the old state (`.rivet_state.db.v32.<stamp>.bak` beside a SQLite state, schema
  `rivet_state_backup_v32` in a PostgreSQL state) and the way back to the previous release is in
  `docs/reference/state.md`, "Rolling back an upgrade". If the copy cannot be written, the
  migration does not run (`RIVET_STATE_BACKUP_FAILED`).
- **A relative `destination.path` is anchored to the config file's directory**, not the working
  directory. A run started from another directory while the export's files still sit under the old
  place is refused (`RIVET_DEST_RELATIVE_PATH_MOVED`) until the files are moved or the path is made
  absolute.
- **A dropped source table is refused `RIVET_SOURCE_TABLE_NOT_FOUND`** on every SQL engine; remove
  the export from `exports:` if the table was dropped on purpose.

**Known issue in this release (fixed in 0.32.1):**

- **`rivet load` of a batch export reads the manifests under its whole prefix, including another
  export's nested under it.** `rivet init` on SQL Server writes a batch prefix `exports/<t>/` and a
  CDC prefix `exports/<t>/cdc/`; with both in one bucket, `rivet load` of the batch export takes the
  stream's snapshot and change parts as its own and applies their deletes to the batch table
  (exit 0). Present since at least 0.31.0. **What to do:** never place one export's prefix inside
  another's; in a config `rivet init` generated for SQL Server, move the CDC export's `prefix` to a
  sibling (for example `cdc/<t>/`) before the first run.

- **A plan applied after UTC midnight wrote under the planning day.** `rivet plan` resolved
  `{date}` in the destination into the sealed plan, so a plan made before midnight and applied
  after it wrote under the planning day while the data and the part files were of the apply
  (P-26, since `rivet plan` exists). **Now** the sealed plan keeps `{date}` as written and
  `rivet apply` resolves it to the UTC day it runs on, through the same resolver `rivet run`
  uses: a plan made before midnight UTC and applied after now writes under the apply date.
  `rivet plan --date YYYY-MM-DD` freezes that day into the plan instead. A plan sealed by an
  earlier release holds an already-resolved path and applies as it did. **What to do:**
  nothing; pass `--date` to `rivet plan` when the planning day is the one wanted.

- **`rivet apply` answers a replay of an applied plan in the summary document, and gains `--summary-output` / `--json`.**
  A replay of a full, chunked or keyset plan that already applied to exit 0 (0.31.0, #616) answered
  only in prose on stderr: no summary file, no JSON line, so a scheduler could not tell "already
  applied by run X" from "succeeded, result missing" without parsing text. **Now** `rivet apply`
  takes `--summary-output <PATH>` and `--json` like `rivet run` (in both plan-artifact and config
  modes), and the replay writes the same document a run writes, built from the run that applied the
  plan: its `run_id`, rows, files and bytes from its `export_metrics` row, `status: "already_applied"`
  and `answered_by_run: "<run_id>"`. Every `per_export[]` entry now carries `answered_by_run`
  (`null` unless the entry answers a replay); the stderr line is unchanged, the exit stays 0, and
  the replay still writes no run, manifest or metrics row. ADR-0039 lists the new status word and
  key. **What to do:** a scheduler reads `status` on the entry; a `status` table that treats an
  unknown word as failed needs `already_applied` added.

- **An upgrade could not be rolled back: the first run of a newer rivet migrated the state schema in
  place, and the previous release then refused it (`RIVET_STATE_SCHEMA_NEWER`, exit 5) with no copy
  of what it had written.** Release 0.31.0 knows schema v32; this release moves it to v37 (0.31.0
  and earlier). **Now** a migration first writes a copy of the state as the previous release left it,
  inside the migration lock and before its first statement: on SQLite the file
  `<state>.v<old>.<UTC time>.bak` beside the state (`.rivet_state.db.v32.20261017T101530Z.bak`), on
  PostgreSQL the schema `rivet_state_backup_v<old>` in the state database, every state table with its
  rows, keys, indexes and defaults, in the migration's own transaction. One log line names the copy.
  A copy that cannot be written (disk full, a read-only directory, a role without `CREATE` on the
  database) stops the migration with `RIVET_STATE_BACKUP_FAILED` (exit 1); the state is untouched and
  the previous release still opens it. **What to do:** nothing to upgrade. To roll back, follow
  [Rolling back an upgrade](docs/reference/state.md#rolling-back-an-upgrade): stop the schedulers,
  install the previous release, put the copy back (SQLite: replace the file; PostgreSQL: the SQL
  block there) and run once. Progress written after the upgrade is lost, so the rows delivered since
  are delivered again, at least once; what that means per mode and for `rivet load` is written there.

- **Behaviour change: a replay of a sealed plan that already applied re-ran it, and an incremental plan could be applied only once.**
  `rivet apply plan.json` run again after that plan's apply had exited 0 (a scheduler retry whose
  task process died after rivet finished) extracted the whole table a second time for `mode: full`,
  chunked and keyset plans. An incremental plan made after a run had stored a cursor was refused
  `RIVET_PLAN_ARTIFACT_STALE` (exit 5, "cursor has drifted") on every apply after its first, by its
  own cursor commit, and any plan older than 24 h was refused (0.31.0 and earlier). **Now** a
  full, chunked or keyset plan is a point-in-time snapshot: the run that applies it to exit 0
  records the plan's `plan_id` (state schema v37, `run_status.plan_id`), and a replay of it exits 0
  without extracting, printing `apply: plan <plan_id> of export '<export>' was already applied by
  run <run_id> (...)` with that run's rows, files and bytes; it writes no run, manifest or metrics
  row. An incremental plan (`mode: incremental`, `keyset_incremental`) is a reusable description:
  every apply of it, a retry included, reads the cursor from state and delivers what arrived since,
  new rows or none; a cursor moved by an earlier apply of the same plan is not drift, and the 24 h
  limit no longer applies to it. A cursor moved by another run is still refused
  `RIVET_PLAN_ARTIFACT_STALE`, and a plan whose apply failed, was interrupted or died still
  replays. **What to do:** nothing for a retry. To extract a full, chunked or keyset plan again,
  make a new plan with `rivet plan`, or pass `--force`. Plans applied before the upgrade recorded no
  `plan_id`, so a replay of one behaves as before.

- **An export whose source table had been dropped failed with the raw driver error and no code.**
  `rivet run` over a table dropped since the config was generated ended with the engine's own words
  as its `Error:` line and no `RIVET_*` code on MySQL and PostgreSQL (`Error: MySqlError { ERROR
  1146 (42S02): Table 'rivet.drop_probe_b' doesn't exist }`, exit 1), or `RIVET_SOURCE_QUERY_FAILED`
  on SQL Server and Oracle; `rivet check` refused the same table as `RIVET_SOURCE_QUERY_FAILED`
  (0.30.0 and 0.31.0). **Now** one function recognises each engine's own verdict (MySQL 1146,
  PostgreSQL SQLSTATE 42P01, SQL Server 208, Oracle ORA-00942) on every path that reads the table
  (the batch read, the parallel runners, the chunk planner's probe, the CDC snapshot leg, `check`
  and `plan`), and the export stops as `Error: [RIVET_SOURCE_TABLE_NOT_FOUND] export 'drop_probe_b':
  the table it reads does not exist (`drop_probe_b`, read by its `query:`). Correct the export's
  `table:` or `query:`, or remove the export from `exports:` if the table was dropped on purpose:
  MySqlError { ERROR 1146 (42S02): Table 'rivet.drop_probe_b' doesn't exist }` (exit 1). The exit
  stays 1 and the other exports of the same run still deliver (`1 success · 1 failed`), so alerting
  on the exit code sees no change; `rivet plan` keeps `RIVET_PLAN_SOURCE_UNREADABLE` as its outer
  code, as it does for a missing MongoDB collection, with this refusal as the cause. **What to do:**
  remove the export from `exports:` if the table was dropped on purpose, or correct its `table:`.

- **A relative `destination.path` followed the working directory, not the config.** A local
  export whose `path` is relative (`./output/orders`, what `rivet init` writes) was resolved
  against the directory rivet was started from, while its cursor and state live beside the
  config: the same config run from a cron entry and from a shell delivered ids 1..10 under one
  directory and 11..13 under the other, each run green (P-27). **Now** a relative local `path`
  is anchored to the config file's directory, resolved once at config load and used the same
  way by `run`, `plan`/`apply`, `validate`, `reconcile`, `repair`, `state`, `doctor` and
  `load`; a cursor stored under the old relative spelling continues under the anchored path.
  **Transition guard:** a command started from another directory, whose working-directory
  place still holds the export's files (its `manifest.json`) while the directory beside the
  config holds none, is refused with `RIVET_DEST_RELATIVE_PATH_MOVED` (exit 5) naming both
  directories, before anything is read or written; the check is one decision in the config
  loader, so `run`, `load`, `reconcile`, `repair`, `validate` and every other command that
  resolves the path meet it, and it costs local file reads only. **What to do:** nothing for
  a run started from the config's directory, where the path resolves to the same place as
  before. After the refusal, move the files to the named directory beside the config (the
  stored cursor continues there), or make `destination.path` absolute to keep the old location.

- **`reconcile` and `repair` read a stored chunk run on an edited `chunk_column`.** Neither
  command compared the chunk plan the stored run was planned under with the config, so after a
  `chunk_column` (or `query`, `chunk_size`, `chunk_count`, `chunk_by_days`) edit they re-read the
  stored windows on the new column, and a `repair --execute` superseded parts: the manifest listed
  39 rows for 40 source ids, exit 0 (P-21). **Now** both commands run the check `rivet run
  --resume` already runs and refuse with `RIVET_STATE_CHUNK_PLAN_CHANGED` (exit 5) before any window
  is read, naming the remedy. **What to do:** restore the chunk settings the run had to reconcile or
  repair it, or `rivet state reset-chunks -c <config> --export <name>` abandons it and the next run
  starts over. Exit codes: a `reconcile` or `repair` under a changed chunk plan exited 0 or 2 and
  exits 5 now.

- **Behaviour change: a Snowflake full load emptied its table before the COPY.** The load ran
  `CREATE OR REPLACE TABLE` and then `COPY` as one script, so a COPY that failed (an unreadable
  part, a lost client, a killed `snow`) left the table with 0 rows until a later load succeeded
  (0.31.0 and earlier; measured: 20 rows before, 0 after a COPY of a corrupted part). **Now** the
  parts land in a new table `<table>__rivet_load_<16 hex>`, the landed row count is checked against
  the runs, and one `CREATE OR REPLACE TABLE <table> CLONE <staging> COPY GRANTS` puts it in place;
  any failure before that statement leaves the table as it was and drops the staging table. A table
  that existed before the upgrade is replaced like any other. Grants made on the table now survive a
  full load (`COPY GRANTS`); before, every full load dropped them. **What to do:** nothing; a load
  killed between the COPY and the clone can leave a `<table>__rivet_load_*` table, which no view or
  load reads: drop it.

- **A coded stop met by one chunk of a checkpointed export lost its code and its exit class.** A
  range-chunked export with `chunk_checkpoint: true` (with or without `parallel:`) recorded a
  failed chunk's cause as text in `chunk_task` only, so the run always ended as the incomplete run
  `RIVET_RUN_UNITS_FAILED` with exit 1 and a `--resume` hint, and a `--resume` met the same stop and
  ended the same way, so a scheduler resumed a refusal forever. Present through 0.31.0. **Now** the
  run prints the code of the most stop-worthy coded chunk failure and exits by its class, as the
  same export does without `chunk_checkpoint`; the message lists every failed chunk under the resume
  remedy, and a `--resume` that meets the stop again refuses by the same code. The exits that
  change: a refusal in a chunk (e.g. `RIVET_SOURCE_VALUE_UNREPRESENTABLE`) 1 → 5; an integrity
  stop (e.g. `RIVET_DEST_PART_ROWS_MISMATCH`) 1 → 3; an internal one 1 → 6; a coded usage or
  environment stop 1 or 2 → its own code's exit. A chunk whose stored window does not parse now
  stops as `RIVET_STATE_CHUNK_WINDOWS_BROKEN` (exit 5) on the parallel checkpoint runner too. Chunk
  failures that carry no code still exit as `RIVET_RUN_UNITS_FAILED`. The sequential runner's
  message changed from `chunk checkpoint incomplete (N tasks not completed); fix errors and ...` to
  `N chunk task(s) of export '...' not completed; fix the cause, then ... --resume, or inspect
  rivet state chunks ...`, followed by each failed chunk's cause. **What to do:** a job that matched
  `RIVET_RUN_UNITS_FAILED` or exit 1 for these stops matches the stop's own code and exit class
  instead.

- **A stop caused by another live rivet process exited 5, "a human decides", while its remedy was to wait and run again.** `RIVET_STATE_RUN_IN_PROGRESS` (a run, `apply`, a CDC drain, `rivet state reset*` or `rivet repair` beside a live run of the export), `RIVET_LOAD_TABLE_BUSY` and `RIVET_STATE_LEASE_LOST` (a `rivet load` or `rivet compact` beside another of the same table) exited 5, so a scheduler that does not retry a refusal (the Airflow provider, cron with retries keyed on the exit code) failed the task for good, although the same command succeeds once the other process ends (an overlapping trigger, an orphaned child of a killed parent). **Behaviour change:** these stops now have the kind `busy` and exit 2 (retryable); the codes and the texts are unchanged, the stop still writes nothing and never counts as ownership of the table (`RIVET_STATE_LEASE_LOST` is journaled `refused`; `RIVET_LOAD_TABLE_BUSY` stops before a load_run row exists and journals nothing). A `rivet run` of several exports where one is busy and another fails without a code now exits 2 (the busy stop ranks above an uncoded failure). A stop about what a dead run left behind keeps exit 5. **What to do:** a scheduler that branches on these codes needs no change; one that branches on exit 5 to catch an overlap matches exit 2 with the code instead.

- **The `dest retries` line of a `--parallel-export-processes` run counted a CDC child's retries
  more than once.** Each child sends its process's running total of destination retries with every
  run it finishes, and a CDC child with `initial: snapshot` finishes one run per snapshot leg and then
  its own; the parent added every one of those totals, so a run whose leg retried R times and whose
  drain retried D times printed 2R + D, and more with more legs (0.31.0 and earlier with two or more
  legs; with one leg since the snapshot-leg summary change in this release). **Now** the parent adds
  only what each child's total grew by since that child's previous report. **What to do:** nothing.

- **`rivet run` on a PostgreSQL source crashed when the process had no file descriptor left for the
  driver's runtime.** Under a low `RLIMIT_NOFILE` the PostgreSQL client's own runtime build hit
  `Too many open files` and the process ended with a panic (exit 101, no `Error:` line), while
  MySQL, SQL Server, Oracle and MongoDB failed loudly under the same cap (0.31.0 and earlier).
  **Now** every PostgreSQL dial (the source, CDC, the Postgres state, `init`, `doctor`, `check`, the
  MCP server) first proves the process can start a runtime and is refused
  `RIVET_SOURCE_RUNTIME_UNAVAILABLE` (an environment stop) when it cannot. **What to do:** raise the
  open-files limit of the process that runs rivet.

- **An Azure container removed while `rivet run` was writing into it was retried for minutes.** Each
  chunk's upload was retried as a transient error (Azurite answers its 404 with a `keep-alive:
  timeout=5` header, and the retry classifier read the word "timeout" in the store's answer as a
  timeout), so a run of ten chunks took over nine minutes to fail; a bucket removed on S3 or GCS
  failed in seconds (0.31.0 and earlier). **Now** a store's own final answer (not found, denied,
  invalid, unsupported) is permanent by its type, whatever words its headers carry, and a container
  that answered once but is gone by the time a write, listing or read fails is asked about again and
  refused `RIVET_DEST_CONTAINER_NOT_FOUND`. **What to do:** nothing.

- **The run summary of a CDC export's first run counted the stream only, not its snapshot.** A
  `mode: cdc` export with `cdc.initial: snapshot` writes each table's baseline through a snapshot leg
  (`<export>__snapshot_<table>`) and then drains the stream; its `per_export[]` entry in
  `--summary-output`, `--json` and `run_aggregate` carried the drain's counts alone, so a run that wrote
  the whole table read `rows: 0, files: 0` (and so did a scheduler task built on it), and a failed leg
  showed up as an entry named after the leg instead of the CDC export (0.31.0 and earlier). **Now** the
  CDC export's entry adds what its snapshot legs wrote in the same run to `rows`, `files`, `bytes` and
  `bytes_read`, whether the exports run in one process or as `--parallel-export-processes` children,
  and a failed leg fails the entry under the CDC export's name. The legs still have
  their own `export_metrics` rows, so `rivet metrics` counts each write once, and `duration_ms` stays the
  drain's. Under `--parallel-export-processes` the parent also took each export's entry as the newest
  finished metric row of the export's NAME, so on a shared state database a failed run was reported as
  another config's success of the same export name, with that run's id (0.31.0 and earlier); **now**
  each child reports its own run id and the parent reads that run's row, and a child with none is
  reported failed. **What to do:** nothing; summaries written by earlier runs are not rewritten.

- **A coded stop met by one parallel worker lost its code and its exit class.** A keyset export
  with `parallel:` (`chunk_by_key`), a range-chunked export with `parallel:` (`chunk_column`,
  without `chunk_checkpoint`) and a MongoDB export with `parallel:` kept each worker's failure as
  text only, so the run always printed `RIVET_RUN_UNITS_FAILED` and exited 1, or 2 when any
  worker's text read as transient; a scheduler then retried a refusal it should have stopped on.
  Present through 0.31.0. **Now** the run prints the code of the most stop-worthy coded worker
  failure and exits by its class, as the same export does with one worker; the message still
  lists every failed unit, the deciding one last. The exits that change: a refusal in a worker
  (e.g. `RIVET_SOURCE_VALUE_UNREPRESENTABLE`) 1 or 2 → 5; an integrity stop (e.g.
  `RIVET_DEST_PART_ROWS_MISMATCH`) → 3; an internal one → 6; a usage one (e.g.
  `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, `RIVET_SOURCE_VALUE_TOO_LARGE`) 2 → 1 when a sibling's
  text read as transient; an environment one keeps its own code and exits 2 only when its own
  text is transient. Worker failures that carry no code still exit as `RIVET_RUN_UNITS_FAILED`.
  **What to do:** a job that matched `RIVET_RUN_UNITS_FAILED` or exit 1/2 for these stops matches
  the stop's own code and exit class instead.

- **A stored incremental cursor moved past rows the export never delivered was continued from.**
  With `last_cursor_value` edited above the last delivered value, the next run exported only the
  rows past it and exited 0, while the destination's own `manifest.json` ended below it (every
  version through 0.31.0). **Now** a run that continues from a stored cursor (incremental,
  `keyset_incremental`) compares it with the `cursor_high` of the success manifest at its
  destination and refuses a cursor past it with `RIVET_STATE_CURSOR_PAST_MANIFEST` (exit 5); a
  cursor equal or below, a destination with no success manifest of this export, or one that keeps
  no objects (a warehouse load) proceed as before. **What to do:** `rivet state reset -c <config>
  --export <name>` starts the cursor over with a full pass.

- **rivet could only be installed from a tarball, Homebrew or cargo, which a managed Airflow worker
  (Cloud Composer, MWAA, Astronomer) does not allow.** **Now** a release can publish the same
  binaries as `rivet-cli` wheels on PyPI (`manylinux_2_28` x86_64 / aarch64 and macOS arm64 /
  x86_64; `rivet` and `rivet-mcp` land in the environment's `bin`, and `rivet_cli.path()` returns
  the installed `rivet`). **What to do:** nothing; once a release is published there,
  `pip install rivet-cli` installs the binary.

- **The Linux release binaries did not start on Debian 12, RHEL 8/9 or the official Airflow images.**
  They were built on Ubuntu 24.04 and needed GLIBC_2.38 / 2.39: `version 'GLIBC_2.39' not found`
  (0.31.0 and earlier releases built the same way). **Now** every release also ships
  `rivet-<version>-x86_64-unknown-linux-gnu-glibc2.28.tar.gz` and `…-aarch64-…-glibc2.28.tar.gz`,
  built in manylinux_2_28, which run on any glibc 2.28 or newer; the release checks that they need
  nothing newer and that they start on Rocky Linux 8 and 9, Amazon Linux 2023, Debian 12 and
  Airflow 2.10 / 3.3 before it publishes. **What to do:** on an older distribution or in an Airflow
  image, take the `-glibc2.28` asset.

- **A `rivet load` stopped while selecting its runs left no ledger row, and a missing load spec hid a state-DB fault.** A stop raised before any warehouse write but outside the load's typed refusal seam (a `--pool --split` prefix holding two split generations, `RIVET_LOAD_SPLIT_GENERATIONS_MIXED`; a shared prefix; an unreadable loaded set) propagated untyped and unrecorded, so `rivet state loads` showed no attempt at all, and the one text under `RIVET_LOAD_SPEC_MISSING` covered both "no column types recorded" and "the state DB could not be read". Since 0.27.0. **Now** every stop out of run selection is journaled `refused` (never counted as rivet's own attempt) and the next cycle refuses again by the same code; a state DB that cannot answer for the load spec stops as `RIVET_STATE_BACKEND_FAILED`, and a missing spec stays `RIVET_LOAD_SPEC_MISSING`. **What to do:** nothing.

- **The Airflow provider package moved to its own repository.** `integrations/airflow` (the
  `airflow-provider-rivet` package: operators for `run`, `load` and `compact`, retry by error class,
  CDC) left the rivet repository for
  [`panchenkoai/airflow-provider-rivet`](https://github.com/panchenkoai/airflow-provider-rivet), with its
  history, so the Rust repository does not publish to PyPI. **Now** the scheduler contract fixtures
  (`tests/fixtures/scheduler/`) stay here and the provider's CI reads them from a pinned rivet
  checkout. **What to do:** install the provider from its own repository; nothing changes in rivet.

- **An empty table under `chunk_by_days` stopped the run instead of exporting zero rows.** The date
  planner read the NULL `min` of a table with no row as an unreadable bound and stopped with
  `min(<column>) returned NULL — table may be empty` (since date-native chunking in 0.2.0-beta.3, through
  0.31.0; exit 5 `RIVET_SOURCE_PROBE_UNREADABLE` once the stop carried a code), while the same table
  range-chunked on an integer key exported zero rows with exit 0. **Now** both planners read the key's
  span through one function: a table with no row plans one empty window, so the run exits 0 and writes
  `_SUCCESS` and a manifest of 0 rows, as the range run does; a bound absent over a table that has rows
  is still refused `RIVET_SOURCE_PROBE_UNREADABLE`, and a NULL key is still refused
  `RIVET_PLAN_CHUNK_KEY_NULL`. **What to do:** nothing.

- **A keyset run stopped before its first part blocked the remedy its refusal named.** A resumed
  MongoDB keyset run refused for an `_id` a `$gt` seek cannot page over (mixed BSON types, NaN) had
  already claimed the export's resume anchor, so the full scan the refusal recommends was refused
  `RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH` (exit 5) on every run, through 0.31.0. The same held
  for any keyset export whose run failed before it recorded a part. **Now** a run that ends with a
  resume anchor under which no part was recorded releases it, so the next run of any mode starts
  fresh; an anchor with recorded parts is kept for the resume as before. The refusal
  (`RIVET_SOURCE_KEYSET_KEY_UNORDERED`) now names every key to remove: `page_size`, `resume` and
  `parallel` (`resume: true` without `page_size` is itself refused). **What to do:** nothing for a
  new refusal. An export already stuck on an anchor a 0.31.0 run left: run the `rivet state reset`
  command the `RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH` refusal prints (that run recorded no part).

- **Every remaining error rivet raises outside its source readers carried no `RIVET_*` code.** The
  CLI, destination, plan, init, state, preflight, format, manifest, MCP, type-override and TLS
  stops (152 sites) printed prose only, so a scheduler could match on wording alone, since the
  codes were introduced. **Now** every stop carries a registered code (`[CODE]` prefix on the text
  line, `code` in `--json-errors`), with 28 new codes in `docs/reference/errors.md`; message text
  is unchanged. A stop's exit follows its code's class, which moves these stops from exit 1 to the
  class exit: `rivet init -o` over an existing config (`RIVET_INIT_CONFIG_EXISTS`, 5); an export
  whose destination prefix holds a manifest of the other mode (`RIVET_DEST_PREFIX_MODE_MISMATCH`,
  5); a Full load over a `--pool --split` prefix spanning two split generations
  (`RIVET_LOAD_SPLIT_GENERATIONS_MIXED`, 5); `rivet load` for an export with no recorded column
  types (`RIVET_LOAD_SPEC_MISSING`, 5); a state migration that did not reach the binary's schema
  version, an empty state path, a run aggregate that does not serialise
  (`RIVET_INTERNAL_STATE_INVARIANT`, 6); a destination backend method the backend does not
  implement, a destination key with no file name, a CSV cell type the writer never rejected
  (`RIVET_INTERNAL_DEST_INVARIANT`, 6); a `row_hash` column gone from the batch or read as the
  wrong array kind, a worker panic, a `COUNT(*)` that is not a number, a committed cursor with no
  column to record it under (`RIVET_INTERNAL_RUN_INVARIANT`, 6); an Oracle current schema the
  server did not return, a MySQL MCP query with no result set (`RIVET_INTERNAL_SOURCE_INVARIANT`,
  6). **What to do:** a script that keyed on exit 1 for one of these stops treats 5 as "a human
  decides, do not retry unchanged" and 6 as "a bug, report it"; the text is unchanged, so a script
  matching text keeps working. Other stops keep their exit: usage codes exit 1 and environment
  codes exit 2 when transient, else 1, as before.

- **Most errors raised while reading a source carried no `RIVET_*` code.** A malformed source
  URL, a CDC `table:` that names no single base table, a value the column type cannot hold, a
  SQL Server statement the server refused, a MySQL server with no binlog, a spill log that
  would not flush, a pgoutput message in a shape the reader never produces, and the other stops
  raised under `src/source/` (PostgreSQL, MySQL, SQL Server, Oracle, MongoDB and the shared CDC,
  spill, checksum and validate modules) printed only their text, and most exited 1 whatever
  their kind (0.31.0 and earlier). **Now** every error raised there carries a registered code,
  with the message text unchanged: `RIVET_CONFIG_SOURCE_URL_INVALID`,
  `RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED`, `RIVET_CONFIG_SOURCE_FEATURE_MISSING`,
  `RIVET_SOURCE_CDC_TABLE_UNRESOLVED`, `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`,
  `RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE`, `RIVET_SOURCE_QUERY_COLUMN_UNREFERENCEABLE` (usage,
  exit 1); `RIVET_SOURCE_KEYSET_KEY_UNORDERED` (refusal, exit 5); `RIVET_SOURCE_RUNTIME_UNAVAILABLE`,
  `RIVET_SOURCE_CONNECT_FAILED`, `RIVET_SOURCE_QUERY_FAILED`, `RIVET_SOURCE_CDC_SPILL_UNLOCKABLE`,
  `RIVET_SOURCE_CDC_SPILL_UNWRITABLE` (environment, exit 2 when transient, else 1);
  `RIVET_INTERNAL_SOURCE_INVARIANT` (internal, exit 6). Existing codes now also cover source
  sites (`RIVET_TYPE_UNSAFE_MAPPING`, `RIVET_SOURCE_VALUE_UNREPRESENTABLE`,
  `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, `RIVET_SOURCE_VALUE_TOO_LARGE`,
  `RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ`, `RIVET_SOURCE_CDC_PREREQUISITE`,
  `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`, `RIVET_SOURCE_CDC_UNDECODABLE`, `RIVET_SOURCE_CDC_TRUNCATED`,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`, `RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH`,
  `RIVET_CONFIG_MODE_SETTING_INVALID`, `RIVET_CONFIG_EXPORT_SOURCE_INVALID`,
  `RIVET_CONFIG_VALUE_OUT_OF_RANGE`, `RIVET_LOAD_RESERVED_COLUMN`, `RIVET_STATE_CURSOR_INCOMPARABLE`,
  `RIVET_DEST_CONTROL_ARTIFACT_INVALID`, `RIVET_VALIDATE_UNVERIFIED`, `RIVET_INTERNAL_SPILL`,
  `RIVET_INTERNAL_TYPE_BUILDER`, `RIVET_INTERNAL_VALUE_CONVERTER`). An Oracle driver error is
  coded by phase (connect against statement) with the server's words kept; a MySQL anchor refused
  because the identity query failed keeps that query's own code; a pgoutput transaction poisoned
  by a refusal re-raises the original cause with its code. See `docs/reference/errors.md`.
  **What to do:** nothing; a script matching error text keeps working. A scheduler that keys on
  the exit code sees 5 where these stops used to exit 1: a batch value the column's type cannot
  hold (a PostgreSQL multi-dimensional array or an array of temporal/uuid/bytea elements, a
  NUMERIC NaN or infinity under a decimal target, a DECIMAL that does not fit the declared
  scale on PostgreSQL or MySQL, a SQL Server MONEY that is non-finite or past 2^53, a SQL Server
  decimal that overflows on rescale, an Oracle date, time or NUMBER outside its column type); a
  CDC cell the decoder has no faithful reading for (a deferred PostgreSQL infinity or
  unchanged-TOAST cell, a pgoutput column type with no binary decoder or no known OID, an
  Oracle value the miner cannot decode); a MySQL XA PREPARE or statement-logged DML on a
  captured table, an Oracle row written without ALL COLUMNS supplemental logging, and a MongoDB
  event past 16 MB (`RIVET_SOURCE_CDC_UNDECODABLE`); a MongoDB change stream invalidated
  (`RIVET_SOURCE_CDC_TRUNCATED`); a malformed SQL Server resume LSN or an unrecognised MongoDB
  resume-token checkpoint (`RIVET_SOURCE_CDC_CHECKPOINT_INVALID`); a MongoDB `_id` span a seek
  cannot page over, and a stored MongoDB keyset cursor token that no longer decodes
  (`RIVET_STATE_CURSOR_INCOMPARABLE`); a manifest column checksum that is not a number
  (`RIVET_DEST_CONTROL_ARTIFACT_INVALID`, under `rivet validate`). It sees 6 where a source
  reader invariant broke: a truncated or unexpected pgoutput message, a row before its Relation,
  a row image whose arity differs from its relation, a text-form cell on a binary slot, a
  spilled row that decodes to no change, a malformed slot LSN or position, a SQL Server open-time
  LSN or `sys.databases` answer in a shape the server never gives, a MySQL query with no result
  set, an Oracle SCN the server did not return or a mined row of an unexpected table, a MongoDB
  resume token that is not a document or a non-row operation reaching the row decoder, a column
  builder given a type it cannot build (`RIVET_INTERNAL_TYPE_BUILDER`), a value checksum that
  changed between read and Arrow build or a MONEY render that did not parse
  (`RIVET_INTERNAL_VALUE_CONVERTER`), and a spill frame that is truncated, oversized, nested too
  deep, not UTF-8, not a date-time, not JSON or followed by trailing bytes
  (`RIVET_INTERNAL_SPILL`). Environment stops keep their exit: 2 when the failure is transient,
  else 1, as before.

- **Most errors raised while running, planning, applying, reconciling, repairing and validating
  an export carried no `RIVET_*` code.** An unknown `--export`, a stale plan artifact, a NULL
  chunk key, an unfinished chunk checkpoint run, a committed part gone from the destination, a
  damaged `manifest.json`, failed chunks or keyset ranges, and the other stops raised under
  `src/pipeline/` printed only their text, and most exited 1 whatever their kind (0.31.0 and
  earlier). **Now** every error raised there carries a registered code, with the message text
  unchanged: `RIVET_CLI_EXPORT_UNKNOWN`, `RIVET_CLI_RUN_ID_EXPORT_MISMATCH`,
  `RIVET_CLI_OPTION_UNSUPPORTED`, `RIVET_CLI_REPORT_INVALID`, `RIVET_PLAN_NOTHING_TO_PLAN`,
  `RIVET_PLAN_ARTIFACT_NO_CREDENTIALS`, `RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED`,
  `RIVET_PLAN_REJECTED`, `RIVET_PLAN_CHUNK_KEY_SPARSE`, `RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER`,
  `RIVET_CONFIG_SETTLE_COLUMN_NOT_TEMPORAL`, `RIVET_CONFIG_SPLIT_PREFIX_UNSTABLE`,
  `RIVET_CONFIG_EXPORT_NAME_RESERVED`, `RIVET_CONFIG_BATCH_MEMORY_EXCEEDED`,
  `RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH`, `RIVET_SOURCE_VALUE_TOO_LARGE`,
  `RIVET_STATE_CHUNK_RUN_MISSING`, `RIVET_DEST_MANIFEST_MISSING` (usage, exit 1);
  `RIVET_PLAN_ARTIFACT_STALE`, `RIVET_PLAN_CHUNK_KEY_NULL`, `RIVET_SOURCE_KEYSET_KEY_COARSE`,
  `RIVET_STATE_CHUNK_RUN_UNFINISHED`, `RIVET_DEST_COMMITTED_PART_GONE`,
  `RIVET_DEST_CONTROL_ARTIFACT_INVALID` (refusals, exit 5); `RIVET_DEST_PART_ROWS_MISMATCH`
  (integrity, exit 3); `RIVET_RUN_UNITS_FAILED`, `RIVET_RUN_RECONCILE_UNVERIFIED`,
  `RIVET_DEST_MANIFEST_NOT_WRITTEN`, `RIVET_DEST_OBJECT_NOT_FOUND`, `RIVET_DEST_UPLOAD_CORRUPTED`,
  `RIVET_DEST_PREFIX_UNLISTABLE`, `RIVET_CLI_OUTPUT_UNWRITABLE`, `RIVET_CLI_INPUT_UNREADABLE`,
  `RIVET_CLI_EXECUTABLE_UNRESOLVED`, `RIVET_CLI_TEST_FAULT_INJECTED` (environment, exit 2 when
  transient, else 1); `RIVET_INTERNAL_RUN_INVARIANT` (internal, exit 6). Some existing codes now
  also cover pipeline sites (`RIVET_SOURCE_PROBE_UNREADABLE`, `RIVET_STATE_CHUNK_WINDOWS_BROKEN`,
  `RIVET_SOURCE_CDC_PREREQUISITE`, `RIVET_CONFIG_MODE_SETTING_INVALID`,
  `RIVET_CONFIG_CDC_SHAPE_INVALID`, `RIVET_LOAD_KEY_COLUMN_INVALID`, `RIVET_CONFIG_NO_EXPORTS`,
  `RIVET_CONFIG_FILE_UNREADABLE`, `RIVET_VALIDATE_UNVERIFIED`, `RIVET_STATE_NOT_WRITABLE`). An
  error rebuilt around another (the chunked planner's probe around `resolve_url`, a worker's
  state-database open, `state reset` / `state accept` around the source) keeps the inner error's
  code instead of dropping it. See `docs/reference/errors.md`. **What to do:** nothing; a script
  matching error text keeps working. A scheduler that keys on the exit code sees 5 where these
  stops used to exit 1: a plan artifact older than 24 h or with a drifted cursor applied without
  `--force`; NULL values in a range, date or `--pool --split` chunk key; a keyset page that ends
  on the key it started after; a plain run meeting an unfinished chunk checkpoint run; a
  committed part gone from the destination on resume; a `manifest.json` that does not parse or
  exceeds the read cap; a min/max/partition bound the planner cannot read, or a keyset key value
  it cannot read from a page's last row (`RIVET_SOURCE_PROBE_UNREADABLE`); a stored chunk window
  bound that is not an integer (`RIVET_STATE_CHUNK_WINDOWS_BROKEN`). It sees 3 where a part
  written under `validate: true` holds fewer rows than counted, and 6 where a run invariant
  broke (a `COUNT(*)` with no row, a chunk run recorded with no tasks, a reconcile over a
  non-chunked plan, an encode worker that stopped or panicked, a retry loop with no error to
  report).

- **Range chunking refused an Oracle `NUMBER(19)` key.** A `NUMBER(19)` primary key (the type a
  64-bit integer key usually has on Oracle) was read as not integer-family, so `mode: chunked` over it
  exited 1 (0.31.0 and earlier). **Now** `NUMBER(p, 0)` up to precision 19 is an integer range key for
  the planner and `rivet check`; a value past the 64-bit range is refused when the bounds are read,
  with a message that says so. `rivet init` still proposes keyset for such a key, which takes any
  value. **What to do:** nothing.

- **Most `rivet load` and `rivet compact` errors carried no `RIVET_*` code.** A refused warehouse
  object, an unsafe identifier, a missing key, an incomplete run under the prefix, a failed
  BigQuery job and the other stops raised under `src/load/` printed only their text, and most exited
  1 whatever their kind (0.31.0 and earlier). **Now** every error raised there carries a registered
  code, with the message text unchanged: `RIVET_LOAD_IDENTIFIER_UNSAFE`,
  `RIVET_LOAD_KEY_COLUMN_INVALID`, `RIVET_LOAD_PRIMARY_KEY_MISSING`, `RIVET_LOAD_RESERVED_COLUMN`,
  `RIVET_LOAD_LOOKALIKE_COLUMN`, `RIVET_LOAD_TARGET_COLLISION`, `RIVET_LOAD_STAGING_PREFIX_INVALID`,
  `RIVET_LOAD_DESTINATION_TYPE_UNSUPPORTED`, `RIVET_LOAD_PARTITION_BUDGET_EXCEEDED`,
  `RIVET_LOAD_FILE_LIMIT_EXCEEDED`, `RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED`, `RIVET_LOAD_TLS_CA_INVALID`
  (exit 1); `RIVET_LOAD_EMPTY_RUN_UNSUPPORTED`, `RIVET_LOAD_RUN_NOT_LOADABLE`,
  `RIVET_LOAD_STAGING_OBJECT_UNSAFE`, `RIVET_LOAD_SOURCES_SHARED`, `RIVET_LOAD_COLUMN_RESPELLED`,
  `RIVET_LOAD_TARGET_OBJECT_CONFLICT`, `RIVET_LOAD_COMPACT_BASE_MISSING`,
  `RIVET_LOAD_CHANGELOG_PARTITION_CHANGED`, `RIVET_LOAD_BUFFER_NOT_COMPACTED`,
  `RIVET_LOAD_REBASELINE_OVER_CHANGES`, `RIVET_LOAD_TABLE_BUSY` (refusals, exit 5);
  `RIVET_LOAD_MANIFEST_INCONSISTENT`, `RIVET_LOAD_SOURCE_FILE_MISMATCH`,
  `RIVET_LOAD_COPY_COUNT_MISMATCH` (integrity, exit 3); `RIVET_LOAD_LEDGER_UNREADABLE`,
  `RIVET_LOAD_RUN_LANDED_DURING_LOAD`, `RIVET_LOAD_WAREHOUSE_AUTH_FAILED`,
  `RIVET_LOAD_WAREHOUSE_ACCESS_DENIED`, `RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND`,
  `RIVET_LOAD_WAREHOUSE_REJECTED`, `RIVET_LOAD_WAREHOUSE_UNAVAILABLE` (environment, exit 2 when
  transient, else 1); `RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE` and `RIVET_INTERNAL_LOAD_INVARIANT`
  (internal, exit 6). Some existing codes now also cover load sites (`RIVET_CONFIG_NO_EXPORTS`,
  `RIVET_CONFIG_MODE_SETTING_INVALID`, `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`,
  `RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED`, `RIVET_LOAD_TARGET_NOT_RIVETS`). A Snowflake or
  ClickHouse stop before the first statement (an empty newest run, more than 1,000 files, an unsafe
  `cluster_by`, a CDC log without a key) is now journaled `refused`, not `failed`, so it no longer
  counts as rivet having loaded the table. See `docs/reference/errors.md`. **What to do:** nothing;
  a script matching error text keeps working. A scheduler that keys on the exit code sees 5, 3 or 6
  where these stops used to exit 1.

- **A float `chunk_column` under `query:` lost its fractional keys with exit 0.** With `table:` the
  planner refused a non-integer range key; with `query:` it could not read a catalog, only warned,
  and integer `BETWEEN` windows skipped every key between two whole numbers (a `double precision` key
  delivered 40 of 43 rows) (0.31.0 and earlier). **Now** the run reads the query's result type before
  it plans the windows and refuses a float or scaled-decimal key with
  `RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER` (exit 1), the same code the `table:` refusal now carries.
  **What to do:** use `chunk_by_key:` (keyset) or an integer column for such a key.

- **Most config errors carried no `RIVET_*` code.** A missing config file, broken YAML, an
  incomplete `source:` block, an unset `url_env`, a mode without its setting and the other
  refusals raised while a config is read printed only their text, so a scheduler or a script could
  match them by wording alone (0.31.0 and earlier). **Now** every error raised under `src/config/`
  carries a registered code, with the message text unchanged: `RIVET_CONFIG_FILE_UNREADABLE`,
  `RIVET_CONFIG_YAML_INVALID`, `RIVET_CONFIG_SOURCE_CONNECTION_INVALID`, `RIVET_CONFIG_SECRET_UNSET`,
  `RIVET_CONFIG_EXPORT_SOURCE_INVALID`, `RIVET_CONFIG_MODE_SETTING_INVALID`,
  `RIVET_CONFIG_DESTINATION_AUTH_INVALID`, `RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE`,
  `RIVET_CONFIG_VALUE_OUT_OF_RANGE`, `RIVET_CONFIG_CDC_SHAPE_INVALID`,
  `RIVET_CONFIG_CSV_COMPRESSION_UNSUPPORTED`, `RIVET_CONFIG_TLS_VERIFICATION_DOWNGRADE`,
  `RIVET_CONFIG_LOAD_BLOCK_INVALID`, `RIVET_CONFIG_PATH_UNSAFE`, `RIVET_CONFIG_ROW_HASH_INVALID` and
  `RIVET_CONFIG_COLUMN_OVERRIDE_TABLE_UNKNOWN` (see `docs/reference/errors.md`). The exit code stays
  1. **What to do:** nothing; a script matching config error text keeps working.

- **`rivet run` into a bucket that does not exist failed with the store's raw error.** The upload
  ended with `NotFound (persistent) at write, context: { uri: ... }` and no `RIVET_*` code (exit 1),
  while `rivet validate` and every read already named the missing bucket (0.31.0 and earlier).
  **Now** a write the store answers "not found" asks whether the bucket exists, and a missing one is
  refused `RIVET_DEST_CONTAINER_NOT_FOUND` naming it, on S3, GCS and Azure. **What to do:** nothing.

- **Two exports of one name on a shared state refused each other even when they read different
  sources.** Since every run took the export's run lease (keyed by the export name), the
  shared-state deployment the state docs describe (several configs, one export name, one PostgreSQL
  state, different sources) ran one export at a time and refused the rest with
  `RIVET_STATE_RUN_IN_PROGRESS`. **Now** the run lease is keyed by the export and its source, as the
  cursor is: runs of one name on different sources run side by side, a second run on the same source
  is still refused. A run under its lease closes only its own source's dead `running` rows; state
  schema v36 records the source on each `run_status` row (rows from before v36 have none and are
  closed by any run of the export). **What to do:** nothing.

- **`rivet init` could not scaffold a Snowflake `load:` block.** It had flags for BigQuery and
  ClickHouse only, so a Snowflake config needed a hand-written `load:` block (0.31.0 and earlier).
  **Now** `--snowflake-connection`, `--snowflake-warehouse`, `--snowflake-database`,
  `--snowflake-schema` and `--snowflake-storage-integration` (all five, with `--gcs-bucket`) write
  a `target: snowflake` block with `pk: auto`, `cluster_by: auto`, `cleanup_source: true` and a
  per-table `partition:` guess at `day` (a leading `DATE_TRUNC` clustering key on Snowflake). A
  missing companion flag, `--s3-bucket`, no bucket, or a second warehouse's flags are refused at the
  flag. **What to do:** nothing.

- **The end-of-run summary of a failed export re-read its error text from every `; `.** The step
  that strips the inline `rivet …` recovery hint was quadratic in the message: a 512 KiB message
  made of `; ` took 21 s (×4 per doubling) before the summary printed (0.31.0 and earlier).
  **Now** the cut is found in one pass each way; the summary of the same message prints in
  milliseconds. **What to do:** nothing.

- **`rivet compact` on a BigQuery base partitioned by hour planned one MERGE job per 166 days of
  the key's whole value span.** A row holding the end-of-time sentinel `9999-12-31` (or any date
  outside BigQuery's partitioned days, 1960-01-01 to 2159-12-31) stretched the span to the sentinel:
  17,544 serial MERGE jobs for two changed rows (0.27.0 through 0.31.0; monthly and yearly keys planned
  fewer). **Now** the days outside the partitioned range, which BigQuery keeps in one unpartitioned
  partition, take one MERGE per side, and only the span of values inside the range is stepped.
  **What to do:** nothing.

- **`rivet init --mode cdc` on SQL Server named a capture instance that did not exist.** It wrote
  `capture_instance: <schema>_<table>` by convention, so a table whose CDC was enabled under another
  instance name got a config that failed on its first run (0.31.0 and earlier). **Now** init reads
  `cdc.change_tables` and writes the instance it holds (the newest of two); a table without CDC gets
  the conventional name with the `sp_cdc_enable_table` call that creates it. **What to do:** nothing.

- **A SQL Server password holding `@` reached the state database.** In the keyword/value URL form
  (`sqlserver://host;user=sa;password=p@ss;…`) the `@` inside the password was read as the end of a
  userinfo, so the source key rivet stores beside every cursor kept the password's tail (0.31.0 and
  earlier). **Now** keyword passwords are masked before anything is cut from the URL. **What to do:**
  if such a password was in use, the progress stored under the old key is not found and the next run
  of an incremental export reads its table again; rotate that password, since the state database
  held part of it.

- **A MySQL CDC stream refused a `TIME` past 24 hours with the batch remedy, "cast it in a query",
  which a stream has no query for.** The check also ran by the column's native type, so a
  `columns: { col: string }` override could not carry the duration as text (0.31.0 and earlier).
  **Now** the refusal (`RIVET_SOURCE_VALUE_UNREPRESENTABLE`, exit 5) names the two remedies a stream
  has: the column declared `string` in `columns:`, which carries the value as text
  (`800:00:00.000000`), or the column left out of the capture followed by the re-baseline recipe.
  **What to do:** nothing.

- **`mode: cdc` on a standalone MongoDB failed with the driver's raw dump.** The run exited 1 with
  `Error code 40573 … RawDocumentBuf { data: "7d00…" }` and no `RIVET_*` code (0.31.0 and earlier).
  **Now** it is refused `RIVET_SOURCE_CDC_PREREQUISITE`, naming the standalone and the ways out (a
  replica-set member, a one-member replica set, or `mode: full`). **What to do:** nothing.

- **`rivet run` refused a MongoDB collection that does not exist without its code.** `rivet check`
  refused it `RIVET_SOURCE_COLLECTION_NOT_FOUND`; `rivet run` printed the same sentence with no
  `RIVET_*` code (exit 1) (0.31.0 and earlier). **Now** both raise it through one function and `run`
  carries the code. **What to do:** nothing.

- **A `cursor_column` spelled in another case than its column failed with the raw database error on
  PostgreSQL and Oracle.** MySQL and SQL Server refused it with `RIVET_CONFIG_CURSOR_COLUMN_CASE`; on
  PostgreSQL and Oracle the quoted name failed the query first, so the run exited 1 with
  `column "UPDATED_AT" does not exist` / `ORA-00904` and no code (0.31.0 and earlier). **Now** a failed
  incremental query reads the column names of the export's query, and a cursor that matches one only
  when case is ignored is refused with `RIVET_CONFIG_CURSOR_COLUMN_CASE` on every engine, naming the
  spelling to use. **What to do:** nothing.

- **Two `rivet run`s of one `mode: cdc` export at once both delivered the stream.** A batch run
  holds the export's run lease and a second run beside it is refused; a CDC run took no lease, so
  the second read the same changes again (MySQL, SQL Server, Oracle and MongoDB delivered duplicate
  change rows; on PostgreSQL the first run died on the busy slot with an uncoded error) (0.31.0 and
  earlier). **Now** a CDC run holds the run lease for its whole stream and a second one is refused
  with `RIVET_STATE_RUN_IN_PROGRESS` (exit 5) before it opens the source. **What to do:** nothing.

- **`rivet apply --pool` wrote its own lines into a `destination: stdout` export.** The predicted
  and actual makespan lines (and the wave headers of a multi-wave run) went to stdout, mixed into the
  exported CSV or JSON bytes (0.31.0 and earlier). **Now** they go to stderr, like every other run
  line. **What to do:** a script that read the `Pool:` lines from stdout reads them from stderr.

- **A run that died (killed, out of memory, out of disk) stayed `running` in the state forever.**
  Its `run_status` and `export_metrics` rows were closed only by the run itself, or by hand with
  `rivet state finish-run`; `rivet state runs` and `rivet metrics` kept showing it in progress
  (0.31.0 and earlier; a chunk-checkpoint resume closed the rows of the run it adopted, nothing
  else did). **Now** a run that takes the export's run lease stamps that export's earlier `running`
  rows `interrupted` in the same transaction as its own start: while it holds the lease no other
  run of the export can be alive. **What to do:** nothing; `state finish-run` still closes a row by
  hand.

- **An Oracle CDC checkpoint the retained redo no longer reaches was refused without a code.**
  When the archived logs between the checkpoint and the oldest available log are gone (or a
  redo sequence is missing), the run stopped with the data-loss text and the re-baseline recipe
  but as a plain error: exit 1, no `RIVET_*` code, so a scheduler could not tell it from a
  transient failure and retried it forever (0.31.0 and earlier). **Now** it is refused as
  `RIVET_SOURCE_CDC_LOG_GAP` (exit 5), like the same loss on PostgreSQL, MySQL and SQL Server.
  **What to do:** nothing; the recipe in the text re-baselines the stream.

- **`partition_by` refused a PostgreSQL table with a NUMERIC(p,s) column.** Each partition is read
  through a window that wraps the query, and the type hints PostgreSQL needs for NUMERIC precision
  were looked up in that wrapper, which names no table: the run failed with `precision/scale
  unavailable from query metadata and catalog lookup`, although the same export without
  `partition_by` ran (0.31.0 and earlier; a `--split` unit wraps the query the same way). **Now**
  the plan keeps the query before the window (`catalog_query`) and every reader resolves type hints
  from it. **What to do:** nothing.

- **A stored incremental cursor of another type stopped every run with a raw driver error.**
  When the stored cursor is not a value the cursor column can be compared with (the state was
  edited, or the column changed type), PostgreSQL, SQL Server and Oracle failed every run with
  their own conversion error (`invalid input syntax for type bigint`, `Error converting data type
  varchar to bigint`), exit 1, no code and no remedy (0.31.0 and earlier; MySQL coerces the text
  and delivers). **Now** the run is refused with `RIVET_STATE_CURSOR_INCOMPARABLE` (exit 5), which
  names the cursor, the column and `rivet state reset`. **What to do:** nothing; an export stuck on
  this error is led out by `rivet state reset -c <config> --export <name>`.

- **A MySQL table without a primary key could be paged on a different unique key from one
  run to the next.** With no `chunk_by_key:` the planner pages such a table by keyset on "the
  first" single-column unique NOT NULL key, and the list came back in whatever order the
  server's catalog returned it; a table with two such keys (`id`, `ext_id`) was paged on `id`
  by one run and on `ext_id` by the next, so a run that resumed or continued stored progress
  was refused (`RIVET_STATE_CURSOR_OWNER_MISMATCH`, exit 5) though nothing had changed. Seen
  on main CI on 2026-10-14 in a crash-then-resume cell. **Now** the keys are ordered by rivet:
  the primary key first, then by column name, on every engine. **What to do:** nothing; an
  export refused that way runs after `rivet state reset`, as the text says. Pin the key with
  `chunk_by_key:` where the choice matters.

- **A load could be refused as "another `rivet load` ... is writing" right after its own
  process released that table.** SQLite state only. The load lease is an `flock`, and it was
  released by closing the file; a process spawned on another thread at that moment kept a copy
  of the descriptor until its `exec`, and with it the lock. The next load of the same table in
  this process was refused (exit 5) though nothing was writing it. **Now** the lease is unlocked
  explicitly before the file is closed. **What to do:** nothing; a refused load can be run again.

- **A resumed range-chunk run trusted the checkpoint and the parts it continued.** A
  checkpoint or a committed part changed between the crash and the resume was continued
  as it stood, and the run exited 0 over wrong data. Measured on 0.31.0 with 40 source rows,
  each case through both `rivet run` and `rivet run --resume`:
  - a pending chunk task marked `completed`: 35 rows delivered;
  - a task whose upper bound was lowered, leaving a hole between two windows: 38 rows;
  - two stored windows that share keys: 43 rows, 3 of them twice;
  - a committed part replaced by its sibling's bytes: 35 distinct ids, one chunk's rows
    twice and another's missing; a truncated part was declared as it was;
  - a run planned under another `chunk_size` was refused with no code (exit 1), after
    rewriting `manifest.json`.
  - **Now** a committed part that is gone, or is not the size the state DB logged, has its
    chunk read again, and so does a chunk marked `completed` with no part. Keys between the
    stored windows are planned again. Windows that share keys are refused
    (`RIVET_STATE_CHUNK_WINDOWS_BROKEN`, exit 5), and so is a changed chunk plan
    (`RIVET_STATE_CHUNK_PLAN_CHANGED`, exit 5); both texts name `rivet state reset-chunks`,
    and the plan refusal also names restoring the settings. Under `verify: content` each
    committed part is read back too: a row count other than the logged one or a key outside
    its chunk's window has the chunk read again, which catches a part replaced at its own
    size.
  - **What to do:** nothing for runs that were not edited by hand. An export resumed by 0.31.0
    or earlier after its state DB or destination was edited may hold the wrong rows; run it
    again whole.

- **`rivet load` into Snowflake stored a `timestamp` column as a wrong date, and several
  loads failed outright.** Snowflake target only; BigQuery and ClickHouse loads are not
  touched.
  - **Wrong values with exit 0** (measured on 0.24.2; the statements are the same through
    0.31.0). A column the source types as a timestamp without a time zone (PostgreSQL
    `timestamp`, MySQL `datetime`) was read from the Parquet part as its raw microsecond
    integer and stored as that many seconds: `2026-10-13 21:25:02.145628` landed as year
    56785866. The load printed `LOAD OK` and the row count matched. A `timestamptz` column
    was stored correctly.
  - **Loads that failed** in 0.31.0 and earlier: a table with a `TIME` column (`Failed to
    cast variant value ... to TIME`); a table with a binary column, `bytea` or `VARBINARY`
    (`expecting BINARY ... but got VARIANT`); any table whose destination `prefix` is written
    without a trailing `/` (`Remote file ... was not found`: the stage URL and the file name
    were joined without a slash).
  - **Loads that failed from 0.26.0 through 0.31.0:** every load onto a free table name
    (`object-kind probe ran but KIND_ was not in snow's output`), and the cycle of an
    incremental or CDC table whose export gained a column (a syntax error at `ADD COLUMN`).
    A first CDC cycle whose table name is 21 to 30 characters long could also stop on a
    missing change log, because the "does not exist" answer was searched in a line `snow`
    wraps at 80 columns.
  - **Now** each part is read through a Parquet format rivet spells inline, with logical
    types on: a timestamp, a `timestamptz` and a `TIME` land with their microseconds, a
    binary column lands as its bytes, and a prefix with or without the trailing `/` loads.
    Whether a table or a change log exists is asked of the schema catalog, never read from
    an error text.
  - **What to do:** a Snowflake table loaded by 0.31.0 or earlier holds wrong values in
    every timestamp-without-zone column. A `mode: full` export replaces its table on the next
    `rivet run` and `rivet load`. An incremental or CDC table keeps the rows already in its
    `<table>__changes` log; decide per table whether to rebuild it from a whole pass.
  - **Also changed:** rivet no longer creates or reads the named file format `rivet_pq`. One
    left in the schema by an earlier release is unused and can be dropped; the loading role
    no longer needs `CREATE FILE FORMAT`.
  - `rivet compact` on a Snowflake target is unchanged: it exits 0 with `skipped — this
    warehouse keeps a change log behind a view and never compacts`.

- **Breaking: a second run of an export while one is alive is refused, whatever the mode.**
  Every source; a SQLite or PostgreSQL state database. Reproduced on rivet 0.31.0 with
  PostgreSQL.
  - **What was wrong in 0.31.0 and earlier.** Only a run with `chunk_checkpoint` (or a MongoDB
    `resume`) held its export's run lease. Two runs of one export started together in any
    other mode both exited 0 and both wrote: the destination held every row twice, and both
    manifests said `success`. Measured with `mode: full` over 200 rows: 400 rows delivered.
    `rivet repair --execute` beside a live checkpointed run exported that run's pending chunks
    a second time. `rivet state reset` was accepted while an incremental run was reading, and
    that run's manifest then described its delta as a first pass.
  - **Now** every run takes the lease. One of the two runs exits 5 with
    `RIVET_STATE_RUN_IN_PROGRESS` and writes nothing; the other delivers (200 rows in the
    measurement above). It is the later one, except that a first run still creating its
    state database may reach the lease no earlier than a run started beside it. `rivet repair
    --execute` and `rivet state reset` get the same refusal beside a live run.
  - **Also changed:** the refusal a second run got beside a live checkpointed run was exit 1
    with no code; it is exit 5 with `RIVET_STATE_RUN_IN_PROGRESS`. The text still starts
    `chunk checkpoint run ... still in progress in another live rivet process`.
  - **What to do if a run now refuses:** wait for the live run of that export, or stop it.
    A scheduler that may start an export while its previous run is still going should treat
    exit 5 with this code as "skipped, a run is in progress". Two exports with different names
    never block each other; a `--split` unit and a `partition_by` child have their own names.
  - On a PostgreSQL state database every run now opens the lease keeper's connection (one
    more connection per rivet process), where only checkpointed runs did.
  - The lease is released by the operating system (SQLite state) or expires by its keeper
    (PostgreSQL state) when the process dies, `kill -9` included; nothing has to be cleaned up.
  - **New file beside a SQLite state database:** every run leaves an empty
    `.rivet_state.db.lease-chunk-run-<export>` next to `.rivet_state.db`, one per export. Only
    checkpointed runs and loads left such files before. They hold no data and may be deleted
    while no rivet process runs; the next run creates its own again.
  - A state database or state directory that is read-only still refuses the run with
    `RIVET_STATE_NOT_WRITABLE` (exit 1), now also when it is the lease file that cannot be
    created.
- **Fixed: a `mode: chunked` config the planner refuses on a large table is refused on a small
  one too.** PostgreSQL, MySQL, SQL Server and Oracle; exports with the `table:` shortcut.
  Reproduced on rivet 0.31.0 with PostgreSQL.
  - **What was wrong in 0.31.0 and earlier.** While the source's row estimate was at most
    `chunk_size`, the planner returned a single pass before it checked the shape. So a config
    with a `DECIMAL` `chunk_column`, or with no `chunk_column` over a table that has no key to
    page by, ran with exit 0 on a small table and was refused once the table outgrew one chunk.
    Measured on a 3-row table with `chunk_column: amount` (`DECIMAL(10,2)`), `chunk_size: 4`:
    0.31.0 exits 0 and writes one file.
  - **Now** the shape is checked first: the same run exits 1 with `chunk_column 'amount' ... is
    not an integer-family column`, twice in a row, and writes nothing. A keyless table gets
    `chunked mode found no safe shape`. On MySQL an auto-selected unique key under a `uuid`
    override is refused on a small table as on a large one
    (`RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE`).
  - **What to do if a run now refuses:** follow the message: name an integer `chunk_column`,
    set `chunk_by_key:`, or use `mode: full`.
  - Unchanged: a config whose shape is valid still runs as one pass on a small table.
- **Fixed: a `mode: chunked` export whose table fits in one chunk is refused as what it is
  beside an unfinished checkpoint run.** Applies to PostgreSQL, MySQL, SQL Server and Oracle.
  A `mode: chunked` export that sets none of `chunk_checkpoint`, `chunk_count`, `chunk_by_days`
  and `chunk_by_key` runs as one pass while the source's row estimate is at most `chunk_size`.
  - Before: beside an unfinished checkpoint run of that export, such a run was told `this export
    now runs as `full`` and `restore the `chunked` settings`, which the config still had; a table
    near `chunk_size` got that message or the checkpoint one as the estimate moved.
  - Now it is told what any run of its mode without the checkpoint is told: `this export now
    runs without the checkpoint that run was opened with`, with the remedies `restore the
    checkpoint setting (`chunk_checkpoint: true`)` and `rivet state reset-chunks -c <config>
    --export <name>`. Both were run on PostgreSQL, MySQL and SQL Server.
  - Unchanged: the code (`RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH`), exit 5, nothing read or
    written; what such an export runs as (one pass, `mode` `full` in `rivet plan`, the run
    summary and `export_metrics`); the message a `mode: full` export gets.
  - Also changed: beside an unfinished run of the other paging mode (a `chunk_by_key` run, then
    `chunk_column` with no checkpoint on a small table) the message says `now runs as
    `chunked``, where it said `full`.
  - `rivet plan --format json` writes `"single_pass_of": "Chunked"` (or `"Keyset"`) in
    `resolved_plan` for such an export; the field is not part of the plan's checksum.
- **Fixed: `rivet validate` no longer passes a prefix whose manifest is gone while `_SUCCESS`
  is there.** Every source and destination. Reproduced on rivet 0.31.0 with PostgreSQL and a
  local destination.
  - **What was wrong in 0.31.0 and earlier.** With `manifest.json` removed from a complete
    export, `validate` printed `status: legacy_run (no manifest at this prefix — a pre-0.7.0
    export ...)` and exited 0, so `rivet validate && deploy` went on over parts nothing had
    verified. `_SUCCESS` is written only after the manifest, so a marker without a manifest
    is a prefix that lost its manifest, not an old export.
  - **Now** the same command exits 3 with `RIVET_VERIFY_MANIFEST_MISSING` (a new code), on
    every pass, and names the two ways out: restore `manifest.json`, or run the export again.
    A run of the export writes the prefix anew and `validate` passes after it.
  - If `_SUCCESS` itself cannot be read (an I/O error, not absence), `validate` reports
    `RIVET_VERIFY_SUCCESS_READ_ERROR` and exits 1, where it exited 0.
  - Unchanged: a prefix with neither a manifest nor `_SUCCESS` is still `legacy_run`, exit 0.
- **Fix: a `FROM` inside an SQL comment is no longer read as the table a `query:` reads.**
  PostgreSQL and SQL Server exports with a hand-written `query:`; the preflight probe of
  `rivet check` on every SQL engine. Reproduced on rivet 0.31.0 with PostgreSQL and SQL Server.
  - **What was wrong in 0.31.0 and earlier.** To give a `NUMERIC` / `DECIMAL` column its
    declared precision and scale, rivet reads the table name out of the query text and asks
    the catalog. The reader did not skip comments, so a `-- ...` line or a `/* ... */` block
    holding the word `from` before the query's own `FROM` named the table. Measured on a
    table with a `numeric(10,2)` column:
    - `-- rows from the last week` (no table of that name): the export failed, exit 1,
      `1 column(s) have no safe Rivet mapping`, no file written. The same query without
      the comment exported `decimal(10,2)`.
    - `-- taken from legacy`, where `legacy` has that column as `numeric(20,6)`: exit 0, and
      the column was written as `decimal(20,6)`, the other table's type. The values were
      right.
    - the same with `legacy` holding `numeric(6,0)`: the export failed, exit 1,
      `cannot parse DECIMAL "12345.67" as decimal(scale=0)`.
    - A comment AFTER the table name (`FROM t -- from b`) made the reader give up, with the
      first outcome.
    - SQL Server, the same table as `decimal(10,2)`: every one of these exported, exit 0,
      with another type for the column. With no table of the commented name, or with the
      comment after the table name, the column was written as `decimal(38,2)`; with
      `legacy` holding `decimal(20,6)` it was written as `decimal(20,6)`.
    No wrong value was delivered in any of these; the column's declared type was.
  - **Now** one reader finds the outermost `FROM` for every caller, and a comment counts as
    whitespace wherever it stands. Every query above exports `decimal(10,2)` on both engines.
  - **Also read now, where the reader gave up before:** a query ending in `;`, a table name
    with a non-ASCII letter (`FROM café`), and on SQL Server a double-quoted name
    (`FROM "s"."t"`). The preflight probe no longer takes `from x` inside a string literal
    for the table, and reads `s . t` as `s.t`.
  - **Unchanged:** a join, a comma list, a subquery or a function call in `FROM` still
    gives no table, and the column needs a `columns:` override as before. A MySQL `#`
    comment is not skipped: `#` is an operator in PostgreSQL, and the reader is told no
    engine.
  - **Stored progress (unreleased builds only):** the stream of a query's stored progress is
    read by the same reader, so a query with such a comment now names its real table there.
    No released version stores a stream.

- **Fix: an Oracle export whose table loses a column while it is being read stops with an
  error instead of a panic.** Oracle only; every batch mode. Seen once in CI on main
  (`07e3e9b7`..`97d3f57b`) as exit 101 of a range-chunked run; not reported from the field.
  - **What was wrong in 0.30.0 and 0.31.0.** Each Oracle read describes its query's columns,
    then runs the query. When the query needs no column rewritten (no LOB, no type read
    through a conversion) it is sent as written, so a column dropped between the two
    statements came back as a narrower result, and the reader indexed that result by the
    wider description: `index out of bounds`, exit 101 (an abort in a release build). The run
    ended without recording its failure: its `run_status` and `export_metrics` rows stayed
    `running`.
  - **Now** that read stops with `RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ` (kind:
    environment), the run is recorded as failed, and the next run reads the table as it is.
  - **Proof and its limit.** A unit test pins the column layout on a result narrower than
    its probe; it panicked before the change. The window between the two statements is a
    few milliseconds, so no live cell hits it on demand: the existing cell
    `a_column_dropped_under_a_live_run_delivers_or_fails_loudly_oracle` reaches it by chance.
  - **Unchanged:** a query whose columns are rewritten names each column, and Oracle itself
    refuses a dropped one (`ORA-00904`). A column ADDED between the two statements is still
    delivered as an extra column of that read.

- **Fix: masking a URL password in a log line or an error text takes one pass over the
  text.** Applies to every command and every engine: each emitted log line and each error
  text goes through this scan.
  - **What was wrong in 0.31.0 and earlier.** The scan for `scheme://user:password@` started
    a new read at every byte: from each letter to the end of the run of letters, digits and
    `+ . -` it stands in, and from each `://` to the next whitespace. The time grew with the
    square of the longest such run. Measured on that function compiled alone with
    optimisations: a run of 16 KiB took 0.1 s, 64 KiB 1.1 s, 256 KiB 18.6 s. The text
    came out correct; only the time was wrong. Whether a real driver message holds a run
    that long (a hex or base64 value quoted in an error) was not observed in the field: the
    defect was found by reading the code under mutants that hung its tests.
  - **Now** the same 256 KiB take 0.7 ms and 16 MiB take 34 ms. What is masked is
    unchanged: the new scan and the previous one give byte-identical output on 400,000
    generated texts of URL punctuation, whitespace and multi-byte characters, and that
    comparison stays in the test suite.
  - **Also fixed: a secret query parameter with a name longer than 64 characters was not
    masked** (`?<65+ characters>_token=...`, since 0.25.0). The length limit is removed;
    a name of any length ending in a secret word is masked.
  - **Removed, no behaviour change:** two config checks that no config could reach, because
    an earlier check refuses the same input first — the `..` check of a local destination
    `path`/`prefix` (every destination's `..` segment is refused before it), and "cdc mode
    reads the transaction log, not a query" (a `query:` beside `table:` is refused as two
    sources, and a `query:` alone as a missing `table:`). The messages an operator sees are
    the ones they saw before.

- **Fix: a PostgreSQL run through a transaction-mode pooler no longer leaves session settings
  on the pooled server connection.** PostgreSQL batch connections and `mode: cdc`. Reproduced
  on rivet 0.31.0 behind pgBouncer 1.26.0 in transaction mode, with pool sizes 1 and 5.
  - **What was wrong in 0.30.0 and 0.31.0.** Each connection rivet opened for `run`, `check`,
    `plan`, `doctor`, `init`, a PostgreSQL state database and `rivet-mcp` sent
    `SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; SET IntervalStyle = 'postgres';
    SET bytea_output = 'hex'` as session settings, unless it detected a transaction pooler.
    The detection compares the backend pid of two statements, and an idle pooler answers both
    from one server connection, so the settings were sent and stayed on the connection the
    pooler then gave to its other clients.
    - Who was affected: other clients of the same pooler, not rivet. pgBouncer puts back the
      parameters it tracks for each client (`TimeZone`, `DateStyle` and `IntervalStyle` in
      1.26), so the setting another client read differently is `bytea_output`. Measured on a
      database whose default is `escape`: after one `rivet run`, another client's
      `bytea::text` came back in `hex`. A pooler that tracks fewer parameters hands on more
      of the four.
    - `mode: cdc` had no pooler detection at all: every connection its `test_decoding` reader
      opened sent the same four and `SET extra_float_digits = 3`, a refused run included (the
      reader has set session formats since 0.19.1, by `git log`; measured on 0.31.0). Through
      pgBouncer on a database whose defaults are `escape` and `extra_float_digits = 0`, one CDC
      run left `bytea_output = hex` and `extra_float_digits = 3` on the pooled connection for
      the pooler's other clients.
    - rivet's own output was correct.
  - **Now** a batch connection sends no session-level `SET`. The export, the bound and count
    probes of a run, the range and plan probes of `check` and `plan`, and the table
    statistics of `rivet-mcp` set the four formats with `SET LOCAL` inside the transaction
    that reads, on a direct connection and behind a pooler alike, and nothing outlives the
    transaction. On a direct connection the delivered files and the `check` output are the
    same as in 0.31.0 (compared under a role whose defaults are Asia/Tokyo, `German, DMY`,
    `sql_standard` and `escape`).
    - Behind a pooler busy enough for 0.31.0 to detect it, the probes and `check` ran in the
      role's zone and formats while the export ran in UTC. They now read in UTC as well.
    - `mode: cdc` sends no session-level `SET` either. Each read of the slot runs in a
      transaction of its own that sets the four formats and `extra_float_digits = 3` with
      `SET LOCAL` (two round trips more per read of the slot, which holds up to one part's
      changes). On a direct connection the delivered changes are the same as in 0.31.0
      (one window of inserts, updates and deletes over `float8`, `float4`, `timestamptz`,
      `timestamp`, `date`, `bytea`, `interval` and `numeric`, read under a role whose defaults
      are Asia/Tokyo, `German, DMY`, `sql_standard`, `escape` and `extra_float_digits = 0`).
      - Checked by hand through pgBouncer 1.26.0 in transaction mode with one server
        connection, in front of a `wal_level = logical` server: a refused run, a run that
        read changes and a run that found none each left the five settings and their
        `pg_settings.source` as they were, on the same backend. The test suite covers a
        refused capture through the pooler and, offline, the statements the reader sends;
        it has no pooler in front of a logical server.
    - A setting an earlier release left behind stays on the pooled server connection until
      the pooler closes it (pgBouncer: `server_lifetime`, one hour by default) or is restarted.
- **Fix: a `query:` holding a non-ASCII character no longer ends the run in a panic.**
  Applies to every source engine. Reproduced on rivet 0.31.0 with PostgreSQL, MySQL,
  SQL Server and MongoDB.
  - **What was wrong in 0.31.0 and earlier.** Two readers of the query text cut it at a
    byte offset, and a cut inside a multi-byte character stopped the process: exit 101,
    `byte index N is not a char boundary`, on every run.
    - Every export, in every mode: a multi-byte character across byte 6 of the query (a
      comment or a CTE name that opens it: `/* <non-ASCII comment> */ SELECT ...`,
      `WITH é AS (...) SELECT ...`), or across byte 4 of what follows `SELECT *`
      (`SELECT *, 'été' AS label FROM t`). On MongoDB the same text crashed in place of the
      refusal a hand-written `query:` gets there.
    - Range-chunked exports (`chunk_column`), and the value-partition and split planners
      that probe a query's bounds the same way: any non-ASCII character before the
      query's first `FROM` (`SELECT id, 'café' AS label FROM t`).
    - A non-ASCII character anywhere else (a `WHERE` literal, a table name after `FROM`)
      was read correctly.
    - Nothing was written to the destination: no part, no manifest, no `_SUCCESS`, no run
      summary. The state database kept one `run_status` row in `running` for each crashed
      run and the export's schema baseline.
    - The cut at the query's start dates from 0.6.0 and every export's query has gone
      through it since 0.18.0; the scan for `FROM` dates from 0.16.0.
  - **Now** both readers compare bytes and never cut the text inside a character. Such a
    query runs and delivers what its ASCII spelling delivers; on MongoDB it is refused by
    name like any `query:`. An export that crashed needs nothing but the upgrade: run after
    two crashes of 0.31.0 on the same state, this build exited 0 and delivered every row.
    The `running` rows the crashes left stay in `run_status`, behind the newer run.
  - **Unchanged:** what is recognised in an ASCII query. The `SELECT * FROM t` and plain
    column-list shortcuts, the position of the outer `FROM` and every SQL text rivet builds
    from a query are byte-identical for 575,270 query texts that did not crash before
    (568,212 of them ASCII), compared between the previous code and this one. A query with a
    non-ASCII identifier (`SELECT id, café FROM t`) is not taken for the bare-table
    shortcut: its bounds are read from the query, wrapped as `FROM (<query>) AS _rivet`.

- **`rivet load --pool N` keeps at most 16 storage requests in flight for the whole
  process.** Every table loaded at once used to send its storage requests (list, read,
  delete) with no shared limit, each request in flight on a connection of its own: a load
  of 16 tables with `--pool 16` held 46 connections to Cloud Storage and 145 open files,
  measured on macOS with a release build. It now holds 16 and 117, in the same time
  (15.0 s before, 14.5 s after, one run each). The budget counts requests, not
  connections: a connection can outlive its request for a moment, and a debug build
  sampled every 50 ms held up to 22. A pool larger than the budget waits for a free
  request instead of opening more connections. The export side (`rivet run` writing to a
  bucket) is unchanged. No config key: the budget is a constant.

- **Fix (behaviour change): on a PostgreSQL state, `rivet load` and `rivet compact` stop
  instead of writing a table under a lease nothing renews.** Applies only with
  `RIVET_STATE_URL=postgresql://...`; a SQLite state takes its lease as a file lock and is
  unchanged. No state table, config key or TTL changed, and 0.31.0 and this release
  exclude each other on the same lease rows.
  - **What could happen in 0.31.0 and earlier.** Every lease (one per table being loaded
    or compacted, one more per table with `cleanup_source`, one per checkpointed export
    run) was renewed by a thread of its own on a connection of its own, opened after the
    lease was granted. When that connection could not be opened the load went on, printed
    `LOAD OK` and exited 0; the lease lapsed after `RIVET_STATE_LEASE_TTL_S` (30 s by
    default), and a second `rivet load` or `rivet compact` of the same table could then
    run beside the first. It took three conditions together: a PostgreSQL state; the
    renewing connection failing to open (the process short of file descriptors, where the
    PostgreSQL client crashed its thread, or the state server out of connections for the
    role); and a load of that table still running after the TTL while another one started.
    A lease another process had taken after a stall was logged and not acted on.
  - **Now** one connection and one thread per process renew every lease the process
    holds, and they are started before the first lease is granted.
    - If that connection cannot be opened, the table is not loaded: the command fails with
      `RIVET_STATE_LEASE_KEEPER_UNAVAILABLE`, having written nothing to the warehouse and
      nothing to the load ledger, on every run until a connection is free. Free a
      connection on the state database, raise the open-file limit, or lower `--pool`.
    - A load or compact whose lease is no longer its own (not renewed within the TTL, or
      taken by another process) stops before the warehouse write with exit 5
      `RIVET_STATE_LEASE_LOST`, recorded `refused` in the load ledger; the next
      `rivet load` loads the table. When the loss is found only after the write, the
      command fails with exit 3 `RIVET_LOAD_LEASE_LOST_DURING_WRITE` and the ledger row
      is `failed`, not `success`: another load or compact may have written the table at
      the same time, and the next `rivet load` loads the same runs again.
    - A checkpointed `rivet run` takes its run lease through the same connection and is
      refused with `RIVET_STATE_LEASE_KEEPER_UNAVAILABLE` when it cannot be opened. A
      PostgreSQL state that cannot be reached for want of file descriptors is an `Error:`
      line and exit 1, where 0.31.0 crashed with exit 101.
  - **Connections.** A pooled load or compact holds one state connection per worker plus
    one, so `--pool 16` is at most 17 connections to the PostgreSQL state where 0.31.0
    held 32 (48 with `cleanup_source`). Count N + 1 against the role's and the server's
    connection limits.

- **Fix: `rivet load` into BigQuery opens fewer files per table loaded at once.** Each
  table of a `--pool N` load built its own HTTP client for the BigQuery API (a thread, an
  event queue and its connections apiece); one client now serves every table of the
  process. Measured on macOS, 16 tables from GCS at `--pool 16`: the peak of open files
  goes from 204 to 139 (event queues 51 to 6), the load takes the same 14 s, and
  `--pool 1` and `--pool 4` are unchanged at 18 and 30. The rest of the peak is one state
  connection and the storage connections of each table, which this change does not touch.
  No config, state or file format change.

- **Fix: a PostgreSQL export through a transaction-mode pgBouncer that keeps prepared
  statements is delivered under its own columns.** Applies to every batch mode (`full`,
  `chunked` by key or by range, `incremental`) when the source URL points at pgBouncer in
  transaction pooling mode with `max_prepared_statements` above zero (pgBouncer's
  documented default is 200). Reproduced on pgBouncer 1.26.0 with rivet 0.31.0; a direct
  connection was never affected, and neither was MySQL through ProxySQL.
  - **What was wrong in 0.31.0 and earlier.** rivet read every table through a statement
    of one text, `FETCH n FROM _rivet`. Such a pooler keeps a prepared statement by its text
    and reuses it for every client, and PostgreSQL keeps the columns it described when that
    text was first parsed. A table read after another one through the same pooled server
    connection was decoded as the earlier table:
    - with the same number of columns the run exited 0 with a success manifest, and the
      part carried the earlier table's column names and types (a `double precision` 1.5
      delivered as the `BIGINT` 4609434218613702656);
    - one table whose column type was altered between two runs was delivered under the old
      type, exit 0;
    - with another number of columns, or after `ALTER TABLE .. ADD COLUMN`, the run failed
      with `DataRow field count does not match the number of columns`, on every run until
      the pooler dropped its server connection;
    - after a chunk key was widened the run failed with `cached plan must not change result
      type` or `sent a malformed wire payload`, and a chunked run skipped its schema-drift
      check with `could not resolve schema for drift check (skipping)`.
  - **Now** every statement whose columns follow a table (the cursor `FETCH`, the bound and
    count probes, the type probe) is prepared under a text of its own, so the pooler never
    answers it with a statement another read left. The first run of this release through a
    pooler that still holds statements of an older rivet delivers the table as the source
    holds it.
  - **If you ran 0.31.0 or earlier through such a pooler:** compare each delivered part's
    column names and types with the source table (`DESCRIBE SELECT * FROM
    read_parquet('<part>')` in DuckDB against `\d <table>` in psql). A part whose columns
    are the table's own was decoded as that table. A part with another table's columns, or
    a column under a type the table does not have, holds wrong values: remove it and
    extract the export again with this release (`rivet state reset -c <config> --export
    <name>` first for an `incremental` or checkpointed export, so the pass is a full one).

- **Breaking: a destination or format edited under stored progress is refused, and a run
  resumed after a crash delivers the rows that arrived since.** Applies to `incremental`,
  `keyset_incremental`, MongoDB `resume` and `chunk_checkpoint` exports on every source
  engine.
  - **A moved destination or another format under a stored cursor is refused.** Before, an
    export that continues from a cursor kept it when its `destination` (bucket, `path`,
    `prefix` or store) or its `format` was edited with no reset: exit 0, and the new
    location held only the rows past the cursor, or one prefix held parts of two formats.
    Now the run is refused with exit 5 `RIVET_STATE_CURSOR_DESTINATION_MISMATCH`, naming
    where the cursor was delivered and where the config points, on every run. Restore the
    destination and format to continue, or run
    `rivet state reset -c <config> --export <name>` for a full pass delivered where the
    config points now. The parts already delivered are not moved or removed: empty that
    location first if the full pass lands in it too. `rivet state accept` does not lift
    this refusal. The destination is compared as written, so a `{date}`, `{export}`,
    `{table}` or `{run_id}` placeholder is one destination on every day, and a `rivet plan`
    artifact sealed before this release still applies. A destination that comes from
    `${VAR}` is compared after substitution: a value that moves the path between runs is
    refused, so spell a per-run prefix with `{date}`.
  - **An unfinished checkpointed run is not finished in another format.** Before, a
    `chunk_checkpoint` run interrupted while writing parquet and continued after
    `format: csv` exited 0 over one success manifest naming parts of both formats. Now the
    run, and `rivet run --resume`, is refused with exit 5
    `RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH`, naming both formats. Restore the format
    and run once to finish it, or abandon it (`rivet state reset-chunks` for a range-chunk
    run, `rivet state reset` for a keyset run) and the next run starts a full pass in the
    new format. This holds for a run 0.31 or earlier left unfinished too.
  - **A resumed chunk-checkpoint run reads the source's key span again.** Before, a plain
    run or `--resume` that continued a crashed `chunk_column` + `chunk_checkpoint` run
    finished the plan the crashed run had stored: rows that reached the source past it
    were in no part, under exit 0 and `_SUCCESS`, and an empty table that filled after the
    crash was delivered as 0 rows. Now the resumed run detects the key span again, adds
    tasks for the keys outside the stored plan, and plans a run that committed no part
    again whole. The windows the crashed run committed are not read again. The units of
    `rivet apply --pool --split --resume` resume the same way, so rows gained past the top
    key land in the last unit (before, the resumed split delivered the keys of the crashed
    plan only). `rivet apply` of a sealed plan artifact replays the ranges its plan
    sealed, as before. A resume now runs the `min`/`max` and NULL-key probes a fresh run
    does and fails where a fresh run would (a NULL key, a key span past the sparse-plan
    limit).
  - **A resumed parallel keyset run reads past its last range.** Before, a `chunk_by_key` +
    `parallel` + `chunk_checkpoint` run whose last key range had committed before the crash
    read no key above it on resume. Now it reads the keys past the highest one that range
    delivered. A range committed by 0.31 or earlier recorded no such key: it is read again
    whole, and none of its parts is declared twice.
  - **A chunk run whose task rows are gone is planned again.** Before, a resume over a
    `chunk_run` with no `chunk_task` rows wrote a success manifest with 0 rows.
  - Upgrading: nothing to migrate, and the state schema version does not change. A cursor
    row written by 0.31 or earlier holds no destination: the first run of this release
    records where the export delivers, logs one `predates destination tracking` warning
    and continues, so an edit of the destination or format made in the same step as the
    upgrade is not seen; make the upgrade and the edit two separate runs. A run that 0.31
    left unfinished is resumed with the behaviour above.

- **Behaviour change: a table that is empty at its CDC baseline gets an empty warehouse
  table.** Applies to a `mode: cdc` export with `cdc.backfill:` loaded under
  `load.layout: base_buffer` (BigQuery), every source engine.
  - Before, the load consumed the empty baseline as "nothing to load" and created no
    `<table>`. `rivet compact` passed the table by until its first change was buffered, and
    from then on refused it on every cycle (`the base table does not exist`; 0.30 and older
    passed BigQuery's `Not found: Table` through), so the command exited non-zero although
    every other table was merged. The buffered changes stayed in `<table>__changes`.
  - Now the load of an empty baseline creates `<table>` empty, with the spec's columns,
    `__is_deleted`, partition and clustering, and the first change merges into it. A new
    baseline that holds no row empties an existing base the same way, in every load; before,
    it did so only when the same load also carried change files.
  - Upgrading: nothing to do. The first `rivet load` of this version creates the missing
    table and prints `note: ... does not exist although its baseline was loaded`, and the next
    `rivet compact` merges every change buffered since the baseline. It does so only when the
    state DB beside the config recorded exactly one baseline run for the table, with 0 rows,
    and no compaction ever merged a row into it. A table whose base was dropped by hand after
    it held rows is still refused by `rivet compact`, as before, and so is one whose state DB
    does not hold the extract's run records (a load that runs on another host).
  - `rivet compact` over several tables exits 1 when at least one table failed, names each
    failed table, and still merges and reports (`COMPACT OK`) the others.

- **Breaking (file names): a single-runner part is named after its run, with the process id
  and a random nonce appended.** Applies to `mode: full`, `mode: incremental` and time-window
  exports that are not chunked, on every source engine, and to MongoDB `parallel` exports.
  - Before: `orders_20261008_174122_776.parquet` (the UTC millisecond the read ended). Two
    `rivet run` of one export that ended their read in the same millisecond wrote the same
    name; the second file replaced the first, both runs exited 0, and both manifests,
    `file_log` and `export_metrics` counted the one file (two runs of a 200-row table:
    400 rows recorded over one 200-row file).
  - Now: `orders_20261008_174117_653_33972_9f3a1c0b5d7e2a41.parquet`, that is
    `<export>_<YYYYMMDD>_<HHMMSS>_<mmm>_<pid>_<nonce>[_partN].<format>`: the UTC millisecond
    the run started and its process id (both from the run's id), then 16 random hex digits,
    so no two runs write one name, two containers with the same process id included. A
    MongoDB `parallel` part is
    `<export>_<YYYYMMDD>_<HHMMSS>_<mmm>_<pid>_<nonce>_w<worker>_keyset<page>.<format>`.
  - What to change: a consumer that matches part names with a pattern anchored after the
    millisecond field (`orders_\d{8}_\d{6}_\d{3}\.parquet`) must allow the `_<pid>_<nonce>`
    fields. `orders_*.parquet` and a date prefix (`orders_20261008_*`) match as before, and
    names still sort by time across the upgrade. Take part names from `manifest.json` rather
    than from a pattern.
  - Nothing else moves: no state or manifest format change. Parts written by earlier
    releases keep their names and are read, validated and loaded as before, and a prefix may
    hold both shapes. Chunked, keyset and CDC part names are unchanged.

- **Breaking: stored progress belongs to one source, one table and one set of rows, and a run
  that reads another is refused.** Applies to `incremental`, keyset (`chunk_by_key`) and
  MongoDB `resume` exports on every source engine, and to `rivet state reset`.
  - **An edited `query:` filter is refused.** Before, an export whose `query:` kept its `FROM`
    table but changed its filter (a `WHERE`, a join, a CTE) continued from the old filter's
    cursor: exit 0 and none of the rows the new filter admits below it. Now the run is refused
    with exit 5 `RIVET_STATE_CURSOR_STREAM_MISMATCH`, naming both queries, on every run.
    Restore the previous query to continue, or run
    `rivet state reset -c <config> --export <name>` to deliver the new filter's rows in full,
    or run `rivet state accept -c <config> --export <name>` to keep the cursor under the new
    query (see below). A changed column list, letter case or layout is not an edit and
    continues; any other change of the text after `FROM <table>` is one, a renamed alias or
    reordered predicates included.
  - **A `${param}` value that changes between runs is not an edit.** The query is compared
    as written, before `--param` and environment values are substituted, so
    `WHERE region = '${region}'` run with another region continues from the stored cursor
    with no refusal and no warning, as it did before this release. An edit of the text
    around the placeholder is refused like any other. A `rivet plan` artifact sealed before
    this release still applies, before or after a run of this release: it carries the
    substituted query only, and a substituted query that fills the placeholders of the
    stored one is the same rows.
  - **New command `rivet state accept --config <PATH> --export <NAME> [--param KEY=VALUE]`.**
    It answers the refusal above with "the edit is meant, go on from where the export was":
    the stored progress of that one export is recorded as belonging to what the config reads
    now, the cursor value is not touched, and the next run continues from it (rows of the
    new query below the cursor are not delivered; `state reset` delivers them). It is given
    per export and per edit; no setting accepts later edits. A cursor written for another
    `cursor_column` is not accepted (`RIVET_STATE_CURSOR_OWNER_MISMATCH`). Each acceptance
    is listed by `rivet journal` with status `accepted` and a line naming both queries.
  - **The same table under another PostgreSQL `search_path` is refused.** Before, a source
    URL that set `options=-c search_path=<schema>` moved an unqualified table to another
    schema under the cursor of the first: exit 0, zero rows. Now it is the same refusal with
    the same three remedies. Qualifying the table by hand with the schema it was read through
    continues.
  - **`rivet state reset` clears one source.** Before, `state reset --export X` deleted the
    cursor of every export named `X` in the state database, so a same-named export of another
    source re-delivered its whole table on its next run. Now it clears the progress `X` holds
    on the source its config names, and the config's source URL must resolve (a missing
    `url_env` variable stops the reset with nothing removed).
  - **A source URL without its default port is the same source.** Before, dropping or adding
    `:5432` / `:3306` / `:1433` / `:1521` / `:27017` in the URL started a whole-table pass
    under a second state row. Now both spellings are one source and the run continues.
  - **A resumed parallel keyset run stores the run's highest key.** Before, a
    `chunk_by_key` + `parallel` + `chunk_checkpoint` run resumed after a crash stored the
    highest key of the ranges it re-ran (or none), so a later `incremental` run on the key
    delivered rows again. Now each committed range records its highest key and the resumed
    run stores the highest of all.
  - Upgrading: nothing to do. State written by 0.31 or earlier is read as follows. A cursor
    row stored under a URL without its default port is moved onto the spelled source on the
    first run or `state reset` of that export and continues (if both spellings hold a row,
    the one under the spelled port is kept). A cursor row holds no query and no
    `search_path` yet: the first run records the ones the export has now, logs one
    `predates stream tracking` or `predates query tracking` warning, and continues; edits
    are compared from the second run on, so make the upgrade and a filter edit two separate
    runs. A parallel keyset run interrupted before the upgrade and resumed after it stores
    the highest key of the ranges that commit after the upgrade, as 0.31 did. The state
    schema moves to v35 (`keyset_range.max_key`), so an older rivet no longer opens the
    state database.
- **Breaking: a CDC stream that cannot continue exits 5 with a `RIVET_*` code, where it exited 1
  with none.** Applies to `mode: cdc` runs and `rivet cdc` on PostgreSQL, MySQL, SQL Server,
  MongoDB and Oracle.
  - `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`: a checkpoint file that is not JSON (every engine),
    and a checkpoint file that is gone while the export has a baseline (MySQL, SQL Server,
    MongoDB, Oracle).
  - `RIVET_SOURCE_CDC_TRUNCATED`: a TRUNCATE of a captured table (PostgreSQL, MySQL; Oracle
    gave it already), a DROP of one (MySQL), a dropped captured collection or database
    (MongoDB).
  - `RIVET_SOURCE_CDC_LOG_GAP`: a PostgreSQL slot missing under a checkpoint or a baseline,
    MySQL binlogs purged past the checkpoint (`ERROR 1236`), a MongoDB oplog rolled past the
    resume token (error 286). The MongoDB refusal used to end with "change streams require a
    replica set", which was not the cause; it now names the oplog and the re-baseline.
  - The corrupt-checkpoint message said "delete it to accept a new anchor from a fresh
    snapshot". That was wrong on every engine but PostgreSQL: with a baseline the next run
    refused the missing file, and without one it anchored at the current position and skipped
    every change since the checkpoint. The message now ends "Restore the file, or:" and the
    re-baseline steps, the same ones every other CDC data-loss message prints.
  - What is refused has not changed, and nothing stored changes: a checkpoint and a state
    database written by 0.31.0 resume as before.
  - Upgrading: a script or scheduler that matched exit 1 for these cases now sees exit 5
    (`refusal`: do not retry, follow the remedy in the message). `rivet schema errors` lists
    the three codes.
- **Breaking: a run that fails before its first write leaves the destination as it was.**
  Applies to every batch export (`full`, `incremental`, `chunked`, keyset, the snapshot leg
  of a CDC export) on every source engine and on every destination that keeps objects at
  rest (local, S3, GCS, Azure).
  - Before, a run that could not reach the source (exit 2), was given a wrong password, or
    failed in any other way before it wrote a part, still rewrote `manifest.json` to
    `status: failed` with 0 rows, added a `manifest-<run id>.json` copy and deleted
    `_SUCCESS`. After a network failure `rivet validate` exited 1 and a loader or sensor
    keyed on `_SUCCESS` stopped seeing an export that was whole.
  - Now `_SUCCESS` and a `success` manifest mean "this prefix holds a whole export", not
    "the last run succeeded". Over a prefix that already holds a manifest such a run writes
    nothing to the destination; the failure is told by the exit code and the run journal
    (`rivet metrics`, `export_metrics`). On a prefix with no manifest yet (the export's
    first run) it records its failure as before: a `failed` manifest with 0 parts and no
    `_SUCCESS`, so `rivet validate` exits 1 on a prefix whose only run failed. A run that
    put a part at the destination and then failed still deletes `_SUCCESS` and writes a
    `failed` manifest naming those parts.
  - What a scheduler or loader that reads the destination sees differently: after a run
    that failed before its first write, `_SUCCESS` is still there, `manifest.json` still
    says `success` with the previous run's `run_id` and `finished_at`, and no
    `manifest-<run id>.json` of the failed run is added. A consumer that used "the marker is
    gone" or "the manifest says failed" as its signal that the last run failed must read
    the run's exit code, or compare the manifest's `run_id` with the run it started.
  - `--resume` reads the run journal beside the marker, so its behaviour after such a
    failure is what it was: `rivet apply <config> --resume` runs again an export whose last
    journaled run failed, even though an earlier run's `_SUCCESS` is still at its prefix, and
    `rivet run --resume` is not refused over that marker. Both read `export_metrics` in the
    state database the config names; with a state database that has no row for the export
    the marker alone decides, as before.
  - Upgrading: nothing to migrate. A prefix that 0.31 or earlier already re-marked as
    failed stays so until the next successful run writes its manifest and marker.
- **Breaking: `--resume` over a complete prefix is refused by code, and `--resume --force`
  runs on every strategy.** Applies to `rivet run --resume` on every source engine.
  - Before, `--resume` into a prefix that holds `_SUCCESS` exited 1 with no code and said
    "Re-running would overwrite a verified dataset. Pass --force to override". On a
    `chunk_checkpoint: true` export `--resume --force` then exited 1 with "nothing to
    continue" and re-marked the complete prefix as failed; on the other strategies it
    exported again. Nothing was ever overwritten.
  - Now the refusal is `RIVET_DEST_ALREADY_COMPLETE` (exit 5, was 1) and says what
    `--force` does: it continues an interrupted run of the export if one is recorded, else
    the run goes on as a plain run does (a `full` export is exported again, a delta export
    continues past its cursor); new parts land beside the old ones and `manifest.json` then
    describes only the new run. `--resume --force` does that on a
    checkpointed chunked export too. `--resume` without `--force` and with no run to
    continue is refused as before ("nothing to continue; run without --resume").
  - A script that matched exit 1 or the old text of this refusal must match exit 5 or the
    code.
- **Behaviour change: a CDC run that refuses a prerequisite leaves nothing behind, and
  `rivet doctor` agrees with `rivet run`.** Applies to `mode: cdc` and `rivet cdc` on
  PostgreSQL and MySQL.
  - Before, on PostgreSQL a run refused for a table that does not exist had already created
    its replication slot (inactive, pinning WAL); a bounded run on a standby was refused only
    after the slot, the baseline and `snapshot/_SUCCESS` were written. On MySQL a first run
    refused for binlog compression, a replica that does not re-log, or an unroutable table had
    already written its checkpoint. `rivet doctor` reported `All checks passed` for a
    PostgreSQL server with `wal_level` below `logical` and for a MySQL replica with
    `log_replica_updates = OFF`.
  - Now every prerequisite is asked before the first durable write, and these refusals carry
    `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1, as before): no slot, checkpoint, baseline or state
    row is left. A PostgreSQL table that does not exist and `wal_level` below `logical` are
    named by rivet instead of by the server's error. Doctor asks the same function the run
    refuses by and fails a `CDC run prerequisites` check with the run's own message.
  - `rivet init --mode cdc` against a PostgreSQL standby writes `until_current: false`, the
    mode a standby runs; it wrote `until_current: true`, which the run refuses there.
  - Upgrading: nothing to do for a healthy stream. A slot or checkpoint left by a run 0.31
    refused is reused as it is once the prerequisite is met; if the export was abandoned
    instead, drop the slot (`SELECT pg_drop_replication_slot('<slot>')`) or delete the
    checkpoint file.
- **Behaviour change: `rivet cdc` to stdout emits each change once on PostgreSQL.** Before,
  a drain to stdout never advanced the slot, so every run printed every change since the slot
  was created, with or without `--checkpoint`, and the slot pinned WAL without bound. Now a
  drain acknowledges the last commit it printed when it ends. Upgrading: the first drain with
  this version prints the backlog the slot still holds once more, then the slot advances. A
  consumer that relied on each run re-printing the history must keep its own copy.
- **Fix: PostgreSQL CDC with `rollover: 1` (`--rollover 1`) delivers the pending changes.**
  A bounded run leaves its drain barrier (a logical message) in the WAL; at `rollover: 1` the
  next run's one-change read window held only that message, and the run exited 0 with a
  Success manifest of 0 rows while commits were pending, on every run. With `rollover: N` the
  same happened after N idle bounded runs in a row. Messages outside a transaction are now
  stepped over, up to the run's open-time bound. Upgrading: the first run with this version
  delivers what such a slot was holding.
- **Breaking: SQL Server CDC refuses a log gap from the first run after the baseline.**
  Applies to a `mode: cdc` SQL Server export with `cdc.initial: snapshot`.
  - Before, the checkpoint the baseline wrote (`"pinned": true`) could sit below the capture
    instance's start, and a run moved such a position up to the start. If the change table lost
    rows before the first run that read a change (retention cleanup past them, or the capture
    instance disabled and re-enabled, which is also the remedy the ADD COLUMN refusal names),
    the next runs ended with exit 0 and those changes were never delivered.
  - Now the baseline's anchor is always inside the capture instance's lifetime, and any resume
    position below the instance's `start_lsn` is refused: exit 5 `RIVET_SOURCE_CDC_LOG_GAP`
    with the re-baseline remedy, on every run until the stream is re-baselined. An idle run now
    moves a baseline-only checkpoint forward like any other, so a quiet table is not refused
    when the cleanup job passes its anchor.
  - Upgrading: a checkpoint that already read a change needs nothing. A baseline-only
    checkpoint written by 0.31 or earlier that is below the instance's start is refused on
    the first run of the new version, with the same exit 5 `RIVET_SOURCE_CDC_LOG_GAP`: the
    file cannot tell a harmless anchor from a gap that already happened, so rivet does not
    guess. This affects a table that had no captured change since its baseline while the
    cleanup job ran at least once, or whose capture instance was enabled just before the
    baseline. Re-baseline such a stream once, as the refusal says.
- **Breaking: `rivet run --validate` exits non-zero when its validation fails.** Applies to
  every source engine and every destination that keeps objects at rest.
  - Before, a run whose end-of-run verification failed printed `validated: FAIL` and exited 0,
    while `rivet validate` on the same prefix exited 3. A script or scheduler keyed on the
    run's exit code learned nothing.
  - Now the run exits as `rivet validate` does on that prefix: `RIVET_VALIDATE_FAILED`
    (exit 3) when a check found the destination wrong (a missing part, a size or checksum
    mismatch, `verify: content` not met), `RIVET_VALIDATE_UNVERIFIED` (exit 1) when the
    destination could not be read back. The error line names each failure. The export itself
    is not undone: its parts, manifest, `_SUCCESS`, metrics row and cursor are as before.
  - Upgrading: a job that ran `rivet run --validate && next` now stops before `next` when
    the verdict is FAIL. The case to look for is `verify: content` on a destination that
    exposes no content checksum, such as a local path: those runs print `validated: FAIL`
    today and exit 0. Use `verify: size` there, or drop `--validate`.
- **Breaking: a run over a state database it cannot write is refused, and a cursor that could
  not be stored fails the run.** Applies to `rivet run` and `rivet apply`, every batch mode
  and source engine.
  - Before, with a read-only `.rivet_state.db` (file permissions, a read-only volume, a
    read-only role) a run logged warnings, exported, and exited 0. An incremental run could
    not advance its cursor, so every later run delivered the same rows again; no run left a
    metrics row.
  - Now the run is refused before it exports anything (`RIVET_STATE_NOT_WRITABLE`, exit 1),
    on every run, until the state takes the write. Make the state database writable and run
    again: the run then delivers from the stored cursor.
  - A read-only DIRECTORY around a writable state file (a read-only volume mount) gets the
    same refusal, from every command that opens the state. Before, it failed with exit 2 and
    `could not acquire the migration lock ... Another rivet process is migrating this state
    database; wait for it to finish and retry`, although no other process existed.
  - If the state fails only at the end, when the rows and the manifest are already written,
    the run exits non-zero with `RIVET_STATE_CURSOR_NOT_STORED` instead of logging an error
    and exiting 0. The rows are delivered and the next run delivers them again from the
    previous cursor, as before; the exit code now says so.
  - Not changed: `mode: cdc` runs, a `chunk_checkpoint` run (it already failed, with
    `Permission denied`), and commands that only read the state (`state show`, `metrics`).
  - Upgrading: nothing to do for a writable state. A deployment that ran on a read-only
    state and relied on exit 0 now sees exit 1.
- **Breaking: a `RIVET_STATE_URL` that is not a PostgreSQL URL is refused.** Applies to every
  command that opens the state (`run`, `plan`, `apply`, `load`, `state`, `metrics`, ...).
  - Before, any value that did not start with `postgres` (a typo such as `postgre://`,
    another engine's URL) was ignored without a message: the command kept its state in a
    SQLite file beside the config. In a container that file is lost with the container, so
    every run started from no cursor.
  - Now it is refused with `RIVET_STATE_URL_SCHEME_UNSUPPORTED` (exit 1); no SQLite file is
    created. Set `RIVET_STATE_URL` to a `postgres://` or `postgresql://` URL, or unset it to
    keep the state in `.rivet_state.db` beside the config. An empty value still selects
    SQLite, as an unset one does.
  - Upgrading: a deployment with such a value has been running on SQLite. After correcting
    the URL the PostgreSQL state is empty, so each incremental export starts with a full
    pass; to keep the stored cursors, unset the variable instead and keep the SQLite file.
- **Breaking: `rivet plan` fails over a source it cannot read, and writes no plan.**
  Applies to every engine.
  - Before, when the preflight failed (no connection, a login the source rejects, a table that
    does not exist), `rivet plan` printed a WARN, exited 0 and wrote a plan whose diagnostics
    said `unknown (preflight failed)`; `rivet apply` then failed on it. On MongoDB a collection
    that does not exist was planned with no warning at all.
  - Now the command ends with `RIVET_PLAN_SOURCE_UNREADABLE` and the source's own error, and
    writes no plan file for any export of the config: exit 1, or exit 2 when the cause is
    transient (a refused or dropped connection). A script that relied on exit 0 here now sees
    a failure; fix the connection, the credentials or the table name and plan again.
  - Upgrading: nothing to migrate. A plan file written by 0.31 or earlier over an unreadable
    source is still accepted by `rivet apply`, which fails on it as it did before.
- **Breaking: `rivet validate` exits 1 on a bucket or container that does not exist.**
  Applies to `s3`, `gcs` and `azure` destinations.
  - Before, a destination whose bucket does not exist (a typo, another account) was reported
    as `status: legacy_run`, exit 0: the same answer as a prefix that was never written.
  - Now the export's verdict is `NO MANIFEST` with `RIVET_VERIFY_MANIFEST_READ_ERROR` naming
    the bucket, and the command exits 1 (`could not be verified`). An empty prefix of a bucket
    that exists is still `legacy_run`, exit 0, and so is a local path that does not exist.
  - The same question is asked wherever rivet looks for an object and the store answers 404
    (`run --resume`, `repair`, `reconcile`): a missing bucket is now
    `RIVET_DEST_CONTAINER_NOT_FOUND` there instead of "the object is absent". It costs one
    extra listing request (one result) per destination per process.
- **Breaking: `rivet check` describes the plan `rivet run` builds.**
  Applies to `mode: chunked` on PostgreSQL, MySQL, SQL Server and Oracle, and to MongoDB.
  - Before, the `Strategy:` and `Mode:` lines were derived from the config alone. A
    `mode: chunked` export with no `chunk_column` on a table that fits one chunk printed
    `Strategy: chunked(id, size=100000)` and `Mode: chunked (column: ?, ...)`, while the run
    exported it as one unchunked pass.
  - Now both lines (and `strategy` / `mode` under `--json`) come from the planner `run` uses:
    `Strategy: full-scan` and `Mode: full (`mode: chunked` runs as one pass: ...)` for that
    table, the resolved primary key instead of `?` when the run does range-chunk, and the
    resolved `chunk_size` under `chunk_size_memory_mb`. The verdict, warnings and
    recommendations are computed for the same resolved plan. `rivet plan` records its
    diagnostics for the resolved plan as well.
  - On MongoDB, `rivet check` now fails on a collection that does not exist
    (`RIVET_SOURCE_COLLECTION_NOT_FOUND`, exit 1), with the refusal `rivet run` gives; before
    it printed `Looks good` and exited 0.
  - Exit codes of `rivet check` are otherwise unchanged; a tool that parses the `strategy` or
    `mode` field sees the new values for the exports above.
- **Breaking: a CDC table put back into `tables:` is refused until it is re-baselined.**
  Applies to `mode: cdc` exports with `cdc.initial: snapshot` or `backfill:`, on every engine.
  - Before, a table removed from `tables:` and added again later kept its old baseline: the run
    exited 0 and every insert, update and delete made while the table was out was missing from
    the destination. The same happened when `table:` was pointed at another table and the
    destination already held the first table's baseline: the new table got no baseline at all.
  - Now each run records the tables the stream captures. A table that the last run did not
    capture, whose baseline is already recorded complete, is refused
    (`RIVET_STATE_CDC_TABLE_REJOINED`, exit 5, nothing read or written), on every run, until
    it is re-baselined: move every file out of the table's directory in the destination,
    delete its `cdc_snapshot` row from the state DB, and truncate its `__changes` table if a
    warehouse load consumes the stream. The next run reads the table in full and captures it
    from there. A table that was never captured is still baselined when it is added, as before.
  - Upgrading: nothing to do and no state migration. The first run on the new version records
    the current table set without checking it, so a table that was removed and put back
    under 0.31 or earlier is not detected: re-baseline it as above if that happened.
- **Breaking: a keyset run that a gate refused is read again, not adopted, by the next run.**
  Applies to `chunk_by_key` with `parallel: N` + `chunk_checkpoint: true`, and to
  `keyset_incremental: true` (sequential or parallel), when a `quality:` content rule
  (`unique_columns`, `null_ratio_max`) or `on_schema_drift: fail` refuses the run after its rows
  were written.
  - Before, the refused run kept its checkpoint. The next run adopted its pages, read nothing,
    graded nothing, and ended with exit 0, `_SUCCESS` and "quality: pass" over the refused
    data; the refused run's `run_status` row was rewritten to `success`.
  - Now every re-run reads the same rows again and is graded again: it keeps exiting 3
    (quality) or 4 (schema drift) until the source data or the rule is fixed, and the refused
    runs stay `failed`. Each refused run leaves its parts on the destination under a Failed
    manifest, as a refused run without a checkpoint always did.
  - A sequential `keyset_incremental` run no longer moves the stored cursor page by page: the
    cursor moves once, after the manifest is written, so a refused or interrupted run leaves it
    where the run began. A run that breaks off mid-way is still resumed from its last
    committed page.
  - Upgrading: an export whose last run finished needs nothing. An export whose last run
    under 0.31 or earlier was refused by such a gate still gets the old behaviour once: the
    first run on the new version adopts the pages that run left. The same holds for a
    sequential `keyset_incremental` run interrupted under 0.31 or earlier (its cursor had
    already moved): if the new version resumes it and a gate refuses it, the run warns that
    it "cannot be read again", names the command below, and the next run adopts its pages. To
    have those rows read and graded again, run `rivet state reset -c <config> --export <name>`
    before the next run.
    The export then starts from the beginning: a `keyset_incremental` export reads the whole
    table again.

- **Breaking: a run of another mode refuses to continue past an unfinished checkpoint run**
  (`RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH`, exit 5, nothing read or written). The stored
  record of an export now says whether it is a committed high-water or an interrupted run, and
  which mode (`keyset`, `chunked`) opened that run.
  - Before (0.31.0 and earlier): a keyset run with `chunk_checkpoint: true` crashed after its
    first page, the export was switched to `mode: incremental` without a reset, and the
    incremental run continued from the crashed run's page cursor: exit 0, `_SUCCESS`, a manifest
    listing 1900 of 2000 rows.
  - Now any other mode that meets the interrupted run is refused, including `mode: full` and a
    switch away from an interrupted range-chunk run (which lost nothing before; it is refused so
    the interrupted run is finished or abandoned on purpose). Remedy, either one: restore the
    previous mode's settings and run once to finish the run, then switch; or abandon it with
    `rivet state reset -c <config> --export <name>` (keyset run) or `rivet state reset-chunks -c
    <config> --export <name>` (range-chunk run), after which the next run is a full pass.
  - A switch after a run that FINISHED is unchanged: keyset then incremental on the same key
    still continues from the high-water.
- **Breaking: a run without the checkpoint is refused beside an unfinished checkpoint run**
  (`RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH`, exit 5, nothing read or written), the same way a
  run of another mode is.
  - Before (0.31.0 and earlier): a range-chunk run with `chunk_checkpoint: true` was killed after
    6 of 20 chunks; the export ran once with `chunk_checkpoint` removed and finished (exit 0); 20
    source rows changed, one per chunk; with `chunk_checkpoint: true` back, the next run resumed
    the killed run: exit 0, manifest `success`, 120000 rows, and 14 of the 20 changed rows. The
    other six chunks were the parts written before the kill (PostgreSQL, MySQL, SQL Server).
  - Now the run without the checkpoint is refused while the interrupted run exists: range chunks,
    keyset, parallel keyset, and a MongoDB `page_size` export with `resume` removed. Remedy, either
    one: restore the checkpoint setting and run once to finish the run, then remove it; or abandon
    it with `rivet state reset-chunks -c <config> --export <name>` (range-chunk run) or `rivet
    state reset -c <config> --export <name>` (keyset run, MongoDB), after which the next run is a
    full pass.
  - Changed for keyset: a keyset run without `chunk_checkpoint` used to read the whole table
    beside an interrupted checkpointed keyset run and release it on success. It is refused now.
  - An interrupted range-chunk run counts even when the export's stored row no longer points at
    it (after `rivet state reset`, or a run left by 0.31.0): another mode and a run without the
    checkpoint are refused there too. `rivet state reset-chunks` is the command that abandons it.
  - Upgrade, state written by 0.31.0 and earlier: an interrupted chunk run that nothing finished
    beside is refused without the checkpoint and resumed with it, as above. One that a later run
    of the export already finished beside (those versions allowed it) is refused for every config
    (`RIVET_STATE_CHUNK_RUN_SUPERSEDED`, exit 5) until `rivet state reset-chunks -c <config>
    --export <name>`; the next run starts a fresh pass. Both paths were run with the 0.31.0 binary
    first and this version second.
- **Fixed: an interrupted range-chunk run is resumed only by the source that opened it.** Two
  configs with one export name, one state database and different sources: when the first crashed
  after a chunk, the second resumed the first one's chunk windows over its own table (exit 0,
  1000 of 5000 rows). Each source now has its own in-progress run; state schema v34 records the
  source on `chunk_run` and `keyset_range`.
  - Upgrade: a chunk run left in progress by 0.31.0 recorded no source. It is resumed, with one
    warning, by the next run of that export name when the name has progress under no other source;
    when it has, the run is refused (`RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN`, exit 5) until
    `rivet state reset-chunks -c <config> --export <name>`, and the next run starts a fresh pass.
    Finished cursors and interrupted keyset runs carry over unchanged. Older binaries refuse a
    v34 state (`RIVET_STATE_SCHEMA_NEWER`).
- **CDC memory: the events of one transaction share its commit position.** Closing a
  transaction copied its resume position, a JSON object, into every event (about 475 to 730
  bytes each), which was the largest single item on the heap of a large transaction. The
  position is now one shared value. Measured on MySQL, one transaction: 500 000 changes
  940 MB -> 427 MB peak and 1.90 s -> 1.39 s; 20 000 changes 77 MB -> 51 MB. Peak memory still
  grows with the largest transaction. The transaction-buffer and rollover byte budgets charge a
  position once per run of events that share it, so they keep tracking real memory. Output,
  checkpoint files and the NDJSON stream are unchanged.

- **Breaking: an incremental or CDC load refuses a view or a `<table>__changes` it has no record
  of loading**, on BigQuery, Snowflake and ClickHouse. Before, only a foreign TABLE at `<table>`
  was refused: a view there was replaced by rivet's current-state view, a foreign
  `<table>__changes` was appended to, and the load exited 0. A base-and-buffer load appended its
  buffer beside a base it had never loaded, and that success made the base rivet's own for
  `rivet compact`.
  - The load now stops before any warehouse write, with exit 5 and
    `[RIVET_LOAD_TARGET_NOT_RIVETS]`, and names the object. The whole-table refusal
    (`refusing to overwrite ...`) carries the same code and exits 5; it exited 1.
  - What "no record" means: the state DB this `rivet load` opened has no load of that target.
    Tables, views and logs loaded under the same state DB are unaffected, and so is a load
    without a state DB. A load pointed at a NEW state DB is now refused where it used to
    append: a lost state DB, another host, or a container whose state DB does not outlive the
    run (refused from its second cycle). Keep the state DB between runs (a volume, or a
    PostgreSQL state), restore it, or drop or rename the view and the log and load again.
  - A state DB that is configured and cannot be read refuses the same objects, as it already
    did for a table.
  - A stop before the write exits as what stopped it. `RIVET_LOAD_ADOPTION_COLUMN_MISMATCH`
    now reaches the error line and exits 5 (it exited 1 with no code).
- **A load that stops before writing never becomes the reason the next load overwrites.** The
  stale-buffer stop of a base-and-buffer load, and a staged part that vanished between the
  ledger read and the write, were recorded `failed`; the next `rivet load` then treated a table
  it had never loaded as its own and replaced it. They are recorded `refused`. The ownership
  question is also asked before the `writing` ledger row, so a load killed while refusing, or
  one whose state DB failed its closing write, leaves no row that claims the table.
- **PostgreSQL CDC: a failed run no longer acknowledges the slot past what it wrote.** When a
  part rolled in the middle of a read window (most often through `rollover_memory_mb`) and a
  later part of the same run then failed to write, the run still advanced the slot's
  `confirmed_flush_lsn` to the last transaction it had READ. The next run exited 0 and delivered
  none of the transactions in between. The slot now moves only to the last commit whose part is
  written; the re-run delivers the rest. Runs that succeed are unchanged.
  - **Slots a failed run already advanced (0.31.0 and earlier):** the skipped transactions are
    no longer readable from the slot and upgrading does not bring them back. If a PostgreSQL CDC
    run failed while writing a part, compare that table with its source.
- **ClickHouse load: a timestamp ClickHouse cannot hold is refused before the load's first
  statement, and that refusal no longer makes the table rivet's own.** The range check ran
  inside the insert of each part, after the `<table>__rivet_swap` table was created, and the
  stop was journaled as a failed load. A failed load counts as rivet having written the table,
  so a table someone else created under that name afterwards was replaced by the next
  `rivet load`, exit 0. Every part's footer is now checked first; the stop is journaled
  `refused`, leaves no table behind, and the next load still refuses a table it has no record
  of loading. A load with an out-of-range value in a later part no longer inserts the earlier
  parts into the swap table before stopping.

- **Breaking: a run refuses to continue from progress stored for another table or collection**
  (`RIVET_STATE_CURSOR_STREAM_MISMATCH`, exit 5, nothing read or written). The stored incremental
  cursor, `keyset_incremental` high-water, MongoDB `resume` `_id` and interrupted-run anchor now
  record the relation they were read from.
  - Before (0.30.0, 0.31.0 and earlier): an export repointed at another table without
    `rivet state reset`, or two exports with one name in one state database reading different
    tables, continued from the other table's value: exit 0, `_SUCCESS`, 0 of 1000 rows.
  - The relation is the first one the query's outermost `FROM` names (`table:` or `query:`),
    quotes stripped. Changing the columns, the filter or a join keeps the cursor. `orders` and
    `public.orders` are the same relation; `a.orders` and `b.orders` are not. A query whose `FROM`
    is a subquery names none and is not checked.
  - Remedy: give each export that shares a state database its own name; if you repointed an
    export, `rivet state reset -c <config> --export <name>` starts the new table with a full pass.
    The reset discards the progress of every export of that name in the state database.
  - Upgrade: state schema v33 (one nullable column; releases before this one refuse a migrated
    state database, as with every schema bump). Progress written by an earlier release names no
    relation: the first run adopts the relation it reads, logs one `WARN` saying so, and keeps the
    cursor. It does not reset and does not refuse, so a repoint made BEFORE the upgrade is not
    detected.
  - An export whose `FROM` relation comes from a `--param` that changes between runs is now
    refused when it continues a stored cursor.
- **Security: a password written in a keyword/value connection string is no longer printed or
  stored.** A PostgreSQL libpq string (`host=… user=… password=… dbname=…`) is accepted in
  `url:`; SQL Server ADO and JDBC-property strings (`…;Password=…;`, `…;PWD=…;`,
  `sqlserver://host;user=…;password=…`) are refused, and the refusal quoted them. Either way
  the password reached stderr, `rivet doctor`, `--json-errors`, the state DB (`export_metrics`,
  `run_journal`, and the `export_state` scope key of a successful run), `plan.json` and the
  reports under `.rivet/runs`. It is now `password=***` everywhere; URL forms were already
  redacted. Which strings connect is unchanged.
  - **Behaviour change, plan/apply:** `rivet plan` from an inline keyword/value `url:` now
    masks the password in `plan.json`, and `rivet apply` refuses that plan with the same remedy
    as an inline URL: re-plan from `url_env:` or `url_file:`. Before, the plan held the password
    and `apply` connected with it.
  - **State written before the upgrade:** an incremental or keyset cursor stored under the old
    scope key (which held the password) is moved to the masked key the first time the export
    runs, plans or reads its cursor: the run continues from the stored cursor and the password
    leaves `export_state`. `export_metrics` and `run_journal` rows, run reports and `plan.json`
    files written before the upgrade are not rewritten: rotate that password, and delete the
    old `plan.json` files.
  - The scope key no longer changes when the password is rotated. Before, a rotation orphaned
    the cursor and the next incremental run started over.

- **Breaking: a `query:` whose projection renames or limits is read as a query, not as its
  table.** `query: "SELECT legacy_id AS id, name FROM customers"` with `chunk_column: id` took
  its range from the table's own `id` and filtered on the alias: exit 0, `_SUCCESS`, 0 of 1000
  rows, on every SQL engine (present in 0.31.0).
  - The range, the NULL-key probe and the row count now come from the query itself whenever a
    projection item is more than one bare column: `a AS b`, `a b`, `DISTINCT a`, `TOP 5 a`.
  - A plain column list (`SELECT id, name FROM t`, what `rivet init` writes) and `SELECT *`
    still probe the table directly.
  - Upgrading: an export of this shape that delivered nothing now delivers the query's rows.
    An aliased query whose chunk column was not renamed delivers the same rows as before; only
    its probes are wrapped. Nothing stored in the state database changes.
- **Breaking: PostgreSQL refuses a planner probe whose value it cannot read, instead of taking
  it for "no rows".** A range bound, a keyset boundary or the `keyset_incremental` ceiling of a
  type the adapter had no reader for came back as "no value". With `parallel:` and
  `keyset_incremental: true` on a `smallint` key that was "no new rows past the anchor": exit 0,
  `_SUCCESS`, 0 of 3000 rows on every run (present in 0.31.0).
  - `smallint` and `oid` are now read. `chunk_column:` on a `smallint` column, refused before
    with "returned no readable value", now exports.
  - Any other type (`real`, `numeric`, `time`, an enum, ...) stops the run with
    `postgres: cannot read a planner probe's <type> value`, naming the probe. Only SQL NULL
    means an empty table.
  - Upgrading: a parallel `keyset_incremental` export on a `smallint` or `oid` key stored no
    anchor while it delivered nothing, so its first run after the upgrade delivers the whole
    table and later runs deliver the new keys.
  - Upgrading: a parallel keyset export on a key of an unread type ran as a single worker with
    a warning (and delivered nothing with `keyset_incremental`). It now fails with the message
    above. Remove `parallel:`: the sequential keyset reads its cursor from the rows.
  - The refusal for a `numeric` or `real` `chunk_column:` under `query:` has the new text.
- **Breaking: `rivet state reset` and `rivet state reset-chunks` refuse while a checkpointed run
  of the export is alive.** Before, both were accepted (exit 0) during the run. A
  `mode: chunked` export with `chunk_checkpoint: true` then finished with exit 0, `_SUCCESS`
  and a manifest of 0 parts and 0 rows, with the parts it had written left in the destination
  in no manifest.
  - The refusal is `RIVET_STATE_RUN_IN_PROGRESS` (exit 5). It names the run (the last field of
    a run id is the process id) and removes nothing. Wait for the run, or stop its process, and
    repeat the command. A run that was killed does not hold the reset back.
  - `rivet state reset-chunks --stuck-checkpoints` leaves an export whose run is alive in
    place, prints why, and still exits 0.
  - Only a run that holds the export's run lease is protected: `chunk_checkpoint: true`, range
    or keyset. A reset during any other run (`full`, `incremental`, `cdc`) is accepted as before.
  - A checkpointed run whose `chunk_run` row is gone when it finishes now fails with
    `RIVET_STATE_CHUNK_CHECKPOINT_GONE` (exit 5) and writes no `_SUCCESS`. Run the export again.
  - State written by earlier releases needs nothing: no stored row changes shape.

- **Breaking: `rivet apply` runs a `partition_by` export as its partitions.** `rivet apply
  <config.yaml>`, with and without `--pool N`, now writes one `<col>=<value>` directory per
  partition, as `rivet run` does. Before, it exited 0 with the whole table under a directory
  literally named `{partition}`.
  - Output an earlier `apply` wrote under `{partition}` stays where it is; nothing reads or
    removes it. Delete that directory once the next `apply` has written the partitions.
  - `rivet apply <plan.json>` refuses a plan whose destination still holds the `{partition}`
    token, before writing anything. Run `rivet apply <config.yaml>` instead. `rivet plan` warns
    when it plans a `partition_by` export. A plan sealed by an earlier release is refused the
    same way.
  - A destination that names `{partition}` without `partition_by:` is refused when it runs.
    Before, it wrote into a directory literally named `{partition}`. Remove the token.
- **`destination: stdout` keeps its data under `--parallel-export-processes`.** `rivet run` and
  `rivet apply <config.yaml>` now run such a config in-process and warn that they did. Before,
  the parent dropped every byte its children wrote to stdout and exited 0 with empty output.
- **Breaking: CDC writes an UPDATE that changes the key as a delete of the old key and an insert
  of the new row** (ADR-0030, accepted), on PostgreSQL, MySQL and Oracle. SQL Server's change
  table already did this, and MongoDB's `_id` cannot change.
  - Upgrading does not retract rows already delivered by earlier releases under an old key: that key
    stays live in the destination until you remove it.
  - Before, it was one `update` under the new key. Every latest-image-per-key merge (BigQuery,
    Snowflake, ClickHouse, the documented `MERGE`) kept the old key live beside the new one,
    while row counts still reconciled.
  - The key is the export's declared `load.pk:`, otherwise the table's primary key, read from
    the source when the run starts. A catalog error there now fails the run. `pk: none` splits
    nothing. A declared key column the table does not have now fails `rivet run` at the start
    (the extract); before, only `rivet load` refused it.
  - An UPDATE is a key change only when its old image carries every key column and one
    differs. A column PostgreSQL's replica identity did not log is absent, never NULL.
  - The delete and the insert share `__pos`, and the insert's `__seq` comes after the delete's.
  - An Oracle statement that renumbers keys (`id = id + 1`) keeps every row, told apart by
    LogMiner's `ROW_ID` on a heap table without row movement. A change there with no `ROW_ID`
    is refused. On an index-organized table, or one with row movement, a renumber over rows
    whose non-key values are all equal loses a row.
  - `rivet cdc` NDJSON stdout does not split. Its `before` stays the old image as the engine
    logged it. Every PostgreSQL UPDATE line with an old image now also has `before_columns`,
    naming those cells (under `REPLICA IDENTITY FULL`, the old row minus its NULL cells).
  - An old-image cell rivet cannot decode refuses the run where the old image is written:
    the delete of a key change, and NDJSON `before`.
- **PostgreSQL CDC warns about a table whose changes carry no old image.** This covers
  `REPLICA IDENTITY NOTHING`, a dropped `REPLICA IDENTITY USING INDEX` index, no primary key,
  and a `DEFERRABLE` primary key. On such a table
  a DELETE retracts nothing downstream, and a key change leaves the old key live. The warning
  names the table schema-qualified, with its remedy. The existing key-only-delete warning now
  names what each table's DELETE carries (its primary key, or its replica identity index's
  columns), instead of saying "the primary key" for every non-FULL table.
- **CDC data-loss messages name a re-baseline you can follow.** The PostgreSQL slot-created
  warning and the refusals and warnings for a lost or unusable CDC position (dropped slot,
  purged binlog, change table past retention, deleted archive logs, a foreign or invalid
  checkpoint, TRUNCATE, DROP, an undecodable change) told the operator to
  `re-snapshot (mode: full)`. From the state that printed it, that is refused: a `cdc:`
  block is only valid with `mode: cdc`, and a batch export cannot write into the stream's
  destination. Every such message, and the matching `rivet doctor` hints, now ends with one
  text: delete the checkpoint, move every file out of the export's destination (its old parts
  still hold rows the source no longer has), delete the export's `cdc_snapshot` rows, give it
  `cdc.initial: snapshot` if it has none, truncate `<table>__changes` before the next load,
  and re-run; that run anchors first and re-reads every table after. The actions of
  `RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT`, `_CHECKPOINT_INVALID`, `_LOG_GAP`, `_TRUNCATED`,
  `_UNDECODABLE` and `_CELL_UNSUPPORTED` say the same; the codes are unchanged. An alert that
  matches on the old wording (`re-snapshot`, `mode: full`) needs updating.
- **Behaviour change: an export that continues past its last key loads by append.** Two
  kinds of export hold only the keys past the previous run: a MongoDB `mode: full` export
  with `source.mongo.page_size` and `source.mongo.resume: true`, and a `mode: chunked` export
  with `keyset_incremental: true`. `rivet load` treated their runs as whole-table runs and
  overwrote the warehouse table with each run's new keys. Measured on ClickHouse, a collection
  of 2,500 documents loaded as 500. MongoDB resume exports now load like `mode: incremental`,
  as `keyset_incremental` ones do since 0.31.0: they append
  to `<table>__changes` behind a view that keeps one row per key. **Upgrading:** a table that
  rivet 0.31 or older loaded this way (0.30 or older for `keyset_incremental`, whose append
  load shipped in 0.31.0) already lacks its earlier rows, and the first load after
  the upgrade does not bring them back. That load warns ``` `<table>` was last loaded as a
  whole-table overwrite, and export `<export>` now loads by append ``` and names the remedy:
  `rivet state reset -c <config> --export <export>`, then `rivet run` and `rivet load`. The
  next run re-reads the whole source and the view then holds every row. The release gate's
  `upgrade[<engine>/resume-load]` leg runs this upgrade and remedy from the previous release
  into BigQuery for MongoDB, PostgreSQL, MySQL, SQL Server and Oracle. An append load needs a
  key, so such an export with `load.pk: none` is now refused, naming that setting. Limits:
  these exports assume an append-only source; after such a re-read, the view may serve either
  copy of a row that changed since its earlier load (measured: the stale copy once). A source
  whose rows change belongs on `mode: incremental` or `mode: cdc`. `load.layout: base_buffer`
  does not work for them yet: no run lands the base, so `rivet compact` refuses.

## 0.31.0 — 2026-10-04

- **A resumed chunked run with no tasks is no longer an empty success.** A checkpointed chunked
  run wrote its run row and its task rows in two writes. When the task write failed, the run row
  stayed behind with no tasks; the next plain run resumed it, found nothing to do, exited 0 and
  delivered 0 of 150 rows (measured). The run row and its tasks are now written in one
  transaction, so a run opens with its tasks or not at all.

- **A `keyset_incremental` export loads as an append, not an overwrite.** Each run of such an
  export delivers only the keys past its anchor, but `rivet load` treated it as a full load and
  replaced the warehouse table with the newest delta. Measured on a PostgreSQL source (ids
  1..100, then 101..120, then no change): BigQuery and ClickHouse held 100, then 20, then 20
  rows. It now loads as an incremental load ordered by `chunk_by_key`. A table that an earlier
  release already overwrote is not repaired by the upgrade; it holds only the last delta until
  the source is re-read in full.

- **CDC refuses a value its column type cannot hold instead of writing NULL.** The CDC sink
  appended NULL when a change event's value did not fit its column (integers, Boolean, floats,
  dates, timestamps, times, binary). Only a source NULL is NULL now; any other mismatch fails the
  flush and names the column.

- **The PostgreSQL batch reader refuses an undecodable cell instead of panicking or writing
  NULL.** A text or enum cell that is not valid UTF-8 fails with
  `RIVET_SOURCE_VALUE_UNREPRESENTABLE` naming the column (text used to panic, enum wrote NULL).
  Integer overrides decode at the wire width and widen exactly; a narrowing value that does not
  fit is refused by name.

- **Oracle CDC re-mines when the redo log set changes under LogMiner.** A log switch that reused
  or archived an online redo file LogMiner had registered failed the run with ORA-01368 behind a
  permissions hint, and a sequence archived between two catalog reads could be refused as lost.
  The run now re-plans the logs and restarts mining after the last queued commit group, five
  times with a doubling backoff, before failing with a message that names the cause.

- **Oracle CDC no longer pins its low-water mark at SCN 0.** A transaction with a slot but no
  start SCN yet shows `START_SCN = 0`; the anchor took it as the minimum, and the next run
  planned redo from SCN 0 and refused with a false "changes LOST".

- **CDC refuses an unmet prerequisite before the anchor and the snapshot write.** Under
  `initial: snapshot` the first run pinned its anchor and wrote the snapshot part, manifest and
  marker before the engine's refusals ran, so a source that cannot be captured was refused only
  after a part and a checkpoint were on disk. The refusals now run first (MySQL: row metadata,
  binlog compression, replica re-log, routing; Oracle: container, table vetting, supplemental
  logging; PostgreSQL: routing).

- **The PostgreSQL missing-slot refusal names the evidence it found.** When the replication slot
  is gone but an earlier run left a checkpoint, a completed snapshot, or both, the refusal now
  says which, and gives the recovery steps for that case.

- **`rivet init --mode cdc` scaffolds a config that runs.** SQL Server, MongoDB, a single table
  and a non-`public` PostgreSQL schema got a stream with no baseline under a base-and-buffer load
  block, so the first `rivet compact` refused; Oracle got a `load:` block every command refuses.
  Every CDC scaffold now takes a baseline, and none carries a load block the loader refuses.

- **ClickHouse loads accept `partition:`.** `partition: { column, granularity }` maps to
  `PARTITION BY` on the full-load table and both change logs. A part ClickHouse pulls is
  footer-checked for the DateTime64 range before insert (it used to be stored clamped),
  statements that are safe to repeat are retried up to five times, and `load.ca_file` sets the
  CA bundle.

- **Oracle batch: override decoders, case refusal at `check`, non-Unicode national charsets.**
  Row decoders for int2, date, timestamp_ns, uuid, float8 and text overrides; `rivet check`
  refuses a wrong-case `columns:` key as the run does; NVARCHAR2, NCHAR and NCLOB round-trip
  byte-exact on a WE8ISO8859P1 database.

- **The CDC sink builds exactly the planned column type.** A column the CDC builder cannot build
  is planned as server text and labelled so in the Parquet metadata; a `Date32` column refuses a
  time of day; integer and float overrides accept decimal text through one parser.

- **New: `rivet state vacuum`.** It shrinks a SQLite state database (VACUUM plus a truncating
  checkpoint) and prints the size before and after; on a PostgreSQL state it does nothing.
  Measured on a pilot state copy: 46.8 MB to 18.8 MB, with 32 concurrent runs on the same file
  and no failed run.

- **State schema v32.** A run's load spec is stored once per distinct version instead of once
  per run (a pilot state held 9,029 run rows for 154 distinct specs). The migration runs on the
  first command; binaries older than this release refuse a v32 state, so upgrade every host
  that shares a state together. The PostgreSQL migration replays safely over a partly migrated
  schema, and the PostgreSQL state reads every integer width (a resumed parallel keyset run
  could panic on an INT4).

- **Dependencies.** `mysql` 28.0.3 (28.0.0 was yanked), `mongodb` 3.9.1 (a change-stream loop
  and two CVEs), `tiberius` 0.13 (SQL Server `sql_variant` and CLR types read as text).
  `cargo audit` is clean.

- **MySQL CDC `compact` reads the base only in its MERGE.** `rivet compact` merges only the
  partitions its changes name. To catch a row whose partition value changed, it used to look
  every updated key up in the base on every cycle; a pilot paid 2 x 2.2 GiB per large table
  per cycle for that, mostly for keys inserted and updated in the same cycle, and no row
  there ever moved. Now the partitions come from the buffer alone. An UPDATE that moves a row
  between two partitions of a base-and-buffer table is written by `rivet run` as a delete of
  the old row and an insert of the new one, with a warning naming both values: the delete
  carries the old partition into the buffer, so the MERGE reads it and the base keeps one row,
  in its new partition. A change to or from NULL is written as an update, as before.
- **Breaking: MySQL CDC refuses an UPDATE without the row's previous value on a partitioned
  base-and-buffer table.** Without it (`binlog_row_image` not FULL) the old partition is
  unknown, so the run fails with `RIVET_SOURCE_CDC_PREREQUISITE` naming
  `SET PERSIST binlog_row_image = FULL;`, before any part is written. Other engines, and the
  change-log layout, are unchanged.

- **`rivet compact` no longer fails on a table that was never loaded.** A source table that was
  empty from the start loads nothing, so it has neither a base nor a `__changes` buffer in the
  warehouse; `compact` still ran `ALTER TABLE` on the base before looking for the buffer, and
  BigQuery answered `Not found: Table` on every cycle, failing the cycle's exit status for the
  other tables too (five of 153 tables in a pilot run). The buffer is now checked first, and such a
  table is the `COMPACT SKIP` it always should have been.

- **A full load of an emptied source empties the warehouse table again.** Since the change below,
  a `mode: full` run that exported 0 rows was consumed as "up to date" and the warehouse kept rows
  that no longer exist in the source. That run now reaches the full load's replace, which leaves
  the table empty (BigQuery, ClickHouse; Snowflake refuses loudly, as before). Empty incremental and
  CDC runs are still consumed as a 0-row success.

- **`rivet load` consumes the extraction runs that produced no files.** An idle CDC cycle (no
  changes) writes a manifest with no parts; the load skipped it but never recorded it, so every
  later load re-read every such manifest again: a pilot with 110 idle tables read ~50 manifests per
  table per cycle, one more each cycle. Such runs are now recorded as a 0-row success, and the
  next load reads only the runs since. Measured on the stand over three idle cycles: 1, 2, 3
  manifests re-read before; 1, 1, 1 after.

- **Breaking: MySQL CDC refuses `binlog_row_metadata = MINIMAL`.** It used to warn and map binlog
  values by position, so a column reorder or `ALTER` delivered them under the wrong names (source
  `(1, b='BBB', a='AAA')` arrived as `b='AAA', a='BBB'`). A server that is not at FULL, or that
  predates the variable (MySQL before 8.0.1), now fails the run at open with
  `RIVET_SOURCE_CDC_PREREQUISITE`, before a first run pins its anchor. The message names
  `SET PERSIST binlog_row_metadata = FULL;`. A rows event written under MINIMAL is refused when read,
  even after the server is switched to FULL, with `RIVET_SOURCE_CDC_UNDECODABLE` naming the table
  and the binlog position. No part is written and the checkpoint does not move. Recovery: delete the
  checkpoint so the next run anchors afresh first, then re-snapshot. `rivet doctor` fails the "CDC
  binlog server config" check for the same settings. The CDC sink no longer maps any nameless image
  by position.

- **`rivet run` applies the type policy before it reads data.** A column whose mapping is `lossy`
  or `unsupported` used to be reported only by `rivet check --type-report`, and the run wrote it
  without a word. Batch and CDC runs, including `rivet cdc --output`, now log one warning per
  such column before the first row is read. The warning has the wording `check` prints. The new
  `rivet run --strict` refuses the run instead, before any part or checkpoint is written, and
  names every such column with `RIVET_TYPE_UNSAFE_MAPPING` (exit 1). `rivet check --type-report
  --strict` now refuses with the same code, so `check` and `run` agree on the verdict.

## 0.30.0 — 2026-09-29

- **Breaking: a source URL whose scheme names another engine is refused.** `source.type` is the
  engine rivet anchors and types the stream as, and the URL's scheme was never compared with it:
  `type: mysql` with a `postgresql://` URL got as far as the driver. Config load now refuses the
  pair with `RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH` (exit 1). A scheme rivet does not know
  (`jdbc:…`) is still left to the driver.
- **Breaking: a `cursor_column` or `columns:` key that matches a result column only when case is
  ignored is refused.** MySQL and SQL Server (case-insensitive collations) run
  `cursor_column: updatedat` against a column the result set names `updatedAt`. rivet matched the
  name exactly, found nothing, recorded no cursor, and every run re-exported the whole table
  with exit 0. A `columns:` override spelled that way was skipped just as silently. Both are now
  refused when the schema arrives, naming the exact spelling (`RIVET_CONFIG_CURSOR_COLUMN_CASE`,
  `RIVET_CONFIG_COLUMN_OVERRIDE_CASE`, exit 1). This applies on every engine. A `columns:` key that
  names no column in any case still passes, because multi-table override maps rely on that.
- **Breaking: a MySQL keyset key under a `uuid` column override is refused.** The override reads
  `BINARY(16)` as a 16-byte UUID, but the page cursor was rendered as hyphenated hex text, which
  MySQL compares against the raw bytes. Pages skipped and repeated rows while the run reported
  success. An explicit or auto-selected keyset key with that override now fails at plan time with
  `RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE` (exit 1). PostgreSQL casts the literal to `uuid` and is
  unaffected.
- **Breaking: a `columns:` override whose type the column's value cannot be read as is refused,
  not written as NULL.** On PostgreSQL and SQL Server, a `decimal(p,s)` override on an integer
  column produced a column that was entirely NULL, and on SQL Server a `uuid` override on
  `nvarchar(36)` did the same. The exit was 0 and both value checksums agreed on the NULL. Integers
  under a `decimal` override are now scaled exactly, and SQL Server `uuid` text is parsed. Any
  other mismatch fails naming the column (`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH`, exit 1). On
  MySQL, a `uuid` override now refuses a value it cannot parse instead of nulling it.
- **Breaking: a PostgreSQL URL with a remote `host=` or `hostaddr=` query parameter needs TLS.** The
  plaintext gate looked only at the URL's authority, while the driver also dials the query's
  `hostaddr=` (in preference to the authority) and `host=`. So
  `postgresql://u:p@localhost/db?hostaddr=203.0.113.5` passed as loopback and sent credentials and
  rows to the remote address in cleartext. Every `host=`/`hostaddr=` value must now be loopback
  or a unix-socket path, or the connection needs a `tls:` block.
- **Breaking: MySQL `TIME` outside 00:00–24:00 is refused, not written as garbage.** A table
  holding durations that exported with exit 0 before now fails every run. A MySQL `TIME` is a
  duration of up to ±838:59:59, and a Parquet `TIME` holds one day. `838:59:59` read back as
  `'1$:59:59'`, a negative value made the file unreadable, and unparseable text became NULL, all
  with exit 0. Such a value now fails with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5), naming a
  cast that keeps it (`TIME_TO_SEC(col)`, `CAST(col AS CHAR)`).

- **Oracle Database as a batch source (preview).** `source.type: oracle` with an
  `oracle://user:password@host:1521/SERVICE` URL runs `full`, `incremental`, range- and
  keyset-`chunked` (also `parallel > 1`), `time_window` and `partition_by` exports. It uses
  Oracle's pure-Rust thin driver, so no Oracle client install is needed. `rivet init` scaffolds
  from the schema's catalog and never picks a key or cursor that the planner or the run would
  refuse. rivet pins its session to UTC with ISO NLS formats and `NLS_SORT = NLS_COMP = BINARY`.
  A `TIMESTAMP(7..9)` column is read at microseconds and refused as an incremental cursor
  (`RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND`). Known limits (`docs/reference/oracle.md`): the
  driver is a pinned beta behind the default-on `oracle` cargo feature; TLS verifies only against
  the public CA bundle built into the driver (no `tls.ca_file`, no wallet); only 23ai/26ai Free
  are tested.

- **SQL Server keyset and range exports no longer skip or repeat rows under a non-default
  collation or date format.** A keyset page bound was sent as `N'…'`, which a `varchar` key under
  a SQL collation compares by different rules than its own `ORDER BY`: 67 of 180 keys lost. A
  timestamp range bound in `YYYY-MM-DD HH:MM:SS` form is read day-first under a British login
  (`DATEFORMAT dmy`), and a window exported 39 rows for 24. An ASCII bound is now a plain `'…'`
  literal and timestamps are sent in the `T` form, which does not depend on `DATEFORMAT`.
- **Timestamp bounds keep their fraction and offset on PostgreSQL and SQL Server.** The probe that
  reads a range or keyset bound dropped the fraction on both engines, and the `+00` offset of a
  PostgreSQL `timestamptz`. Under a session in another zone the bound then named a different
  instant (measured on PostgreSQL in Asia/Tokyo: 999 of 1000 rows, then 1914 rows for 1499 ids).
  A SQL Server `DATETIME` bound was cut instead of rounded to its 1/300 s tick, and the newest row
  stayed behind (199 of 200).
- **Every PostgreSQL connection rivet opens runs in UTC with ISO formats.** Only the export
  transaction was pinned (`SET LOCAL TimeZone = 'UTC'`). The sampler, the bound probes, `check`
  and `init` ran in the role's zone and `DateStyle`, so one run used two zones (the cause of the
  Tokyo loss above). Each connection now sets `TimeZone`, `DateStyle`, `IntervalStyle` and
  `bytea_output` at connect, except behind a transaction-mode pooler, where a session `SET` would
  leak to other clients. Stored values do not move. Calendar arithmetic in your own `query:`
  (`current_date`, `ts::date` on a `timestamptz`) now counts UTC days everywhere, as it already
  did inside the export.
- **A keyset crash anchor is resumed only by the runner shape that wrote it.** After a crash,
  changing `parallel:` made the other runner continue the anchor: 1501 of 2000 rows
  (sequential → parallel), or 2600 for 2000 (parallel → sequential). A plain keyset run now
  warns and starts a fresh pass. A `keyset_incremental` run switched to `parallel:` after a
  sequential crash is refused instead, because the sequential cursor had already moved past
  pages no manifest names (`RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED`, exit 5). Re-run
  once with `parallel: 1`.
- **`--split` units no longer reuse a stale checkpoint.** A fresh `--split` re-run re-sampled its
  windows but kept each unit's keyset anchor and crashed chunk run, so units resumed against moved
  windows: 525000 rows over 450000 ids, or a plan-fingerprint refusal on every run. A unit that
  runs over a new window now drops both. `rivet state reset-chunks` (and `--stuck-checkpoints`)
  now also accept the `<export>#<n>` and `<parent>__<value>` names that the chunk refusals print
  for split units and `partition_by` children.
- **A chunked resume re-exports a chunk whose part it cannot find.** Resuming into a prefix that
  held a foreign or stale manifest declared every recorded part without looking, so a part deleted
  between attempts was named in a `Success` manifest. A chunk whose part record was never written
  was skipped as completed and left out. Every resume now checks the destination and re-exports
  what it cannot account for.
- **A chunk that fails and is retried within one run is counted once.** Its failed attempt's
  parts stayed in the `Success` manifest beside the retry's, so the chunk's leading rows appeared
  twice and `total_rows` counted them twice. Those parts are now pruned before the manifest is
  written. In the parallel checkpoint runner, a chunk that failed and then completed on retry
  still failed the run; now the chunk ledger alone decides. When chunks remain unfinished, the
  error names each one's last error.
- **A MySQL `FLOAT` keyset key or cursor no longer re-reads its boundary row.** The saved value
  was the shortest `f32` text (`0.1`), which MySQL compares as a `DOUBLE` below the row's own
  `0.10000000149011612`, so every page boundary and every incremental run re-read the last row.
  The exact widened value is saved now.
- **A `?` or `#` in a URL password no longer merges different servers into one cursor scope.** The
  state key cut the URL's query before removing the credentials, so
  `postgresql://app:k?9@h1/a` and `…@h2/b` both keyed as `postgres://app:k`. The two shared one
  incremental cursor and crash anchor, and a prefix of the password was stored in the state DB.
  Keys of well-formed URLs are unchanged, so no existing cursor moves. The same password shapes,
  and a `?password=` query parameter, are now redacted from `plan.json` too.
- **PostgreSQL CDC decodes `DOMAIN` columns instead of writing NULL.** `test_decoding` labels a
  domain cell with the domain's name, so every integer, date or boolean domain column was NULL in
  the change log. The reader now resolves each domain to its base type at open (nested domains
  included).
- **PostgreSQL CDC refuses a value it cannot decode instead of writing NULL.** A BC date, a
  `time '24:00:00'` or an unparseable value in `test_decoding` output became NULL with exit 0.
  It is now refused, like `infinity` already was. The reader also pins `TimeZone = 'UTC'`. Under a
  named server zone, an instant before that zone adopted a whole-minute offset rendered with a
  seconds offset (`+00:53:28`). That was refused on every later run as bad source data.
- **SQL Server CDC refuses a captured value it has no decoder for.** An `xml` or `sql_variant`
  cell (and any other type without a decoder) was written as NULL with exit 0. It now fails with
  `RIVET_SOURCE_CDC_CELL_UNSUPPORTED` (exit 5). To go on, leave the column out of the capture
  instance.
- **A DROP and ADD COLUMN of the same arity no longer fills the new column with a neighbour's
  value.** On PostgreSQL and SQL Server CDC, a missing column was read by position whenever the
  change image had as many columns as the schema. After `DROP a` + `ADD c`, older images put
  `b`'s value into `c`. They now leave `c` NULL. The CDC reference no longer claims that a column
  added while a run is open is captured: that run's values for it are dropped and acknowledged,
  so re-snapshot the table to recover them.
- **MySQL CDC writes `YEAR 0000` as 0, not 1900**, as the batch path does. The binlog decoder
  adds 1900 to the stored byte, and 1900 is never a legal `YEAR`.
- **SQL Server CDC advances a quiet table's checkpoint.** A table with no changes kept its
  checkpoint at its last captured LSN. Once the cleanup job moved the retention floor past that
  LSN, the next run failed with a log-gap refusal and asked for a re-snapshot, although nothing
  had been lost. After a clean drain, the checkpoint now moves to the bound read at the start of
  the run.
- **The SQL Server CDC anchor is written in lowercase hex, like every change event's LSN.** The
  BigQuery and Snowflake dedup views order `__pos.lsn` as a case-sensitive string, so after a
  re-baseline an older event could outrank the new anchor and the view served the stale row.
  Anchors already written to a warehouse stay uppercase.
- **MySQL CDC fails the resume when it cannot run its `GTID_SUBSET` check.** A failed query read
  as "contained" with no warning, which switched off the one identity check that catches a
  `RESET MASTER` on the same server. The query error now fails the resume. A checkpoint with a
  GTID set that gets no containment answer resumes with a warning.
- **PostgreSQL `time '24:00:00'` and a `timestamp` `infinity` are refused in batch exports.**
  `24:00:00` wrapped to `00:00:00` with exit 0, and both checksum sides agreed. A
  `'infinity'::timestamp` (without time zone) panicked the process (exit 101, no summary). Both
  now fail with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5), naming the column.
- **A SQL Server `sql_variant` column is refused instead of crashing the export.** The driver
  cannot parse the type and panicked (exit 101; a release build aborts) on every export or type
  probe that touched it. rivet now asks the server for the result's column types first and
  refuses with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, naming a cast. If that probe is unavailable,
  the export runs as before.
- **A `rivet load` of CDC base+buffer writes only the newest unloaded baseline.** If two
  baseline generations were waiting (a snapshot re-run after a crash, or a re-baseline before any
  load), both were written into the base: every key twice, with a count gate that grew to match.
  The older generation is now recorded as superseded and not read.
- **`rivet load` no longer disowns its own table after a skip or refusal under the same run id.**
  An up-to-date skip or a pre-write refusal overwrote the ledger row that proved the table was
  rivet's, and the next load refused it as foreign ("drop or rename it"). A load whose source
  identity cannot be read from the ledger now refuses before writing. It used to skip the check
  that stops one source from replacing another's rows.
- **A load pinned to an older run's columns no longer refuses the newer runs it listed.** The pin
  loads spec-less newer runs with the older run's columns, but it recorded the older run's finish
  time, so those same runs were refused as late on every retry.
- **A partition column whose name contains `|` keeps its partition budget.** The footer note split
  on every `|`, so `rivet load` could not parse it and fell back to the row count. It could then
  refuse a part the writer had kept within budget. Notes written before the fix still parse.
- **An incremental load after an idle run no longer fails.** A run that exported nothing after
  the first pass made the next `rivet load` fail with `no Parquet URIs to append`.
- **Duplicates found before `unique_max_entries` is reached fail the run.** Once a unique column
  hit its cap, only the capped warning was emitted: ids `[1,1,2,3,4]` at cap 3 exited 0 with one
  duplicate already proven. It now fails as "at least N duplicate values".
- **`rivet validate --depth full` no longer reports corruption on healthy exports with NULL
  keys.** On re-read, Parquet can leave stale values in leading NULL slots, and the keyed
  checksum hashed them. MySQL and SQL Server incremental exports whose nullable cursor sorts NULLs
  first failed validation. Existing manifests stay valid.

- **A run opens far fewer source connections.** Each probe (forensics, both harm snapshots,
  reconcile, the chunk planner and, on CDC, the schema resolver and row-image checks) opened its
  own connection. It now shares one metadata connection per run. When that connection has dropped
  during a long run, it is reopened once. Measured per run through a counting proxy against
  0.29.0: PostgreSQL full 6 → 2, chunked 7 → 3, keyset 7 → 2; MySQL and SQL Server full 4 → 2,
  chunked 5 → 3, keyset 5 → 2. For a bounded CDC run, measured with the server's own counters:
  PostgreSQL 10 → 2, MySQL 12 → 2, SQL Server 6 → 2. Each new PostgreSQL backend warms its
  catalog cache, so fewer connections also means fewer catalog reads on the source.

- **SQL Server chunked and keyset exports work for a `db_datareader` login.** The row estimate
  read `sys.dm_db_partition_stats`, which needs `VIEW DATABASE STATE`, so every chunked or keyset
  export by such a login failed. It now reads `sys.partitions`.
- **A multi-export run exits with the most serious failure's class.** Ranking is now integrity >
  internal > refusal > schema drift > retryable > usage. A refusal (5) or internal error (6) used
  to lose to a retryable failure, so a scheduler retried a protective stop. A combined failure
  took its exit class from the text of every other export's error: a permanent failure beside
  one mentioning "timeout" exited 2. A child that panicked (exit 101) was passed through as 101;
  it now counts as internal (6). A typed stop (integrity, drift, refusal) is never retried because
  its message contains a transient-sounding word.
- **MongoDB `partition_by` is refused when the config is read.** `rivet check` passed it, and
  `rivet run` panicked while expanding partitions, taking every other export in the invocation
  with it. Now `RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED`.
- **`rivet check` grades a BigQuery `decimal` with more than 38 integer digits as Fail.**
  `BIGNUMERIC` holds at most 38 integer digits, so `decimal(50,0)`, MySQL `DECIMAL(65,0)` and
  PostgreSQL `numeric(76,0)` were reported OK, and the load then failed at BigQuery after the
  extract had run.
- **Discovery reads the keys and indexes that really exist.** On SQL Server, a UNIQUE index over
  `(tenant_id NOT NULL, ext_ref NULL)` was taken for a single-column key on `tenant_id`, so
  keyset paging skipped rows at page boundaries with status success. A composite primary key
  gave an arbitrary one of its columns as the range `chunk_column`. `rivet init` on PostgreSQL
  counted a column as indexed when it sat in any position of any index. Only a column that leads
  a valid, complete btree counts now. Preflight no longer applies whole-table statistics to a
  partition-extended, `APPLY`, flashback or dblink read.
- **`rivet init` gives CDC tables whose names collide distinct slots and checkpoints.** Names that
  reduce to the same identifier (`order-items` and `order_items`, `Orders` and `orders`,
  non-Latin names) got one checkpoint and one slot, and init's own config was refused with
  `RIVET_CONFIG_CDC_RESOURCE_CONFLICT`. Only colliding names get a hash suffix, so names that
  already worked keep their checkpoint and slot.
- **Recovery advice that failed when followed has been corrected.** The chunked recovery block no
  longer chains `reset-chunks && run --resume`, which always failed. The rerun warning no longer
  sends a completed (`_SUCCESS`) prefix to `--resume`, which refuses it. The resume command in the
  run report names the failed export and appears only for a checkpointed strategy. The
  cursor-owner hint carries the required `-c <config>`. The PostgreSQL slot-missing refusal lists
  every done-signal to clear, not only the checkpoint. The invalid-checkpoint refusals say to
  re-anchor first, then re-snapshot. The `partition_by` + `load:` refusal names only remedies
  that work, and the load-adoption refusal says `ALTER TABLE … ADD COLUMN` instead of renaming
  the table aside, which dropped its rows from the view. `--force` without `--resume` is described
  truthfully.
- **The plaintext-state warning checks the host.** It stayed silent for a remote PostgreSQL state
  whose password or database name contained `localhost`.
- **`rivet doctor` and `rivet check --type-report` honour the `mongo:` block**, and the MCP
  server's MySQL tools accept a URL with `sslmode=` again.
- **Documentation: the exit-code table in `docs/reference/cli.md` lists 5 (refusal) and 6
  (internal).** The README's CDC quickstart says which sources get a first-run baseline, and the
  CDC reference describes the per-transaction caps and opt-in spilling. The `partition_by`
  reference lists every combination that config load refuses.

- **`rivet compact` reads the base only for keys whose day moved, not for every key.** To find a
  key's OLD partition the day probe semi-joined the whole base on every compaction — a full read of
  its key and partition columns, 44% of one pilot's BigQuery bill (18.9 GiB per run on its largest
  table). The days now come from the buffer first; the base is read only for updated, deleted or
  NULL-op (incremental) keys whose row those days do not contain, through the key column
  (`IN UNNEST`) or, past a script variable's size, the old semi-join. Inserted keys are not looked
  up. Measured on a 50M-row base: 763 MiB → 46 MiB with no moved key, 102 MiB with one; the day
  set is identical.

- **A count mismatch on an incremental or CDC load exits 3 (integrity), like a full load.** The
  append and base+buffer gates raised an uncoded error, so the exit class fell to the transient-
  error text match: exit 1 in general, and exit **2 (retry)** when the table name contained a
  network word such as `dns` — a scheduler retried a data-integrity failure. Every load-integrity
  gate now carries `RIVET_LOAD_COUNT_MISMATCH`, and an incremental base+buffer load no longer
  labels its failure "CDC".
- **MySQL CDC writes a zero `TIMESTAMP` (`0000-00-00 00:00:00`) as NULL, not `1970-01-01`.** The
  binlog carries a zero TIMESTAMP as epoch 0, and the CDC decoder turned it into the epoch instant,
  while the batch path (and so every snapshot) wrote NULL: the same source value landed two ways in
  one table, and a row that CDC touched after its snapshot silently changed from NULL to 1970. No
  real TIMESTAMP can be 0 — MySQL's range starts at `1970-01-01 00:00:01` UTC — so 0 is the zero
  date and is now NULL on both paths. Found on a pilot comparing rivet with a cursor pipeline.
  Rows already loaded keep the epoch until they change again or the table is re-snapshotted.

- **A load whose state ledger dies before it can mark a table as being written no longer writes it.**
  The `writing` marker that keeps a table rivet's own across a crash was written best-effort: when
  the ledger connection dropped first, the load wrote the table anyway and reported `LOAD OK`, and
  the next load refused that table as foreign for ever. The marker is now required — without it the
  load fails before the warehouse write, and the next load finishes the job.
- **`rivet init` on Oracle keysets a table whose only key is a UNIQUE NOT NULL column.** It looked
  only for a primary key, so such a table (a common shape) fell to a full scan while the same table
  on MySQL — which reports that key as `PRI` — was keysetted. A single-column UNIQUE key on a NOT
  NULL column now stands in when there is no primary key, and is recorded as the load key.
- **A Postgres state behind pgBouncer (transaction mode) keeps one run of an export at a
  time (state v31).** The run lease of a checkpointed export and the per-table lease of
  `rivet load` were session advisory locks. Behind a transaction-mode pooler two rivets
  could be handed the same server connection and both take the lock: two runs of one
  export ran together (measured: both exit 0). The lease is now a `state_lease` row taken in
  one statement, renewed by a heartbeat and expired by the state server's clock. A holder
  that died on the same host is taken over at once; one that died on another host blocks
  the next run until its lease expires (`RIVET_STATE_LEASE_TTL_S`, default 30 s). A SQLite
  state is unchanged. The previous release cannot open a v31 state DB.
- **Oracle CDC (preview), through LogMiner.** `mode: cdc` on an Oracle source now mines the
  redo logs from `CDB$ROOT` for the configured tables of one pluggable database
  (ADR-0037), with no GoldenGate licence. A run drains to the SCN current at its start and
  resumes from a checkpoint of two SCNs, so a transaction open across two runs arrives whole.
  The checkpoint records the database, its incarnation and the PDB, and a run refuses one
  from elsewhere. A checkpoint that needs a deleted archive is refused as a loss. Each captured
  table needs `ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`; a table without it, or with a type
  the preview does not capture (LOBs among them), is refused by name. A `TRUNCATE` of a captured table or partition is refused once the
  changes before it are delivered (`RIVET_SOURCE_CDC_TRUNCATED`, exit 5), and every re-run
  stops there until you re-anchor and re-snapshot. Continuous capture (`until_current: false`,
  `rivet cdc --stream`) is refused (`RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED`), and an Oracle
  CDC export under a `load:` block is refused when the config is read.
- **On a shared Postgres state, the state server stamps when a run started.** Runs were
  ranked by the writer's own clock, so a run that crashed on a host whose clock ran ahead
  outranked the run that replaced it, and `rivet load --gc-orphans` kept treating the prefix
  as still being written until that clock caught up (cleanup deferred, nothing lost). The
  start is now `clock_timestamp()` on the state server; a SQLite state keeps the local
  clock, which is the only one it has.
- **A timestamp ClickHouse cannot hold is refused, not clamped.** ClickHouse `DateTime64` holds
  1900-01-01 to 2299-12-31, and reading Parquet it clamps anything past that to the nearest end
  with no error (measured on 24.8: 9999-12-31 stored as 2299-12-31 23:00; the
  `date_time_overflow_behavior` setting does not reach the Parquet reader). `rivet load` now reads
  each part's footer statistics and refuses a part holding such a value before inserting anything
  (`RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE`), or a timestamp column the footer cannot bound (no
  min/max statistics); an all-NULL row group no longer hides a value past the range in another. A load pulled through a named collection is not
  inspected yet; the type report says so.
- **A MongoDB CDC export under a ClickHouse `load:` is refused when the config is read.** It was
  refused only by `rivet load`, after `rivet run` had extracted the whole stream.
- **The type report no longer claims a bare `Decimal` for a negative-scale decimal on ClickHouse**
  (ClickHouse reads a bare `Decimal` as `Decimal(10, 0)`): it is declared `Decimal(p+|s|, 0)`,
  which holds the whole numbers exactly, and refused past precision 76.
- **Two configs sharing a Postgres state DB no longer read each other's incremental cursor
  (state v30).** The cursor and the keyset crash anchor were keyed by the export name alone.
  Two configs with the same export name on one state DB — one template rolled out per
  database — shared one row. The second config continued from the first one's cursor and
  exported nothing, exit 0 (measured: 0 of 100 rows). Both are now keyed by the SOURCE too
  (engine, host, port and database — never credentials), so a destination that changes
  between runs, a `{date}` path for one, keeps its cursor. A cursor written before v30 is
  continued by the first run of that export and by no other config. The previous release
  cannot open a v30 state DB; it says so and writes nothing.
- **Breaking: two new exit codes, and failures carry a registered code.** A protective stop,
  where rivet refuses so as not to lose, duplicate or overwrite data, now exits **5**. A
  broken invariant, which is a bug, exits **6**. Codes 1–4 keep their meanings. Every coded
  failure names a stable `RIVET_<FAMILY>_<NAME>` code with a kind (usage, environment,
  refusal, integrity, internal) and one line saying what to do. The code appears in
  `--json-errors` as `code` and as a `[CODE]` prefix. The full list is
  `docs/reference/errors.md`, generated from the registry (`rivet schema errors`). The first
  codes are a newer state DB, a foreign cursor, an Oracle cursor finer than a microsecond, a
  load count mismatch, a table the change log cannot adopt, and the internal spill and
  value-converter failures. The rest move over a
  batch at a time; an offline ratchet keeps the uncoded ones from growing. A scheduler that
  treated every non-zero exit as "fix the config" should now treat 5 as "a human decides"
  and 6 as "report it".
- **The release gate now grades what rivet costs the source database.** It compared wall time
  and memory with the previous release, never the load on the source. A new stage exports the
  same table with both binaries on every engine and fails if rows scanned or temp spills grow
  past the previous release. Harm now also records PostgreSQL logical-decoding spill and decoded
  bytes and SQL Server logical reads and tempdb work tables. A live test proves on every engine
  that a CDC drain reads the change log and not the table.
- **`max_file_size` holds on parquet exports again (#307).** Parquet writes bytes only when
  a row group closes, and a `rivet init` config sizes row groups automatically (~128 MB), so a
  256 KB cap produced one 1.1 MB part with no warning. Row groups are now capped at a quarter
  of `max_file_size` and a batch is written a group at a time, so parts rotate within about a
  quarter of the cap. `parquet.row_group_rows` under the default `auto` strategy is now said to
  be ignored, naming `fixed_rows`. Enforcing the cap made a keyset page rotate into several
  parts, which exposed a resume that duplicated the finished parts of a page interrupted
  mid-rotation when the cap changed between the crash and the resume; such a page is now
  re-read whole.
- **Breaking: `chunk_dense` is removed.** It paged by `ROW_NUMBER() OVER (ORDER BY
  chunk_column)`, recomputed per chunk, so a concurrent insert or delete skipped or
  duplicated rows even on a unique key. Nobody used it. A config that still sets
  `chunk_dense: true` is refused at load with a pointer to `chunk_by_key` (keyset) or
  `chunk_column` range chunking; `chunk_dense: false` is still accepted. A chunked
  `plan.json` written by an older rivet fails `apply`'s integrity check; re-run
  `rivet plan`.
- **CDC keeps each change part inside a load job's partition budget.** Under the `log_view`
  layout the change log is partitioned, and BigQuery writes at most 4,000 partitions per load
  job. The CDC drain wrote each flush as one part with no partition count in its footer, so a
  flush of changes to rows scattered over more than 4,000 days could be refused at load. The
  drain now cuts a flush at the budget and notes each part, like the batch writer (verified
  on MySQL, PostgreSQL and SQL Server). MongoDB's change parts carry no date column, and the
  run now says so instead of shipping them unbudgeted in silence.
- **Chunked exports record their partition count in every part again.** The chunked,
  parallel-chunked and parallel-checkpoint runners closed each part without the
  `rivet.partition_buckets` footer note, so `rivet load` fell back to the part's min/max
  date span — a wider bound than the part really holds, which can refuse a load that fits.
  Every runner now closes parts the same way, and a live test reads every part's footer.
- **SQL Server CDC refuses a checkpoint from another database or from before a restore.**
  The checkpoint held only an LSN, which every database accepts: pointed at another server's
  database, a run resumed there, exited 0 and captured nothing, skipping that database's
  changes. The checkpoint now records the database's `family_guid` and `recovery_fork_guid`.
  rivet refuses a different family (another database) or a changed fork (a `RESTORE`), and
  still follows an availability-group failover, whose replicas share both.
- **A CDC run sends its notifications and says which batch settings it ignores.** A failed CDC
  run never reached `notifications:`, so an `on: [failure]` webhook stayed silent while the
  stream was down. It now fires like a batch run's. `quality:`, `parquet:`, `compression*`,
  `max_file_size`, `shape_drift_warn_factor` and `skip_empty` apply only to a CDC export's snapshot baseline,
  and `run --validate` / `--reconcile` likewise check only the baseline; each run now warns,
  naming the ones that were set. A CDC run now also records the source server it ran against
  (even when it fails) and the source-harm counters of its window, with the same DIAGNOSIS line
  a batch run prints.
- **The release gate grades what it used to wave through.** A run that bypasses the
  run-integrity facade only warns in a release build, and the gate now fails on that warning.
  Without `cargo-llvm-cov` the offline battery still runs and is graded instead of skipping.
- **Reading CDC from a replica is verified on every engine.** Live tests and release-gate rows
  now cover a PostgreSQL 16 standby (continuous mode; the default bounded mode still refuses,
  and its message no longer claims a standby cannot host a slot), a SQL Server read-scale
  availability group's readable secondary, and a MongoDB secondary, beside MySQL's re-logging
  replica. The CDC reference says, per engine, what the replica needs and what proves it.
- **MySQL CDC refuses a replica that does not re-log what it applies.** With
  `log_replica_updates = OFF` (MySQL's default) a replica's binlog holds none of the primary's
  changes; reading it captured nothing and exited 0. rivet now refuses such a replica at start.
  MySQL only: the other engines have no such setting to get wrong.
- **SQL Server incremental exports work on a legacy `DATETIME` cursor.** The saved boundary was
  rendered with six fractional digits, which `DATETIME` rejects, so every run after the first
  failed with `Conversion failed`. A rivet-rendered timestamp cursor is now typed `DATETIME2(7)`,
  and a `DATETIME` value is read to its nearest microsecond (its 1/300 s tick has no exact one) in
  batch and CDC alike, so the boundary row is not re-exported.
- **`rivet compact` carries a column the source gained into the base.** After an `ADD COLUMN`
  at the source, the BigQuery MERGE named the new column while the base lacked it and failed
  with a raw `Unrecognized name`, on this and every later compact. The base now gets
  `ADD COLUMN IF NOT EXISTS` before any MERGE.
- **CDC refuses a captured table or collection that was dropped.** MySQL skipped `DROP TABLE`
  and MongoDB skipped `drop`/`rename`/`dropDatabase`, so the destination kept the removed rows
  live and a table re-created under the same name continued the old history as one table. Both
  now fail naming the object and the recovery order; the same DDL on something nobody captures
  is still skipped.
- **MySQL CDC refuses a change to a captured table that was logged as a SQL statement.** A
  writer session on `binlog_format=STATEMENT` (or MIXED) put its DML in the binlog as text,
  which the row reader skipped: the run exited 0 with the change missing. It now fails naming
  the table and the fix; the same statement on a table nobody captures is still skipped.
- **Parallel keyset incremental no longer skips text keys the source collation ranks higher.**
  Whether anything lay past the anchor was decided by a byte compare in rivet while the source
  orders by its collation: on an `en_US` database 500 new keys `C…` after an anchor `b…` read as
  "nothing new" and the run exported 0 of them with status success. The source now answers the
  question itself (`MAX(key) … WHERE key > anchor`).
- **`cleanup_source` no longer deletes parts an extract committed during the load.** The load
  checked for a running extract before appending, then deleted the whole prefix after it; an
  extract that started and committed in between lost its parts after the source position had
  moved past them (measured: 51 of 52 rows reached BigQuery). Cleanup now deletes exactly the
  files of runs already loaded (or superseded, on a full load) that nobody is writing.
- **`on_schema_drift` now applies to CDC exports.** A CDC run never consulted it: a column
  retyped between runs wrote parts with different types into one prefix and exited 0 under
  `fail`. Each captured table's schema is now checked before the stream reads a change, so a
  refusal acknowledges nothing and switching to `warn` captures every deferred change.
- **`rivet load` into ClickHouse (preview)** (ADR-0035; the loader started from
  @ssyusyukalov's #145). `load: { target: clickhouse, url, database, user,
  password_env }`, or `rivet init --clickhouse-url … --clickhouse-database …`. A
  CDC table lands in `<table>__changes`, a `ReplacingMergeTree` keyed on the primary
  key with a version decoded from the source position (PostgreSQL LSN, MySQL binlog
  file + offset, SQL Server LSN), behind a `FINAL` view that flags deletes, so the
  log collapses itself and needs no `rivet compact`. Full loads swap in a filled
  table; incremental loads get a change log and a latest-cursor view. By default
  rivet sends each part over HTTP; with `named_collection:` ClickHouse reads the
  bucket itself. The export may be staged on GCS, S3 or Azure. Not supported:
  MongoDB CDC, `partition:`, `layout: base_buffer`.
- **`destination.oneshot_budget_mb`** (by @ssyusyukalov, #143): the RAM cap on
  single-PUT uploads, until now fixed at 64 MB, is configurable. On GCS and Azure a
  part that fits uploads in one PUT and gets a store-computed `Content-MD5` that
  `validate` checks; larger parts stream with size-only verification (S3 is always
  size-only, but a single PUT still saves the sequential multipart round trips:
  measured 3–4.5× faster per part at 50 ms RTT). `0` streams every part. The cap
  is shared by every destination with the same value, including each table of a
  CDC export, so it never multiplies by table count.
- **The one-shot upload budget no longer grows with every streamed part.** A part
  too big for the budget was refused, but the refusal credited its size back to the
  pool, so after one large streamed part the next one was read into memory whole:
  the 64 MB cap was not a cap (since 2026-06). Measured on MinIO and Azurite with a
  budget of 0: the first 10.8 MB part streamed, the next two went up as single PUTs.

## 0.29.0 — 2026-09-25

- **A multi-table CDC cycle to GCS is 10–13× faster** (60 tables, 330k changes,
  measured against 0.28.0 on the same binlog span: 348 s → 35 s on a SQLite ledger,
  376 s → 29 s on Postgres; an idle cycle 115 s → 10 s). The time was not data:
  every roll uploaded each table's part, then rewrote EVERY table's run-unique
  manifest, one PUT at a time. A roll now uploads all tables' parts and writes the
  manifests concurrently (at most 16 at once), and rewrites a table's manifest only
  when it gained a part. Parts and manifests are still durable before the
  checkpoint and the ack. Peak RSS rises with the concurrency (+31% on the 60-table
  stand); `rollover_memory_mb` bounds the change buffer, not the process.
- **MySQL CDC no longer fails when a flush outlasts the server's
  `net_write_timeout`** (60 s by default): the server dropped the binlog dump while
  rivet was uploading and the run ended in `CodecError { bytes remaining on stream }`
  (nothing was lost; the cycle was wasted). The binlog connection now sets a session
  `net_write_timeout` of 3600 s.
- **`--parallel-exports` runs at most 16 exports at once** (it started one thread
  per export: a 150-table config opened 150 source and 150 state connections). The
  same pool now takes a lone CDC export's pending baseline snapshots, at most 16 at
  once (a 60-table first cycle: 235 s → 48 s); without the flag they stay one at a
  time. A panicking export or snapshot is reported as that item's failure and the
  others finish (release builds; `release-min` aborts).
- GCS: the ADC access token is minted once per identity per process, not once per
  destination (a multi-table CDC run opened one per table, ~0.4 s each).
- **Internals behind the same behaviour** (refactor-3): the commit ledger is the only
  writer of a run's counters, and one `FanIn` owns every parallel runner's tail
  (keyset, chunked, Mongo, parallel checkpoint). Fixes a resume after a failed chunked
  run under-reporting rows (50 of 150) and a Mongo worker panic that lost a durable
  part. `rivet run --summary-output` into a missing directory, `apply` stopping at the
  first plan rejection, and a leaked progress channel after a panic are fixed on the way.
- **A local multi-table CDC stream refuses tables that differ only by letter case**
  (`Orders` / `orders`): on a case-insensitive filesystem (macOS, Windows) their parts
  overwrote each other and the lost rows were permanent while `rivet validate` passed.
  Cloud prefixes are case-sensitive and keep both.
- **README rewritten** around what rivet does: a diagram (sources → rivet → storage →
  warehouse, light and dark), six claims, and three quickstarts — batch, CDC, and the
  full `run` → `load` → `compact` cycle — each run as printed against a live stand.

## 0.28.0 — 2026-09-23

- **Behaviour changes an operator upgrading from 0.27 will see.**
  - A `mode: full` load whose newest run exported 0 rows (the source was emptied)
    now EMPTIES the warehouse table (a free `TRUNCATE`, or a `CREATE` when there is
    none); 0.27 printed `LOAD SKIP: up to date` and kept serving the deleted rows.
    Runs that declare rows but whose Parquet is gone refuse before any write, as
    before. Snowflake refuses the empty case by name (`TRUNCATE` by hand).
  - A MongoDB export of a collection that does not exist now fails (exit 1);
    0.27 reported success with 0 rows. `rivet init --table a.b` on MongoDB now
    scaffolds the collection `a.b`, not `b`.
  - `rivet init` no longer picks a `DATE` / `smalldatetime` column, or one column
    of a composite primary key, as the incremental cursor: a strict `>` on them
    skips rows inserted later in the watermark's day/minute or under the same key
    prefix. Existing configs are not rewritten — check any `cursor_column:` that
    names such a column.
  - `rivet load` / `rivet compact` run 16 tables at once by default (`--pool 1`
    for the old sequential pass), so their output interleaves across tables.
  - **BigQuery: a UUID column (PostgreSQL `uuid`, SQL Server `uniqueidentifier`)
    now lands as `BYTES`** — the 16 bytes, as BigQuery autoloads them (it has no
    UUID type); render text in a view with `TO_HEX(col)`. 0.27 declared it
    `STRING` and stored the same 16 bytes as unreadable text. A `full` load
    replaces the column type by itself. A base-and-buffer base table loaded by
    0.27 must be migrated once before the next `rivet compact` (which otherwise
    fails loudly, keeping the buffer), with its own partition and clustering:
    `CREATE OR REPLACE TABLE t PARTITION BY … CLUSTER BY … AS SELECT * REPLACE
    (CAST(uid AS BYTES) AS uid) FROM t` — lossless, the bytes are intact.
  - SQL Server: a column declared `columns: <col>: string` whose server type is not
    text used to export as NULL in every row with status success; it now fails
    naming the column (drop the override: rivet reads these types natively).
  - `rivet init` on MongoDB leaves views and time-series collections out (their
    scans cannot keep a cursor open) and names them.

- **`rivet check` / `rivet plan` read the relation `rivet init` writes.** init
  quotes the table in its `query:` form (`[dbo].[t]`, `` `t` ``, `"public"."t"`),
  and the diagnostics only understood bare names — so every such export lost its
  catalog row estimate and its index probe: a small table read `DEGRADED`, and an
  indexed chunk column `No index detected`. The measured row count they prefer
  over the catalog is now taken only from a run of the same engine into the same
  destination: on a shared state store a same-named export of another source
  (another engine, another prefix) used to supply the figure.

- **`rivet init` records every export's primary key, even when one export cannot
  be given a cursor.** Recording validated the whole generated config first, so a
  single cursor-less table (common under `--mode incremental`) left EVERY export
  without the key `load.pk: auto` resolves against, and the load then refused three
  steps from the cause. Keys are now read per export. Init also names every export
  it could not give a `cursor_column:` / `time_column:` in one line (with
  `--exclude` offered only where it applies), and stops printing "Next steps" that
  cannot run on the file it just wrote.

- **`rivet init --mode` writes only what the table can do.** A forced `chunked` on
  a table with no integer column and no keysettable primary key wrote
  `chunk_column: id` whether or not `id` existed; it is now written as `mode: full`
  and named. Soft-delete stamps (`deleted_at` and friends, NULL on every live row)
  are never a cursor, time column or partition key. An incremental cursor that does
  not move on UPDATE (`id`, `created_at`) is marked in the YAML and every such
  export is listed, since updated rows are never re-exported. The strategy recorded
  in the state DB now agrees with the YAML for tables that cannot use the `table:`
  form (a mixed-case PostgreSQL name).

- **One BigQuery access token per identity per run, not per table.** Concurrent
  first callers used to mint one token each, and every table built its own token
  source; a 60-table compaction hit an ADC timeout. Minting is single-flight and the
  source is shared per identity (keyed so two `gcloud` users never share one).

- **A column named with Cyrillic look-alike letters loads under its Latin name.**
  `сomment` (Cyrillic с) used to refuse the whole BigQuery load. The load now folds
  such names, warns once per table with the statement to run at the source (per
  engine, including the MySQL 5.7 form and the SQL Server CDC caveat, and the
  export's own config keys that must change with it), and loads through a staging
  table under the file's name, renamed and cloned (base) or appended with a free
  copy job (buffer): BigQuery matches Parquet columns by name, so declaring the new
  name alone loads the column NULL. `rivet check --target bigquery` grades such a
  column `warn`. Refused, loudly: a fold that collides with another column, a
  renamed column that partitions or is written into `cluster_by`, a non-BigQuery
  target, and pending runs that spell the column both ways (the older run's files
  would load NULL).

- **`rivet load` and `rivet compact` can work the config's tables in parallel.**
  `--pool N` runs the per-table loop on N worker threads instead of one after
  another: every freeing worker takes the next table, so one slow table no longer
  holds up the ones queued behind it. **The default is now 16**, the ceiling, so
  an operator who passes nothing gets the parallel pass; `--pool 1` restores the
  strictly sequential one, and `N` is capped at the number of tables either way.
  This widens what a plain `rivet load` does on upgrade: up to 16 ledger
  connections instead of one, and up to 16 concurrent warehouse loads, which
  count against Postgres `max_connections` and BigQuery's 100 concurrent
  interactive queries per PROJECT. Measured before defaulting it: 16 workers over
  16 tables on the DEFAULT (SQLite) ledger lost no table and surfaced no lock
  error — SQLite's single writer is not a ceiling for this workload, because a
  load reads each spec at the front and writes one record at the end, and the
  per-table lease is a `flock` sidecar rather than a SQLite write. What was NOT
  measured is several rivet processes pooling at once against one backend.

  Per-table FAULT ISOLATION is preserved (a failing table isolates to itself and
  the rest keep loading) and so is the per-table lease, so `rivet load` and
  `rivet compact` still refuse a table the other holds. Each worker opens its own state handle by reconnecting to the
  backend the parent already resolved (`open_at_ref`) — once per WORKER, not per
  table — and a worker that cannot reconnect says so and retires, rather than
  passing for absent-by-design.

  The scheduling lives in a generic executor (`src/load/pool.rs`) rather than in
  the orchestrator, because `run_loads` / `run_compacts` are live-only bodies that
  nothing offline grades; the executor's contracts — every table runs exactly
  once, a failure isolates, `init` runs once per worker, results come back in
  CONFIG order — are unit-tested against a fake closure, with no warehouse and no
  credentials. Folding results in config order is a fix in its own right:
  `aggregate_load_failures` picks its representative with `max_by_key`, which
  returns the LAST maximum, so a completion-ordered fold would have reported a
  different error out of a tie on each run of the same failing config.

- **A pool worker that cannot reopen the state ledger takes no table.** It used to
  stay in the queue and refuse every table it took in microseconds, while the
  healthy workers sat in BigQuery jobs, so one refused connection (a Postgres state
  DB near `max_connections`, the default `--pool 16`) refused most of a large cycle.
  It now retires before taking anything and the other workers drain the queue; if
  every worker retires, each table still gets its own failure, and that message no
  longer calls a state-backend outage a bug.

- **A BigQuery job that never finishes now ends the wait instead of the run.**
  `await_job` polled `for attempt in 0..` with no ceiling, no `jobTimeoutMs` on the
  job and no `jobs.cancel` anywhere, so a job BigQuery never completed hung rivet
  with no diagnostic and no exit — the only bound in the file was the 120 s
  per-REQUEST timeout, which says nothing about the job. The poll now carries a
  budget (four hours, deliberately generous: a deadline that fires on healthy work
  is worse than none) and gives up with a TYPED marker, `load::JobWaitTimeout`,
  which `classify_error` reads as PERMANENT — retrying a wait that already expired
  only spends the budget twice. The message says what an operator actually needs to
  know: the job may still be RUNNING in BigQuery, so look there before re-running,
  because an append mode that re-consumes the same runs would double them. The
  budget is a parameter rather than a constant read inline, so the deadline is
  testable in milliseconds; the test drives a real socket that answers `RUNNING`
  for ever, since the crash hook kills rather than stalls and cannot express this.

- **Two retry decisions in the BigQuery transport were ungraded, and mutation
  testing found them.** `insert_query_job` and `get_response` both guarded their
  backoff with an inline `attempt > 0`, and both `> → <` (every retry fires
  IMMEDIATELY — no backoff at all, which on a 429 is exactly wrong) and `> → >=`
  (a wasted `POLL_MIN` before the first request of every call) survived the whole
  suite at BOTH sites. `table_metadata`'s inline `== Some("TABLE")` survived too;
  inverted, it makes every real table read as absent, which turns `rivet compact`
  into a silent "nothing to merge" on a table that has a buffer. All three are now
  named predicates — `should_back_off`, `is_table` — with unit tests, and the
  extraction was verified the only way that counts: a scoped mutation run over the
  two functions reports 16 mutants, 16 caught.

- **A roast of the parallel-load branch, axis by axis.** Six findings, each named
  by the axis that could see it, and five candidates that turned out to be nothing
  (recorded because clearing them is the work too).

  *Diff scope.* The fix that told a worker it "degrades to the stateless path" was
  half-applied: the sibling comment forty lines below still said it, beside code
  that refuses instead. And `run_workers` caught panics from `work` but NOT from
  `init` — which opens a state store, so it is not panic-free by construction — so
  a panic there unwound through `thread::scope` and discarded every result the
  other workers had already recorded. `init` is caught now, its worker retires,
  and every item still gets an answer: a naive early return would have handed the
  caller a SHORTER vector, which folds as "those tables quietly succeeded".

  *Layer seam.* `rivet compact` could print **"2 of 1 compacted table(s) failed"**:
  the attempt counter was incremented after the ledger-refusal check, so a refused
  table entered the numerator and not the denominator. The sequential loop could
  not reach that state — it had no refusal — so the pool introduced it. And
  `pool_ceiling_warning` took a two-valued "is it SQLite" flag for a three-valued
  reality: when the parent's own open FAILS there is no ledger at all, and the
  warning quoted Postgres `max_connections` at a run that opens zero state
  connections. It now takes a `LedgerKind` with an `Absent` arm.

  *Message truth.* The new job-wait timeout told operators to look in
  `INFORMATION_SCHEMA.JOBS` — a name that does not resolve as written, since the
  view needs its region qualifier. It now prints the query to run. The fill-in path
  above reused the panic message, so a table no worker ever reached was reported as
  having PANICKED, inviting a bug report about code that never ran.

  *Absence.* Both migration guards — Postgres's advisory lock and SQLite's `BEGIN
  IMMEDIATE` — were born from measurements recorded in their own comments (four
  concurrent exports; three of four dead on PG, five rounds of five failing on
  SQLite) and **neither had a test**. Idempotence is not concurrency safety, and
  the existing `migration_is_idempotent` migrates twice on ONE connection, which
  the race cannot reach; the offline tests use `:memory:`, where a second writer
  cannot exist. The pool leans on those guards sixteen times harder, so
  `several_writers_migrating_one_database_at_once_all_succeed` now holds the SQLite
  one: a file-backed DB, four writers, a barrier so the overlap is real.

  The Postgres half followed, once it was clear the stand could hold it:
  `pg_several_writers_migrating_one_database_at_once_all_succeed` races four
  writers through `StateStore::open_at_ref` — the seam the pool's workers use,
  which migrates inside — against a database created FRESH for the test. Fresh is
  the entire fixture: migrating an already-migrated database is a no-op ladder, so
  the writers never contend and the test would pass against a DELETED lock. Its
  oracle is two-sided because the guard fails two ways — every writer returns `Ok`,
  AND no version has duplicate rows in `rivet_schema_version`, which is the
  double-apply signature that survives both clients reporting success. RED-proven
  by replacing the `pg_advisory_lock` call with `SELECT 1`: writer 0 of 4 dies with
  `state(pg): create version table: db error`, the same failure the guard's comment
  had recorded from four concurrent exports — now reproduced by a test rather than
  remembered by a comment.

  Cleared, not fixed: orphan GC skipping a failed table and a failure being printed
  twice (both identical to the sequential loop); the compact leg carrying no
  `ledger_errored` (nothing consumes it there); the warehouse loader (built per
  item, so no cache or label leaks between a worker's tables); and a ledger-refused
  table leaving no `load_run` row (the refusal happens because there is no ledger to
  write it with). The pool's own doc now says which half of its disjointness
  argument is guarded: the warehouse object is, the destination PREFIX is not, and
  what keeps that off the floor is `rivet init` writing a per-table prefix.

  *Whole subsystem.* The GCS store builds a tokio runtime PER INSTANCE, and a load
  opens one per ITEM — six sites on the production path, five of them in the load
  orchestrator (the pin's manifest listing, the orphan GC, and each of the three
  `LoadJob` constructions) plus the footer-batching read. Uncapped,
  `new_multi_thread` takes one worker thread per
  CORE, so `--pool 16` on a 12-core host held on the order of two hundred OS
  threads where the sequential loop held one runtime at a time. These are IO-bound
  calls into opendal, so the runtime is now capped at two workers — the cap the
  Mongo source already settled on, and the only one that existed in the tree.
  Nothing here corrupts data: it is scheduling pressure, which a small container
  feels as collapse or a thread-limit failure, and no test saw it because the
  fixtures are tiny and the machine was never saturated. The export path builds the
  same runtime but is NOT in this blast radius — it is constructed once per
  destination (three sites in `destination/mod.rs`), not once per item.

- **A multi-agent hunt over the load subsystem, outside the diff.** Fourteen
  agents over code the parallel-load branch never touched; seven findings survived
  an adversarial refutation pass, each re-opened by hand before anything was
  changed. Six are fixed here; the seventh is recorded below, not patched.

  *Layer seam.* `prepare_load` read the ledger's already-loaded set with
  `.unwrap_or_default()`, so a FAILED read handed `select_runs` the same empty set
  as "no ledger at all". For an append mode that set is the only thing between the
  load and its own history — `select_runs` takes every run NOT in it — so a
  transient state-backend error re-appended every run the target already held, and
  the count gate could not see it because `reconcile` sums whatever was selected.
  Both siblings in the same file (`active_run_ids_on_prefix`, twice) already warned
  on this error; this read was the mute one. `ledger_read_failure_is_fatal(mode)`
  now decides: `incremental` and `cdc` refuse and say why, `full` warns and goes on,
  because it overwrites the latest run and never consults the set.

  *Message truth.* `rivet load` printed **"up to date — every extraction run already
  loaded"** and exited 0 for a prefix whose manifests were ALL non-Success — every
  run aborted or still writing, nothing loaded, and the operator told to relax. The
  manifest and Success counts are now taken BEFORE `select_runs` consumes them, and
  an empty selection over non-empty, Success-less manifests says exactly that. In
  `plan.rs`, a test comment claimed "retry/skip logic keys off" the ledger's `mode`
  string; the column is write-only — one production caller, no query filters or
  orders by it, and the skip set is keyed by `loaded_source_run` — so the comment
  now says what the pin actually protects: the audit trail an operator reads back.

  *Whole subsystem.* Two defects in the partition budget, one old and one older.
  The per-file check took `min(span, rows)` but the MERGE stayed on the span alone,
  on a doc claiming the extra bound "would buy nothing" — false for the normal
  shape, an incremental export whose cursor-ordered parts are each scattered across
  the whole history: every pairwise merge busted the span cap and each part became
  its own load job, a cost that grows with the part count. Both sites take the
  smaller bound now; two fixtures that had two-row files were made DENSE (one row
  per day) so the span is still the binding bound and they still measure packing,
  rather than editing their expectations. And NULL values sit in a partition of
  their own that `min`/`max` exclude by definition, so a dense 4,000-day file with a
  few NULL rows — 4,001 partitions, which is what the writer's budget counts when it
  cuts a part — passed the check as 4,000 and was admitted to a job BigQuery rejects
  after the load ran. A KNOWN non-zero null count now charges one partition, at the
  refusal and at the merge. A MISSING count charges nothing: parquet's own docs say
  it means unknown, not zero, and charging the unknown pushes toward a false
  REFUSAL, the direction this module's rule forbids. Measured, not assumed: the
  arrow writer records `Some(0)` for a NULL-free column in every shape tried, and
  the first fixture for this — exactly 4,000 rows over 4,000 days — let the `>=`
  mutant through because the ROW clamp held it at 4,000 either way; it carries one
  duplicate day now and the mutant goes red.

  *Per engine.* Snowflake has no stand service and no live test anywhere, so its SQL
  builders are the only oracle there is. The re-baseline probe was the ONE query in
  the adapter without `USE WAREHOUSE`; rivet does not require a default warehouse in
  `connections.toml` (it takes `warehouse:` in the load target), and without one
  Snowflake answers "No active warehouse selected in the current session" — text the
  first-cycle arm cannot absorb, since it looks for "does not exist" — so the load
  died on a probe that never ran. The probe and the overwrite script are now behind
  `build_*` seams with tests. The second test PINS rather than fixes: `CREATE OR
  REPLACE TABLE` runs BEFORE the `COPY`, so a failed COPY leaves a previously loaded
  target EMPTY, where BigQuery's `LOAD DATA OVERWRITE` replaces only on success.
  Making them match means a staging table and a swap — a behaviour change to a
  warehouse nothing in this repo can exercise, so it is recorded as a fact to
  inherit, in the test's own name.

  Recorded, not fixed: `cleanup_source` deletes the source parts OUTSIDE the lease on
  every load path. The shape that closes it is a lease on the PREFIX, not a patch to
  each site.

- **The release gate could not see the load pool at all, and now has a cell that
  fails when it degrades.** `pool_e2e` and `pool_split` both grade `apply --pool` —
  the export SCHEDULER, a different subsystem — and of the gate's seven `rivet load`
  sites six load a single table, where `effective_pool` clamps the pool to one
  worker. `partner_shape` loads three and is therefore already concurrent, but it
  would pass identically if the pool silently ran them one after another: nothing
  there can tell the difference. So the branch's headline feature had zero gate
  coverage and not even an admitted gap row.

  The new `load_pool` cell runs at the pool's FULL declared width — sixteen, because
  that is both `MAX_POOL` and today's `DEFAULT_POOL`, and `effective_pool` clamps to
  the work available so sixteen workers need sixteen tables or the flag is
  decorative. The config is GENERATED: `rivet init --include 'pool_t*' --gcs-bucket
  --bigquery-project --bigquery-dataset` emits the exports AND the `load:` block, so
  not one line is written by hand and the cell grades what init decides over sixteen
  tables as well as what the pool does.

  Two oracles, because completeness alone is vacuous here. Per table, BigQuery's
  `COUNT(*)` AND `SUM(id)` against a re-query of the SOURCE — sixteen tables seeded
  alike have identical counts, so only the sums can see a fan-out that routed one
  table's rows under another's name. Then NON-VACUITY, from BigQuery's own job
  history: at least two `LOAD_DATA` jobs for these tables must have OVERLAPPED in
  time, with touching-but-not-overlapping counted as one, since that is exactly the
  shape a sequential loader produces. An activation check fails the cell BEFORE
  anything is measured if init emitted fewer than sixteen exports, so a narrowed pool
  can never be reported as the wide one.

  Both halves are measured, not argued. The cell's first real run: sixteen tables
  loaded, every count and sum matching the source, and **thirteen of sixteen
  `LOAD_DATA` jobs in flight at once**. RED-proven by narrowing the pool to one with
  the cell otherwise untouched: the completeness oracle stayed GREEN — every row
  still arrives — and the concurrency oracle failed with "16 LOAD_DATA jobs and NONE
  overlapped … the pool degraded to sequential". A cell that cannot go red on the
  thing it exists to catch is decoration, and this one was made to.

## 0.27.0 — 2026-09-21

- **The cheat sheet was driven end to end, and corrected where it and the product
  disagreed.** Three scenarios on GENERATED configs against a live stand — batch +
  `compact`, CDC, and a multi-table `plan`/`apply`/`--pool`/`--split` — produced
  eighteen divergences. The load-bearing ones are now fixed in `docs/cheat-sheet.md`:
  §3's mode table promised that `incremental` + `layout: base_buffer` flags deletes in
  `__is_deleted`, but a cursor read never sees a DELETE, so the warehouse keeps the row
  for ever (measured: 250,002 rows against a source of 250,001 — the surplus was the
  deleted id); §2.1's sealed-replay line could not work as printed (`-o` requires
  `--format json`); `--pool 4` on a generated config is the SLOWEST of the four paths,
  because `rivet init` writes no `parallel_safe:` (measured on one 1.26M-row set: 66s
  waves, 74s bare `--pool`, 57s after `--annotate-waves`, 42s with `--split`); §4.5's
  `WHERE NOT __is_deleted` errors on an `incremental` base, where the flag does not
  exist; §4.4's independent oracle cannot run after a load, because the generated
  `cleanup_source: true` deletes the very parts it reads; re-running `apply` without
  `--resume` orphans the prior run's parts; PostgreSQL's `REPLICA IDENTITY` was absent
  from the CDC prerequisites though rivet warns about it on every run; and
  `rivet state files` / `rivet metrics` cannot reach `--split` sub-units (`rivet state
  runs` can). The split itself was verified correct by the independent DuckDB oracle —
  39 fingerprint fields over 1,000,749 rows across four sub-exports sharing one prefix.

- **`rivet init` explained a decision it had not taken.** A backfill recipe's mode comes
  from `recipe_mode`, which pages whenever a usable key exists and never reads the row
  count — but the inline rationale printed `suggest_mode`'s reason regardless, so a
  200-row recipe was scaffolded `chunked` under "~200 rows ≥ 100K threshold". The
  threshold is now claimed only when it was actually crossed, mirroring what the `full`
  arm already did for exactly this class of false diagnostic. The generated header also
  stopped naming `rivet.yaml` whatever `-o` said — it is built without the output path,
  so it now points at `<this file>` instead of a config that may not exist.

- **`rivet validate` blamed a missing manifest on rivet's age.** The verdict read
  `legacy_run (no manifest at destination — pre-0.7.0 prefix)`, but the check establishes
  only that no manifest is at the prefix — never when, or whether, anything was written
  there. A prefix that was never written reaches the same verdict, which is what an
  operator sees whenever `validate` runs from a different working directory than the
  export did: `destination.path` is the one relative path rivet resolves against the
  CURRENT directory rather than the config's, and `rivet init` generates one. The line now
  names both causes and asserts neither. The `legacy_run` label ADR-0012 M6 requires, and
  the exit code, are unchanged.

- **The LAST part of every export carries its partition count too.** The footer note
  the loader bounds a part by (`rivet.partition_buckets`) was written only when the
  writer ROTATED; every runner closes its final part itself — and a keyset page is
  one such part — through a bare `finish()`, so the one part every export has went out
  unnoted and the loader fell back to the span. One close path now
  (`ExportSink::finish_writer`), read back from the Parquet the sink wrote.

- **The compaction reads a TIMESTAMP partition column as a UTC day.** `DATE(col)` with
  no zone follows the project's `default_time_zone`, while the bounds it fed are
  rendered `+00` and the table's partitions ARE UTC days — under any other default the
  two disagreed by up to a day at both ends (a skipped winner, a re-inserted key), and
  the day list stopped pruning. `DATE(col, 'UTC')` wherever a TIMESTAMP is dated; a
  DATE or DATETIME takes no zone.

- **Docs and ledgers caught up with the layout.** `layout` / `deleted_flag` /
  `rivet compact` are in the cheat sheet, the CDC full-cycle walkthrough (which
  described a view where the config it shows builds a base and a buffer), the init
  reference (the warehouse flags) and ADR-0034 (D7); the load-mode matrix no longer
  calls the incremental base-and-buffer cycle `na` (it is proven by the generated-config
  chain), the config-validation matrix carries the BigQuery-only refusal, and the
  runner-coverage matrix carries the footer note as five honest gaps.
  The cheat sheet also gained the step that was missing from it entirely: it explained
  the `load:` block but never the `rivet init` invocation that WRITES one, so a reader
  following it had to hand-add the block — against the rule that every config is
  generated. A new §1.3 shows the three warehouse flags on both scaffolds (single table
  and whole-database CDC), the `run → load → compact` cycle they enable from one file,
  what in the generated block is a catalog guess worth reviewing, and why
  `--gcs-bucket` is required with them.

- **A `9999-12-31` partition value no longer wedges compaction.** On an hour / month /
  year key the MERGE's upper bound was `hi + 1 day`, which for the SCD "end of time"
  sentinel rendered `DATE '+10000-01-01'` — past the warehouse's range, a hard error on
  every `rivet compact` of the table while the buffer grew. The last representable day
  (and `i64::MAX` for a range key) has no successor: the bound is simply open above.

- **`__is_deleted` is a reserved source column**, like `__op` / `__pos` / `__seq`: a
  captured table carrying one is refused with the remedy. The compaction decides that
  column and was silently overwriting the source's values, and its mere presence flipped
  the tombstone arm on regardless of `deleted_flag:`.

- **`rivet init` on SQL Server:** `DATA_TYPE = 'timestamp'` is `rowversion` (an 8-byte
  binary counter), not a time — read back under its real name, so it is neither a cursor
  candidate (it scored above the integer PK and never advanced) nor a partition guess (a
  `BYTES` column BigQuery cannot partition by). Stamp names are folded (`ModifiedDate`,
  `CreatedDate`, `LAST_UPDATED` …) so PascalCase schemas get the mutation stamp as cursor
  and the creation stamp as partition, as snake_case ones do. A mixed-case PostgreSQL
  table scaffolds a lowercase slot name (`rivet_orders`), the only spelling the server
  accepts. The comment wrapper leaves a ` #` inside `` ` `` or `[ ]` identifier quotes
  alone (a long generated `query:` lost its trailing columns to a "comment").

- **Two CDC checkpoints that differ only by case are one file on macOS / Windows** — the
  collision guard folds case, since a config written on Linux is run elsewhere.

- **A whole-table pass over a base whose buffer still holds rows is refused.** Under
  `layout: base_buffer` a re-baseline (a re-snapshot after a gap, a fresh whole-table
  incremental run) replaced the base but left `<table>__changes` as it was, so the next
  `rivet compact` merged OLDER values over the new base — restoring exactly the pre-gap
  rows the re-snapshot existed to fix, `COMPACT OK`. The load now refuses by name with
  the two recoveries (compact first if the buffer belongs to the current base, drop it
  if the pass re-snapshots past it); nothing is consumed.

- **The baseline leg asks the load's own layout resolver.** `initial: snapshot` under a
  written `load.layout: base_buffer` derived its layout from `backfill:` presence alone,
  wrote the snapshot without `__is_deleted`, and `LOAD DATA` filled every row's flag
  with NULL — the whole backfill invisible to `WHERE NOT __is_deleted`.

- **`layout: base_buffer` needs a warehouse that compacts.** `rivet compact` is
  BigQuery-only; on Snowflake a stream with a `backfill:` derived a base that froze at
  the backfill while its buffer grew for ever, with no view and every load prescribing
  a command that could only fail. A written `base_buffer` is refused at config load
  outside BigQuery, and the `backfill:` derivation yields the changelog and its view.

- **Messages:** init's next steps prescribe `rivet compact` only for a scaffold that
  declares a base and a buffer (a `full` scaffold's load OVERWRITES its table); the
  `COMPACT SKIP` reason names the levers that decide the layout (`cdc.backfill:`,
  `load.layout:`), not `initial: snapshot`, which decides nothing; the pinned-run
  refusal names the command that raised it (`compact`, not `load`); the lease refusal
  names both holders; "drop the buffer" says it discards every change since the last
  compaction; "N of M failed" counts the tables compaction attempted.

- **`rivet compact` matches a base row under its OLD partition value.** The MERGE
  pruned the base to the days (or the range) found in the BUFFER, so a key whose
  partition column changed between two cycles — a corrected business date, a row
  partitioned by its `updated_at` — sat in the base under a day the buffer never named:
  NOT MATCHED, re-INSERTed, two live rows for one key, `COMPACT OK`. Found by the
  generated-config chain (init partitions by `created_at`; the delta moved a row's
  date), and the shape a `_rivet_exported_at` partition hits on EVERY change. The days
  and the range are now collected over the buffer AND the base's rows of the buffer's
  keys (one semi-join, the key and partition columns only), the base side is bounded by
  the whole touched set plus its NULL partition — never by one window of the winners —
  and a load-date key merges unbounded, as its doc always said. A range value outside
  the key's `[start, end)` merges once, unbounded, instead of windowing up to it.

- **A delete DELETES when the base carries no `__is_deleted`.** With
  `deleted_flag: false` on a stream the MERGE had no tombstone arm, so a
  `__op = 'delete'` winner fell through to the upsert and overwrote the live row with
  the delete's key-only before-image — NULLs in every non-key column, still live.
  Without the flag there is nothing to flag; the row is removed.

- **A CLONE'd base is a table.** The batched whole-table load ends in
  `CREATE OR REPLACE TABLE … CLONE`, and the catalog reports that table as `CLONE` for
  life; the object-kind probe counted only `BASE TABLE`, so every later `compact` and
  overwrite of a base that took two or more load jobs was refused as "neither a table
  nor a view" (gate: `layout[batches:cdc]`).

- **A part the writer budgeted is loaded on the count it recorded.** The extract rotates
  parts at 4,000 DISTINCT partitions; the load bounded a file by its footer min/max and
  its row count, and a large part cut at 4,000 business days spans ~5,600 calendar days
  — refused by name, although it fits. The closing part now records
  `rivet.partition_buckets = <column>|<granularity>|<n>` in its Parquet footer and the
  load takes that bound when the column and granularity are the ones it partitions by.
  The load-time refusal itself is reachable only by a file written BEFORE the partition
  was declared, which is what the live cell now stages.

- **A multiplex stream's `load.tables.<name>.partition` reaches the WRITER of that
  table's baseline leg**, not only the load: the leg resolved its partition at the export
  level, so a per-table partition budgeted nothing while the load held the files to it.

- **`rivet init`:** `--bigquery-project/--bigquery-dataset` need `--gcs-bucket` (the load
  reads GCS only — a local or S3 scaffold with a `load:` block was refused by its own
  next-steps command); the whole-DB CDC scaffold writes each table's partition guess on
  the stream's `load.tables.<name>` — where the load reads it — instead of on the
  recipes, which the load never reads (the bases came out unpartitioned); the per-table
  MySQL fallback gives every CDC export its own `server_id`; a partition column named
  like a YAML scalar is quoted; the creation stamp (`created_at` / `made_at` /
  `occurred_at`) is preferred as the partition column over any other business date.

- **`load.layout: base_buffer` — a physical base and `rivet compact` for an ORDINARY
  incremental export.** Compaction used to be a property of the MODE: only a `mode: cdc`
  stream with a `backfill:` kept a physical base plus a disposable buffer, and every
  query-based `incremental` export got the changelog and a dedup view instead — a view
  that re-ranks the whole log on every read, with no partition pruning (measured: a
  full-table scan per read against 19 MiB for the same question on a pruned base). The
  layout is now a written choice, honored for `incremental` as well as `cdc`: the first
  pass lands as the base (source columns plus `__is_deleted`), every later delta lands
  in the buffer, and `rivet compact` merges and drops it. Absent, the key keeps exactly
  what shipped, so no existing deployment changes shape; `full` ignores it, since a full
  load overwrites the whole table and has no accumulated state to lay out.
  The winner per key is picked by `CompactOrder`: a stream ranks by its log position, an
  incremental export by its `cursor_column` — rendered by the same builder the
  current-state view ranks with, so a compacted base and a view over the same rows can
  never disagree about which row is latest.

- **A base-and-buffer load no longer budgets the BUFFER against the base's partitions.**
  The pre-load partition budget measured EVERY file of the load against the target's
  granularity, so a change file spanning more days than one BigQuery job may write
  (4,000 partitions) was refused by name — although the buffer takes no partition at
  all and is read whole by one MERGE. Found by dogfooding a 5,000-day history: the
  baseline landed in two jobs as designed, then the stream's own file was refused and
  the cycle could not proceed. The budget now measures the baseline leg only, which is
  what lands in the partitioned base; a stream-only cycle budgets nothing. The live
  wide-history cell grew the missing half: changes 500 days apart, a ~4,500-day buffer
  file loading in one job, and its compaction chunking the day list inside one job.

- **`rivet compact` checks the base before it merges.** A buffer whose base table is
  ABSENT surfaced as BigQuery's own `Not found: Table … in location US`, and a base
  this state DB's ledger has no record of rivet loading was not checked at all — a
  MERGE would have rewritten someone else's rows. Both are now refusals by name,
  taken from two metadata reads before any job, with the buffer left whole so the
  cycle is deferred rather than lost; a view under the base's name (the changelog+view
  layout) and a non-table object are refused the same way. The refusal is recorded
  `refused` in the load ledger, as a stop before the write, never `failed`.

- **`cdc.backfill: auto | [exports]` — a CDC export's baseline, declared by reference.**
  Instead of `initial: snapshot` (one single-stream full scan per table, no `parallel:`), a
  `mode: cdc` export names the ordinary batch exports that already describe how to read its
  tables — keyset, range-chunked, `full`, with their `columns:` and tuning — and runs each once,
  after the anchor, into its own `snapshot/` prefix. `auto` pairs each captured table with the
  one export reading it (qualified names whole, bare names by table; ambiguity and a missing
  recipe are refused at config load); `[names]` pairs explicitly. A recipe is a READ recipe,
  never a second load target: whole-config `rivet run` / `apply` / `plan` skip it at `warn`
  (`rivet run -e <recipe>` still exports it alone), `rivet load` never types it, and a column
  the recipe and the stream type differently is refused at the start of every run, before
  that run's anchor step (not at config load). An `incremental` / `time_window` recipe reads
  a slice and is refused. A crashed baseline leg — range-chunked or keyset, the shape init
  scaffolds — resumes on the next plain run, complete and without duplicates (both live-proven
  against a crash after the first page). A recipe's
  table shortcut and `columns:` are validated at config load, and `backfill:` written with no
  value is refused rather than read as "no baseline". A bare recipe name pairs only with the
  default schema's spelling (`orders` is `public.orders` / `dbo.orders`, never `sales.orders`). MySQL needs
  `cdc.checkpoint:` for any baseline (the file is the anchor); PostgreSQL does not (the slot
  is). The step-by-step operator cycle — anchor → backfill → load → delta → load, with the
  interruption points — is `docs/cdc-full-cycle.md`.
- **`rivet init --mode cdc` over several tables scaffolds that shape**: one batch recipe per
  table (keyset where the table has a single-column keysettable key, range or `full`
  otherwise, always in the `table:` form — a name that cannot be a `table:` shortcut is left
  out of the stream and said so) and one `tables:` stream with `backfill: auto`, on MySQL and
  PostgreSQL `public` over two or more tables. Its next-steps epilogue ends in `rivet run`,
  not `rivet plan` (a CDC config has no batch plan to seal), and a per-table capture-only
  scaffold (SQL Server, MongoDB, a single table) says the baseline is yours.
- **A load is typed from the spec of the run it consumes.** `rivet run` now records each
  run's columns and key under its run id as well as under the export name; `rivet load` pins
  every table's plan to the newest loadable run under its own prefix and rebuilds the DDL and
  `pk: auto` key from that run's spec. On a state DB shared by two configs whose exports share
  a NAME (`users` from PostgreSQL and `users` from MongoDB), the by-name row is last-writer-
  wins and the other config's run could retype this table between the run and its load — a
  `_id` key on a PostgreSQL table, another engine's column types in the DDL. "Newest" is the
  newest successful run that recorded a spec; a newer run that recorded none (a crash between
  its manifest and its spec write) is named on stderr. Runs older than this release, or a load
  that cannot list its prefix, keep the by-name spec and say so. On the same shared state DB,
  a live run of one config's `users` is no longer declared dead by the other config's finished
  `users` run: supersession of a `running` row now needs a newer success under the same
  prefix, so `gc_orphans` keeps sparing the live writer's in-flight parts.
- **A multiplex `tables:` stream's `load:` takes per-table overrides** — `load: { partition:
  { column: created_at, granularity: day }, tables: { customers: { partition: none },
  line_items: { pk: [id, line_no] } } }` on the export: each captured table's block is
  layered over the export's, over the top-level `load:`, so six tables through one binlog
  stream no longer share one partition column and one key. Names must be captured tables.
- **`rivet plan` on a mixed config plans the batch exports and skips the rest, saying so** —
  it used to abort the whole config on the first `mode: cdc` export.
- **A `backfill:` stream lands as a BASE TABLE plus a per-cycle buffer, and `rivet compact`
  merges the buffer.** The baseline legs now OVERWRITE a physical `<table>` — the source
  columns plus one service column, `__is_deleted BOOL`, written as `false` inside the baseline
  Parquet itself — and the stream's runs append into `<table>__changes`, a buffer with no
  partition. The new command `rivet compact -c cfg` runs ONE scripted job per table: the latest
  change per key is upserted into the base, a tombstone flags the row (`__is_deleted = TRUE`,
  values kept — the warehouse deletes nothing), a later insert un-flags it; on a
  day-partitioned base the MERGE prunes to exactly the days the buffer touched
  (`DATE(col) IN UNNEST(<days>)`, measured 172 bytes against 48 KB for a MIN..MAX range), in
  chunks of 4,000 days, and the script drops the buffer, so the next load creates it fresh
  from its run's spec. A cycle bills a 30 MB floor with changes and nothing without. There is no view in this layout; consumers read
  `<table>` and filter `WHERE NOT __is_deleted`. A crash between the MERGE and the DROP is
  re-merged idempotently by the next compact. Every compaction job carries `rivet_op:merge`;
  the ledger records it as `mode: compact`. The winner per key is ranked over the WHOLE
  buffer before the partition bound is applied, so a key with changes on both sides of a
  split (a window and the NULL set) lands in exactly one MERGE — the one its latest change
  belongs to. `initial: snapshot` streams keep the changelog +
  view layout. BigQuery only in this release. The cycle (`run → load → compact`, the crash
  between MERGE and DROP included) and the batched loads are a release-gate cell
  (`warehouse_layout`) over `tests/live/live_cdc_compact.rs` and
  `tests/live/live_load_partition_batches.rs`.
- **A wide history loads in daily partitions, in batches — never coarsened to `month`.**
  BigQuery writes at most 4,000 partitions per job; a 317M-row table with eleven years of
  `created_at` days refused to load under `granularity: day`. `rivet load` now packs the
  Parquet files, by the partition column's range in each footer, into as many `LOAD DATA`
  jobs as the span needs (files from a keyset export over an autoincrement key are date-local
  without anything being chunked by date), appends them in turn to `__changes`, and for a
  whole-table load fills `<table>__staging` and swaps it in with one zero-copy `CLONE`. The one
  shape no batching splits — a single file wider than 4,000 partitions, dates uncorrelated with
  the read key — is refused before any job, naming the file. Every BigQuery job of a load now
  carries `rivet_op:load` (DDL, counts, staging and clone included) beside `rivet_table`, so
  cost sums per table per operation; `rivet_op:merge` is reserved for compaction.
- **A shared state DB with same-named configs, made safe (state schema v29).** Four configs each
  exporting `users` — one per engine — on one Postgres state, run at once, is the deployment
  shape the shared-state docs recommend; three things broke under it. The baseline marker
  (`cdc_snapshot`) was keyed by export name, so config B skipped its baseline because config A
  had one: v29 keys it by the table's destination too (a pre-v29 row counts for every prefix, so
  an upgrade never re-baselines). A parallel keyset run resumed after its `chunk_by_key` changed
  reused ranges sampled on the OLD key and skipped rows of the new one: v29 records the key with
  the ranges and a resume asking with another key re-samples. A run id was `<export>_<ms>`, so
  two configs on one scheduler tick could share one `run_status` and per-run spec row: the pid
  is part of it now. Two concurrent `rivet load`s of one table both appended the same runs: a
  per-table lease (a Postgres advisory lock on a shared state, an `flock` sidecar beside a
  SQLite one, released when the holder dies) admits one at a time and refuses the other by
  name. And a run landing between the load's two prefix listings is refused for that cycle
  instead of being loaded with an older run's columns. The plan `rivet load` first builds
  from the by-name spec is provisional: its `pk` / `cluster_by` / `partition` columns are
  checked against the pinned run's spec, not the last writer's — MySQL's `users` was refused
  on MongoDB's `_id` before the pin could run. The whole shape — blessed, crashed at
  once, crashed in turn — is a release-gate cell (`shared_state_same_name`) over
  `tests/live/live_shared_state_same_name.rs`, CDC and batch cycles.
- **A CDC run records its peak RSS.** `export_metrics.peak_rss_mb` was 0 for every CDC run
  (the partner's whole e2e ledger); the stream now keeps the same RSS bracket the batch tail
  does. Oracle: `a_backfill_cycle_anchors_then_captures_only_the_delta_on_the_next_run` reads
  the row back (RED at 0 before the fix).
- **`rivet --version` names the commit** — `rivet 0.27.0 (9d4a662d5)`. A bug report names a
  version, and one version ships from many pre-release builds. `RIVET_GIT_SHA` overrides for
  a build without `.git` (Docker); `unknown` is the honest fallback, never a build failure.
- **Log lines no longer duplicate the card block.** An interactive `rivet run` repaints its
  cards in place by walking the cursor up; a `WARN` written straight to stderr between two
  frames put the count off by one and the block was printed again into scrollback (seen as
  "three rows for one leg" on the partner's run — the data was never read twice). While a
  renderer owns the screen, `log` lines go through its channel and land above the block.
- **The tmp-disk spill diagnosis says the counter is server-global.** `Created_tmp_disk_tables`
  counts every session on the server: the partner's baselines logged about one per SECOND of
  the production source's own traffic (45 in 42 s, 995 in 17 min), while ten keyset pages on a
  quiet stand log none (`mysql_keyset_pages_create_no_tmp_disk_tables`). The solo line no
  longer says "the source spilled to disk" as if the export did it.
- **A recipe and its stream typing one column apart is refused at config load.** The check
  ran on every `rivet run`, after the anchor; it is a pure config decision and now fails
  `rivet validate` / `check` / `run` when the config is read, with the same message.
- **`rivet doctor` keeps the CDC verdicts it already reached when a later probe fails.** Each
  engine's health probes appended to one list; a probe that died half-way (MySQL `SHOW BINARY
  LOGS` with `log_bin = 0`) replaced "log_bin is OFF — enable binary logging" with one generic
  failure blaming source auth. MySQL now stops before the retention probe when binlog is off,
  and the probe hint no longer names auth.
- Fixes: a MySQL CDC checkpoint kept `server_uuid` / `gtid_executed` only until the first
  captured transaction, disarming the wrong-server guard afterwards; `rivet check` graded a
  `mode: cdc` export as a table scan; a MySQL primary key wider than 1024 bytes was silently
  truncated by `GROUP_CONCAT` (one row per key column now); a load carrying a bare engine
  identity (`mysql`) was refused against its own qualified prior (`mysql:app.orders`) and vice
  versa — a bare identity is "table unrecorded", two qualified tables of one engine are still
  two sources; `rivet apply` no longer drops the recorded `pk`; a `<table>__changes` log now
  counts as occupying its warehouse table in duplicate-target detection; an incremental or
  CDC load that would adopt an earlier full-load table with a different partition as its
  change log is refused BEFORE the rename, not after; on SQL Server a
  label-cased `columns:` key (`Orders.price` on a `dbo.orders` catalog) typed the CDC stream
  but not its backfill leg — both are now narrowed by the configured table label; two captured
  tables sharing a leaf name (`sales.orders`, `archive.orders`) with a typed recipe are refused
  rather than sharing one table's `columns:`; a MongoDB backfill recipe must name the
  collection literally (`audit.events` is a name, not a schema); a state DB migrated by a
  newer rivet is refused by name ("schema v29, newer than this rivet knows") instead of
  "migration incomplete"; a qualified recipe key (`orders.price`) and a bare stream key
  (`price`) for one column are now seen as the same column by the type-conflict refusal, and
  a recipe declaring both spellings resolves to the qualified one deterministically; a chunked
  baseline leg whose recipe changed after a crash names `rivet state reset-chunks -e <leg>`,
  which now accepts the leg's name.

## 0.26.0 — 2026-09-14

- **`load: { partition }` — the warehouse table's partitioning, per table**
  ([ADR-0034](docs/adr/0034-load-table-spec.md)). `partition: { column: ts, granularity: day,
  expiration_days: 400, require_filter: true }` partitions the table the load writes by a DATE /
  DATETIME / TIMESTAMP column at `hour` / `day` / `month` / `year`; `{ range: { column, start,
  end, interval } }` buckets an INT64 column; `{ ingestion: day }` partitions by load time;
  `none` (the default) leaves the table flat. Rivet writes the BigQuery expression from the
  column type `rivet run` recorded (`TIMESTAMP_TRUNC` / `DATETIME_TRUNC` / `DATE_TRUNC` /
  `RANGE_BUCKET` / `_PARTITIONDATE`) — the config never carries SQL — and refuses a form the
  type cannot take (`hour` on a DATE, `range` on a TIMESTAMP). The change log inherits the
  table's partition through the rename, or takes it when rivet creates the log; it never
  requires a partition filter and never expires load-date partitions. A full load onto its own
  table with a different partition is refused naming both (the shape is read from `tables.get`
  and compared as metadata); a changed `expiration_days` / `require_filter` is applied in
  place. Before any job runs, the load reads the partition column's range from the Parquet
  footers and refuses a span over BigQuery's 4,000 partitions per job, naming the granularity
  that fits. On Snowflake `partition` becomes a leading `DATE_TRUNC` clustering expression
  (`range` / `ingestion` / the options are refused). The per-job Hive batching of the old
  export-`partition_by` loader path — unreachable since `partition_by` and `load:` exclude
  each other — is gone.
- **A change log follows a written `partition:` / `cluster_by:`; `rivet load
  --rebuild-changelog` re-partitions it.** With the defaults (`partition` absent,
  `cluster_by: auto`) `<table>__changes` keeps whatever shape it has. Once the config writes
  `cluster_by`, a log clustered otherwise is re-clustered in place (new rows land clustered,
  BigQuery re-clusters the rest in the background). Once it writes `partition`, a log
  partitioned otherwise refuses the load naming both keys and the bytes a rebuild reads;
  `rivet load --rebuild-changelog` copies the log in the declared shape with a billed query,
  checks the row count and swaps it in — never as a side effect of a scheduled load. A load
  that finds the remains of an interrupted swap (`<table>__changes__old` / `__rebuild`) stops
  before touching anything and says which to keep. A changed `expiration_days` is altered in
  place on the log as on the table.
- **BigQuery load jobs are inserted under a client job id.** A `jobs.insert` that times
  out or is refused transiently is sent again with the same id, so the statement never runs
  twice: a repeat of an insert that did land answers `409 Already Exists`, and the job is
  fetched and polled instead — in the dataset's location (`datasets.get`), since a single-
  region job cannot be fetched by id alone. Previously such a timeout failed the load outright.
- **A refused load never makes the table rivet's own.** A load that stops before touching
  the warehouse — a table rivet did not load, a shape that differs, a view under a full pass,
  a partition over budget, an interrupted rebuild's leftovers — is journaled as `refused`
  (`rivet state loads`), and only a load that reached the write (`failed` or `success`)
  counts for ownership. Previously the refusal's `failed` row made the foreign table rivet's
  own, and the next `rivet load` (a scheduler retry) overwrote or adopted it.
- **An incremental load never overwrites a table that already exists.** A run with no
  cursor to resume from holds the whole table (the first run after `mode: full`, after
  `state reset`, or on a lost state DB). It lands as a plain `<table>` only when that name
  is free; when a table is already there it is renamed into `<table>__changes` first and
  the run is appended to it, so rows the source has since deleted stay in the log. The
  overlap between the kept baseline and the re-read pass is at-least-once and the
  current-state view dedups it by key. Previously such a run replaced the table.
- **An incremental whole-table run onto its own view joins the change log.** After
  `state reset`, or on a stateless cycle that re-selects the first run, the run is appended
  to `<table>__changes` at least once (the view keeps the latest row per key) instead of
  refusing "a full pass cannot be appended" on every later cycle.
- **`pk: auto` forgets a key the export no longer reads.** A run that finds no source key
  (a `query:` export, a relation without one) clears the key an earlier run recorded, so the
  dedup view never partitions by a column of a table the export moved away from; a key
  `rivet init` recorded for a `query:` scaffold is kept. A `pk` column the export does not
  project is refused at plan time, not after the append.
- **A 0.25.0 incremental cursor is attributed to its column.** `rivet state` rows written
  before v26 carry no cursor identity; a keyset run's was recovered from its metrics, an
  incremental run's was not — so a changed `cursor_column` compared the new column against
  the old value (on MySQL: exit 0, zero rows, every run). The incremental run's key
  descriptor (`export_metrics.key_descriptor_json`, v18+) now attributes it, and the switch
  is refused naming both columns and `state reset` (MT6).
- **An unwritten `cluster_by` follows the table.** A full load onto its own table with
  `cluster_by` left at `auto` keeps the clustering the table has — a table an earlier
  release created unclustered is overwritten as it is, not refused after the upgrade. A
  written `cluster_by` still conflicts.
- **`--rebuild-changelog` carries the log's properties.** The copy takes the description,
  labels, friendly name, table expiry and KMS key of the log; a log with column policy tags
  or row access policies is refused, since a copy carries neither.
- **Partition budget and expiry corner cases.** A part without statistics no longer hides
  the span the other parts prove; an INT32-stored range column (PostgreSQL `integer`, MySQL
  `int`) is budgeted like INT64; `range` + `expiration_days` is refused when the config is
  read (BigQuery has no expiry for integer ranges); a change log partitioned on
  `_rivet_exported_at` — one value per run — never expires, like a load-date partition.
- **A wrong host or port in `url:` is named as such.** Every engine reported the driver's
  text ("failed to lookup address information…", or MongoDB's whole topology dump); a
  connection that fails before the server answers now says `cannot resolve host <host> —
  check the host name in url:`, `nothing is listening on <host>:<port>`, or `no answer from
  <host>:<port>`, with the driver's text after it. MySQL dials at open, so the message comes
  from `rivet init` / `rivet run` start, not from the first query.
- **`rivet init --include a b c`** — several globs after one `--include` / `--exclude`
  (the repeated form still works).
- **`load: { pk, cluster_by }` default to the source primary key** ([ADR-0034](docs/adr/0034-load-table-spec.md)).
  Both take `auto` (the default), `none`, or a column list. `pk: auto` is the primary key
  `rivet run` recorded, so an incremental / CDC load no longer needs `pk:` for a table with
  one; `cluster_by: auto` clusters the table the load writes (the full-load table or
  `<table>__changes`) on that key, skipping columns BigQuery cannot cluster and keeping at
  most four. An explicit `cluster_by` column BigQuery cannot hold is refused at plan time.
  `<table>__changes` is now clustered on `cluster_by` rather than always on `pk`.
  `rivet init -o` records each scaffolded export's key too, so a `query:` export — which
  `rivet run` cannot read a key from — also gets one.
- **An incremental export's first run lands as a plain table; the change log starts with the
  first delta.** A run that re-read the whole table (the first run, or one after `rivet state
  reset`) is loaded into `<table>` exactly like a full load. The first delta then renames that
  table to `<table>__changes`, adds `__op` / `__pos` / `__seq` (NULL on the existing rows) and
  puts the current-state view under the old name — no copy, nothing dropped, and the change
  log keeps the table's partitioning and clustering (a `require_partition_filter` is lifted,
  since the view reads the whole log). The same rename turns a full-load table into the log
  when a keyset export continues as incremental on the same key, or a CDC stream starts over
  it without `initial: snapshot`. Previously the first append copied the table into the log
  with a billed `CREATE TABLE … AS SELECT`, and after a full → incremental switch that copy
  duplicated every row the first run had re-read.
- **A load never touches a table it does not own.** A whole-table load onto an existing table
  proceeds only when the load ledger shows rivet loaded it and its partitioning and clustering
  match the config. A table rivet did not load, one whose shape differs (partitioned or
  re-clustered by hand, or `cluster_by` changed), or a view left by an incremental / CDC load
  fails the load naming the table and the difference, and nothing is changed. A CDC load that
  carries an initial snapshot over a table an earlier full load left is refused the same way:
  keep one baseline. Without a ledger (a stateless load) the table's shape is the only
  evidence, and the load says so. On BigQuery row counts come from table metadata, so a table
  that requires a partition filter can be counted.
- **`rivet load` no longer reads the source** ([ADR-0034](docs/adr/0034-load-table-spec.md)).
  A successful `rivet run` of an export in a config with a `load:` block records the
  column types it wrote and the source primary key in the state DB (schema v27,
  `export_load_spec`); `rivet load` plans the warehouse schema from that record and opens
  no source connection. A load with nothing recorded fails naming the export — after
  upgrading, run `rivet run` once before the next `rivet load`.

- **New: `settle` for `mode: incremental`.** `settle: { after: 1h, column: server_time }`
  exports a row only once it is older than `after` by the source clock — for rows the
  application keeps writing into after their insert, with no column that records it.
  With a separate settle column the cursor also stops below the first unsettled row, so
  an out-of-order commit is never skipped. MySQL, PostgreSQL and SQL Server.
- **Fix: changing an export's cursor no longer exports nothing, silently.** The stored
  cursor was keyed by export name alone, so a new `cursor_column` (or keyset →
  incremental on another column) compared the new column against the old value — on
  MySQL a zero-row match with exit 0, on every run. The cursor's column is now recorded
  (state schema v26) and a mismatch fails naming both columns and `rivet state reset`;
  cursors written by keyset before v26 are recognised from the run history.
- **Mode transitions are a contract** ([ADR-0033](docs/adr/0033-mode-transitions.md)): what
  an export inherits when it switches to incremental — a full pass after `full` /
  `time_window` / range `chunked`, a continuation on the same key after keyset, a loud
  refusal on a different column. `docs/mode-transition-matrix.yaml` covers 13 transitions
  on MySQL, PostgreSQL and SQL Server with live tests.
- **Fix: the first incremental / CDC `rivet load` after a full load.** The full load left
  `<table>` as a table, and the incremental load's `CREATE OR REPLACE VIEW <table>`
  collided with it (and its view would have hidden the full-loaded rows). The load now
  copies that table into `<table>__changes` as the baseline, checks the row count and
  drops it; it refuses, touching nothing, when the columns differ. BigQuery and Snowflake.

## 0.25.0 — 2026-08-30

- **New: `rivet state runs` and `rivet state finish-run`** — the frozen-prefix
  escape hatch. `runs` lists the run-status ledger (gc/cleanup's activity
  signal); `finish-run` terminal-stamps a row you KNOW is dead (hard crash with
  no successful successor — nothing else can release it now that supersession
  is success-only). The cleanup refusal names the commands.
- **CDC re-baseline loads now REFUSE instead of appending silently-wrong
  data.** A snapshot-carrying `rivet load` into a `<table>__changes` that
  already holds change rows hard-fails with a per-warehouse `TRUNCATE`
  prescription: a re-snapshot row cannot win the dedup against already-loaded
  changes (and no snapshot can express a PK deleted during the gap), so the
  view would silently keep serving pre-gap values. Stateless loads degrade to
  a note; an errored state store refuses (fail-safe).
- **Snapshot legs are anchor-stamped.** On checkpointed MySQL/SQL
  Server/MongoDB flows the `initial: snapshot` parquet now carries constant
  `__pos` (the CDC anchor) and `__seq = -1` columns, so a re-baseline orders
  correctly in the warehouse dedup. PostgreSQL-without-a-checkpoint and
  pre-existing snapshots keep the legacy NULL shape. Anyone querying
  `__changes WHERE __pos IS NULL` to find baselines sees the new shape.
- **`rivet validate` got stricter — previously-green runs can now exit 3.**
  CDC prefixes presence-check EVERY cycle's committed parts (the dataset is
  the union of run-unique manifests; deleting a historical part used to
  validate PASSED), and a declared part that is present at its size but does
  not decode as Parquet is VERIFIED-WRONG even when the manifest records no
  checksums. Budget accordingly: `--depth full` on a long CDC stream now
  honestly re-reads the accumulated history.
- **Resume verifies the destination.** A chunked resume re-exports committed
  chunks whose parts were deleted between attempts (destination probe + the
  M8 rewrite path); a keyset resume REFUSES over a deleted committed page
  (naming `rivet state reset`) instead of finalizing Success over a hole.
- **gc/census supersession requires a newer SUCCESS.** A failed or
  merely-running successor no longer retires a live run's marker; a failed
  run's parts are spared until a Success supersedes them (checkpoint resumes
  may still adopt them); dead `running` markers are retired via the
  terminal-ledger sweep once `finish-run`/the split stamp closes their rows.
- **New refusals of previously-accepted configs** (each was a silent
  misbehaviour): `format: csv` under a `load:` block; `load:` on a non-GCS
  destination (it silently listed a same-named GCS bucket); destination
  prefixes with a `..` segment or an embedded URI scheme; `--split` with
  `{date}`/`{run_id}` placeholders; equivalent checkpoint-path spellings; a
  MySQL CDC open whose server-identity query fails (no more unverifiable
  anchors); a MongoDB resume token whose `_data` is not a string.
- **`rivet init` generates case-exact configs.** Mixed-case tables route
  through a quoted `query:` (a `CaseTwin`/`casetwin` twin used to silently
  export the WRONG table's rows), SELECT columns are quoted per engine (the
  same twin bug at column level), Mongo always emits `table:` (hyphenated
  collections get an honest SKIPPED comment), and `-o` refuses to overwrite
  an existing file.
- **CSV: NULL and the empty string are distinct at last.** A present empty
  string renders as `""`; NULL stays the bare field (the PostgreSQL COPY
  convention). Existing consumers see different bytes for empty strings;
  DuckDB readers need `allow_quoted_nulls=false` to recover the distinction.
- **Secrets scrubbed from more places.** URL query parameters carrying
  token/password/api-key/signature families are redacted in errors and logs;
  a Slack webhook delivery failure no longer prints the webhook URL (its
  path IS the credential); load-path errors route through the redactor.
- Smaller: BigQuery DDL backticks every column (reserved-word columns
  survive); a set-but-missing `GOOGLE_APPLICATION_CREDENTIALS` is a loud
  error naming the path; `RIVET_BQ_ACCESS_TOKEN` now takes precedence over
  ADC resolution; `rivet check` preflight understands Mongo keyset
  (`page_size`) and stops sparse-alarming configs that took its own
  `chunk_count` advice; the doctor recognises MySQL's "Unknown database".

- **CDC memory budgets measure memory now, with an operator-visible surface.**
  `rollover_memory_mb` gained a default (256 MiB) so absence no longer means "no
  byte budget" — wide-row tables roll parts by resident size where they previously
  buffered to the row cap; part counts can change for such configs. The
  `RIVET_CDC_MAX_TX_*` caps are measured in RESIDENT cost (what the buffer actually
  holds) instead of a payload estimate that under-counted ~12.7x, so a transaction
  that slipped under the old 2 GiB figure may now refuse — the refusal was always
  the intent, the old number was not a guard. Zero is rejected for both rollover
  knobs at validation (`0` meant "roll a part on every transaction", not
  "disable"). `bytes_read` metrics return to approximately the released DECODED-payload
  unit (the old +32/event constant is gone — percent-level on realistic rows)
  and stay comparable with batch exports.
- **Opt-in transaction spilling (`RIVET_CDC_SPILL_DIR`).** A transaction past the
  cap can spill its tail to disk instead of failing (PostgreSQL/MySQL/SQL Server;
  MongoDB needs none by construction). Off by default: it moves the adapter's copy
  only (~11% of peak RSS measured on PostgreSQL), so the caps stay the honest
  guard. On the config-driven path every resolved location is config-anchored (the ad-hoc `rivet cdc` CLI anchors to the invoking shell's directory — the directory the operator chose).


- **A service-account key file is now minted IN PROCESS — `gcloud` is off the
  BigQuery path for it.** With `GOOGLE_APPLICATION_CREDENTIALS` pointing at a
  `service_account` JSON, rivet's shared Google auth seam
  (`destination::gcs_auth`) returned "not my shape" and the BigQuery loader
  shelled out to `gcloud` for a token. Rivet now builds the RFC 7523 claim set,
  signs it RS256 with the file's own `private_key`, and exchanges it for an
  access token itself — the same seam, so the GCS destination and the BigQuery
  loader mint from ONE implementation and a run's two legs act as ONE identity.
  Verified against a real service account: `INFORMATION_SCHEMA.JOBS_BY_PROJECT`
  records `user_email = rivet-export@….iam.gserviceaccount.com` for the load's
  jobs, with the `gcloud` fallback compiled to abort so a green run could not
  come from the subprocess. Two behaviour notes: a service account is billable
  on its own, so rivet no longer sends `x-goog-user-project` for it (the header
  would demand `serviceusage.services.use`, which the roles that grant a load do
  not include); and `external_account` / workload identity plus GCE metadata
  still use the `gcloud` fallback — an STS exchange rivet does not model, and a
  half-implemented subset would be worse than the documented subprocess. The
  crypto is `jsonwebtoken`, already in the tree via `reqsign`: zero new crates,
  zero added build time. Extension seam (ADR-0026): a WIDENING, not a break —
  `AdcUserTokenLoader` / `try_authorized_user_loader()` keep their names and
  signatures and gain `credential_kind()` / `principal()`.

- **A multiplex CDC export (`mode: cdc` with `tables:`) can now be loaded.**
  The config `rivet init --mode cdc` emits for a whole schema carries no
  `table:` or `query:`, so `rivet load` bailed on it outright ("must specify
  exactly one of 'query', 'query_file', or 'table'") and `rivet check --json`
  silently dropped its `columns` block. Both halves now fan out per table: the
  type report emits one document per table (with a new `table:` field and a
  `cdc/orders` display name), and the loader builds one plan per table — its
  own warehouse table, its own `<base>/<table>/` staging prefix. That prefix is
  the load-critical half: the manifest listing is recursive, so N plans sharing
  one base prefix would each sweep in every sibling table's parts and merge N
  source tables into one warehouse table with every count agreeing.

- **BigQuery loads no longer need the `bq` CLI (or the Google Cloud SDK) on
  PATH.** `rivet load --target bigquery` talks to the BigQuery JSON API
  directly over HTTPS, using the same Application Default Credentials rivet
  already uses for GCS — one Google auth path, not two. A container or CI image
  that installed the Cloud SDK only for rivet can drop it. Job labels, the
  4,000-partition batch split, `PARSE_JSON`, and the partition-quota error hint
  are unchanged; error messages now name the BigQuery job id. If ADC is a user
  credential with no usable refresh grant, rivet still asks `gcloud` for a token
  when it is present, and honours `RIVET_BQ_ACCESS_TOKEN` when it is not.

- **`rivet load` no longer shells out to itself.** The load planner obtained
  every column's warehouse type by SPAWNING `rivet check --target X --json` and
  parsing the child's stdout; it now calls the same resolver in process
  (`preflight::collect_type_reports`, the function that command renders from).
  Version skew between the loading binary and the type-resolving one is gone by
  construction, so the `--rivet-bin` flag that existed only to mitigate it is
  **removed** (passing it is now an error — it had no other use), and the config
  is parsed ONCE instead of twice with two different `${VAR}` resolutions. The
  plan also keeps the resolver's whole `TargetColumnSpec` — `autoload_type`, the
  note and the L5 `cast_sql` were silently dropped by the four-field JSON mirror.
  `rivet load`'s planning step is now reachable from offline tests for the first
  time.

- **ADR-0028: one finalize seam for the export tail.** The post-write tail
  (manifest schema-fingerprint pin, `on_schema_drift` gate, Form-B checksum
  harvest, shape-drift warn) is now applied exactly once, at
  `finalize::finalize_export` — called by the dispatcher between the runner
  returning and `finalize_manifest` — from a `CommitLedger` the runners feed as
  they commit. Previously every export runner re-assembled that tail by hand,
  which is how a feature wired into one runner ended up silently absent on the
  others (the recurring runner-bypass class: the keyset/mongo drift-gate miss,
  Form-B computed-then-discarded on the large-table runners). Runners now only
  feed the ledger; the ordering constraints live in one place. Behavior is
  unchanged except keyset/mongo manifests now also carry the dest-schema
  fingerprint single mode always recorded (uniform pin at the seam).

- **`rivet plan` is now READ-ONLY without `--annotate-waves`.** It computes and
  prints the advisory schedule (and the reviewable plan artifact) but no longer
  touches your config file unless you pass `--annotate-waves`. Previously, plan
  gated only the *overwrite* of an existing `wave:`/`parallel_safe:` behind the
  flag but still SILENTLY ADDED those fields to any export that lacked them — so
  a read-only-looking `rivet plan` mutated a fresh config (the ADD-arm of the
  0.24.4 config-clobber incident, whose overwrite half `--annotate-waves` was
  introduced to require consent for). Now config mutation is a single explicit
  opt-in: no flag ⇒ no write, present field or absent. `--annotate-waves`
  (over)writes the whole schedule as before. `rivet apply` is unaffected —
  exports with no `wave:` run last, as one implicit final wave.

- **Keyset part filenames no longer repeat the export name.** Parts landed as
  `exports/<export>/<export>_<export>_<stamp>_pk_w3_2.parquet` because the
  keyset name format prepends the export name AND derives its run-unique middle
  segment from the run id, which is itself `<export>_<stamp>`; its three sibling
  runners use a fresh stamp and never doubled. Run-uniqueness (the millisecond
  stamp) and retry-overwrite (the tag is stable within a run) are unchanged, and
  nothing parses the prefix — the `_pk_w` / `_keyset_` suffix readers key off is
  untouched. Existing files are not renamed; new runs write the shorter name.

- Internal, no behaviour change: the two orchestrator entry points now share one
  post-plan execution script, the ~800-line load orchestrator moved out of the
  CLI dispatch module, and the state / manifest / preflight seams were split
  along the same lines. Test-harness and CI-gate hardening rides along.

## 0.24.5 — 2026-08-19

Product fixes surfaced by the harness-conceptual audit ("does rivet verify
against the source, or against its own counters?") and the coverage passes
that followed it:

- **reconcile now records the source COUNT the run already paid for** and its
  report names its own evidence: the right-hand number is rivet's RECORDED
  per-window count, never a re-read of the parts, and the report says so and
  points at `rivet validate --depth full` — the check that does read the files.
  The one code path carrying the source count into the manifest was dead
  (`set_source_row_count` was cursor-gated); full/chunked runs now carry it.
- **`rivet cdc --max-events` could wedge a checkpointed NDJSON run forever**:
  the cap broke on the event count alone, so a transaction longer than the cap
  held no commit boundary to checkpoint — every run re-read the same position
  and re-printed the same prefix. The cap now defers to the first commit
  boundary past N (the semantics the config field always documented), matching
  the file sink. Nothing was ever lost — the failure mode was no progress plus
  duplicates, never a skip.
- **a corrupt/foreign CDC checkpoint no longer aborts the run** (fuzz find):
  a `_data` resume-token field sitting beside foreign keys reached an
  `unreachable!` panic inside the bson deserializer; with `panic = "abort"`
  that took the whole process down. The decoder now deserializes from `_data`
  alone and errors cleanly on every malformed shape.
- **one broken view no longer fails every schema-wide MySQL `rivet init`**:
  a view whose base table is gone stays listed in the catalog with zero
  columns, and the MySQL arm of the schema scan — alone of the three engines —
  aborted the whole scan on it. All three arms now share one `scan_step`
  tolerance: skip exactly the listed-but-vanished shape, abort on any real
  error (a scan that shrugged off a connection drop would emit a silently
  truncated scaffold).
- **the concurrency governor reads pressure the export cannot inflate**
  (0.24.5 carries the follow-through of the #229 rewrite): per-engine
  write/redo counters, idle canaries on all three engines asserting the #229
  shape (a shed that never recovers) stays impossible, an end-to-end shed
  proof on the parallel checkpoint runner including the journalled
  `ParallelismAdjusted` record, and the pool-level canary — `apply --pool`
  with the governor armed, the exact field-incident combination, delivering
  every row with no walk toward the floor.
- **multi-table SQL Server CDC capture** is exercised end to end (the first
  multi-table capture test, through the canonical Rig).
- test-hook vocabulary grew a fourth primitive: `RIVET_TEST_PAUSE_AT`
  pauses the product at its own sequence point (with a marker-file handshake),
  so concurrency-window fixtures wait on a condition instead of racing
  rivet's startup with a clock.

Harness/CI (the larger half of this release by commit count): every coverage
ledger in docs/ now admits zero gaps and each ratchet is at its floor; the
azurite round-trip closed the destination matrix; per-column NULL profiles
(MSSQL) and per-field presence profiles (Mongo) give the CDC matrices
engine-independent oracles; the CDC CLI's untested flags (`--rollover`,
`--stream`, `--source-env`/`--source-file`, `--format csv`) are covered with
RED-proven tests; `apply --pool --split` into a cloud prefix is proven against
the manifest-sidecar clobber (RED: 150001 of 300000); the workflow service
stacks, LiveService ports, and CLI flag coverage are now derived-and-guarded
rather than hand-typed; and a rig-adoption ratchet freezes bespoke test-runner
sites at today's counts, shrink-only.

## 0.24.4 — 2026-08-11

Silent-loss hardening of the `apply --pool --split` GA (#167), driven to convergence:
a multi-agent bughunt found the defects, an adversarial review caught an incomplete fix,
and two consecutive fresh rounds then came up empty. Every "Fixed" defect below reported
a successful run while the data was gapped, duplicated, or about to be deleted — and none
changes a config or an output format.

### Added

- **Extension seam (ADR-0026): `rivet::google_auth`** —
  `AdcUserTokenLoader` and `try_authorized_user_loader()` are now `pub`.
  `reqsign` resolves service account → impersonated → external account → VM
  metadata and has NO `authorized_user` arm, so every native Google client
  needs this loader or it authenticates in CI and fails on a developer
  laptop. It was already implemented here for the GCS destination; exposing
  it lets `rivet-pro`'s native BigQuery client delete its own copy — which
  had surfaced the token endpoint's error body (Google echoes the submitted
  `client_id`/`client_secret` back in some failure modes), kept the secrets
  un-zeroed, and invented a lifetime when `expires_in` was absent. Additive:
  nothing existing changed shape.

### Fixed — the run said success and the data disagreed

- **A keyset `chunk_checkpoint` crash-resume duplicated a page** (measured live: 1300 rows
  declared for a 1000-row table). A crash in the `after_manifest_update` window — the part's
  `file_log` row written but the cursor not yet advanced — left the resume re-reading an
  already-committed page while its rehydrated copy was also declared. The root fix is a new
  **cursor-atomic checkpoint** (state schema **v25**): each keyset page stamps its high-water
  key into the `file_log` row of its last part, so a crash-recovery resume reconciles the
  cursor from the committed parts and NEVER re-reads a committed page. Loss-safe by
  construction (a mid-page crash falls back to a recoverable dup, never a loss). NOT
  split-only — any keyset export with `chunk_checkpoint` was affected; `--split` forced it on.
- **A `--pool --split` Full load could gap AND duplicate rows** across two split generations
  of equal size. The coherence guard only counted bottom/top/plain units; two generations at
  the same unit count but different boundaries, with an interior unit substituted from the
  older generation, passed it while the windows no longer tiled. Now a tiling check (the
  multiset of non-None lower bounds must equal the multiset of upper bounds) refuses it.
- **Split siblings superseded each other's `running` markers**, so a later-started sibling
  finishing first made an earlier, still-live sibling look inactive — and a cross-host
  `rivet load --gc-orphans` then deleted the live sibling's in-flight parts. Concurrent
  split siblings are now excluded from supersession; a crash successor (same unit name)
  still supersedes correctly.
- **A trailing split crash dropped the widened tail** on the parallel-keyset runner: a
  reconstruct after the top units hard-crashed widened the tail unit's window but resumed its
  stale, narrower ranges. The open tail now runs fresh when its ordinal left no manifest.
- **`gc_orphans` deleted parts a chunk-checkpoint resume was reusing** — a Failed run's parts
  are adopted (not re-exported) by the resume, so they are now spared while a live run of the
  same export may be adopting them.

### Fixed — the diagnostic cried wolf

- **`rivet check` reported a false UNSAFE** on a `mode: chunked` + `table:` export whose
  chunk column the planner auto-resolves to the single-integer PK: preflight ignored that
  resolution, probed nothing, and told the operator to "create an index" on an already-indexed
  PK. All three engine diagnostics now resolve the same PK the planner would.

### Internal

- Refuse a synthesized split-unit name that collides with an existing export (would otherwise
  silently drop that export's table); doc-honesty corrections (Mongo init gate, CDC
  `single_event_commit` contract, the split resume "overwrite in place" claim); a dead mask
  clause removed. Every fix ships a RED-proven regression test; the split guards are registered
  in `docs/pool-split-matrix.yaml`. `--pool` was clean throughout; `apply --pool --split`
  (#167) is now converged.

## 0.24.3 — 2026-08-07

Nine silent-loss fixes, one loud refusal, and the layers that found them. Every
defect here reported success while the data was wrong, missing, or about to be
deleted — none of them changes a config or an output format.

### Fixed — the run said success and the data disagreed

- **`_rivet_row_hash` failed on every named-timezone timestamp.** Arrow refuses
  to render `Timestamp(_, Some("UTC"))` — the only form rivet emits — without
  the `chrono-tz` feature, so `meta_columns.row_hash` errored on any temporal
  column. On a real MySQL config that cost 63 of 65 exports. The feature is on,
  and the type matrix now runs through every value consumer per engine.
- **The uniqueness check silently skipped every value it could not render** —
  it reported "no duplicates" over rows it never examined. An unrenderable
  PRESENT value now fails the check loudly.
- **An unreadable range bound exported ZERO rows as `success`.** A `min`/`max`
  the bound prober could not parse collapsed to an empty window instead of an
  error; a whole table could vanish behind a green run.
- **A partial or filtered unique index was accepted as a keyset key.** Keyset
  pagination over `WHERE`-filtered index entries pages only the indexed subset;
  the planner now requires a full unique index (`indpred IS NULL` /
  `has_filter = 0`).
- **`scale: 0` bypassed the lossy-down-scale guard** — a decimal column
  override to scale 0 truncated `1.05` to `1` silently, on both the i128 and
  i256 paths. Both twins now refuse, and both are tested.
- **A NULL cursor cell froze the incremental cursor forever.** The cursor
  advanced from the last row of each batch; a NULL there kept the old boundary
  and every later run re-read from it. The cursor now advances from the last
  NON-NULL cell.
- **SQL Server CDC dropped 100% of a table's events on a case-only name
  mismatch** while the checkpoint advanced past them. The adapter now resolves
  identity through `cdc.change_tables` and refuses a table the catalog spells
  differently — before the checkpoint moves.
- **MySQL CDC captured NOTHING under `binlog_transaction_compression = ON`**
  and said nothing: the reader matches event types individually and a
  compressed transaction hides them all inside one `Transaction_payload_event`.
  Measured: anchor, insert two rows, resume ⇒ 0 of 2, empty stderr. The run now
  REFUSES with the setting named and the retention alternative spelled out.
- **A deterministically failed chunk was retried to the attempt cap.** A
  permanent error (SQL syntax, missing column) burned every attempt with the
  same failure; `fail_chunk_task` now distinguishes retryable from permanent.

### Fixed — one layer up

- **A healthy no-op run invalidated its own prefix:** a `skipped` run with no
  parts overwrote the manifest, making the previous good delivery unverifiable
  (`[RIVET_VERIFY_SUCCESS_STALE]`). It now leaves the prefix's manifest alone —
  and a skipped run that DID commit parts still describes them.
- **`rivet apply` of a chunked plan ignored `on_schema_drift`** — the gate was
  wired into the single runner only. The runner-bypass class, again; the
  chunked path now runs the same drift check.
- **`rivet check` blessed two configs `rivet plan` refuses** (`query:` +
  `chunk_size_memory_mb`, `query:` + `chunk_by_key`). The rule now lives in ONE
  function (`plan::build::chunked_without_table_error`) asked by both, so the
  preflight and the runner cannot drift apart again.
- **`cleanup_source` deleted source rows without asking the run ledger** — a
  concurrent extract's in-flight prefix could be wiped. The wipe is now gated
  on the state store's run-status, like `gc_orphans`.

### Added

- **`strategy_snapshot` (state schema v22, SQLite + PostgreSQL):** `rivet init`
  records the table shape each strategy decision was derived from — row
  estimate, key span, index — so a strategy is reproducible and auditable
  after the fact.
- **The whole journey as one gate matrix:** `plan → apply → run → validate →
  load` across `pipeline × lifecycle × store × state × engine` (144 declared
  cells, 76 runnable, every `na` with a written reason), with the flag surface
  rotated per cell and `--rerun-failed`. `make release-oracle-full` assembles
  the environment and judges the release; the previous-release baseline is the
  DOWNLOADED asset, never a rebuilt parent.
- **Independent read-back oracles in the live suite:** row counts, ids,
  per-column and schema claims verified through DuckDB — a decoder rivet does
  not link — instead of re-reading outputs with the code that wrote them.

## 0.24.2 — 2026-08-05

A durability-accounting release. Every fix here is a case where rivet did the
work correctly and then mis-recorded it — the data was on disk, the source was
advanced, and the run's own books said otherwise. Nothing in this release
changes a config or an output format.

### Fixed — silent data loss

- **A text UUID went 100% NULL.** The `FixedSizeBinary(16)` cell builder nulled
  anything that was not exactly 16 bytes, and PostgreSQL's `test_decoding`
  renders a uuid as 36 characters of text — so the whole column was NULL while
  every count and sum check passed. Both the builder and the value checksum now
  parse the text form, because fixing only the builder would have turned correct
  exports into checksum failures.
- **A dropped replication slot was silently recreated at the CURRENT WAL
  position** whenever no checkpoint was configured, skipping every change since
  the slot went away. It is now refused.
- **`NaN` / `±Infinity` were nulled by a string column override** — the one path
  that could still carry them.
- **SQL Server date-window literals depended on `DATEFORMAT`,** so a server not
  running `us_english` read every window wrong.
- **The value checksum annihilated duplicates,** which meant `rivet validate`
  verified nothing on any table with repeated values.

### Fixed — the run's books disagreed with the disk

- **A failed CDC run reported 0 rows over parts it had already committed and
  ACKED.** The drain rolls many times per run; an error discarded the manifests
  entirely, so the metric row read `failed, 0 rows, 0 files` while the object
  store held the parts and the source had moved past them. An operator reading
  that re-runs for changes the log no longer has. `run_to_files` now returns what
  it made durable alongside the outcome.
- **The parallel-keyset and Mongo-parallel drains bailed ABOVE their own
  `record_part`,** handing the retry guard a zero while parts sat on disk.
- **A resumed run's durable parts were hidden by a stale manifest** —
  rehydration ran only when no manifest existed.
- **An unwritten manifest reported success.** It now fails the run.
- **`rivet load` recorded an IN-FLIGHT run as consumed,** stranding every part
  that run wrote afterwards.

### Fixed — writer and reader addressed different places

- **`rivet apply` wrote its ledger to the current working directory.** The
  chunk-checkpoint worker was handed an empty config path, which resolved to
  `./.rivet_state.db` — so a resumed run found its chunks complete and its file
  log empty, and declared a zero-part manifest over parquet already on disk.
- **`mode: cdc` never expanded `{date}` in a destination.** Expansion is a side
  effect of building a plan, and the CDC path returns before `build_plan`, so the
  drain created a directory named, literally, `{date}` while `rivet validate`
  resolved the template to today's date and reported an empty destination.
- **Concurrent writers into one local prefix deleted each other's staged
  files,** because each staged its write under a name derived from the final key
  alone.

### Fixed — state backends

- **Shape tracking never worked on the PostgreSQL backend at all** — the code
  ran, runs succeeded, and `export_shape` stayed empty on one backend while
  filling on the other.
- **Migration v21 was missing from the PostgreSQL ladder,** and nothing offline
  said so.
- **Parallel writers against an empty backend killed each other's migrations.**
  They are now serialised.

### Added — verification

- **An independent read-back oracle.** Completeness claims across the live suite
  now go through DuckDB, a decoder rivet does not share, instead of re-reading
  outputs with the code that wrote them.
- **A blessed-path gate cell:** `init → doctor → check → plan → apply → validate
  → reconcile` in ONE traversal, per engine × read strategy × store × state
  backend, asserting every artifact and comparing source, manifest and DuckDB.
  Measured before adding it: no test in the repository drove even three of those
  five subcommands in a single body.
- **State-backend parity read by one decoder.** DuckDB attaches the SQLite file
  and the Postgres store in a single session, so a surviving difference is data
  rather than rendering.
- **A full BigQuery cycle** in the gate: export to real GCS → load → verify by
  `bq query` → drop, with the drop verified rather than assumed.

### Fixed — fixtures and the gate itself

- **The canonical seed was never uniform.** The default profile called SQL-side
  `random()` in five places, and the two engines that WERE deterministic
  disagreed with each other (MySQL wrote `bio` when `i % 3 = 0`, SQL Server when
  `i % 3 <> 0`). `seed-release` also named two engines and skipped SQL Server.
  All three SQL engines now produce a byte-identical fixture, verified by
  exporting each and hashing the parquet through DuckDB.
- **`dbo.orders` had two owners** with incompatible schemas, one of which
  DROP+CREATEs; the init-time probe is now `dbo.planning_probe`.
- **Three false-greens in the release gate:** an unreadable state-DB query
  scored as clean, the GCS concurrency leg rendered a verdict without counting
  rows and then deleted the evidence, and two empty parity profiles "agreed".

## 0.24.1 — 2026-07-31

### Fixed

- **`rivet load` refused its own CDC prefix.** 0.24.0's cross-run manifest
  summing put the snapshot leg's synthesized export name
  (`{export}__snapshot_{table}`) in front of the shared-prefix guard for the
  first time, and the ordinary `initial: snapshot` → drain → `load` flow failed
  with "the load prefix holds manifests from 2 distinct exports". The guard now
  compares export **families** — the snapshot leg folds to its parent
  (`manifest::snapshot_family`); a snapshot leg of a *different* export is
  still refused. Found live by a downstream re-extraction migration. (#138)
- **Release oracle: the `cdc[mongo]` cell could never run.** The gate's mongo
  helper hardcoded in-container credentials the repo compose does not have
  (`mongo-rs` runs without auth), so every armed run died on "Authentication
  failed" — invisible while the cell stayed SKIPped. The helper now carries the
  caller's URL auth/db through and falls back to the legacy `mongo` shell on
  4.4 images. All four `cdc[*]` cells now run and pass. (#138)

## 0.24.0 — 2026-07-31

### Changed — BREAKING

- **`exports[].content_hash` is removed.** A config that still declares it now
  fails to load (`deny_unknown_fields`). The block existed so the audit's source
  side could recompute the value IN SQL, which forced SHA-256 (the only digest
  every warehouse exposes), a 15-hex truncation, one fixed UTC-second timestamp
  format, and a loud refusal of floats, decimals and booleans — types with no
  text form five engines agree on.

  That premise is gone: the auditor now re-extracts the sampled rows through the
  ordinary batch path and re-renders them with the extractor's own function, so
  agreement is a property of running one piece of code twice rather than of five
  SQL dialects being kept in step. With no cross-engine treaty to keep, a second
  hash has no job.

  **Migration:** replace

  ```yaml
  content_hash:
    pk: id
    cols: [status, updated_at]
  ```

  with

  ```yaml
  meta_columns:
    row_hash: [id, status, updated_at]
  ```

  The column changes name and type — `__content_hash STRING` becomes
  `_rivet_row_hash INT64` — and the value is NOT comparable across the two. No
  SQL can convert one to the other: the new value is produced by rivet's
  extractor, so an existing warehouse column can only be repopulated by
  re-extraction. Decimal and boolean columns may now be covered; they were
  refused before because no two engines render them identically, and nothing
  renders them but rivet now.

  `sha2` and `hex` drop out of the dependency tree. (MD5 stays — that is GCS
  part-body integrity, unrelated.)

### Added

- **GIF currency is a release gate.** `dev/release_oracle/gifs.py` compares each
  tape's rivet invocations against the CLI's actual surface — help text and
  scaffold — through `docs/gifs/surface.lock.json`, so a GIF that documents a
  flag the binary no longer has fails the gate before the tag rather than after
  it. Fingerprinting the surface rather than the rendered bytes keeps the check
  deterministic; re-render with `python3 -m dev.pytools.render_gifs`.

- **`gc_survival` in the release gate.** Three arms per engine: crash debris is
  collected, a live run's unmanifested parts are spared, and manifested parts are
  never touched.


- **`meta_columns.row_hash` accepts a column list** (`row_hash: [id, status]`)
  as well as `true`. A declared set is recorded in the run manifest, so a reader
  can check what the hash covers instead of inferring it from the query; `true`
  keeps meaning every projected column. A name outside the projection now fails
  the run rather than being skipped.

- **`_rivet_row_hash` is emitted on the CDC drain**, over the same data columns
  the snapshot leg hashes. Both legs write one `__changes` log, so a column only
  one of them produced would leave half the table NULL.

### Fixed

- **`_rivet_row_hash` was not injective — different rows could share a hash.**
  Cells were joined with a bare `0x1f` and no length, and containers were
  canonicalised from Arrow's *display text*, where elements join with `", "` and a
  NULL element renders empty. Measured on the released 0.23.1 binary, hashing only
  the affected column:

  | value | 0.23.1 | now |
  |---|---:|---:|
  | `['a, b']` | `3183735681115164839` | `-3174247791433624734` |
  | `['a','b']` | `3183735681115164839` | `-8270860736070407760` |
  | `[NULL]` | `2593065788487682130` | `-644691579053858169` |
  | `['']` | `2593065788487682130` | `8073291495565291491` |
  | `[]` | `2593065788487682130` | `4938194412766331533` |

  Five distinct values, two hashes. The same shape hits scalars whose text
  contains `0x1f`: `(a="x\x1f", b="y")` and `(a="x", b="\x1fy")` both hashed
  `-7288205783345698746`. Cells are length-prefixed now and containers
  canonicalise from their CHILDREN, never from rendered text.

  **Affects 0.23.x wherever `meta_columns.row_hash` was set** (opt-in, default
  off). The source columns were exported correctly; what is wrong is the derived
  column — and specifically the one whose job is to prove two rows differ, so a
  consumer that dedupes or audits by it treats distinct rows as identical. The
  values cannot be repaired in place: re-extract the covered rows.
  `ROW_HASH_RENDER_ID` moves to `xxh3-128-i64-arrow-display-us-v2` so old and new
  values are labelled and cannot be mistaken for one another — note that EVERY
  value changes, not only the colliding ones.

- **A declared BigQuery load silently dropped the meta columns.** The load plan
  gave no spec to either extraction-written column, so neither reached the
  warehouse — and nothing said so. Measured end to end against a real dataset on
  0.23.1: the parquet in GCS carried
  `['id','name','amount','_rivet_exported_at','_rivet_row_hash']`, the BigQuery
  table ended up with `['id','name','amount']`, and the run reported
  `columns=3 … integrity ✓ … LOAD OK, rows_loaded: 3`. The integrity check
  compares ROW counts only, so a missing column cannot fail it. Both columns now
  get a spec — same fixture, same run: `columns=5`, and the values land
  (`n=3, hashes=3, stamps=3`).

  **Affects 0.23.x.** Snowflake failed loudly instead — `COPY INTO` named a column
  the table lacked — so the silent variant is BigQuery-specific.

- **A plan artifact written by an older rivet stopped being applicable.** The
  resolved plan gained a required `verify` field on 2026-06-02; three of its
  siblings in the same struct carry `#[serde(default)]` with comments saying
  "for old artifacts", and this one did not. Every `plan.json` a user already
  had on disk failed with `missing field \`verify\``, which is precisely what
  the frozen v0.7.5 fixture exists to catch — and the fixture's own compat
  suite could not see it, because (as its module doc explains) it validates the
  JSON SHAPE of the fixture rather than deserializing it through the current
  type. So it asserted the fixture against itself and passed for two months.
  `verify` now defaults to `Size`, the pre-field behaviour. The new guard lives
  beside the type where it can call the real deserializer:
  `every_frozen_plan_artifact_still_deserializes` (RED without the default,
  while the JSON-shape suite stays green on the same mutant).

- **`rivet apply` re-detected chunk boundaries instead of replaying them, on the
  sequential path.** `apply` exists to execute a `PlanArtifact` exactly as
  planned, and its module doc says so: "Execute using `ChunkSource::Precomputed`
  so chunk boundaries from the artifact are replayed without re-running `SELECT
  min/max` queries." Both PARALLEL branches honoured that. The sequential branch
  went through `run_with_reconnect`, whose signature carried no chunk source, so
  `run_export` fell back to `ChunkSource::Detect` and derived windows from live
  data — silently, and differently from the plan whenever the table had changed
  since planning. The source is now threaded through
  `run_with_reconnect` → `run_export`; `rivet run` passes `Detect` explicitly at
  the call site. Regression:
  `apply_replays_precomputed_chunks_on_the_sequential_path` (RED against the
  restored fallback: the Detect path probes the source and the test's source
  double refuses).

  **Affects every release since 0.10.0** — the fallback was there the day
  plan/apply landed (2026-04-14). Measured on the released 0.23.1 binary rather
  than read from the code, which turned up one more broken path than the fix was
  first credited with: against a table grown from 150 to 300 rows between plan and
  apply, plain chunked AND `chunk_checkpoint: true` both produced 6 files / 300
  rows where the artifact pinned 3 windows / 150 rows. `parallel:` replayed
  correctly. `full` and `keyset` artifacts pin no ranges at all, so apply re-reads
  by construction there, and the incremental cursor-drift guard refuses a stale
  plan as documented (snapshot 149 vs current 299). Nothing was lost or corrupted
  — the run covered a different SCOPE than the plan approved.

- **A run-integrity violation produced no signal at all in release builds.**
  `check_post_run_invariants` asserts that each runner applied its per-runner
  facades — the `on_schema_drift` gate ran, Form-B column checksums were
  harvested — by checking the telltales they leave on the summary. It was gated
  behind `cfg!(debug_assertions)`, and `[profile.release]` sets no
  debug-assertions, so in the binary users run the check was compiled out
  entirely: a run that skipped the drift gate and recorded no checksums looked
  exactly like a clean one. The check now runs in every build; only the reaction
  differs. Debug/CI still panics, release logs a `warn` naming the run as one
  whose integrity records are incomplete, and the data (already committed) is
  left alone.


- **An existing warehouse table's schema is reconciled by `ALTER TABLE … ADD
  COLUMN IF NOT EXISTS`, never by replacing the table.** `CREATE TABLE IF NOT
  EXISTS` is a no-op on a table rivet did not create, so its next `LOAD DATA`
  declared columns the table lacked and failed. Overwriting instead would have
  imposed rivet's schema on data rivet does not own.

- **The load plan emits a column spec for every extraction-written meta column**
  — `_rivet_row_hash` (the target's own 64-bit integer) and `_rivet_exported_at`
  (its instant type). They are written at extraction, so they are in every
  Parquet part but absent from the source column report; without a spec the
  created table lacked the column and the first load failed on a schema
  mismatch, after the extract had already been paid for.

- **The row hash's canonical bytes are length-prefixed per field, not
  separator-delimited.** The old framing was not injective, so two DIFFERENT
  rows could produce one hash: `("a\x1f", "b")` and `("a", "\x1fb")` built the
  same bytes, and a NULL was indistinguishable from a value rendering as a
  single `\x00`. Control bytes are legal in every engine's text type, so this
  was reachable data. `ROW_HASH_RENDER_ID` moves to
  `xxh3-128-i64-arrow-display-us-v2`; a reader that recomputes the hash refuses
  a rendering it does not know rather than comparing different bytes.

- **A nested column (`array`/`struct`/`map`) is now REFUSED by `row_hash`
  instead of hashed ambiguously.** Arrow's rendering of a list is itself lossy —
  it joins elements with `", "` and renders a NULL element as the empty string,
  so `["a, b"]` and `["a","b"]` render identically, as do `[NULL]`, `[""]` and
  `[]`. A PostgreSQL `text[]` reaches that path, so a row whose array changed
  kept its old hash and change detection skipped it. No framing can fix an
  ambiguity inside a field's own text; the run now fails naming the column and
  the escape (`meta_columns.row_hash: [col, ...]`). Hashing nested values
  structurally is the follow-up.

- **`cdc.initial:` on an engine with no server-side anchor is refused at config
  load when `cdc.checkpoint:` is missing**, for every mode rather than by naming
  one. The checkpoint file IS the anchor on MySQL and SQL Server, and
  `ensure_anchor` requires it for any `initial:` mode — so a mode the config
  check did not cover only deferred the failure to mid-run, reported as an anchor
  error instead of the missing setting it is.

- **The chunk-plan fingerprint is length-prefixed rather than `\x1f`-separated.**
  `base_query` is arbitrary operator SQL and may contain the separator, so one
  plan's text could imitate another's field boundaries — and a fingerprint match
  makes a resume ADOPT the prior run's chunk table, reading windows planned for a
  different query. A mismatch is the safe direction (it refuses to resume), which
  is also why re-framing is safe: an in-flight resume across this upgrade asks
  for a chunk reset instead of adopting the wrong plan.

- **An existing Snowflake change log is reconciled by `ALTER TABLE … ADD COLUMN
  IF NOT EXISTS`**, like BigQuery's. The reconciliation lives in each adapter, so
  shipping it on BigQuery alone left Snowflake with `CREATE TABLE IF NOT EXISTS`
  (a no-op on an existing table) followed by a `COPY INTO … (<declared
  columns>)` naming a column the table lacks — every CDC load onto a
  pre-existing log failing with `invalid identifier`, after the extract.

### Changed

- **The developer tooling is Python.** The 68 shell scripts under `dev/`,
  `docs/gifs/` and `scripts/` are replaced by `dev/pytools/` and
  `dev/release_oracle/`, driven through `python3 -m dev.pytools.<tool>` /
  `python3 -m dev.release_oracle`. Three of them remain because a container image
  chooses their interpreter, not rivet: `dev/cdc/primary-hba.sh` (the postgres
  entrypoint runs only `*.sh` in `docker-entrypoint-initdb.d`, so the extension
  IS the contract) and the two Airflow recipe init assets, which run in images
  with no python at all. CI, the Makefile, the pre-commit hook and the live
  source-parity tests call the modules directly.

  (`dev/stand/{up,verify}.sh` also live in the tree, but they were never part of
  the ported set — the version-matrix stand arrived separately and is committed
  as its own thing.)

  The port was not a transliteration: each module records, at the site, the
  shell defect it removes. Among those that were silently wrong — a `case` with
  no default arm that started nothing and waited for nothing; `exit` inside
  `$(…)` killing only the subshell; a staging script that printed "Staged …" and
  exited 0 after a failed `cp` (which is why the caller's status check could
  never fire); `seed_pa_audit_all.sh` reporting an empty row count as success;
  and, on macOS bash 3.2, `local x=$1 y="…${x}…"` on one line resolving `${x}`
  against the ENCLOSING scope, which made the release gate's independent
  read-back return empty for every CDC engine.

### Fixed — tooling

- **The PR matrix gate could not fail.** `python3 -m dev.pytools.matrices
  --tier=pr … | tee run.log` exited with `tee`'s status, and GitHub Actions runs
  `run:` under `bash -e` WITHOUT pipefail — so whatever the matrices reported,
  the step passed. (Inherited shape: the shell line it replaced had the same
  pipe.) The step now sets `shell: bash` and `set -o pipefail`.

- **The release gate blamed rivet for its own connectivity.** The CDC
  state-parity cell read the Postgres state backend through the psql of the
  container resolved from `RIVET_CDC_POSTGRES_URL` — the SOURCE — which only
  works when the state database happens to live in the source container. Pointed
  at its own server, every query failed, and a failed query returned `""` → `"0"`
  → `empty`, indistinguishable from a genuinely empty table. The cell then
  reported `postgres!=golden`: a state-backend parity divergence, for a reader
  that could not connect. The container is now resolved from the state URL, and a
  query failure raises so the caller can SKIP — the rule the SQLite leg of the
  same function already followed.

- **Layout baselines could not be re-blessed.** `path_matrix` compares a
  normalised file listing, and the normaliser erased only a second-granularity
  timestamp. Two intentional product changes had made part names carry more than
  that — the millisecond field added when sub-second runs into one prefix were
  found to clobber each other, and the chunk writer's 64-bit collision nonce —
  both non-deterministic, so a blessed baseline failed on the very next run. The
  normaliser now erases both (keeping `_chunk<N>`, which is the contract), and
  the six baselines are re-blessed for the run-unique manifest copy. `matrix_
  suites` had its own copy of the patterns, which is how the two drifted; it now
  delegates to the single definition.

## 0.23.1 — 2026-07-27

### Fixed

- **`rivet init` scaffolds keyset for a large single non-int PK.** A table with
  a single non-integer primary key (UUID / string / float / timestamp / date) now
  scaffolds `mode: chunked` + `chunk_by_key` (keyset seek pagination) instead of
  falling back to `mode: full` — a durable, resumable, flat-memory config for large
  tables that previously got a full scan. A `decimal`/`numeric`/`money` PK stays
  excluded (the planner refuses a decimal keyset key): it scaffolds a range chunk on
  an integer column if present, else `full`. Aligns init with ADR-0020 (Postgres does
  not auto-keyset a non-int PK at plan time, but honours the explicit `chunk_by_key`).

### Internal

- **Release-oracle go/no-go gate expanded** (`dev/release-oracle/`, no shipped-binary
  change): a CDC end-to-end stage (per engine, independent DuckDB oracle, state parity,
  at-least-once crash + large-transaction atomicity, mutation-proven) and an
  artifact-level layer CI can't cover — the release build/publish path (the 0.16.0/0.16.1
  post-tag classes), regression vs the downloaded previous release (format + perf/RSS),
  read-replica capture, and the flat-RSS-at-scale guarantee per engine. `pooler_safety`
  dropped from the gate (CI already owns it). Coverage-ledger gap ratchet 11 → 10.

## 0.23.0 — 2026-07-26

### Added

- **Parallel keyset (`parallel: N` on `chunk_by_key`).** Keyset (seek) paging
  no longer runs strictly sequentially: set `parallel: N` and Rivet splits the
  key into **N ROW-based percentile ranges** and seeks each range concurrently
  on its own connection. The ranges are half-open and adjacent, so together
  they partition the key — **every row is read exactly once** (structural
  parity, verified live on PostgreSQL, MySQL, SQL Server, and MongoDB). Each
  worker still pages by seek within its range, so peak RSS stays bounded
  (`≤ N × chunk_size` rows in flight) and no worker holds a long query. This
  closes the last "no parallel path" gap for tables with no single-integer PK
  (UUID / string / composite keys). See
  [docs/modes/chunked.md](docs/modes/chunked.md#parallel-keyset-parallel-n).
  - **Per-range crash-recovery.** `chunk_checkpoint` records each range's
    progress in the state DB (`keyset_range`, state schema v19); a run that
    dies mid-stream resumes only the unfinished ranges on the next run.
  - **Fail-loud on unsafe keys.** A decimal or `partition_by` keyset key is
    rejected at plan time (the percentile sampler needs an orderable,
    evenly-sliceable key) rather than emitting a skewed split.
  - **Source-safe.** Workers use ordinary read-only `SELECT` over separate
    connections — no `SUPER`, no server-side state, no source-side effect
    beyond the reads themselves. Session settings (MySQL `sql_mode`,
    `time_zone`) are scoped to Rivet's own connections and reset on drop.

  > **Sweet spot & caveats.** Extraction is I/O-bound, so the speedup plateaus
  > early: **~3.1× at `parallel: 4`** on an indexed table, little beyond 4. It
  > is tuned for **indexed tables up to ~10 M rows** — past that, the
  > range-boundary sampler (an index `OFFSET` skip per percentile cut) grows
  > costly at setup, so prefer a range `chunk_column` (integer-PK) for very
  > large tables. Parallel keyset is **new**: the sequential path is unchanged
  > and remains the conservative default, so **canary a table and diff row
  > counts against a `parallel: 1` pass before a fleet-wide rollout.**

### Changed

- **`rivet init` scaffolds a row-scaled `parallel`** on keyset exports
  (≤500 K → 1, <5 M → 2, ≥5 M → 4); a preflight warns past ~5 M rows that peak
  RSS scales with `N`.

### Fixed

- **The live `run` / `apply` card renderer no longer duplicates the export list
  when there are more tables than the terminal is tall.** The in-place renderer
  repaints by walking the cursor up one line per card; once the card block was
  taller than the viewport the cursor could not reach the true top, so old
  frames scrolled into scrollback and a capture showed the whole block two or
  three times (field-observed on a ~30-table `apply`). It now falls back to the
  append-only linear renderer whenever the block would not fit — capture-safe by
  construction. No data was ever affected; this was display-only.

## 0.22.0 — 2026-07-25

### Added

- **Failure-forensics metadata — a failed `export_metrics` row is now
  self-sufficient.** Every recorded metrics row carries a classified
  `error_class`, the cursor range it reached (`cursor_min` / `cursor_max`), a
  `key_descriptor` (which column paged it, and its native type), the
  `offending_value` when a specific cell failed, and a `server_context`
  snapshot — captured identically on all four engines (PostgreSQL, MySQL, SQL
  Server, MongoDB) and on both the `run` and `apply` paths. A post-mortem now
  reads the cause and the exact resume point from the state DB alone, without
  re-querying the source. (`export_metrics` schema v18; older rows deserialize
  with the new fields defaulted.)
- **`rivet plan` / `check` warn at plan time when a fixed `chunk_size` × row
  width is a heavy chunk** — before the windows execute, naming the escape
  (shrink `chunk_size`, or `chunk_size_memory_mb`), so a pathological memory
  plan is caught up front rather than mid-run.
- **Canonical self-contained seeds** (`seeds/common/{postgres,mysql,mssql}.sql`,
  `seeds/mongo_seed.py`) — reproducible per-engine fixtures with a full type
  matrix, used by the dogfood and the release gate.

### Changed

- **`gc_orphans` is gated on the central run-status ledger, not a wall clock.**
  A load's orphan cleanup now classifies an unmanifested part by an
  authoritative run-status signal — a part under an *active* run is spared, a
  part under a terminal (`Failed`/`Interrupted`) run is collected, `Success`
  parts are always kept — so a load fired while a `rivet run` streams into the
  same prefix can no longer delete the extract's in-flight parts. A stale
  hard-crash `running` row is reconciled by supersession (a newer run of the
  same export outranks it), never by an age timer.

### Fixed

- **`rivet load` → BigQuery now loads array columns.** A PostgreSQL `text[]` /
  `integer[]` rendered an invalid `REPEATED <t>` in the standard-SQL
  `LOAD DATA (schema)` statement, so BigQuery rejected the whole table
  (`Expected ) or , but got identifier STRING`). Arrays now declare a loadable
  `ARRAY<STRUCT<item T>>` (matching rivet's Parquet list encoding) with
  `enable_list_inference`, landing as `REPEATED RECORD{item}` with values
  intact.
- **A `DECIMAL` keyset key is refused at plan time**, and a keyset/parallel
  request on a heterogeneous Mongo `_id` warns instead of silently paging a
  single BSON type bracket — closing a class of silent partial exports.
- **Preflight no longer phantom-warns "heavy chunk" on a low-cardinality key.**
  A per-chunk scan estimate is clamped to the table's own row count, so a dense
  key (few distinct values, many rows each) no longer extrapolates more rows
  than the table holds.
- **MySQL `ERROR 3024` (statement timeout) is wrapped with the actionable
  fix** instead of surfacing the raw driver error.
- **`rivet init` fixes:** the SQL Server introspection `STRING_AGG`s are cast to
  `nvarchar(max)` so a wide table no longer trips `Msg 9829`; the full-mode
  rationale no longer claims "below 100K" on a table above the threshold.

### Internal

- **Release oracle** (`dev/release-oracle/`, `make release-oracle`) — the manual
  pre-release dogfood, codified into a deterministic go/no-go gate: every engine
  × pinned version runs verdicts, integrity + type/CSV fidelity, and load to
  local S3/GCS/Azure fakes, then a real BigQuery type-matrix round-trip — all
  compared to checked-in golden JSON fixtures.

## 0.21.2 — 2026-07-24

### Added

- **`PlanResolved` journal now records `chunk_key` and `resumable`.** A shared
  `.rivet_state.db` now shows WHICH column paged each export (the keyset
  `chunk_by_key` / range `chunk_column`) and whether crash-resume was enabled —
  so a post-mortem from the state DB alone explains the strategy decision
  without re-querying the source schema. Both are derived from the resolved
  plan (no new introspection). Backward-compatible: journals written by earlier
  versions deserialize with the new fields defaulted to `null`/`false`.

### Changed

- **Keyset checkpoint is now crash-recovery only; append-only incremental is the new
  opt-in `keyset_incremental`.** Previously `chunk_checkpoint: true` on a keyset
  (`chunk_by_key`) export did double duty: crash-recovery AND incremental-by-key (a clean
  re-run continued from the last exported key). The second meaning silently skips UPDATEd
  rows on any non–append-only table, so `rivet init` could not safely default it on — a
  crashed keyset run therefore left durable rows only recoverable via a checkpoint most
  configs left off (the production tunnel-drop that stranded ~738K rows). The two concerns
  are now split: `chunk_checkpoint` is crash-recovery only (a clean re-run does a full pass,
  never skipping rows; detected via the in-progress run_id), and the append-only
  "continue-from-key on a clean re-run" behaviour is the new, off-by-default
  `keyset_incremental`. `rivet init` now defaults `chunk_checkpoint: true` on keyset exports
  (safe) and emits `keyset_incremental` as a commented opt-in. **Migration:** a keyset export
  that relied on `chunk_checkpoint: true` for incremental-by-key on clean re-runs must add
  `keyset_incremental: true` to keep that behaviour; otherwise clean re-runs now re-read in
  full (data-safe, but re-reads an append-only table each run). Mongo `source.mongo.resume`
  is unchanged (it maps to both). RED-proven live on MySQL/PostgreSQL/SQL Server.

### Fixed

- **`rivet check` was blind to keyset (`chunk_by_key`) exports** — it resolved the read
  column from `chunk_column`/`cursor_column` only, so every keyset table rendered
  `chunked(?, size=…)`, probed the wrong (absent) column for an index, and reported a false
  `UNSAFE` / "no index" / "create an index on chunk_column" verdict — even though the planner
  GUARANTEES a keyset key is a unique index. Preflight now understands `chunk_by_key` across
  all engines: correct `keyset(key, size=…)` strategy label, the index probe runs on the real
  keyset key, keyset is reported sequential (no false `parallel` advice), and the sparse-range
  warning (which keyset is immune to) no longer fires. A large production config of ~66 keyset
  tables no longer emits 66 false alarms.

### Added

- **`rivet check` warns when a chunked/keyset export lacks `chunk_checkpoint`** (Medium) on a
  large table — a crash then re-reads the whole table from the start. The sparse-key warning
  now also leads with keyset (`chunk_by_key`) as the immune escape hatch.

## 0.21.1 — 2026-07-22

A security- and durability-hardening release: thirteen adversarial audit rounds over the
OSS surface (nine grep-driven, then graph-driven via the code-review knowledge graph;
find → RED-prove → drift-guard), plus a full live re-validation (5229 tests, all four
engines × local/S3/GCS/Azure, DuckDB/ClickHouse/BigQuery type oracles), closed ~55 real
issues — several of them silent data-loss, active data-DESTRUCTION, silent value
CORRUPTION, injection, or process-abort-DoS classes invisible to the green test suite
and the three type oracles.

### Fixed

- **Data DESTRUCTION (GCS warehouse-load cleanup): a bucket-root prefix no longer wipes
  the whole bucket.** A GCS export with no `destination.prefix` — or a prefix that leads
  with `{partition}` — resolved the load's staging prefix to the bucket ROOT (`gs://bucket/`,
  an empty key), so `cleanup_source`/`gc_orphans` after a successful load ran an unscoped
  recursive delete of the ENTIRE bucket, destroying unrelated exports and pre-existing
  objects. `split_gs_uri` now refuses an empty bucket-relative key, and the guard is proven
  against a real object store (delete_under/gc_orphans refuse the root, spare siblings, and
  still drain a scoped prefix). S3/Azure/local exports have no recursive-delete surface and
  were never exposed.
- **Data DESTRUCTION #2 (GCS load cleanup, string-prefix over-delete):** `GcsStore::remove_all`
  passed the raw bucket-relative prefix to opendal, which matches by STRING prefix, so a
  post-load cleanup of `exports/orders` ALSO deleted `exports/orders_archive/…` and every
  other object whose key string-starts-with it — destroying unrelated sibling exports.
  `list_files` already scoped with a trailing slash; `remove_all` (its destructive twin) did
  not, so the delete scope was wider than the load's list scope. Both now share a
  `dir_boundary` directory-scoping helper, so cleanup can never delete beyond what the load
  saw. RED-proven on the fs backend (opendal string-prefixes there too) — the prior test used
  a non-prefix sibling and never activated it.
- **Silent CORRUPTION (Postgres CDC unchanged-TOAST datum):** an UPDATE that leaves an
  externally-stored TOAST column untouched renders it as the unquoted `unchanged-toast-datum`
  marker (the value is not in the WAL); rivet wrote that literal string into the column. It
  now recovers the real value from the `REPLICA IDENTITY FULL` pre-image by column name, or —
  when no pre-image value exists — fails loud naming the exact upstream fix, never fabricating
  the marker as data. Reproduced live (`SET STORAGE EXTERNAL` + an incompressible value).
- **Silent-loss (chunked-checkpoint resume, `max_file_size` rotation siblings):** a resume
  whose prior manifest existed and whose parts were still present (all Skip decisions) orphaned
  every rotation SIBLING beyond the first from the finalize manifest — because chunk_task
  records only the first sibling's name — so the manifest-authoritative `rivet load` dropped
  their rows. A Skip now hydrates the manifest part unconditionally (it needs no chunk_task).
- **`rivet validate` Form B was a no-op on the two chunk-checkpoint runners**, and the
  cross-shape CDC-vs-batch **manifest-overwrite guard was absent** on them — the resumable
  checkpoint runners bypassed both. Both are now wired in (per-runner coverage matrix, 0 gaps).
- **CDC snapshot/stream schema parity (`meta_columns`):** batch-only `meta_columns`
  (`exported_at`/`row_hash`) injected on the `initial: snapshot` leg ONLY diverged the two
  legs' columns — both load into one `<table>__changes` — breaking the merged load view. The
  snapshot leg no longer inherits them, and a run-start warning notes CDC ignores meta_columns.
- **CSV fidelity (naive TIMESTAMP vs instant TIMESTAMPTZ):** both rendered identically with no
  marker, so a consumer loading the instant on a non-UTC session read the UTC wall-clock as
  local and shifted every value. An instant now carries a trailing `Z`; a naive value stays
  bare — preserving the distinction rivet keeps in Parquet and the warehouse target types.
  Verified via DuckDB (`read_csv_auto` now types the instant column `TIMESTAMP WITH TIME ZONE`).
- **Silent completeness break (quality gate on keyset / parallel-Mongo):** the
  `row_count_min` tripwire (exit 3) fired only on single/chunked, so a truncated keyset or
  parallel-Mongo extract — the runners auto-selected for LARGE tables — exited 0/success
  with the gate silently disarmed. The gate now runs for the Keyset strategy too.
- **DoS of the trust oracle (`_SUCCESS`):** `parse_success_marker` no longer panics
  (`split_at` on a non-char-boundary) on a crafted 21-byte marker, and `rivet validate`
  now byte-caps the `_SUCCESS` read (CWE-400) the same way it caps `manifest.json` — both
  hardening the destination-writable control artifact against a planted payload.
- **Check↔run footguns (fail loud, not crash mid-export):** a negative-scale decimal
  column (valid in the source + Arrow, unwritable in Parquet) is now refused at parquet
  writer creation with an actionable message instead of crashing mid-export; a
  `parquet.row_group_rows: 0` clamps to 1 instead of panicking; and `compression: lz4`
  emits the standard interoperable `LZ4_RAW` codec, not the deprecated Hadoop-framed LZ4.
- **Silent-loss (Postgres incremental/keyset cursor on a non-UTC session):** the
  timestamptz cursor boundary was re-injected as an offset-less naive-UTC literal and
  PostgreSQL parses a naive literal in the SESSION TimeZone, so on any non-UTC session
  (a common production default) the boundary shifted by the zone offset and every
  incremental run silently skipped (west of UTC) or duplicated (east) an offset-wide
  window — invisible under the UTC test session. The read txn now pins
  `SET LOCAL TimeZone = 'UTC'` (mirroring the MySQL path); a west-of-UTC two-run live
  test proves the union loses nothing.
- **Guardrail bypass (keyset / parallel-Mongo `on_schema_drift`):** keyset and
  parallel-Mongo exports own their own runners and never reached the drift gate, so an
  opted-in `on_schema_drift: fail` returned exit 0 on a drifted schema for the headline
  large-table path; the gate is now wired into both runners.
- **Resource & robustness:** a `tuning:` block that omits `batch_size_memory_mb` no
  longer silently disables the profile's memory-driven per-batch cap (it was ~3×-ing
  Postgres per-batch RSS on wide tables); a user `max_batch_memory_mb` is clamped below
  the Arrow i32 offset ceiling (a `≥ 2048` value could panic the Mongo document builder);
  `apply --resume` now resolves a templated destination (`{export}`/`{table}`/`{date}`)
  before probing `_SUCCESS`, so a completed templated export is skipped instead of
  re-running into the resume gate; and `shape_drift_warn_factor` documents that it is
  single-batch-only (schema drift is enforced on every path).

- **Silent-loss (`rivet repair`):** repair rewrote only the canonical `manifest.json`,
  leaving the immutable run-unique `manifest-<run_id>.json` sidecar — the copy the
  manifest-authoritative `rivet load` actually reads — stale, so the repaired parts were
  silently never loaded (and the source then cleaned up). Repair now routes through the
  shared manifest writer, updating the canonical file, the run-unique copy, and the
  `_SUCCESS` fingerprint together.
- **Silent-loss (CSV, pre-1970 timestamps):** a microsecond timestamp before the epoch
  with a sub-second fraction rendered as an EMPTY cell (a signed-remainder wrap made
  `from_timestamp` reject it) while Parquet kept the value; fixed with Euclidean division.
- **Silent-loss (chunked resume):** the M8 resume preamble quarantine-MOVED a part that a
  prior resume had durably committed (a `file_log` row) but that the stale destination
  manifest omitted — dropping the exact rows finalize rehydrates. It now consults the
  state DB (the source of truth) and never quarantines a file_log-recorded part.
- **Silent-loss (warehouse load, shared prefix):** the load summed EVERY manifest under
  its prefix and cleanup wiped the prefix recursively, so two exports sharing a base
  prefix cross-contaminated the row count and could delete a sibling export's un-loaded
  parts; the load now refuses a prefix holding more than one export loudly.
- **CSV header** column names are now RFC-4180 quoted like data cells — a curated-query
  alias containing a comma/quote (`AS "Amount, USD"`) no longer splits the header and
  mis-aligns every downstream reader.

- **Silent-loss: the destination manifest is now COMPLETE after a crash+resume on
  every export path.** The manifest-authoritative `rivet load` loads only the parts a
  `Success` manifest declares, so a crashed run that advanced its delivery position
  (CDC slot-ack, incremental cursor, chunked chunk_task, keyset cursor) before writing
  a complete manifest silently dropped the orphaned parts. Fixed across CDC (durable
  run-unique manifest before each ack), incremental (cursor advances only after the
  manifest), chunked and keyset (resume reconstructs every committed part from the
  state `file_log`, rotation siblings included). Each is proven MANIFEST-DRIVEN, not by
  a parquet glob (the read that masked the class).
- **Credential leak: the log/state redactors no longer echo a password** containing a
  raw `/ ? # @ :` or a stray query `@` (base64 secrets contain `/`). Both redactors were
  rewritten to a default-deny rule (userinfo ends at the last `@` before whitespace,
  user split on the first `:`) that never leaks.
- **Security (warehouse load):** source-derived column, table, and primary-key names are
  refused unless a plain SQL identifier, and the Parquet URIs (from the live GCS listing)
  are refused if they carry a quote/backslash/control char — both are DDL/COPY/`FILES=()`
  injection surfaces spliced unescaped into executed warehouse SQL. The load-reconcile
  manifest read is byte-capped (CWE-400); Snowflake append `COPY` now uses `FORCE=TRUE` so
  at-least-once re-append is not silently deduped away.
- **DoS: the PostgreSQL CDC `test_decoding` text decoder no longer aborts the process on
  hostile wire text.** Two char-boundary panics — the array-literal parser copying a
  backslash-escaped multibyte char, and the uuid/bytea hex decoder byte-slicing a
  non-ASCII value — would panic mid-CDC, and under the release `panic=abort` profile that
  aborts the whole run. Both are guarded; the `map_pg_value` totality proptest now draws
  the real type-name set so the uuid/bytea arms are actually exercised.
- **Silent-loss (types):** a MSSQL `MONEY` past the f64-exact range, a PG/MySQL decimal
  scale under-declaration, and a PG temporal/uuid/bytea array column now FAIL loudly
  instead of shipping a rounded / truncated / all-NULL column; a MSSQL `time(7)` column's
  100ns-tick truncation is now surfaced in the type-report (the honesty sibling of the
  `datetime2` warning), not silently dropped past the value-checksum.
- **Regression: MSSQL authentication** with a special-character password (broken by the
  0.21.0-era percent-encoding fix — MSSQL's hand-rolled URL parser never decoded it).
- **Config validation** now rejects the accept-but-break combinations that formerly
  passed `rivet check` then failed or silently degraded at run (chunk knobs outside
  `mode: chunked`, `partition_by` with `cdc`/`time_window`/a `load:` block/a missing
  `{partition}` token, `chunk_size` + `chunk_size_memory_mb`, unsafe `tables:` entries).
- A chunk plan over an extreme-sparse key is refused before it OOMs; a large CDC
  transaction is bounded by bytes (not just rows); the chunked resume-guard closes a
  TOCTOU with a partial-unique index.

### Added

- Coverage ledgers (drift-guarded): `url-safety`, `durability-ordering`,
  `config-validation` — every recurring regression class now fails CI if reopened.
- Coverage-guided fuzzing (`fuzz/`, nightly) over the untrusted-parse surface.

## 0.21.0 — 2026-07-21

### Added

- **SQL Server is now GA.** The two gaps that formerly held it in Beta are
  closed: the transitive rustls-webpki advisory is resolved (see Changed), and
  `datetimeoffset` — the one type that was "mapped but not roundtrip-verified" —
  is now validated through the DuckDB / ClickHouse / BigQuery Parquet oracles
  (UTC instant + tz-awareness, positive and negative offsets, and NULL). It is
  held to the same GA bar as PostgreSQL and MySQL.

### Changed

- **CDC `until_current` now defaults to `true` (bounded).** Omitting it in a
  hand-written CDC config previously started a never-terminating CONTINUOUS
  stream by default; the default is now the scheduler-friendly bounded "read to
  the log end and exit" drain. Opt into continuous streaming explicitly with
  `until_current: false` (config) or `--stream` (the `rivet cdc` CLI flag, which
  **replaces** `--until-current`). An explicit continuous run now logs a warning
  so the streaming choice is deliberate, never silent.
- **SQL Server TLS backend switched to vendored OpenSSL.** `tiberius` now links
  its `vendored-openssl` backend instead of the pinned `rustls` 0.21, removing
  RUSTSEC-2026-0098/0099/0104 (and RUSTSEC-2025-0134) from the dependency tree
  **entirely** — `cargo audit` is clean for the MSSQL engine, no longer merely
  suppressed. Strict `verify-ca` / `verify-full` validation is enforced by
  OpenSSL (a certificate that does not chain to the trusted CA is refused);
  connection behavior is otherwise unchanged, verified live on macOS and Linux.

### Documentation

- **The docs are now a navigable mdBook site** (`docs/` + `book.toml`), published
  to GitHub Pages by `.github/workflows/docs.yml`, replacing the flat Jekyll
  page. New benefit-led, measurement-backed landing pages seed the "Why Rivet"
  section: source-safe under load (holds no long-running query on the source),
  flat memory at any scale (57 MB peak, proven to 454 M rows), and CDC cost per
  engine (the PostgreSQL slot-retention hazard vs the reader-independent
  engines). All internal links were made book-safe (directory-index links,
  repo-file links resolved to GitHub).

## 0.20.1 — 2026-07-19

### Fixed

- **CDC `until_current` is now bounded at the position current when the run
  OPENED, on every engine.** The open-time bound is load-bearing for termination
  on the two engines with a re-reading / tailable reader: **PostgreSQL** (the
  non-consuming logical-slot peek re-reads from its un-acked position, so a
  "bounded" run chased a moving log end and never terminated under sustained
  writes — live-reproduced past a 30 s ceiling; now snapshots
  `pg_current_wal_lsn()` at open) and **MongoDB** (a tailable change stream whose
  `next_if_any` keeps returning events under sustained writes, so the empty-poll
  check never fires — the open-time cluster `operationTime` stops it; disabling
  the pin hangs the sustained-writes test). MySQL (`BINLOG_DUMP_NON_BLOCK` EOF)
  and SQL Server (the capture Agent's scan-gap empty poll) terminate natively and
  now ALSO pin their open-time coordinate (binlog `(file,pos)` /
  `fn_cdc_get_max_lsn()`) as a precise-stop refinement (verified fix-invariant
  for termination by a disable-bound probe). Every engine's run is O(backlog at
  open), and the deferred tail is never lost: the checkpoint stops at the last
  in-bound commit and the next scheduler cycle resumes from it (per-engine
  two-run defer-not-drop live tests; the PG variant's termination goes RED
  without the bound).
- **PostgreSQL CDC bounded runs now reach the open bound in one pass, whatever
  the captured-data density.** The non-consuming `pg_logical_slot_peek_changes`
  always re-reads from the slot's un-acked position, and the slot only advances
  when the sink acks a captured-row part — so a span of WAL the run consumes but
  does not capture (a large uncaptured-table transaction, BEGIN/COMMIT marker
  rows, or an empty/DDL span) never advanced the slot: the peek re-read the same
  window, the run exhausted, and it wrote `_SUCCESS` with in-bound captured data
  still unread (RED-reproduced: with a 200-row uncaptured transaction ahead of
  the captured backlog at a small rollover, a run captured **zero** in-bound
  rows). The sink now runs a **re-drain loop** — after each pass it flushes and
  acks the consumed span (advancing the slot past uncaptured/empty WAL, recorded
  at its commit boundary before the routing filter), then re-peeks the fresh WAL
  beyond it, until a pass yields nothing. The run reaches the open bound
  regardless of density, and drain RSS stays at the documented O(rollover) (the
  earlier 3× peek escalation, which only covered the captured-marker case, is
  removed).
- **PostgreSQL CDC: row-less transaction churn no longer pins the slot.** DDL
  churn decodes as empty `BEGIN`/`COMMIT` transactions: nothing reaches the
  sink, the sink never acks, and on an idle database the slot kept pinning WAL
  behind the noise indefinitely (RED-reproduced: `confirmed_flush_lsn` frozen
  across a 20-DDL run). A run that yielded ZERO data events now releases the
  data-free span itself at clean exhaust — advancing past it can lose nothing
  by construction; a run that yielded data leaves acking to the sink, and its
  trailing empty span becomes the next run's zero-yield release. Engines with
  reader-independent retention (MySQL/SQL Server/MongoDB) need nothing.
- **Bounded CDC on a PostgreSQL standby now fails with an actionable error**
  (`pg_current_wal_lsn()` is unavailable during recovery): stream continuously
  or point the source at the primary.
- **PostgreSQL and SQL Server CDC no longer lose the tail of a large
  transaction across a crash.** Both adapters marked every change event
  `committed: true`, so a source transaction larger than `rollover` rolled +
  checkpointed MID-transaction; a crash between that checkpoint and the tail's
  flush advanced the resume position (PG slot / MSSQL from-LSN) past the
  transaction's commit, and resume — reading strictly after it — skipped the
  rest, an at-least-once break (RED-reproduced on both: a 12-row transaction at
  rollover 5 crashed mid-flush lost 7 rows). Both now mark only the LAST event
  of a transaction committed (mirroring MySQL's XID model), so the sink rolls
  only at the true commit boundary and a transaction is always one atomic unit
  ("never split a transaction across parts"). Pre-existing (not introduced by
  the `until_current` work); surfaced by an adversarial review.
- **CDC: an oversized single transaction now bails loudly instead of risking
  OOM.** A transaction is buffered whole (never split across parts), so an
  outsized one grew the buffer unbounded. Every log/poll adapter
  (PostgreSQL/MySQL/SQL Server) now caps its per-transaction buffer at a shared
  `max_tx_rows()` (default 5,000,000; `RIVET_CDC_MAX_TX_ROWS` overrides) and
  fails with a clear message naming the cap, rather than OOM-ing or capturing a
  partial transaction.

## 0.20.0 — 2026-07-16

### Added

- **`rivet load` / `rivet load --cdc` — warehouse load layer (free, MIT).**
  Moves the warehouse **load** + CDC **merge/dedup** layer from the private
  `rivet-pro` (BSL) extension into the OSS engine. One config's top-level
  `load:` block drives the load — the native column schema, target table,
  partition, and source URIs are all derived (nothing hand-typed).
  - **Targets:** BigQuery (free native-schema `LOAD DATA`, `bytes_billed=0`) and
    Snowflake (`COPY` off a GCS external `STORAGE INTEGRATION` stage). Both
    live-verified end-to-end on Postgres, MySQL, and MongoDB sources.
  - **Modes** (from the export's `mode:`): `full` OVERWRITEs the latest snapshot
    only (self-healing, never ledger-skipped); `incremental` APPENDs a
    cursor-delta and exposes a cursor-ordered current-state dedup view; `cdc`
    APPENDs a change log and dedups by `(__pos, __seq)` with soft-delete
    tombstones. `cdc.initial: snapshot` backfills preexisting rows.
  - **Data-safety invariants:** a source→file→warehouse reconcile gate (the
    summed manifest `row_count` must equal the warehouse `COUNT(*)` before any
    source cleanup); a Rivet state-DB ledger (SQLite or Postgres) records every
    load and drives retry from the DB (bucket listing is a fallback);
    `cleanup_source` / `gc_orphans` staging cleanup runs only after a verified
    load.
  - Cost-attribution labels (`rivet_run` / `rivet_table`) on every BigQuery job
    and Snowflake `QUERY_TAG`.

### Fixed

- **Snowflake `COPY FILES` no longer doubles the stage path.** The external
  stage URL uses `gcs://` (Snowflake's scheme) while the load driver hands
  `gs://` URIs, so a scheme-blind `strip_prefix` leaked the full URI into
  `FILES=()`; Snowflake then resolved it relative to the stage
  (`gcs://…/gs://…` → "file not found"). The relative-path computation is now
  scheme-agnostic (caught live; BigQuery was unaffected).

## 0.19.2 — 2026-07-14

### Fixed

- **Repeated runs into one destination prefix no longer clobber the run
  manifest.** Parts were already run-unique, but the `manifest.json` sidecar
  was fixed-name: every `until_current` scheduler cycle (and every incremental
  batch rerun) overwrote the prior run's manifest, silently under-counting the
  prefix for any consumer that sums manifests across runs. `write_manifest`
  now also leaves an immutable `manifest-<run_id>.json` copy per run; the
  canonical `manifest.json` stays the latest-run pointer, so `validate`,
  resume, and repair are unchanged. `rivet validate` recognises the new
  sidecar (never flags it as an untracked object).
- CDC conformance gate hardening: the outcome dictionary no longer accepts a
  bare `status.success()` (a 0-row capture exits 0 — the exact non-outcome the
  gate exists to reject), and CDC test files are discovered by glob so a new
  suite cannot silently ship outside the gate.
- Nightly CI no longer selects the engine-agnostic Mongo stand tests on a
  stack with no Mongo service.

### Testing

- Coverage-matrix audit: 63 tests that could not fail against the exact bug
  they guard were strengthened (masking sleeps removed, self-oracles replaced
  with independent destination re-reads, cloud "all rows" cells now download
  and count physical rows).
- Mutation-testing program: 6,672 mutants across every matrix-bearing
  surface; ~50 killer test classes added, each RED-proven against its mutant.
  Enforcement: a `cargo mutants --in-diff` PR gate, a nightly 3-group tier
  rotation ratcheting against `docs/mutants-baseline.txt`, and adjudicated
  equivalents in `.cargo/mutants.toml`.


## 0.19.1 — 2026-07-12

### Fixed

- **Batch incremental exports no longer silently lose a delta on sub-second
  reruns.** The full / incremental part-name stamp was second-granularity
  (`%Y%m%d_%H%M%S`) while keyset / CDC / mongo-parallel already used milliseconds.
  Two runs into the same destination prefix within the same second produced
  identical file names, and the local backend (`idempotent_overwrite`) silently
  overwrote the earlier run's part — an incremental delta's rows were lost (a live
  test lost 3 of 6). Now millisecond-stamped, matching the other writers.
- **PostgreSQL CDC under a non-default database `datestyle` / `bytea_output`.**
  `test_decoding` renders values as TEXT in the polling session's format, and the
  CDC reader inherited the database default — so `datestyle='German, DMY'` nulled
  **every** timestamp and `bytea_output='escape'` corrupted **every** bytea,
  silently. The CDC connection now pins the formats it parses (`SET
  datestyle='ISO, MDY'`, `bytea_output='hex'`, `intervalstyle='postgres'`), immune
  to the database default. Binary readers (MySQL binlog, SQL Server change tables,
  the batch binary protocol) were never affected.
- **Warehouse `--target` preflight no longer over-promises decimal types.** The
  type resolver claimed native types the warehouse cannot hold: Snowflake
  `NUMBER(50,10)` (max precision 38) and ClickHouse `Decimal(80,2)` (max 76) were
  reported `Ok`, and DuckDB labeled a wide decimal `DECIMAL(38,*)` when it really
  autoloads as `DOUBLE` (lossy). The resolver now fails / diverges honestly past
  each ceiling, so the preflight report reflects what the warehouse will actually do.

### Internal

- Six more drift-guarded coverage matrices — type-fidelity, cross-config, CDC,
  resilience, fail-loud, warehouse-load — join chunking + behaviour for **eight**
  in all (`docs/*-matrix.yaml`), each `scenario × engine|target → test | gap | na`
  behind one generalized guard that fails CI on an uncovered or renamed cell.
  Building them is what surfaced the fixes above.
- An **independent source-parity sweep** (`dev/sweep/`, wrapped as live tests):
  per-column count / non-null / distinct / sum of the source (direct query) vs the
  destination parquet (DuckDB) — not rivet's own counters — across batch + CDC on
  all three SQL engines. The strongest silent-corruption oracle rivet has.

## 0.19.0 — 2026-07-11

### Fixed

- **Sparse-key range chunking no longer silently blows up.** `chunk_size` in range
  chunking divides the KEY SPAN (`min..max`), not the row count — on a sparse /
  huge / gappy integer key that explodes into thousands of near-empty windows,
  each its own source query (a real 520 k-row table over an SSH tunnel took 31 min
  at 3428 windows). rivet now **refuses** the run where a scan-free row estimate
  *proves* the blow-up (PostgreSQL / SQL Server) and **warns** where it can only
  suspect it (MySQL — `information_schema.TABLE_ROWS` is too unreliable to prove),
  naming the fix in both: `chunk_dense: true`, `chunk_count: N`, or `mode: full`.
- **SQL Server DATE / DATETIME scalars now render as ISO.** `chunk_by_days` and
  `mode: time_window` on an MSSQL DATE key failed the run — the `min`/`max` scalar
  came back as the driver's Debug representation, which the date parser could not
  read.

### Added

- **`rivet init` scaffolds keyset (`chunk_by_key`) for single-column-PK tables**
  instead of range `chunk_column`. Keyset pages by rows
  (`WHERE pk > last ORDER BY pk LIMIT n`) and is immune to a sparse / huge / gappy
  key. No PK (or a composite PK) → range chunking as before.
- **SQL keyset is now resumable via `chunk_checkpoint: true`** — it persists the
  last committed key and resumes there (crash recovery + incremental-by-key), the
  engine-agnostic mechanism previously reachable only for MongoDB. The
  immune-*and*-resumable shape for a large key over a flaky link.
- **Post-mortem telemetry:** `export_metrics.chunk_key` records which column a run
  chunked on (the span / window count remain derivable from `chunk_task`).

### Internal

- Engine-agnostic chunking + behaviour coverage matrices
  (`docs/chunking-matrix.yaml`, `docs/behaviour-matrix.yaml`) driven by a live
  scenario stand, with a drift-guard that fails CI on an uncovered scenario cell.

## 0.18.0 — 2026-07-09

### Added

- **MongoDB source (OSS) — batch + CDC.** A fourth source engine alongside
  PostgreSQL / MySQL / SQL Server. MongoDB has no SQL and no fixed per-collection
  schema, so rivet reads each collection as a **JSON-blob** table: two columns,
  `_id` (stringified key) and `document` (the whole BSON document as extended
  JSON), typed downstream by the warehouse's `PARSE_JSON`. Schema drift is
  impossible — a new field lands *inside* `document`, never changing the Parquet
  schema. (Per-field/typed-column discovery is deliberately paid-tier, not OSS.)
  - **Batch** — full snapshot, optional **keyset (seek) paging** on `_id`
    (bounded query time, per-page parts), **`parallel: N`** `_id`-range fan-out
    (`$sample` quantile boundaries, any BSON `_id` type), and cross-run **resume**
    (`source.mongo.resume: true`, lossless typed BSON checkpoint). Index-bound —
    `examined ÷ returned = 1.0`, never a collection scan.
  - **CDC** — whole-database change streams (`db.watch()`), resumable via a
    persisted resume token, `initial: snapshot` + stream, and a bounded
    `until_current` drain for the scheduler model. Client-side anchor (the MySQL
    model): a fresh checkpointed open pins its position immediately so an idle
    first run never skips changes.
  - **Reliability parity** with the SQL engines: retry classification, at-least-
    once crash recovery, `--reconcile` (source `countDocuments` vs destination),
    harm metrics (`serverStatus`), TLS (`require_tls_or_loopback`), and full
    `doctor` / `check` / `plan` / `apply` support. Live-tested through the
    canonical `Rig` across a MongoDB **4.4 → 8.0** version matrix.
- **Heterogeneous-`_id` warning + warehouse merge guidance.** A collection that
  mixes `_id` BSON types (int `1001` and string `"1001"`, or an ObjectId and its
  hex as a string) stringifies them to the same flat `_id` text — a downstream
  `MERGE ON _id` would conflate distinct documents (verified live on BigQuery).
  A full scan or CDC run now warns and points at the type-exact `document._id`;
  `docs/reference/mongodb.md` documents the verified BigQuery MERGE recipe and the
  `document`-loads-as-`BYTES` gotcha.

## 0.17.0 — 2026-07-07

### Added

- **CDC emits a `__seq` column** — the change's ordinal within its source
  transaction. `__pos` is the commit position, so every change of one
  transaction shares it; `(__pos, __seq)` is the total change order. A
  current-state dedup can no longer pick an arbitrary row when a primary key is
  updated more than once in a single transaction (verified live on all three
  engines: 8000 updates of one PK in one transaction produced a single `__pos`,
  and an ordered-by-`__pos`-only dedup returned the wrong committed value).
  Per-engine live conformance tests plus a `SUM(v)` source-vs-target
  reconciliation over an intra-transaction workload. Both `rivet cdc` outputs
  (NDJSON + Parquet) carry `__seq`.
- **Config accepts an optional top-level `load:` block** for a downstream loader
  (the `rivet-pro` warehouse load): the load target lives in the same config so
  ONE file drives both export and load. Rivet does not interpret it — accepted
  and ignored. Regenerated `schemas/rivet.schema.json`.

### Internal

- **First-party extension seam (ADR-0026).** Named a minimal, stability-tracked subset of the library —
  the `types` / `types::target` resolution items (`TypeMapping`, `ExportTarget::resolve_table` /
  `resolve_column`, `TargetColumnSpec`, `TargetInput`) — as the contract the private `rivet-pro` crate
  (paid tier, BSL 1.1) builds on. These stay `pub`; a shape change is now deliberate (update `rivet-pro`
  + a `Breaking (extension seam)` note). Amends ADR-0002: the full `rivet-engine` extraction is deferred
  until a non-first-party consumer appears. Enforced by a compile-canary (`tests/offline/extension_seam.rs`)
  and a CI `boundary` job that forbids any `rivet-pro` reference in `src/` — the dependency is one-way.
  No user-facing or runtime change.

## 0.16.9 — 2026-07-06

### Changed

- **`rivet init --mode cdc` scaffolds whole-database CDC in one step.** Without `--table`, it now emits a
  single `tables:` multiplex export on MySQL/PostgreSQL (one slot / one `server_id`, and per-table decimal
  overrides as qualified `"table.column"` keys) instead of N per-table exports that collided on the MySQL
  `server_id`. SQL Server stays per-table — its capture instances are per-table by engine design (see the
  new "Whole-database CDC across engines" section in `docs/reference/cdc.md`). You no longer hand-list
  tables or deconflict stream resources for a whole-database CDC export.

### Fixed

- **`rivet validate` now certifies a whole CDC stream.** For a `tables:` multiplex — and any CDC export
  with `initial: snapshot` — it descends into each table's sub-prefix and its `snapshot/` sub-dataset,
  emitting one verdict per table. Previously, validating a multiplex read the (manifest-less) base prefix
  back as an empty "legacy_run" and failed the `__pos` check on a missing part; the snapshot dataset went
  uncertified and its files were mislabelled as "untracked" surplus.

### Internal

- `rivet check` skips the plan-compatibility probe for `mode: cdc` exports (CDC runs via `rivet run`, not
  the plan/apply batch path), removing a misleading "plan did not build" warning for a valid CDC config.

## 0.16.8 — 2026-07-06

### Changed

- **CDC part `rollover` default is now 100000 rows (was 10000)** — ~10× fewer output files per drain,
  at the cost of more drain memory. The PostgreSQL peek reads a part's worth per batch, so drain RSS is
  O(rollover) (≈ `28 MB + 1.3 KB × rollover` ≈ 166 MB at 100k). It stays a knob: raise `cdc.rollover` /
  `--rollover` to cut file count further on a big host, or lower it to cap memory on a small extractor.
  (A byte-size `max_file_size` target for CDC was prototyped and rejected: on PostgreSQL, paging the slot
  IS the ack IS the durability point, so accumulating a large multi-batch part either loses the ability
  to page — data loss — or requires holding the whole part's worth in memory, the very cost the 0.16.7
  bounded-peek fix removed.)

### Internal

- **The CDC peek bound is derived from the part `rollover` by type, not by convention.** `peek_batch`
  (a free `usize` three call sites kept equal to `rollover` by hand) becomes
  `PeekBound { Sized(rollover) | Unbounded }`, so a PostgreSQL peek smaller than the part rollover —
  which silently starves and drops the backlog — is now unrepresentable. Also removed a dead `exhausted`
  guard in the SQL Server adapter, and recorded ADR-0025 on why the poll adapters' byte-identical refill
  loop stays inlined per adapter (extracting it fights the borrow checker for < 10 lines).

## 0.16.7 — 2026-07-05

### Fixed

- **CDC drain memory is now bounded — O(part rollover), not O(backlog) — on PostgreSQL and SQL Server.**
  Both poll-model adapters read their entire pending backlog into memory in one query
  (`pg_logical_slot_peek_changes(slot, NULL, NULL)` / `fn_cdc_get_all_changes(@from, max_lsn)`), so a large
  replication lag spiked drain RSS. Measured draining a 1M-change backlog (5000-row transactions):
  PostgreSQL 900 MB, SQL Server 1150 MB — against MySQL's streamed binlog at 76 MB. Both now read in
  **bounded batches**: PostgreSQL peeks `upto_nchanges` = the part `rollover` and dedupes transactions by a
  COMMIT-LSN frontier (refilling once the sink's ack advances the slot); SQL Server bounds the window to the
  batch-th change's start LSN (a transaction boundary, so whole transactions only) and advances an internal
  cursor. Drain RSS drops to **95 MB** (PostgreSQL) / **105 MB** (SQL Server), in line with MySQL. All CDC
  invariants are unchanged — at-least-once, no split transactions, commit-boundary ack, the
  retention-exhausted error, and NDJSON's single non-advancing peek — verified live (pg_cdc 15/15,
  mssql_cdc 11/11). MySQL (already streamed) is untouched.

## 0.16.6 — 2026-07-05

### Added

- **The manifest ships the cursor RANGE as a reconciliation contract.** An incremental export's
  `source.extraction` now records the strategy, cursor column, and the `cursor_low..cursor_high` range
  the run covered. Continuity is verifiable from manifests alone — run N+1's `cursor_low` must equal
  run N's `cursor_high`; a non-contiguous low is a silently-skipped range — without querying rivet's
  private state. The field is opt-in (older manifests parse with no extraction section). Ported from
  the pip_db_replicator meta-catalog idea; `cursor_type` / `source_row_count` are follow-ups.

### Fixed

- **A batch and a CDC export sharing one prefix no longer destroy each other's manifest** (finding
  #44, caught during a live GCS walkthrough: the CDC run's `manifest.json` silently replaced the batch
  export's, orphaning its parts from `rivet validate`). Two layers: the CDC scaffold now gets its own
  sub-prefix (`exports/<table>/cdc/`, local `./output/<table>/cdc/`), and every write path refuses an
  EXPLICIT cross-shape manifest overwrite BEFORE the first part lands — a clean config error naming
  both shapes and the fix. Manifests now carry a `mode` field (`batch`/`cdc`); manifests written by
  older versions have no `mode` and are always allowed, so existing CDC deployments keep resuming
  after the upgrade.

## 0.16.5 — 2026-07-04

### Fixed

- **First CDC run no longer fails when the scaffolded checkpoint directory doesn't exist.** `rivet init
  --mode cdc` scaffolds `checkpoint: ./cdc/<table>.ckpt`, but nothing created `./cdc/` — the very first
  `rivet run` (the README CDC quickstart, step 3) died with an ENOENT dressed in the grants hint. Found
  by a fresh-client dress rehearsal of the released 0.16.4 binary; the checkpoint save now creates
  parent directories and carries an honest per-step error context (`creating checkpoint directory …`)
  instead of the misleading permissions framing.

## 0.16.4 — 2026-07-03

### Added

- **The two-ended value check now runs on CDC — and covers four more types everywhere.** The always-on
  value checksum (independent source-side fold vs a fold of the built Arrow column) existed only on the
  batch path; the CDC sink now performs the same comparison per column BEFORE writing each part, naming
  the column on mismatch. Coverage narrowed its declared skips on both paths: `Time64`, `FixedSizeBinary`
  (UUID/`BINARY(n)`), `Decimal256`, and one-dimensional `List`s now participate (canonical per-cell list
  encoding shared by both sides; a new accessor per engine, enforced at compile time). An offline matrix
  guard pins the CDC fold to the builder across every covered type with hostile cells (overflow
  narrowing, wrong-width binary, arrays with inner NULLs, NaN, u64::MAX, 50-digit decimals).
- **Batch exports now verify wire column NAMES against the resolved mapping on every decoded batch.**
  The probe ("ALTER between chunks") showed both sequential paths are server-serialized — PostgreSQL
  holds ACCESS SHARE across the export transaction (a mid-export `DROP COLUMN` measurably waited 3.7 s
  for the export to finish), and MySQL/InnoDB reads through a snapshot with instant-DDL row versioning
  (500k rows exported cleanly across a completed mid-export ALTER) — but `SELECT *` is positional at
  the protocol level, and the residual windows (parallel-worker idle gaps, chunk retries on fresh
  connections, same-arity rename/reorder that no arity check can see) had no guard. All three engines'
  batch decoders now compare the wire's column names (case-insensitive) against the resolve-time
  mapping before decoding and fail loudly with the re-run recovery path.
- **MySQL CDC maps images by name under `binlog_row_metadata=FULL`** (8.0.1+): the TABLE_MAP optional
  metadata carries every column name; with FULL on, a mid-window `DROP COLUMN` goes from loud failure
  to correct capture. Missing-name + matching-arity falls back positionally (a mid-window RENAME must
  not degrade values to NULL — the rename pin caught exactly that in the first cut). MINIMAL keeps the
  loud arity guard. The compose test stack sets FULL; recommended in production.
- **Positional column mapping eliminated wherever the engine names its columns.** Ultrareview round 2
  found the class live (finding #41): a PostgreSQL DELETE under default REPLICA IDENTITY carries ONLY
  the key columns — with names in the wire text that the parser discarded — so a non-first/compound PK's
  value landed positionally in column 0 (rendered into a TEXT column!) and the PK became NULL: the
  downstream MERGE matched nothing and the delete silently vanished (every campaign fixture had `id`
  first — the shape-of-the-fixture blind spot). And #42: a PK-CHANGING update renders
  `old-key: … new-tuple: …`; gluing the sections tripped the arity guard and permanently bricked the
  stream on a legal operation behind a misleading "DDL" diagnosis. Both fixed at the root: PostgreSQL
  events now carry their column NAMES for every op (old-key split into `before`), SQL Server images
  carry the change-table column names, and the sink maps named images BY NAME — the positional
  corruption class (#37/#41/#42) is unrepresentable on PG/MSSQL. MySQL binlog is nameless by protocol;
  its arity guard stays load-bearing (schema history remains the roadmap answer there). Live pins:
  non-first-PK delete, PK-changing update.
- **Round-2 review nits fixed**: MySQL 8.4 + binlog-off now reports "binlog disabled" instead of a
  masked syntax error; the outcome gate scans all eight CDC test files and recognizes direct
  `Command::new(RIVET_BIN)` captures plus the newer read-back helpers; the soak script is
  GNU/Linux-portable (`time -v`), fails LOUD when duckdb is missing instead of silently skipping the
  gap check, and the CI lane installs duckdb by a verified method; a `.gitignore` append without a
  trailing newline had glued `.claude/` + `mutants.out/` into one pattern, un-ignoring `.claude/` —
  repaired and untracked; a contradictory golden comment corrected; the six surviving decimal mutants
  are documented as boundary-equivalent (mathematically unkillable).
- **Negative-scenario sweep: five hostile families closed, two more findings.** Binary-level fuzz over
  the MySQL cell-fix layer found the enum-label parser PANICKING on malformed native strings and — worse
  — silently MOJIBAKE-ing every non-ASCII label (`ENUM('привіт')` byte-cast char-by-char; findings
  #39/#39b): rewritten total and char-wise, pinned end-to-end (unicode + quoted labels through
  enrichment→parse→fix→parquet). Corrupt checkpoint files (garbage/truncated/wrong-engine/empty) verified
  LOUD on all shapes and pinned — no silent re-anchor. A revoked REPLICATION grant mid-life fails loudly,
  freezes the checkpoint, and resumes lossless after the re-grant. Destination ENOSPC (incompressible
  2.4 MB into a 2 MB volume) fails loudly naming the full disk, checkpoint frozen, full backlog captured
  after healing (env-gated test: `RIVET_TINYFS_DIR`). Config parsing is proptest-total over arbitrary
  YAML. Plus cargo-mutants' first harvest: the CSV decimal renderer and the negative-scale parse arms
  had zero test sensitivity — killed with targeted units (sign preservation, padding width, exact
  negative-scale rendering).
- **`rivet validate` Form B now covers CDC prefixes.** The CDC manifest recorded
  `column_checksums: None`, so validate's value-checksum re-read silently skipped CDC outputs while
  reporting PASSED (finding #38). The sink already computed the arrow-side sum per column per part
  (Form A); it now XOR-accumulates them across parts into the manifest — the same combining rule the
  re-read applies — and a tampered part or recorded sum fails validation. Live-pinned, including the
  tamper case.
- **MySQL 8.4 support: binlog coordinates via `SHOW BINARY LOG STATUS` with a legacy fallback.**
  8.4 removed `SHOW MASTER STATUS` (the version scout's first empirical catch — every anchor/pin path
  died on the first run); rivet now tries the 8.2+ form first and falls back for older servers. The
  full pilot flow (`initial: snapshot` → stream → idle) verified live against 8.4.10 AND 5.7.44.
- **DDL inside a capture window fails loudly instead of silently misaligning values.** Binlog row
  events are positional and nameless; after a mid-window `DROP COLUMN a`, the pre-DDL event's `a`
  value landed in column `b` — silently, status success (observed live). The sink now refuses any
  event whose arity differs from the resolved schema, with the recovery path in the error
  (re-snapshot / reset the checkpoint past the DDL); no misaligned part reaches the destination.
  DDL between runs and mid-window RENAME are pinned as safe.
- **Documented: CDC memory is O(largest transaction).** Measured ~1.4 KB RSS per buffered row
  (100k-row single transaction ≈ 170 MB, 300k ≈ 440 MB, linear) — bulk backfills belong in batched
  transactions or the batch path; transaction spilling is roadmap.
- **Staff-review test program: seven verification classes added in one pass.** (1) Concurrent-writer
  model-based test — 4 threads × 250 randomized ops over shared keys; conservation (events == the
  writers' affected-row counts) and convergence (the documented merge reproduces the source's exact
  final state) under real interleaving. (2) Fault-point sweep — behavior-neutral hooks at every CDC
  phase boundary + one parametrized test walking all of them (loud failure, gap-free recovery).
  (3) Engine-version matrix — compose tags parametrized (`MYSQL_CDC_TAG`/`POSTGRES_CDC_TAG`) + a
  nightly scout lane (MySQL 8.4/5.7, PG 13/17; findings, not blockers). (4) Artifact-compatibility
  gate — v0.16 checkpoints/manifest/parquet committed as fixtures, parsed by every future binary.
  (5) CDC soak (`scripts/soak_cdc.sh` + weekly CI): scheduler-style churn loop with gap and RSS-trend
  assertions (54-cycle smoke: 10,800/10,800 ids, RSS flat). (6) Generative parser fuzzing (proptest,
  stable toolchain): wire-facing parsers total on arbitrary input, exact on well-formed; **it caught a
  real panic within its first run** — the shared decimal canon byte-sliced inside a multibyte UTF-8
  char (`&frac[..4]` on emoji), so corrupt decimal wire text would crash the export; now rejects
  gracefully. (7) Observability contracts — `rivet doctor --json` must SEE the gremlins' fault states
  (purged-binlog checkpoint flagged; healthy baseline green).
- **CDC golden suite: hand-calculated metrics over the batch fixture schemas.** The matrices prove
  CDC == batch; the goldens anchor CDC to ARITHMETIC — a deterministic insert/update/delete workload
  over golden copies of eight real batch-fixture schemas (decimal money, char(36) uuids,
  AUTO_INCREMENT keys, a varchar PRIMARY KEY, doubles, nullable text, fixed hex, the nullable-cursor
  shape), captured through ONE multiplexed stream, asserted against formula-derived literals: op
  counts per table, series sums of decimal cents over insert- and update-images, exact dyadic double
  sums, planned NULL profiles, distinct-set identities, deleted-id sets, manifest row counts. If batch
  and CDC ever drift TOGETHER, the matrices stay green — this suite does not. A row in the conformance
  matrix.
- **Gremlin suite for CDC: real faults, not panics.** Five fault classes the `RIVET_TEST_PANIC_AT`
  matrix structurally cannot exercise (a panic unwinds and runs `Drop`; these do not): SIGKILL
  mid-drain, the binlog TCP stream cut after N bytes (toxiproxy `limit_data` — deterministic), a hard
  destination outage mid-drain (proxy disabled once the first part is up; a per-connection byte limit
  is defeated by the destination retry layer — observed live), a checkpoint write failure (EACCES)
  after a durable flush, and a SQL Server capture-job stall (`sp_update_job` disable + verified stop —
  `sysjobactivity` keeps never-closed rows from PAST agent sessions, so the check is scoped to the
  newest `syssessions` entry; the re-enable guard is armed BEFORE the first manipulation, or a panic
  leaves the SHARED job disabled and cascades into every other test). Each asserts the at-least-once
  contract from the outside: loud failure, then a healed retry whose union of parts holds every row —
  overlap allowed, gap never. All five are rows in the conformance matrix.
- **Test harness: three standing hard gates distilled from the campaign.** (1) A CDC engine
  conformance gate (offline, plain `cargo test`) requiring every engine to carry every conformance
  case — resume, idle-first-run, crash-before-ack, type matrix, update/delete, initial snapshot,
  vanished anchor, mixed-transaction boundary, qualified routing, non-UTC — or an explicit justified
  N/A; the four cases it immediately flagged as missing (mixed-tx on PG/MSSQL, qualified names on
  MySQL/MSSQL) are filled with live tests. (2) An outcome gate: every live CDC test that runs a capture
  must read back what it produced — bare exit-0 successes (how the 0-row bugs hid) no longer pass.
  (3) CI: nightly `cargo-mutants` over the CDC modules (surviving mutant = named test blind spot) and a
  per-PR schema-diff gate requiring every new config key to be named by a test (the worst campaign bugs
  lived at knob intersections).
- **CDC: a transaction's commit boundary counts even when its last event lands on an uncaptured
  table.** MySQL marks only the LAST event of a transaction committed; the routing filter ran first, so
  a transaction ending on an unlisted table (audit-log-written-last — the common ORM shape) never
  advanced the checkpoint: the captured rows were re-read and re-written on every scheduler cycle until
  binlog retention killed the export. The boundary is recorded before routing now, on both the file sink
  and the NDJSON path. (Ultrareview finding; live + unit pinned.)
- **CDC: schema-qualified `table:`/`tables:` entries route correctly.** `table: public.orders` — the
  shape the batch docs promote — compared verbatim against the adapter's bare table name, matched zero
  events, and produced a 0-row success. Qualified entries now match schema AND table; bare entries match
  the bare name. (Ultrareview finding.)
- **`initial: snapshot`: a missing checkpoint with prior-run evidence fails loudly on MySQL/SQL Server
  too.** The finding-#28 fix covered only PostgreSQL; a deleted checkpoint file after a completed
  snapshot silently re-pinned MySQL at `SHOW MASTER STATUS` and SQL Server at max-LSN — the latter
  actively destroying its natural min-LSN over-read floor. (Ultrareview finding.)
- **`initial: snapshot` no longer bypasses the vanished-slot protection.** The anchor step ran with
  `resume_expected=false` on EVERY run, so a dropped/invalidated PostgreSQL slot was silently recreated
  at the current position before the loud-failure path could fire — every change since the drop was
  lost while the run reported success (a composition bug between two individually-correct features).
  Resume evidence (a checkpoint position OR any completed `snapshot/_SUCCESS` marker) now makes a
  missing server-side anchor a loud error with the re-snapshot hint. Live:
  `pg_initial_snapshot_vanished_slot_fails_loudly_not_recreates`.
- **PostgreSQL CDC: `timestamptz` no longer corrupts at a non-UTC session/database timezone.**
  `test_decoding` renders the instant in the POLLING SESSION's zone; the parser stripped the trailing
  offset and treated the wall-clock as UTC — a +9h value shift at an `Asia/Tokyo` default, and at any
  western (negative-offset) zone the parse failed outright, silently nulling every `timestamptz`. The
  offset is parsed as data now (`+09`, `-05`, `+05:30`) and converted to the UTC instant. Invisible in
  every prior test because a UTC server always renders `+00`. Live pins on both engines: a `+09:00`
  MySQL global (TIMESTAMP → UTC instant, DATETIME → wall-clock) and an `Asia/Tokyo` PostgreSQL database
  default (`*_non_utc_*_matches_batch*`); CSV output parity is pinned separately
  (`cdc_csv_rendering_matches_batch_csv`).
- **CDC fails loudly on `'NaN'::numeric` — exactly like batch.** A non-null decimal cell that cannot be
  represented in a Parquet decimal (PG NaN/±Infinity NUMERIC) previously became a silent NULL on the CDC
  path while the batch export failed loudly; both now fail identically, naming the payload. Hostile-value
  live tests pin the rest of the surface: ±Infinity/NaN floats ride ArrayData-equal to batch, MySQL
  zero-dates degrade to NULL on both paths (documented parity), and NUL bytes embedded in strings survive
  byte-for-byte. UPDATE after-images and DELETE key-images are now pinned against post-update batch
  exports through the typed surface on all three engines
  (`*_cdc_update_and_delete_carry_full_types`).
- **`cdc.initial: snapshot` — anchor-then-snapshot-then-stream in one run.** The safe
  incremental→CDC switch used to be operator choreography (create the anchor first, then a final batch
  catch-up, then CDC — get the order wrong and there's a silent gap, demonstrated live). It is now a
  config key: the first run creates the anchor (PostgreSQL slot / MySQL pinned binlog checkpoint /
  SQL Server max-LSN checkpoint), snapshots each table into `<destination>[/<table>]/snapshot/` via the
  regular batch path (own manifest + `_SUCCESS`, metric and journal rows included), then drains.
  Anchor-before-snapshot makes mid-snapshot changes an *overlap* (PK + `__op` dedupe), never a gap; a
  crash mid-snapshot re-snapshots on retry with the anchor intact; later runs skip straight to the
  drain. MySQL / SQL Server require `cdc.checkpoint:` with it (validated at load). Live (all three
  engines): `*_initial_snapshot_covers_preexisting_rows_then_streams`.
- **CDC↔batch type parity is now TOTAL — arrays and Decimal256 close the last two gaps.** PostgreSQL
  arrays ride through CDC as real `List` columns (element field name/nullability matched for ArrayData
  equality; inner NULLs, quoted/escaped elements, and empty arrays preserved — the `test_decoding`
  literal is parsed, never passed through as text), and `NUMERIC`/`DECIMAL` above precision 38 build as
  `Decimal256` with the same digit-exact parse as `Decimal128`. The PostgreSQL matrix test drops its
  "everything but arrays" exception and now covers the full surface, `NUMERIC(60,10)` included.
- **Table-qualified `columns:` override keys.** On a multi-table (schema-wide) export a bare key
  (`amount:`) applies to every captured table that has the column; a qualified key
  (`"orders.amount":`) targets one table and wins over the bare key there — same-named columns with
  different types across tables can now be overridden independently, out of the box. A qualified key
  naming a table the export does not capture — or used on a query-shaped export — is a config error at
  load. Batch `table:` exports narrow qualified keys the same way (one shared resolver,
  `types::overrides_for_table`). Live: `cdc_qualified_overrides_target_one_table_bare_applies_to_the_rest`;
  per-table type resolution under name collisions is separately pinned by
  `cdc_multi_table_same_column_name_different_types_resolve_per_table`.
- **CDC slot multiplexing: `tables:` — several tables through ONE stream.** A `mode: cdc` export can now
  list `tables: [orders, users, …]` and capture them all through a single PostgreSQL slot / MySQL binlog
  connection with a single checkpoint, instead of one export (and one slot — PostgreSQL decodes the WAL
  once *per slot*) per table. Each table's changes land under `<destination>/<table>/` with their own
  parts + `manifest.json` + `_SUCCESS`. The at-least-once sequence generalises: every table's buffered
  part is flushed **before** the one checkpoint/ack advances (the position is a property of the stream),
  so a crash mid-roll re-reads for all tables rather than losing any one of them; a part only ever rolls
  at a commit boundary, and a trailing half-transaction is flushed but never acked past. Mutually
  exclusive with `table:`; PostgreSQL/MySQL only (SQL Server capture instances are per-table). Verified
  live on both engines: one slot/connection serving two tables, per-table routing, and a clean resume.
  Cloud destinations get the table sub-prefix with its own trailing slash — cloud prefixes are literal
  key prefixes (`prefix + key`, no separator), so without it every object landed as a mangled flat key;
  caught live on a real GCS bucket and pinned by a unit test on `dest_for_table`.

- **`rivet doctor` CDC health probes.** For configs with `mode: cdc` exports, doctor now automates the
  monitoring the CDC reference asks operators to do by hand: PostgreSQL — the export's slot (exists /
  active / retained WAL, failing above 1 GiB) plus **other inactive slots pinning WAL** (the
  abandoned-slot foot-gun, reported by name); MySQL — binlog server config (`log_bin`,
  `binlog_format=ROW`, `binlog_row_image=FULL`), checkpoint-vs-retention (`SHOW BINARY LOGS` — a purged
  binlog file is reported *before* the next run fails with ERROR 1236) and backlog size, failing a
  config-driven cdc export with **no** checkpoint (changes between runs would be skipped); SQL Server —
  CDC enabled on the database, capture instance exists, checkpoint within `fn_cdc_get_min_lsn`
  retention, Agent service running (permission-gated: without `VIEW SERVER STATE` it reports "could not
  verify" rather than guessing). Doctor's text mode now prints an OK check's detail inline
  (`[OK] name — detail`); pre-existing OK checks carried no detail, so their lines are unchanged.

- **CDC resource-conflict validation** (`RIVET_CONFIG_CDC_RESOURCE_CONFLICT`). Two `mode: cdc` exports
  resolving to the same PostgreSQL slot, MySQL `server_id`, or checkpoint path are now rejected at config
  load — **including the defaults colliding** (`rivet_slot` / `4271`), which is what a naive multi-table
  CDC config hits: a shared slot is acked past changes the other export never read (mutual silent data
  loss), a shared `server_id` gets the older replica connection killed by the server, and a shared
  checkpoint file gets its resume position overwritten. SQL Server `capture_instance` sharing stays
  allowed (read-only poll; resume state is the per-export checkpoint).

### Fixed

- **SQL Server: `MONEY`/`SMALLMONEY` values survive export (batch AND CDC).** The type mapping knew
  money (`decimal(19,4)`/`(10,4)`) but every decimal decoder accepted only `ColumnData::Numeric`, and
  tiberius delivers money as `F64` — so the columns were typed correctly with every value silently
  NULLed. Both decimal paths now render the F64 at the declared scale and parse the digits exactly
  (non-finite fails loudly); the always-on value checksum's source fold learned the same conversion —
  it caught the first fix attempt as a mismatch, exactly as designed. Fidelity note: the f64 hop is
  exact up to ~9×10¹¹ currency units (money's server range exceeds f64 integer precision above that).
  Money is back in the CDC type matrix. Regression (live): `mssql_money_values_survive_batch_and_cdc`.
- **MySQL CDC: negative `MEDIUMINT` values no longer flip sign.** The binlog's 3-byte value arrives
  without 24-bit sign extension (0x800000 decoded as +8388608 instead of −8388608) — caught by the
  cross-oracle sweep, invisible until a negative mediumint entered the matrix. Sign-extended now;
  `mediumint unsigned` untouched.
- **CDC honours `columns:` type overrides.** `resolve_cdc_columns` passed an empty override map, so the
  config's per-column declarations were silently ignored on the CDC path — e.g. the documented
  `bigint unsigned → "decimal(20,0)"` override for BigQuery-bound exports (BQ has no unsigned 64) only
  worked for batch. CDC now applies the same override surface; a multi-table export applies the map to
  every table. Regression (live): `cdc_column_overrides_apply_like_batch`.
- **MySQL CDC: `SET` columns decode their binlog bitmask to the member labels.** The binlog delivers a
  SET as raw little-endian bitmask bytes; the sink rendered them as lossy text. The bitmask now maps to
  the comma-joined members in declaration order (`'x,z'`), exactly the server's own rendering — labels
  come from the same `information_schema.COLUMN_TYPE` enrichment ENUM uses.
- **PostgreSQL CDC: a vanished slot with an existing checkpoint fails loudly.** `open()` used to
  re-create a missing slot unconditionally — correct on the first run, but on a *resume* (checkpoint
  present) a fresh slot anchors at the current position and silently skips everything since the drop.
  Now: loud error + re-snapshot hint; deleting the checkpoint file is the explicit opt-in to a fresh
  anchor. Companion MySQL pin: resuming from a missing/purged binlog file fails the run (no `_SUCCESS`),
  never falls back to "start from current".
  Regressions (live): `pg_cdc_vanished_slot_with_checkpoint_fails_loudly_not_recreates`,
  `cdc_resume_from_missing_binlog_fails_loudly_not_silently`.
- **CDC type matrices extended to the full contracted surface** — MySQL adds
  smallint/mediumint/int/int-unsigned/**bigint-unsigned (max value, → `Decimal(20,0)`)**/float/double/
  char/text/**SET**; PostgreSQL adds json (non-jsonb)/bpchar/varchar/real; SQL Server adds
  char/nchar/**datetime v1 (3.33 ms units)**/smalldatetime/**binary(n)**/numeric — all byte-identical to
  batch. `MONEY`/`SMALLMONEY` are deliberately excluded: the **batch** export currently nulls their
  values (typed `decimal(19,4)`, value lost) — including them would "pass" on NULL == NULL and mask the
  loss; tracked as an open batch finding.
- **Multi-table CDC to cloud destinations pinned end-to-end** against a real GCS API (fake-gcs):
  per-table `<prefix>/<table>/` keys for parts + `manifest.json` + `_SUCCESS`, and an explicit assert
  that the mangled flat-key shape can never return
  (`cdc_multi_table_to_gcs_lands_per_table_prefixes`).
- **CDC all-types parity audit: eight per-column silent losses fixed, and the audit pinned as live
  tests.** One wide table per engine (the union of the official type matrices) exported both ways —
  batch and CDC — must produce byte-identical Arrow columns (`ArrayData` equality); SQL Server already
  had this test, PostgreSQL and MySQL now do too (`pg_cdc_full_type_matrix_matches_batch`,
  `cdc_full_type_matrix_matches_batch`). What the audit caught and this release fixes:
  - *All engines*: a NULL cell of a text-shaped column (`text`/`enum`/`json`/`interval`) was rendered as
    an **empty string** instead of NULL by the `Utf8` builders (`""` is not even valid JSON for a json
    column).
  - *PostgreSQL*: `TIME` arrived as text and was silently nulled by the strict `Time64` builder (the
    `timestamp` prefix check does not match `time without time zone`); `INTERVAL` rode as PostgreSQL's
    text rendering while batch canonicalises to ISO 8601 — both now parse, interval through the same
    `pg_interval_to_iso8601` serialiser the batch export uses. Known remaining gap: arrays
    (`text[]`/`integer[]`) ride as the PG literal text (`Utf8`), not `List` — values present, type not
    yet parity.
  - *MySQL (binlog wire shapes, probed live)*: `TIMESTAMP` arrives as epoch-seconds TEXT (silently
    nulled — `DATETIME` worked, which is why no demo caught it); `BIT(1)`/`BIT(n)` arrive as raw bytes
    (nulled); `YEAR` as text (nulled); `ENUM` as its 1-based INDEX (written as `"2"` instead of `"b"` —
    corruption, not even a null); `BINARY(n)` NUL-trimmed by the driver (padded back); JSON re-serialised
    with MySQL's own `", "`/`": "` spacing so CDC and batch render one value identically. BIT/BINARY/ENUM
    need widths/labels the wire metadata lacks, so the CDC resolve enriches `source_native_type` from
    `information_schema.COLUMN_TYPE` (CDC-only; batch naming and its contracts untouched).
- **PostgreSQL CDC: `uuid` and `bytea` values decode to raw bytes.** `test_decoding` renders a uuid as
  its 36-char hyphenated text and bytea as `\x…` hex; the parse forwarded both as text bytes, and the
  sink's `FixedSizeBinary(16)` builder — which accepts only exactly-16-byte values — silently degraded
  **100% of the uuid column to NULL** while every count/sum check still passed (caught by eye on a live
  GCS export). The parse now decodes both renderings to the same raw bytes the batch path produces.
  Regression: `uuid_and_bytea_decode_to_raw_bytes_not_their_text_rendering`.
- **SQL Server CDC: schema/table resolved from `cdc.change_tables` metadata, not the capture-instance
  name.** The `<schema>_<table>` split-once heuristic mis-tagged every event when an instance was named
  after an underscored table (`product_catalog` → schema `product`, table `catalog`), so table routing
  silently dropped all of its changes while the run reported success — caught live with 6 of 8 tables
  capturing zero events. Because checkpoints never advanced for the dropped tables, a single run with
  the fix recovered the full backlog from the change tables — no re-snapshot needed. The name heuristic
  remains only as a fallback when the metadata row is unreadable.
  Regression (live): `mssql_cdc_capture_instance_name_must_not_decide_the_table`.
- **MySQL CDC: an idle first run now pins the resume position.** The checkpoint file was written only
  at a part commit, and a MySQL run without a checkpoint anchors to the *current* master position
  (`SHOW MASTER STATUS`). So a bounded first run that drained zero changes left no checkpoint, the next
  run re-anchored to a newer "now", and every change in between was **silently skipped** — the realistic
  "enable CDC during a quiet period" sequence lost data. `open_or_resume` now persists the open
  coordinates immediately when no checkpoint exists (the client-side analogue of PostgreSQL's
  server-side slot pinning at creation; SQL Server was never exposed — no checkpoint there floors at
  `fn_cdc_get_min_lsn`, over-reading instead of skipping). Regression (live, two-run):
  `first_run_with_zero_changes_pins_the_checkpoint_at_open`.

- **CDC parts no longer overwrite across runs.** CDC part files were named `cdc-{seq:06}` with the
  sequence restarting at 0 every run, so the documented scheduler model (`until_current: true` re-run
  into the same destination prefix) silently overwrote the previous cycle's parts — *after* the source
  had been acked past those changes, making them unrecoverable (not in the slot, not in the destination).
  Part names now carry the run id (`cdc-<run_id>-000000.parquet`, filename-sanitized), mirroring the
  batch path's run-stamped naming, so consecutive runs append alongside each other; the run id's
  millisecond precision keeps back-to-back scheduler cycles collision-free (two live cycles landed
  125 ms apart). `manifest.json`/`_SUCCESS` still describe the latest run only — same as a batch re-run.
  Regression: `roast_second_run_into_same_prefix_must_not_clobber_prior_parts`.

## 0.16.3 (2026-06-30) — dependency bump: arrow / parquet 58 → 59

A pure dependency bump (no config-grammar change — the schema bump is the version title only).

### Changed

- Bumped `arrow`, `arrow-schema`, and `parquet` 58 → 59. parquet 59 reshaped `LogicalType`'s parametrized
  variants (struct-variants with inline fields → tuple-variants wrapping nested structs); the only code
  affected was one type-round-trip test asserting Parquet logical types, migrated to parquet 59's public
  `LogicalType::{integer,decimal,time,timestamp}` constructors. **No behavioral change** — the live
  `parquet_schema_pins_{postgres,mysql}_matrix_logical_types` tests confirm arrow 59 emits byte-identical
  Parquet logical types. The bump also drops three transitive deps (`integer-encoding`, `ordered-float`,
  `thrift`), 497 → 494 crates.

## 0.16.2 (2026-06-30) — operator diagnostics: stable codes, `--json` everywhere, warning severity, `doctor --json`

Backward-compatible operator-UX additions (roadmap §9.6 item 7). The config grammar is unchanged — the
schema bump is the version title only.

### Added

- **Stable error codes.** Config and source failures now carry a stable `RIVET_CONFIG_*` / `RIVET_SOURCE_*`
  code on the typed error, surfaced as a JSON `code` field and a `[CODE]` prefix on the text error line, so
  a scheduler / CI step matches on the code, not the wording. Codes: `RIVET_CONFIG_NO_EXPORTS`,
  `RIVET_CONFIG_CHUNK_COUNT_INVALID`, `RIVET_CONFIG_CHUNK_BY_DAYS_INVALID`, `RIVET_CONFIG_DUPLICATE_EXPORT`,
  `RIVET_SOURCE_STATEMENT_TIMEOUT`.
- **`--json` on the remaining inspect commands** — `metrics`, `state show`, `state files`, `state chunks`
  (the rest already had `--format json`). `state chunks --json` is a run-header + per-chunk `tasks[]` composite.
- **Per-warning severity.** `rivet check`'s preflight warnings carry a `low` / `medium` / `high` severity:
  `check --json` emits `warnings: [{ severity, message }]` and the text path prefixes `[SEVERITY]`, so CI can
  gate on `high` and treat the rest as advisory.
- **`doctor --json`** — `rivet doctor --json` emits `{ config_path, all_ok, checks: [{ name, ok, detail?,
  hint? }] }` for CI / cron that wants a structured health verdict instead of grepping `[OK]`/`[FAIL]` lines.

### Internal

- `doctor` text + JSON now render from a single `DoctorCheck` collection (was a dual-emit `println!` + push
  maintained in parallel, which could drift); the text output is byte-for-byte unchanged.
- Dropped two pieces of dead weight a self-review found: a never-constructed `Severity::Blocking` token and
  the always-`Generic` `class` field on the coded-error marker (whose `classify_exit` arm was a no-op).
- Roadmap doc hygiene — struck several already-shipped items the backlog still listed as open (release
  checksums, the I3 at-least-once dupe test, the §9.6.1 UX items), each verified against the code first.
- Bumped `anyhow` 1.0.102 → 1.0.103, clearing RUSTSEC-2026-0190 (a `downcast_mut` unsoundness Rivet does
  not reach — it uses only `downcast_ref`); the upstream fix is preferred over an audit-ignore entry.

## 0.16.1 (2026-06-29) — release Docker images build again

0.16.0 published to crates.io, shipped its binaries, and cut a GitHub release — but both Docker images
(`linux/amd64`, `linux/arm64`) failed to build. `cargo chef prepare` (the dependency-caching step) uses a
spec-strict TOML parser that rejects **multi-line inline tables**, which `cargo build` tolerates. Two
`dep = {` … `}` entries (`postgres`, `postgres-types`) tripped it with `invalid inline table`, so the
publish landed half-complete and could not be re-run from the tag.

### Fixed

- Collapsed the `postgres` and `postgres-types` dependency tables onto one line each (no version/feature
  change — `Cargo.lock` untouched). The release Docker build passes again.

### Internal

- Regression guard: an offline test (`cargo_manifest_chef`) asserts `Cargo.toml` carries no multi-line
  inline tables, so the parser mismatch fails loud and local instead of at release time.

## 0.16.0 (2026-06-28) — the plan→apply cycle: wave-ordered, cost-gated, resumable execution

`rivet plan` becomes executable. It already scored and waved your exports; now `rivet apply <config>`
runs them — wave by wave, lowest priority first, with a barrier between waves and cost-gated within-wave
parallelism. This closes the OSS engine's loop: `init` → `plan` (annotates the config in place) →
[review/edit] → `apply`. This release also ships the operator-UX and verify-depth work that was merged in
#53 but never released (v0.15.0 cherry-picked only the always-on checksum from it).

### Added — the plan → apply cycle

- **`rivet apply <config>.yaml` runs exports wave-by-wave.** `rivet plan` writes a `wave:` and
  `parallel_safe:` onto each export (in place, comments and field order preserved); `apply` runs them in
  ascending `wave:` order with a barrier between waves. Tables are independent, so a failed export does
  **not** block its wave-mates — `apply` collects failures, runs the rest, and exits non-zero
  (continue/isolate). A `.json` path still means the sealed single-artifact replay.
- **Cost-gated within-wave parallelism** (`--parallel-export-processes`, or `parallel_export_processes:
  true`). The cheap exports — `parallel_safe: true` (cost class `Low`, and not flagged
  `isolate_on_source`) — run concurrently as separate processes; a heavier export runs alone in its wave
  (it already chunk-parallelizes internally), so two big tables never multiply load on the source.
- **`rivet apply <config> --resume`** skips exports a prior run already completed (`_SUCCESS` present)
  and resumes incomplete chunked exports from their checkpoints, so recovering a partially-failed run
  does not redo the tables that already succeeded.
- **`rivet plan` writes the advisory schedule into the config** and prints a compact one-line-per-export
  table (Wave | Export | Strategy | Rows | Verdict). `rivet init`'s next-steps surface the plan→apply path.

### Added — operator UX & verify (#53)

- **Graded `rivet validate --depth light|sample|full`** with stable `RIVET_VERIFY_*` error codes — one
  per failure variant (JSON `code` + the pretty `[CODE]` prefix).
- **Memory-aware `rivet check` verdict** — an unindexed large scan is DEGRADED (not UNSAFE) when the
  estimated peak RSS fits the budget; **`check --json`** emits the per-export verdict / strategy /
  warnings / recommended profile + parallel, not just the type report.
- **`rivet plan` explains the strategy** — why this mode, chunk geometry, parallelism, RSS-budget fit,
  resumability and memory risk.
- **Signed releases** — keyless cosign (Sigstore).

### Changed — multi-export console UX

- **Strict aligned card table.** Per-export cards render as a table: the name plus every metric column
  (rows / files / size / duration / RSS) is fixed-width and aligned, and the name column is seeded
  wave-wide so it stays aligned across the cost gate's separate safe/lone batches.
- **Chunk progress ticks per source batch, not only per chunk** — a wide first chunk (e.g. 250k rows /
  90 MB) no longer reads as idle while it streams; the bar shows rows/rate climbing throughout the read.
- **Captured child stderr goes to a file artifact** (`rivet-child-stderr-<ts>.log`) with a one-line
  console pointer, instead of flooding the run summary with every child's per-export log.

### Fixed

- **Chunked boundary probes no longer force a full scan.** The NULL-key guard is a presence probe
  (`SELECT 1 … WHERE col IS NULL LIMIT 1`, `TOP 1` on SQL Server) instead of `COUNT(*) - COUNT(col)` —
  the planner returns nothing without scanning for a `NOT NULL` column, and stops at the first NULL
  otherwise. A plain `SELECT <cols> FROM <table>` projection now probes the bare table (index-only)
  instead of wrapping the wide query in a subquery.

### Internal

- Test-infra consolidation (#53). plan→apply pre-PR review fixes (orphaned doc-comment, table-geometry
  split across two files, `parallel_safe` now respecting the campaign's `isolate_on_source`). Live tests:
  a failed wave isolates its successors; `--resume` skips completed exports. A "measure cold, don't
  theorize" performance-diagnosis rule added to `CLAUDE.md`.

## 0.15.0 (2026-06-25) — always-on value-integrity checksum

Every export now cross-checks its data end-to-end, on by default. An always-on per-column `xxh3`
value checksum catches silent value corruption the manifest's row-count + content hash could not: a
`build_array` converter fault (caught in process) and an `Arrow→Parquet` encode / post-write fault
(caught on `rivet validate`). The cost is hidden by the I/O-bound export path (+2.8% wall on a 1.93 M-row
table).

### Added

- **Form A — in-process value cross-check (always-on).** An independent source-side pass over the raw
  driver values is compared against the built Arrow batch on every export; a mismatch fails the run loud,
  naming the column, instead of writing the corrupted batch. Catches the per-engine value converter
  (`build_array`).
- **Form B — manifest-recorded checksum + `rivet validate` re-read (always-on).** The per-column `xxh3`
  is recorded in the manifest (`column_checksums`, name-keyed) and `rivet validate` re-reads the exported
  Parquet to re-verify it — catching an encoder fault or post-write / bit-rot corruption Form A cannot
  see. Live round-trip proven: export → validate passes → flip one byte → validate fails naming the column.
- **Swap-resistant when keyed.** When the export has a cursor / key column, each cell hashes as
  `xxh3(key ‖ value)` (`checksum_key_column` in the manifest), so a value swapped between two rows — which
  an order-independent combine would otherwise miss — is caught.
- **Visible coverage, never a silent "verified".** Types not yet covered (UUID / `FixedSizeBinary`, List,
  `Decimal256`, nanosecond timestamps) are logged once per export ("value checksum covers N/M columns;
  NOT checked: …") instead of contributing a silent zero that reads as verified.

### Notes

- **Manifest stays back-compatible — `MANIFEST_VERSION` unchanged at 1.** `column_checksums` +
  `checksum_key_column` are additive Optional fields; older manifests omit them and newer readers tolerate
  their absence, so `rivet validate` keeps working across versions.
- **Honest scope.** The guarantee is *decoded-value → file* for covered types, probabilistic (xxh3-64),
  with the DB-wire decode trusted (the same `FromSql` feeds both sides) — **not** byte-for-byte
  source→file. CSV exports get Form A only (the Parquet re-read is Parquet-only).
- **Cost vs 0.14.1** (content_items, 1.93 M × 20 cols): +2.8% wall / +11.3% CPU / ~0 RSS. The dominant
  cost is the independent re-decode + passes, not the hashing — the I/O-bound export hides most of it on
  wall time.

### Internal

- Permanent matrix-guard regression oracle: the source-side and Arrow-side checksums must agree
  byte-for-byte across the full PostgreSQL / MySQL / SQL Server type matrices (the test that would have
  caught the PG-enum side-A gap before ship). Validated live end-to-end through DuckDB, ClickHouse,
  pyarrow, BigQuery, and Snowflake.
- Docs: `README` + `docs/semantics.md` now distinguish **CDC-to-files** (`mode: cdc`, shipped 0.14.0)
  from continuous / live-streaming replication (the actual non-goal); roadmap accuracy revision.

## 0.14.1 (2026-06-24) — SQL Server CDC retention fix + recovery docs

A patch on 0.14.0: one real data-loss fix on the SQL Server CDC resume path, plus the
operator-facing "what happens when X fails" documentation the CDC reference was missing.

### Fixed

- **`fix(cdc)` — SQL Server CDC resume past retention no longer silently skips changes.** When the
  saved LSN had fallen below the change table's min LSN (the cleanup job removed the changes after
  it), the poll silently clamped to min and resumed — skipping the cleaned-up changes with **no
  error**. It now `THROW`s (*"the resume position is older than the change-table retention …
  re-snapshot"*), so the gap is recovered by a fresh snapshot rather than hidden. First run
  (`from = min`) is unaffected; only a stale resume checkpoint trips it. Regression test added (a
  below-min checkpoint must error, not skip).

### Docs

- **CDC failure modes & recovery** (`docs/reference/cdc.md`): the shared flush → checkpoint → ack
  model (at-least-once; dedupe by primary key + `__op`; a partial run leaves no `_SUCCESS`), then
  per engine — PostgreSQL slot/disk (an abandoned slot pins WAL; `max_slot_wal_keep_size` bounds
  it), MySQL purged binlog (ERROR 1236 → re-snapshot), SQL Server retention + a stopped Agent.
- **Reading from a replica** (no primary access), per engine: MySQL (`log_replica_updates`),
  PostgreSQL 16+ (logical decoding on a standby), SQL Server Always On readable secondary.

### Internal

- CDC test harnesses (property: replaying the captured changes reconstructs the source, and the
  same under a mid-flight crash; schema-drift; read-from-a-replica; oracle round-trip via DuckDB +
  ClickHouse; throughput/scale) and generative batch differential harnesses (boundary completeness,
  crash-resume, multi-export isolation, CSV escaping, MySQL + SQL Server engine variants); plus a
  unit test for the durable-sequence failure branch (flush error ⇒ no checkpoint/ack).
- Bench: a declarative row-size RSS sweep and a PostgreSQL cross-tool **DB-harm matrix** (snapshot
  hold-time + peak backends across rivet, ingestr, sling, duckdb, odbc2parquet).
- CI: nightly now starts Azurite — it was missing, so the azure-multipart test failed the whole
  suite every night.

## 0.14.0 (2026-06-24) — change data capture to files (Epic 15)

Rivet learns to read the source's transaction log. Beyond batch snapshots, it now captures
every INSERT / UPDATE / DELETE — MySQL binlog, a PostgreSQL logical slot, SQL Server change
tables — and writes them as typed Parquet/CSV through the **same commit seam** (destination +
content-MD5 + manifest + `_SUCCESS`) the batch path uses. A CDC export lands in your bucket and
shows up in `rivet metrics` / `rivet journal` exactly like a batch one. This is CDC **to files**
— bounded, resumable, source-safe — not a streaming platform.

### Added

- **`feat(cdc)` — log-based change data capture across all three engines.** A new `mode: cdc`
  (in `rivet run` config) and a `rivet cdc` CLI command capture row changes from the MySQL
  binlog, a PostgreSQL `test_decoding` logical slot, or SQL Server change tables, emitting
  `[__op, __pos]` + the source columns — typed, as the after-image (the key columns for a
  DELETE). `rivet init --mode cdc` scaffolds the config (incl. `--gcs-bucket` / `--s3-bucket`).
- **At-least-once, resumable, crash-tested.** Durable position state per engine — a checkpoint
  file (MySQL / SQL Server) or slot advance (PostgreSQL) — written only after the part is
  durable (flush → checkpoint → ack). A crash before the checkpoint re-reads on resume and never
  loses a change; validated live per engine via a `RIVET_TEST_PANIC_AT` fault point.
- **Full type parity with the batch export.** The CDC sink reuses `build_arrow_field`, so a
  captured column lands as the identical Arrow type a batch export produces — int widths,
  decimal precision/scale, JSON, UUID, naive **and tz-aware** timestamps — validated
  byte-for-byte against DuckDB, ClickHouse, and BigQuery and locked by a regression test
  (`mssql_cdc_full_type_matrix_matches_batch`).
- **Same observability + commit seam as batch.** Each part uploads via the existing destination
  + content-MD5 + manifest + `_SUCCESS` path (so `--output gs://…` / `s3://…` works); a CDC run
  records an `export_metrics` row + a `run_journal` entry, so `rivet metrics` and `rivet journal`
  show it like a batch run. `mode: full` + `mode: cdc` of the same table run in parallel under
  one `rivet run`.
- **Operational guardrails.** Per-engine permission/setup hints on a failed CDC start; fail-fast
  through a MySQL query proxy (ProxySQL / MaxScale can't carry the replication stream); a TLS
  gate on every adapter; `--table` identifier validation; memory-budget part rollover
  (`rollover_memory_mb`); `--until-current` (drain to the current end and exit).

### Fixed

- **`fix(mssql)` — SQL Server CDC now resumes by LSN (was re-reading the whole change table).**
  The adapter read `fn_cdc_get_all_changes(min_lsn, max_lsn)` on every poll — re-reading the
  entire retained change table each run (at-least-*everything*) because `open()` never consumed
  the checkpoint LSN. It now resumes from `fn_cdc_increment_lsn(checkpoint)`, guarded so
  nothing-new / nothing-captured skips the call instead of erroring.
- **`fix(mssql)` — `datetimeoffset` was silently dropped in CDC and failed the export in batch.**
  Both paths read it via `try_get::<NaiveDateTime>` — the wrong type for a tz-aware column. CDC
  silently nulled the value; **a batch export errored out entirely on any `datetimeoffset`
  column** (the table was unexportable). Both now read it as the UTC instant and land it as a
  tz-aware Timestamp.
- **`fix(cdc)` — SQL Server `uniqueidentifier` was dropped to NULL in CDC.** It was mapped to its
  36-char string, which doesn't fit the UUID `FixedSizeBinary(16)` column and silently became
  NULL; it now carries the 16 canonical bytes, matching the batch export.
- **`fix(mssql)` — decimal precision now matches batch in CDC and `rivet check`.** The scan-free
  type probe skipped the `sys.columns` catalog hint the full export applies, so a SQL Server
  decimal resolved as the placeholder `DECIMAL(38,…)` instead of the declared `DECIMAL(18,4)`. A
  single shared `resolve_decimal` now serves both paths.

## 0.13.1 (2026-06-23) — pace-aware throttle (wide-table extraction no longer sleeps away wall-clock)

A profiling pass found the default `balanced` profile spending most of a wide-table
extraction's wall-clock asleep in the inter-batch throttle for ~0 source benefit.
This patch makes the throttle pace by rows pulled instead of per batch — output is
byte-identical and the source harm is unchanged, the run just stops idling. Also
picks up a transitive-dependency security advisory.

### Fixed

- **`perf(throttle)` — the inter-batch throttle now paces by rows pulled, not a
  fixed sleep per batch (ADR-0022).** `throttle()` was
  `thread::sleep(throttle_ms)` after every batch, so its cost scaled with the
  batch *count* — which `work_mem` blows up on wide tables (PostgreSQL caps
  `FETCH N` to avoid a spill). On `content_items` (1.93 M wide rows, ~420-row
  FETCHes) the `balanced` 50 ms/batch became **~228 s of sleep — 74 % of
  wall-clock — for ~0 measured source-gentleness** (same `pg_tup_returned` /
  `pg_blks_read`, and a 6× longer MVCC snapshot hold, by rivet's own
  `export_harm`). The sleep is now `throttle_ms × rows_in_batch / configured`
  (in µs), so total pacing is `throttle_ms × total_rows / configured` —
  independent of how `work_mem` split the FETCHes. A **full** configured-size
  batch (narrow tables) still pauses exactly `throttle_ms`, so a narrow-table
  run's pacing is unchanged. Validated live: `content_items` full export on the
  default `balanced` profile **269.9 s → 55.2 s**, **byte-identical output**
  (same content hash), `export_harm` unchanged. PostgreSQL is where the pathology
  lived (work_mem-capped FETCHes); MySQL is a modest ~11 % win, SQL Server
  unaffected (target-MB batches were already ~full size). See
  `docs/bench/reports/REPORT_throttle_vs_harm.md`.

### Security

- **`deps` — bump `quinn-proto` 0.11.14 → 0.11.15 for RUSTSEC-2026-0185**
  (remote memory exhaustion from unbounded out-of-order stream reassembly; high).
  Transitive dependency; no API or behaviour change.

### Internal

- **`refactor(pg)` — the Arrow text-decode reads each cell as a borrowed `&str`,
  not an owned `String`.** Drops a per-value allocation + copy on the row→Arrow
  path (the JSON arm already read zero-copy); output is byte-identical. Profiling
  found this is *not* the wide-table bottleneck (that was the throttle above), so
  this is a cleanup, not a speed-up — kept for the symmetry and reduced allocator
  churn. Adds a `profiling` cargo profile (release codegen + debug symbols).

## 0.13.0 (2026-06-19) — chunked-mode parity, source-safety & source-harm observability

A pilot run surfaced three chunked-mode gaps; this release closes them. Chunked
exports — the default for large tables — now get scan-free range planning (no
pre-chunk `COUNT(*)`), column-level schema-drift detection at parity with single
mode, and a `rivet check` warning when a chunk would hold one statement open too
long. **MINOR** — chunked `on_schema_drift: fail` now aborts runs that
previously sailed through (it never recorded a baseline before).

It also lands the first slice of **source-harm observability**: the same pilot
had no way to quantify what an export actually *cost* its source. Every run now
persists an extended `export_metrics` row plus a per-counter `export_harm` delta
to `.rivet_state.db` — SQL-queryable for analysis, not (yet) surfaced in
`rivet metrics` — and `rivet doctor` flags when a SQL Server login can't read the
harm counters.

### Added

- **`feat(chunked)` — chunked exports now get column-level schema-drift
  detection, at parity with single mode (ADR-0021).** Previously
  `detect_schema_change` / `store_schema` ran only in single mode, so chunked
  exports (the default for large tables) never recorded a schema snapshot —
  `rivet state` showed nothing and drift went unnoticed across re-runs. Drift is
  now checked **pre-chunk**, from a scan-free `type_mappings` schema, so
  `on_schema_drift: fail` aborts **before any chunk is written** (single detects
  post-write; chunks have already written by then, so a post-hoc check could not
  prevent the bad output). All four chunked execution modes (sequential /
  parallel, checkpoint / non-checkpoint) share one helper with single mode.
  Cross-mode caveat (a single→chunked baseline can log a one-time, self-healing
  drift) is documented in ADR-0021.
- **`feat(check)` — `rivet check` warns when `chunk_size` would make one chunk
  query scan too much.** The source-harm lever the 0.12 A/B measured is how long
  a single chunk statement holds its snapshot / locks (SQL Server's longest
  request fell 1839 ms → 276 ms once chunks shrank). `check` now projects
  bytes-per-chunk (`rows_per_chunk × avg_row_bytes`) and, above ~256 MB, advises
  a smaller `chunk_size`. Row width comes free from stats already read — PG
  EXPLAIN `width`, SQL Server `dm_db_partition_stats` — so no extra round-trip;
  MySQL is skipped (no trustworthy scan-free estimate). Advisory only; never
  blocks a run.
- **`feat(metrics)` — every run persists an extended `export_metrics` row for
  post-hoc analysis.** Alongside the original 16 columns, the table now records
  15 more per-run signals: completeness (`files_committed`, `reconciled`,
  `source_count`, `quality_passed`), source cost (`pg_temp_bytes_delta`, and
  `longest_chunk_ms` — how long the single longest chunk held its snapshot /
  locks, the #5 source-harm lever the 0.12 A/B measured), effective tuning
  (`batch_size`, `batch_size_memory_mb`, `chunk_size`, `parallel`,
  `skip_reason`), and run identity (`schema_fingerprint`, `source_type`,
  `destination_type`, `rivet_version`). Written on the `run` and `apply` paths
  and queryable via SQL; `rivet metrics` still prints the core row — these
  columns are for analysis, not the summary card.
- **`feat(metrics)` — per-run source-harm deltas in a new `export_harm` table.**
  Each run brackets the source with an engine-specific counter snapshot and
  stores the delta per counter: PostgreSQL `pg_stat_database` (`pg_tup_returned`
  read-amplification, `pg_blks_read`/`hit`, `pg_temp_files`, `pg_deadlocks`),
  MySQL `SHOW GLOBAL STATUS` (`Innodb_rows_read`, row-lock waits, tmp-disk
  tables, …), SQL Server `sys.dm_os_wait_stats` (`LCK%` wait count + wait-ms).
  Best-effort observability — a failed or unavailable probe is logged and
  ignored, never affecting the run verdict. Captured on the `run` path; `apply`
  persists the metric row but skips the harm + `temp_bytes` probes.
- **`feat(doctor)` — `rivet doctor` advises when a SQL Server login lacks
  `VIEW SERVER STATE`.** The harm probe reads `sys.dm_os_wait_stats`, which needs
  that permission; doctor now prints a `[note]` (never a `[FAIL]`) with the exact
  `GRANT VIEW SERVER STATE` to run if the operator wants lock-wait metrics —
  data extraction is unaffected either way.

### Fixed

- **`perf(chunked)` — chunked range planning no longer runs a full `COUNT(*)` on
  the source before the first chunk.** That count fed *only* the sparsity
  diagnostic log — the chunk boundaries come from `min`/`max`, never the count —
  yet on a 484M-row table it meant **~12 minutes of silence** before any chunk,
  and a full scan on a large production table is exactly the source-harm rivet
  exists to avoid (in the hot path, contradicting the source-safety promise). The
  diagnostic now reads a **scan-free row estimate** for the `table:` shortcut on
  engines with a trustworthy cheap count — PostgreSQL `reltuples` and SQL Server
  `dm_db_partition_stats`. MySQL has none (its `TABLE_ROWS` / `EXPLAIN` figure is
  a ±30-50% random-dive estimate), so the density line is skipped there, as it is
  for any curated query — boundaries are still logged, just without a scan.
  `chunk_dense` is unchanged (its `COUNT(*)` sizes the ordinal chunks). No output
  or boundary change — only the pre-chunk source footprint.

### Changed

- **`feat(init)` — `rivet init` now hints at incremental when it auto-picks
  `chunked` for a re-runnable table.** When a large table gets `mode: chunked`
  but *also* has a cursor column (`updated_at`/`created_at`), the generated YAML
  comment points at `mode: incremental` for scheduled re-runs — chunked re-reads
  the whole table every run (a pilot re-dumped a 655k-row table 4× in two days,
  re-reading ~570k unchanged rows each time). Advisory comment only; the selected
  mode is unchanged.
- **`feat(ux)` — the run summary nudges verification.** A successful run that
  wrote files but ran neither `--validate` nor `--reconcile` now shows an
  advisory `verify: not run — …` line, so skipping completeness checks is a
  deliberate choice rather than an oversight (a pilot loaded hundreds of millions
  of rows across five runs with zero verified). Advisory only.

### Internal

- **`refactor` — architecture deepening over the modules the pilot fixes
  touched (no behaviour change).** Schema-drift became the third runner-write
  facade (`pipeline::schema_drift`: two column-source adapters over one
  detect→policy→store core), and the four chunked Detect arms now share one
  `prepare_chunk_plan` preamble instead of each hand-wiring detect + drift-check
  (ADR-0018 / ADR-0021 updated). The two DB-scalar parsers were unified into a
  `crate::scalar` leaf (the inbound mirror of `crate::sql`), and
  `RunSummary::render` became an ordered manifest of per-row providers — both
  gaining direct unit tests they previously lacked.
- **`refactor(preflight, chunked)` — further deepening over the metrics-touched
  modules (no behaviour change).** `collect_warnings` became a declarative
  manifest (C1), the four chunked Detect arms dedup their plan-build and own the
  detect connection (C3/C4), and the mode-string + base-query were hoisted out of
  the per-engine `diagnose_*` paths (C2). A speculative chunk-range dedup token
  was reverted before shipping — no consumer (#6).
- **`test` — metrics-persistence coverage.** New unit tests pin the
  summary→`MetricRow` builder and the harm-delta math (floor + name
  intersection); live tests prove the extended columns and per-engine
  `export_harm` rows actually land in a freshly-migrated state DB on
  PostgreSQL / MySQL / SQL Server, plus the `apply`-path metric row and the
  doctor `VIEW SERVER STATE` note (restricted login + sysadmin control).

## 0.12.0 (2026-06-14) — memory-driven default batch sizing: MySQL ~7.5×, SQL Server ~6× faster on narrow tables

Sizes the extraction batch to a memory target instead of a static row count, so
narrow tables stop paying a per-batch handoff tax. **MINOR** — the default
`balanced` batching behaviour changes: narrow tables get much larger batches
(higher but bounded peak RSS — see Memory below), wide tables change little.
Source-friendlier too: the source query is held open ~7× less time (verified —
identical server-side scan, same SQL).

### ⚠️ Behaviour change (why this is a MINOR bump)

- **`perf(source)` — the default (`balanced`) batch size is now memory-driven
  (~32 MB per Arrow flush) rather than a static 10,000 rows; `fast` targets
  ~64 MB.** On narrow tables the static 10k pinned the engine to tiny Arrow
  batches (one parquet row-group per 10k rows), so the per-flush handoff
  dominated wall-clock. The memory target sizes the batch to the row width:
  large for narrow tables (clamped to a 150k-row hard-max that bounds peak RSS),
  and *small* for wide ones (≈32 MB ÷ row width ≈ the old static size — a larger
  target overshot medium-wide tables for no flush-count gain). The static
  `batch_size` remains as the no-schema fallback and advisory base.

### Performance

- **Narrow-table throughput** (`bench_narrow`, 10.24M rows, chunked, default
  tuning, rivet-vs-rivet, row-exact verified by an independent parquet re-count):
  - **MySQL ≈ 7.5× faster** (58.7s → 7.7s) — its keyset row-accumulator was
    pinned at 10k.
  - **SQL Server ≈ 6× faster** (62s → 10.5s) — the MSSQL stream loop now seeds
    its batch controller from `effective_batch_size` once the column shape is
    known (the first `tiberius` metadata token, which precedes all rows), so the
    memory-driven ceiling reaches it too. Proven in isolation: the batch-size
    default *alone* moved MSSQL 1.00× (the loop was unwired); the wiring is the
    cause.
  - **PostgreSQL neutral** (≈ 1.0×) — its server-side cursor + `work_mem`-bounded
    `FETCH N` was already efficient; no regression.
  - **Wide tables: no regression.** The ~32 MB target keeps wide batches near
    the old static size (MySQL `content_items` 2M: 80.6s → 71.0s, RSS 126 → 101
    MB — slightly *better* on both). A larger 64 MB target had grown them to
    ~21k rows and cost ~10% — which is why the target is 32, not 64.

### Memory (peak RSS)

The bigger batch *is* the speedup, so narrow-table peak RSS rises — bounded by
the 150k-row cap on the raw-row accumulator (for narrow rows that raw `Vec<Row>`,
not the ~32 MB Arrow batch, dominates RSS, so the row cap is the lever). Measured,
OLD (static 10k) → NEW, `bench_narrow` 10.24M:

| engine | OLD | NEW | note |
|---|---:|---:|---|
| PostgreSQL | 29 MB | 30 MB | flat — `work_mem`-bounded `FETCH N` never grew |
| MySQL | 34 MB | 67 MB | ~2× — bounded by the 150k row cap |
| SQL Server | 32 MB | 89 MB | ~2.8× — heavier `tiberius::Row` accumulator |

The 150k cap is a deliberate speed/RAM point: a 500k cap was ~20% faster on
narrow but pushed SQL Server to 352 MB; 150k keeps most of the win at a third of
the RAM. Wide tables stay flat-to-lower (PG `content_items` 51→57 MB; MySQL
128→101 MB). All well under the multi-GB a single-`SELECT *` client buffer
incurs. Memory-constrained host? `profile: safe`, a lower `batch_size_memory_mb`,
or `memory_threshold_mb` cap it further.

### Internal

- `AdaptiveBatchController::raise_configured_ceiling` — lets an engine that
  discovers its row width mid-stream (SQL Server) raise the batch ceiling once
  the schema is known, so the post-probe memory cap can grow the batch past the
  static `batch_size`. Raises only, one-shot before the cap; PG/MySQL seed the
  ceiling up-front and don't use it.

## 0.11.1 (2026-06-14) — crash-matrix symmetry: no orphaned subprocess children

A reliability fix for the subprocess-export engine (`--parallel-export-processes`)
plus the crash-test coverage that locks it in. **PATCH** — a bug fix + tests + docs,
no contract change.

### Fixed

- **`fix(pipeline)` — a targeted SIGTERM/SIGINT to a `--parallel-export-processes`
  run now reaps its export children** instead of orphaning them. A `kill <pid>`
  from a scheduler / k8s / systemd hit only the parent; the children kept running
  and holding source connections — the exact fragility rivet protects against.
  (Terminal Ctrl-C, which signals the whole process group, already reached them;
  this closes the *targeted*-signal case.) Implemented as a signal-safe child
  reaper (`parallel_children::child_reaper`).

### Internal / tests

- **Crash-matrix symmetry (OPT-6)** across both execution engines (ADR-0010):
  - SIGKILL mid-commit proven to leave no corrupt committed file — temp+rename,
    not `Drop`, carries the no-corrupt-output guarantee under a non-unwinding signal.
  - Subprocess panic recovery across all four write-cycle boundaries (no row loss).
  - `dev/CRASH_MATRIX.md` rewritten with the verified two-engine coverage matrix
    and the panic-vs-signal rationale; residuals (object-store `FinalizeOnClose`,
    single-child external-signal accounting) documented as known non-guarantees.
  - Reusable test-only `RIVET_TEST_BLOCK_AT` / `_MS` fault hook for deterministic
    mid-export crash windows (no-op when unset).

## 0.11.0 (2026-06-13) — new-user UX: friendly errors, guided onboarding, preflight that catches mistakes

A new-user experience pass: the first ten minutes with rivet read as guidance,
not archaeology. `rivet init` scaffolds a *working* config and names the next
command; `rivet check` catches a mistyped table/column **before** any run instead
of passing through to a half-finished export; errors name the failing thing and
suggest the fix; the success card shows where the files landed. Every
instructional GIF is re-recorded against the new behaviour, plus three new ones
showing rivet catching mistakes. **MINOR** bump — the `rivet check` exit-code
change below is behaviour-affecting.

### ⚠️ Behaviour change (why this is a MINOR bump)

- **`feat(ux/check)` — `rivet check` now FAILS (exit non-zero) on a query against
  a table/column that doesn't exist**, instead of passing with exit `0` and only
  failing at run time. A permanent, author-fixable schema error (PG SQLSTATE
  class 42 / MySQL 1146·1054·1142·1064 / MSSQL 208·207) is caught at preflight;
  operational/transient errors stay fail-soft. **CI that asserted `check` exits
  `0` on such a config must be updated.**
- **`feat(ux/run)` — a failed `rivet run` against a closed port fails fast** (one
  connect attempt) instead of ~14 s of retry spam. Refused / no-route / DNS are
  treated as dead endpoints; resets and timeouts still retry.
- **`feat(ux/init)` — local exports scaffold a per-export subdir**
  (`./output/<table>/`) so multi-table configs don't collide in one folder (and
  the double-count `_SUCCESS` WARN is gone).

### Added

- **`feat(ux/run)` — the success card shows the destination** (`output: file://…`)
  so you can see where the files landed without guessing.
- **`docs` — three error/recovery GIFs + a "When something is wrong" section** in
  getting-started: `check` catching a missing table, a config-field "did you
  mean", and `doctor` reporting an unreachable source.

### Changed

- **`feat(ux/init)` — scaffolds a *working* connection per source provenance**
  (`url_env` / `url_file` / inline) and ends with an on-voice next-steps ladder
  (`doctor` → `check` → `run`). Credentials are never written into the file.
- **`feat(ux/check)` — friendlier preflight**: a plain access-path line (no raw
  EXPLAIN dump), a verdict legend, a next-step pointer, and no false `DEGRADED` on
  small tables.
- **`feat(ux/cli)` — friendlier `--help`** (a getting-started map; internal
  Epic/Step labels dropped) and an `init` hint when `-c` is missing.
- **`feat(ux/errors)` — config errors point at the fix**: corrected "did you mean"
  ranking (Levenshtein-first, so `export` → `exports`), missing-field hints, and a
  TAB-indentation hint.
- **`feat(ux/run)` — a failed run carries doctor's connect-error category +
  remediation hint** (auth / TLS / connectivity), bridged via `.context()` so the
  typed cause and the retry-classifier substrings stay intact underneath.

### Fixed

- **`fix(ux/init)` — the scaffold's local-dest note fits 80 columns** (was
  wrapping mid-word in narrow terminals / GIFs).
- **`docs(getting-started)` — the example summary card matches real number
  formatting** (`5,432`, `10,000`, `15 MB`).

### Internal

- **`refactor(preflight)` — the schema-error shape is named**
  (`PreflightSchemaError`, the ADR-0015 data-shape-seam pattern): one message
  template, three per-engine mappers, so the actionable sentence can no longer
  drift across PG / MySQL / MSSQL. Live-verified on all three engines.
- **`chore(deps)` — postgres-protocol 0.6.12 / tokio-postgres 0.7.18**
  (RUSTSEC-2026-0178 / 0179 / 0180).
- **`docs` — all instructional GIFs re-recorded** against the new behaviour
  (`-c` short form, the `output:` row, the friendlier scaffold/check). `doctor-gcs`
  and `pool-detect` are unchanged (need GCS ADC / the `pool` docker profile).

## 0.10.0 (2026-06-11) — machine-actionable exit codes + externally-proven correctness

Adds a stable process-exit-code taxonomy (the headline, contract-affecting
change), hardens a pre-allocation OOM vector, labels SQL Server **beta** with an
honest CVE disclosure, and lands a trust program that proves data correctness
with an **independent reader** (DuckDB) — including after a crash — rather than
trusting rivet's own counters. A data-correctness audit (10 adversarially-verified
candidates) found **zero live data-loss bugs**; the work below mostly *locks* that
result against future regressions.

### ⚠️ Behaviour change (why this is a MINOR bump)

- **`feat(error)` — process exit codes now encode the failure class.** A failed
  run used to exit `1` for everything. Now an unattended scheduler can branch on
  the code without grepping stderr:
  - `1` generic / config / usage
  - `2` retryable — transient (connection reset, lock-wait/timeout, S3 5xx); safe
    to re-run the same command
  - `3` data-integrity — quality gate, **reconcile mismatch**, **`validate`
    verification failure**, duplicate-guard, manifest inconsistency; **STOP**, do
    not blindly retry
  - `4` schema-drift — `on_schema_drift: fail` tripped; needs human review

  `--json-errors` gains an `"exit_class"` field. Classification is **type-driven**
  (typed markers downcast through the anyhow chain), not string-matched: a reworded
  message can never silently flip the code. **A script that asserted "failure ==
  exit 1" must be updated.** (Note: clap's own usage-error exit `2` overlaps
  numerically with Retryable but is distinguishable — clap exits pre-dispatch with
  no `Error:` line.)

### Added

- **`feat(correctness)` — `dev/correctness/verify_export.py`.** Prove an export is
  faithful *on your own data*, independent of rivet's bookkeeping: it compares a
  content fingerprint of the source query against the exported Parquet, both
  computed by DuckDB (source via its Postgres/MySQL scanner). Exit `0`=PASS /
  `1`=FAIL, so it drops into `rivet run && verify_export && deploy`. Single dep
  (`pip install duckdb`). Recipe: `docs/recipes/verify-your-export.md`.
- **`test` — Azure Blob (Azurite) live-test infrastructure** (`azurite` service in
  `docker-compose.yaml`, `LiveService::Azurite`, container-provisioning helper).

### Security / hardening

- **`feat(source)` — per-value byte ceiling enforced *before* Arrow allocation.**
  An oversized cell was previously only rejected after materialization (the Arrow
  buffer was already reserved/filled); a single hostile/corrupt huge value could
  OOM the builder first. Now `value_within_ceiling` bails with `RIVET_VALUE_TOO_LARGE`
  (naming the column) before allocation, in every engine. Defense-in-depth with the
  existing post-materialization sink guard.
- **`docs` — SQL Server marked Beta + procurement advisory.** `tiberius` 0.12 pins
  `rustls` 0.21 → `rustls-webpki` 0.101 (RUSTSEC-2026-0098/0099/0104). No newer
  `tiberius` exists. The path is reachable **only** under `tls.mode: verify-ca|
  verify-full` against a name-constraint-asserting private CA on MSSQL; strict
  validation emits a one-time WARN; advisories are documented + suppressed in
  `.cargo/audit.toml`. Security-sensitive deployments should pin to PG/MySQL.

### Fixed

- **`fix(error)` — reconcile mismatch + `validate` verification failure now
  classify as data-integrity (exit 3).** They previously bailed with bare strings
  and exited `1`, contradicting the documented exit-code table. ("Could not verify"
  — reconcile `unknown` partitions, validate operational read errors — stays
  generic, not 3.)

### Trust program (correctness, externally verified)

- **`test(differential)` — independent-reader correctness at scale.** DuckDB
  fingerprints the exported Parquet and must agree with the source DB field-for-
  field (count, sums, distinct), neither side reading rivet's counters. Covers the
  multi-part chunked write path (20k rows → 5 files), **and a post-crash variant**:
  crash → resume → DuckDB's exactly-once (deduped) view still equals the source.
- **`test(crash-soak)` — no fault point loses a row.** Sweeps the crash matrix; after
  `--resume`, the destination (re-read independently) holds every source id at least
  once, at-least-once being the only allowed surplus.
- **`test` — closed the systemic self-oracle blind spot (31 tests).** The
  recovery/resume/chunked/cli/plan completeness suites trusted rivet's own
  `file_log`/summary/file-count counters; **every completeness test now re-reads the
  destination row content** — across PostgreSQL, MySQL, and SQL Server. A regression
  that drops/duplicates rows while keeping rivet's counters self-consistent (the
  shape of the original rotated-part loss) can no longer ship green.
- **`docs` — documented the dense-chunking tied-column ordering hazard.** `chunk_dense`
  on a non-unique, concurrently-written `chunk_column` could in principle map an
  ordinal to a different physical row across independent per-chunk queries. Proven
  not to occur on a static table on any tested engine; documented in
  `semantics.md` + `modes/chunked.md` next to the analogous incremental-cursor-tie,
  guarded by `tests/live_chunked_dense.rs`.

### Internal

- **`refactor` — de-duplicated the per-value ceiling** (one `SourceTuning::max_value_bytes()`
  + one shared `source::value_within_ceiling`, was copy-pasted across the sink and
  three engines) and the **test Parquet read-back boilerplate** (shared
  `tests/common/parquet.rs` primitives + `XTable::adopt` guards).

## 0.9.5 (2026-06-09) — hot-path perf + benchmark-driven strategy corrections

Squeezes the row→Arrow→Parquet decode path and turns a three-engine A/B
benchmark (full vs chunked-parallel, on the same 2 M-wide and 10 M-narrow
tables, with perf **and** DBA-harm signals) into concrete, measured fixes. No
public-API breaks.

### Performance

- **`perf(mysql)` — SIMD-validate text columns on decode.** The MySQL
  row→Arrow text-column append used `String::from_utf8_lossy` (scalar
  validation) while every other text path in the file — and the whole Postgres
  decoder — already used the `simdutf8` helper. Switched the high-volume path
  to a simdutf8 fast path with a lossy fallback: **2.33× faster UTF-8
  validation** on wide text (criterion `mysql_utf8_text_append`), byte-identical
  output. (Rides on this line's earlier `opt-level = 3` and on-by-default write
  pipelining.)

### Fixed

- **`fix(retry)` — a statement-duration timeout is no longer retried.** PG
  `statement_timeout` (57014), MySQL `max_execution_time`, and the MSSQL
  client-side cap were classed transient, so an unchunked full-scan that
  exceeds the budget re-failed identically up to 3× — measured at **20 m 22 s
  for 0 rows** on a 2 M-row MSSQL full export. Now classified permanent (lock-
  wait / network timeouts stay transient) and the MSSQL message says to use
  `mode: chunked` or raise the budget. Same export now fails in **5 m 20 s
  (one attempt)**. Regression tests added.

### Changed

- **`feat(init)` — strategy defaults are cost-, engine-, and memory-aware.**
  The A/B benchmark showed "parallel = faster" is false in general: a win on
  Postgres (2.1× + ~5× less VACUUM-horizon bloat), a regression on wide MySQL
  (already a fast sequential scan), and mandatory on SQL Server (a full
  statement times out). `suggest_parallel` now factors introspected
  `avg_row_bytes` and the engine (wide MySQL stays single-threaded), and emits
  the **predicted peak RSS** as a comment — a memory sweep established that peak
  RSS scales with `batch_size` × row width × worker count, **not** `chunk_size`.

### Docs

- **`docs(bench)` — `REPORT_full_vs_parallel.md`**: the full three-engine A/B
  (perf + DBA-harm: longest open txn, PG xmin-horizon age, peak connections),
  the narrow-vs-wide reversal, the memory-footprint sweep, and the six
  corrections it justifies.

## 0.9.4 (2026-06-08) — source-engine parity (Epic 18): MySQL/SQL Server → PostgreSQL gold standard

Closes the per-engine gap between MySQL / SQL Server and the PostgreSQL
reference on the axes a DBA actually feels — keyset coverage, pooler-safe
session state, and the adaptive governor's pressure signal — driven measure-
first, so the most expensive idea (a MySQL server-side cursor) was disproven
with evidence before any code was forked. No public-API breaks.

### Added

- **`feat(mssql)` — keyset (seek) pagination on any single-column unique NOT
  NULL index, not just the PK** (parity with PostgreSQL/MySQL, which already
  did). Tables with a surrogate/business unique key (and a composite or non-int
  PK) now take the safer keyset path instead of falling back to the less-safe
  chunked path, and `chunk_by_key: <unique non-PK col>` is accepted.

### Fixed

- **`fix(mysql)` / `fix(mssql)` — pooler-safe session teardown.** Both drivers
  now reset the per-connection session state they mutate (`time_zone` +
  `max_execution_time` on MySQL; `LOCK_TIMEOUT` on SQL Server) on a `Drop` path,
  so a connection returned to the pool — or reused behind ProxySQL / MaxScale /
  an Azure SQL gateway — can't carry our settings into the next checkout, even
  on a panic or early return. MySQL gains a `MysqlSessionGuard` (analogue of
  `PgTxnGuard`); SQL Server gains a `Drop` reset (best-effort, time-boxed). This
  also closes a MariaDB-specific leak (it spells the timeout `max_statement_time`,
  so the old end-of-function reset's `?` could skip the `time_zone` reset).

### Changed

- **`feat(governor)` — MySQL/SQL Server adaptive governor now samples
  extraction pressure, not write pressure.** The old `Innodb_log_waits` /
  `Log Flush Waits` signals are redo/log **write** pressure that barely moves
  during a read-only export. Replaced with the PostgreSQL `temp_bytes` analogue:
  MySQL sums `Created_tmp_disk_tables` + `Innodb_buffer_pool_wait_free` (sort
  spill + buffer-pool memory pressure); SQL Server sums cumulative
  `Workfiles Created` + `Worktables Created` (sort/hash spill to tempdb). Both
  monotonic, so the governor's `cur > prev` contract is unchanged.
- **`docs(tuning)` — `chunk_size` documented as the statement-duration lever.**
  Lowering `chunk_size` is the supported, measured way to keep each MySQL/SQL
  Server read short under a strict `statement_timeout` (one statement per chunk),
  with the trade-off (more files, ~25% throughput, not a speed win) stated
  honestly. A MySQL server-side cursor was investigated and rejected with a
  `libmysqlclient` measurement (`dev/spikes/mysql_cursor_efficacy.c`): its
  read-only cursor materialises the result into temp tables at open, so it would
  be a regression vs lowering `chunk_size`, not an improvement.

## 0.9.3 (2026-06-07) — correctness & safety pass: data-loss guard, credential redaction, nanosecond timestamps

A focused review pass (structural → domain-correctness → security) that found
and closed four genuinely-broken things — two data-correctness, one security,
one precision — and added an opt-in high-precision timestamp. No public-API
breaks; the one runtime behaviour change (chunked NULL-key) converts a silent
data loss into a clear error.

### Fixed

- **`fix(chunked)` — chunked export silently dropped rows with a NULL chunk
  column.** Range chunking emits `WHERE col BETWEEN min AND max` and date
  chunking `>= start AND < end`; both exclude NULL, so a row whose
  `chunk_column` was NULL fell into no chunk and vanished from the export with
  no signal (the keyset path already refused a nullable key; the range path did
  not). Detection now runs one `COUNT(*) - COUNT(col)` and **bails** with
  remediation (NOT NULL column / `WHERE col IS NOT NULL` / `chunk_dense` /
  `mode: full`) rather than dropping rows. Detected on the live data, so a
  nullable column with zero actual NULLs is unaffected.
- **`fix(redact)` — credentials could leak to stderr via the log sink.** The
  redaction module names "logs" in its scope, but enforcement was wired only at
  the error/summary call sites; the `env_logger` sink was bare, so a
  `log::warn!("…{e}", e)` whose error captured a `scheme://user:password@host`
  connect string printed the password (and the default filter is `warn`, so
  those lines show). The sink now routes every record through the redaction
  chokepoint — no call site has to remember, present and future.

### Added

- **`feat(types)` — opt-in nanosecond timestamps (`timestamp_ns` /
  `timestamp_tz_ns` column overrides).** Preserves a source's sub-microsecond
  fractional seconds — notably SQL Server `datetime2(7)`'s 100 ns tick that the
  default microsecond mapping truncates. The default stays microsecond on
  purpose: Arrow nanosecond timestamps span only 1677–2262, so a blanket ns
  mapping would corrupt out-of-range dates — the opt-in keeps the full-range
  default and lets in-range columns carry the extra precision. Per-target
  autoload verified live: DuckDB → native `TIMESTAMP_NS` (lossless); Snowflake →
  `NUMBER`, `TO_TIMESTAMP_NTZ(col, 9)` recovers losslessly; BigQuery → `INT64`
  raw nanos (a native `TIMESTAMP` cast is lossy µs). The incremental cursor
  carries the full 9-digit value, fixing the `datetime2(7)` boundary re-export.

### Changed

- **`docs(incremental)` — documented the strict-`>` cursor tie hazard.**
  Incremental resume uses `WHERE cursor > last_value`; rows that tie on the
  high-watermark value and arrive after it is passed are skipped. This is
  inherent high-watermark semantics (keyset is unaffected — its key is unique),
  now stated where keyset's uniqueness contract already lives (semantics.md
  "Known non-guarantees", config.md, the query builder).
- **`refactor(config)`** — split the 379-line `Config::validate` into three
  cohesive, independently-testable validators (exports-list / source-connection
  / per-export). Behaviour-preserving; all 27 validation/secops tests green.
- **`refactor(pipeline)`** — deleted `src/pipeline/child.rs`, a 461-line orphan
  fork never wired into the module tree (so never compiled, its tests never
  ran); its byte-identical `render_child_stderr` tests moved onto the live
  `parallel_children.rs`. Gave the parallel chunk drivers' mutex
  poison-recovery decision a single documented home (`chunked/poison.rs`).
- **`test(csv)`** — pinned the float `NaN`/`±Infinity` CSV contract (emit the
  literal, never an empty cell that would conflate with NULL) with a
  characterization test + docs; verified correct-by-design.

### Dependency policy

- **`ci(deps)`** — Dependabot retuned to cut churn: routine crate updates are
  scoped to **major** bumps only, **grouped** into one weekly PR, and held by a
  **14-day cooldown** so a freshly shipped `.0` never lands before its first
  round of fixes. GitHub Actions bumps are likewise grouped + cooled down.
  Security PRs still arrive out-of-band (no cooldown), and the `cargo audit`
  gate (pre-commit + CI) remains the hard backstop for any fixable advisory.

## 0.9.2 (2026-06-07) — SQL Server engine maturity + shared batch controller

> The SQL Server source grows up: the export **streams** (peak RSS bounded by
> `batch_size`, not the chunk — `mode: full` on a 2 M-row heavy table went from a
> ~10 GB OOM to 1 file at 171 MB), **detects connection poolers / the Azure SQL
> gateway**, honours `lock_timeout` / `statement_timeout` / `throttle_ms`, and is
> covered by full live parity suites (resume / chunked-recovery / crash-recovery
> / reconcile-repair) plus a type matrix round-tripped through DuckDB, ClickHouse
> **and** live BigQuery. Internally, the probe → memory-cap → adaptive → throttle
> batch policy that was triplicated across the PG / MySQL / MSSQL export loops is
> now one unit-tested `AdaptiveBatchController` — PG/MySQL fully revalidated, no
> behaviour change.

### SQL Server — streaming export + pooler detection + parity test suites

- **`refactor(source)`** — the probe → memory-cap → adaptive-resize → throttle
  batch-sizing policy, previously triplicated across the PG / MySQL / SQL Server
  export loops, is now one unit-tested `AdaptiveBatchController`. Engines provide
  only what differs (row source + memory-cap formula). SQL Server gains the same
  first-batch memory-cap probe PG/MySQL have. No behaviour change — full live
  validation across all three engines (parity, recovery, type matrices).
- **`feat(mssql)`** — the export now honours the source-safety `SourceTuning`
  knobs it previously ignored (it read only `batch_size`): **`lock_timeout`**
  (server-side `SET LOCK_TIMEOUT` so a blocked read fails fast), **`statement_timeout`**
  (client-side wall-clock budget — SQL Server has no statement-duration `SET`;
  live-verified to abort + retry), and **`throttle_ms`** (sleep between batches).
  Brings MSSQL to in-export tuning parity with the PG/MySQL engines.
- **`feat(mssql)`** — the export now **streams**: it consumes the `tiberius`
  result set incrementally and emits one Arrow batch per `tuning.batch_size`
  rows instead of materialising the whole chunk (`into_first_result`). Peak RSS
  is bounded by `batch_size × row_bytes`, **independent of `chunk_size`** — the
  SQL Server analogue of the PG cursor's `FETCH N`. So a large `chunk_size` (or
  `mode: full`) gives few large files at low memory; `chunk_size` now controls
  file count, `batch_size` controls memory. Measured on 2 M heavy rows:
  `mode: full` went from a ~10 GB materialise (OOM) to **1 file at 171 MB**.
- **`feat(mssql)`** — connection pooler / gateway detection (`MssqlProxyKind`):
  `@@SPID` drift across two queries → transaction-mode multiplexer (`Multiplexed`);
  `SERVERPROPERTY('EngineEdition')` 5/8 (or an Azure `@@VERSION` banner) →
  `AzureGateway`. One connect-time warning, mirroring PG (`pg_backend_pid` drift)
  and MySQL (`CONNECTION_ID()` drift). Pure classifier exhaustively unit-tested;
  live direct-connection guard in `live_pool_safety`.
- **`test(mssql)`** — full live parity suites mirroring the PG/MySQL twins:
  `live_mssql_resume`, `live_mssql_chunked_recovery`, `live_mssql_crash_recovery`,
  `live_mssql_reconcile_repair`, `live_mssql_chunked`. Wired into the per-PR
  `e2e` job and Nightly (mssql service + seed step added to both).
- **`docs(mssql)`** — `datetime2` sub-microsecond truncation documented as a
  tracked gap: rivet maps timestamps to microsecond, so a bare `datetime2`
  (precision 7 = 100 ns) incremental cursor lands one tick below the source max
  and re-exports the boundary row each run — use `datetime2(6)` or coarser.
  Reliability / type-mapping / tuning matrices gained SQL Server rows.
- **`docs(mssql)`** — [Gentle SQL Server extraction](docs/best-practices/mssql-gentle-extraction.md)
  best-practice + copy-paste config (`rivet_mssql_gentle.yaml`): how to stay easy
  on both the source DB and the rivet worker. Documents the one MSSQL footgun —
  use an explicit `chunk_size` (rows), **not** `chunk_size_memory_mb` (which can't
  size by bytes yet on MSSQL and falls back to ~500k-row chunks, so wide rows
  buffer multiple GB). Measured live on a 2 M-row heavy table: **2 759 MB →
  101 MB peak RSS (~27×) at the same wall time** by switching to `chunk_size`.
  Includes a row-width sizing table and the `environment: production` governor lever.
- **`bench(mssql)`** — DBA-harm matrix for SQL Server
  ([`REPORT_mssql.md`](docs/bench/reports/REPORT_mssql.md) +
  `mssql_db_bench.sh`): measured against live SQL Server 2022, rivet's chunked
  autocommit reads hold **no long transaction** (0 ms), pin **nothing** back
  from log truncation, add **zero** write pressure (read-only), and take a
  **3–4 lock** peak footprint. A **per-tool comparison** (`mssql_harm_compare.sh`,
  2 M-row `content_items`) puts that next to the competitors: rivet's longest
  single query is **6.6 s** vs **~9 min** for sling/dlt scanning the table in one
  shot, and rivet holds **no** open transaction where **dlt holds one for ~8 min**
  (version-store / log-truncation hazard).
- **`bench(mssql)`** — competitive performance matrix
  ([`REPORT_mssql.md`](docs/bench/reports/REPORT_mssql.md)) vs sling / dlt on
  live SQL Server 2022: rivet wins throughput on narrow-to-medium tables
  (sub-second, 3–30× faster) and — with the streaming export — holds the lowest
  or competitive peak RSS on every table, including the wide ones. The one
  remaining gap is wall-time on heavy-text rows (the `tiberius` row decode), not
  memory.
- **`test(mssql)`** — `bigquery_validates_mssql_type_matrix_parquet`: the SQL
  Server type matrix now also round-trips through live BigQuery (autoload types,
  microsecond TIME/TIMESTAMP, `uniqueidentifier`→BYTES, decimal sums). **All
  three type matrices (PG / MySQL / SQL Server) now pass through every oracle —
  DuckDB, ClickHouse, and live BigQuery.**

### Upgrade notes

- **No config or API changes.** Existing PostgreSQL / MySQL / SQL Server exports
  are unaffected; the `AdaptiveBatchController` refactor is internal and fully
  re-validated on all three engines.
- **SQL Server chunked exports open a fresh connection per chunk** (as the PG and
  MySQL engines do) and run the one-time pooler / gateway detection on each. On a
  many-chunk export that is real connection + auth churn — prefer a larger
  `chunk_size` (fewer, larger files; the streaming export keeps memory bounded
  regardless) over many small chunks. See
  [gentle SQL Server extraction](docs/best-practices/mssql-gentle-extraction.md).

## 0.9.1 (2026-06-06) — SQL Server Source Engine

> Rivet gains a third source engine: **SQL Server (MSSQL)**. Point it at a
> `sqlserver://` URL and it extracts the same way it does for PostgreSQL/MySQL —
> snapshot, incremental, chunked (range + dense), and **keyset (seek)** for
> non-integer PKs — into Parquet/CSV on local/S3/GCS/Azure. Every type and mode
> is live-verified against SQL Server 2022 and round-tripped through the same
> DuckDB / ClickHouse / BigQuery oracles that gate PostgreSQL and MySQL, so a
> `decimal(18,2)`, a `uniqueidentifier`, or a `datetime2` lands byte-exact
> downstream. No change for existing PG/MySQL exports.

### SQL Server source

- **`feat(mssql)`** — new `source.type: mssql` engine on the async `tiberius`
  driver, bridged to the sync `Source` trait via a per-source tokio runtime
  (ADR-0011 keeps `Source` sync). Routed through every shared seam: identifier
  quoting `[col]`, cursor literal `N'…'`, `sys.*` chunk-planning introspection,
  preflight/doctor, and the `OPT-2` back-pressure governor (`Log Flush Waits`
  perfmon counter — the SQL Server analog of MySQL `Innodb_log_waits`).
- **`feat(mssql)`** — export modes: `full` / snapshot, `incremental`, `chunked`
  (range + dense), and **keyset (seek)** via `chunk_by_key` for non-integer PKs
  (UUID / string). The keyset page builder emits the T-SQL
  `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY` (T-SQL has no `LIMIT`).
- **`feat(mssql)`** — type matrix → Arrow/Parquet, live-validated: int family,
  `bit`, `decimal`/`numeric` (scale recovered from the data, since `tiberius`
  drops declared precision), `real`/`float`, `money`, `date`, `time`,
  `datetime2`, `nvarchar`/`varchar`/`char`, `varbinary`, and `uniqueidentifier`
  → native Parquet `LogicalType::Uuid`. Unmapped types fail loud.
- **`test(mssql)`** — `{duckdb,clickhouse}_validates_mssql_type_matrix_parquet`
  added to the type-roundtrip harness, the same oracle pattern as PG/MySQL; CI
  `test-type-validators` provisions and seeds the `mssql` service.

### Security & maintenance

- **`ci(audit)`** — `cargo audit` is now a gate in both the `.githooks/pre-commit`
  hook and CI, reading one accepted-advisory list in `.cargo/audit.toml`. The
  MSSQL driver's unavoidable `tiberius → rustls 0.21` advisories are documented
  there with a reachability analysis (operator-specified server, pinned CA /
  `trust_cert`, no CRL checking); the gate still fails on every *fixable* vuln.
- **`ci(deps)`** — added Dependabot for weekly grouped Rust + GitHub-Actions
  updates, so security patches flow in automatically and the accepted advisories
  retire themselves the day upstream ships a fix.

### Docs

- README / getting-started / config / compatibility now list SQL Server as a
  source, with a worked `sqlserver://` example, the supported mode/type scope,
  and the TLS-on-handshake note.

## 0.9.0 (2026-06-04) — Value-Based Output Partitioning

> **`partition_by`** splits one export's rows into one destination sub-folder
> per value bucket of a date column — the Hive `col=value/` layout that
> Snowflake external tables, BigQuery, Spark, DuckDB, and Athena discover
> automatically. Verified end-to-end on live PostgreSQL and on object storage
> (MinIO + GCS) with both `--reconcile` (per-partition source `COUNT(*)` ==
> exported) and per-partition `--validate` (manifest + `_SUCCESS`, content-MD5
> with no download — confirmed against live GCS).

### Features

- **`feat(partition)`** — new per-export `partition_by:` (+ `partition_granularity:`
  `day` | `month` | `year`). Rivet reads the column's `[min, max]` span, expands
  the export into one child per bucket (`WHERE col >= lo AND col < hi`,
  half-open), and resolves a required `{partition}` destination token to
  `col=value`. Each partition is an independent prefix with its own
  `manifest.json` + `_SUCCESS`, so `--validate` and downstream consumers work
  per-partition with no new machinery. Orthogonal to `mode`: `mode: chunked`
  chunks *within* a partition. See [docs/partitioning.md](docs/partitioning.md).
- **`feat(partition)`** — rows with a **NULL** partition value land in
  `col=__HIVE_DEFAULT_PARTITION__/` (Hive default-partition convention) so no
  row is silently dropped; the NULL bucket is queryable by Hive/Spark/DuckDB
  partition discovery.

### Notes

- `partition_by` is rejected without a `{partition}` token in
  `destination.path`/`prefix` (every partition would otherwise overwrite the
  same prefix), and is not compatible with `mode: time_window`.
- `--parallel-export-processes` is disabled while partitioning is active (child
  processes re-load the config and can't see synthesised partitions); the run
  executes in-process.
- Not compatible with `chunk_by_key` (keyset needs the `table:` shortcut to
  verify the index; partitioning rewrites the export into a `query:` subquery) —
  rejected up front. `plan` / `check` do not expand partitions yet (they show the
  parent as one un-partitioned job).
- **Per-partition chunking trade-offs (source load, not correctness):** with
  `mode: chunked`, chunk windows come from the partition's key `[min,max]`, not
  its row count. A range key that is *dense/correlated* within the partition is
  one clean pass; a *sparse* key amplifies queries/I/O; `chunk_dense` is
  `O(chunks × rows)` (fine for small partitions, not for huge ones); `mode: full`
  is a long PG transaction / MySQL client-side OOM at scale. Row counts stay
  exact in every case. See [docs/partitioning.md](docs/partitioning.md).
- Validating every partition of an export by its parent name in one command is
  not yet wired — point `validate --prefix` at a concrete partition prefix.

### Internal

- **`refactor(test)`** — the three hand-written full-field `ExportConfig` test
  fixtures are consolidated into one `config::sample_export()`; adding a config
  field is now a single-site edit.
- **`refactor(sql)`** — dialect-aware SQL string helpers shared across layers
  (`parse_date_flexible`, `strip_select_star_from`, `aggregate_sql`) now live in
  the `sql` leaf module instead of being duplicated between `pipeline::chunked`,
  `preflight`, and `plan::partition`. Behaviour-preserving; the `table:` fast
  path now also applies to partition min/max probes.

## 0.8.1 (2026-06-03) — Check↔Run Consistency + Trust-Gate Fixes

> A correctness pass over the export pipeline: wherever `check` (or a contract,
> or a doc) promised one thing and `run` did another, they now agree. Every fix
> was reproduced on live PostgreSQL/MySQL + DuckDB/ClickHouse/BigQuery and is
> closed by a test. Plus a full reality-check of the ADRs and the CLI/config
> references against the code.
>
> **Two operator-visible behaviour changes** (both fixes restoring the intended
> contract): `rivet reconcile` now **exits non-zero on a detected mismatch** (an
> `unknown` partition warns but does not fail) so CI/orchestrators can gate on
> it, and `run --reconcile` again **implies `--validate`** (ADR-0013). Everything
> else is additive or internal.

### Correctness — `check` ↔ `run`

- **`fix(chunked)`** — chunked / dense / keyset exports of a PostgreSQL
  `NUMERIC(p,s)` column now resolve precision/scale correctly. These modes wrap
  the query in `SELECT * FROM (base) WHERE …`, which hid the source table from
  the catalog-hint parser (PG omits NUMERIC precision from the wire), so the
  driver now resolves hints from the unwrapped base query.
- **`fix(time_window)`** — same NUMERIC resolution for `time_window` (its
  `resolve_query` wraps too).
- **`fix(types)`** — a list of an unsupported element type is itself reported
  `Unsupported` in `check`, matching what `run` does — no more `numeric[]`
  showing "compatible" in preflight then failing the run.
- **`fix(check)`** — `check --type-report --strict` is now CSV-format-aware: a
  column CSV cannot serialize (e.g. `int[]`) is flagged at preflight using the
  exact predicate the CSV writer uses, instead of being called safe and then
  failing the run.

### Trust & exit codes

- **`fix(reconcile)`** — `reconcile` exits non-zero on a detected mismatch (the
  audit gate now gates; `unknown` warns).
- **`fix(run)`** — `--reconcile` implies `--validate` again (ADR-0013
  subsumption restored).
- **`fix(repair)`** — collision-proof chunk filenames (random nonce) so a
  `repair --execute` re-export can never overwrite the original part on a
  sub-second filename collision.

### Docs & `--help`

- **`docs(adr)`** — reality-checked all 20 ADRs against the code. Fixed real
  drift: ADR-0012 (an in-code comment claimed M9 quarantine-move "not wired"
  while the file implements and calls it), ADR-0002 (module-visibility table
  out of sync with `lib.rs`), ADR-0014 (`uuid` listed as Arrow `Utf8`; it is
  `FixedSizeBinary(16)` + `arrow.uuid` / native `LogicalType::Uuid`).
- **`docs(reference)`** — documented the `validate` and `schema` subcommands and
  `run --force`; added the `chunk_by_key` and `chunk_size_memory_mb` config
  fields.
- **`docs(cli)`** — `rivet --help` now states that `run --reconcile` implies
  `--validate` and that `reconcile` exits non-zero on mismatch.

### Internal

- **`refactor(source)`** — `ExportRequest::{unwrapped, wrapped}` constructors
  replace hand-written struct literals across the runners; a query-wrapping
  runner must supply the unwrapped base, so the NUMERIC-hint regression cannot
  silently return.
- **`test(governor)`** — the deadlock-when-chunks-fail regression now forces the
  failure at the destination-write stage (chunked `NUMERIC(p,s)` resolves and
  succeeds now, so the old "numeric has no safe mapping" premise no longer
  fails any chunk).

## 0.8.0 (2026-06-01) — Type-Support Resolver + No-Download Content Integrity

> Two arcs. **Type support** gains a per-target type resolver (DuckDB,
> BigQuery, Snowflake) that maps every column to its native type, the
> degraded type a generic loader autoloads, and the SQL to recover the
> difference — with Snowflake added and live-verified, BigQuery array/JSON
> recovery, MySQL decimal precision read from the wire, `Decimal256`/`i256`
> past the old ~38-digit ceiling, and CSV failing loud on unsupported
> columns instead of writing silent empties. **Integrity** gains
> **no-download content verification**: each part's MD5, computed once before
> upload, is compared to the checksum the store already exposes in its
> listing (GCS `md5Hash`, S3 single-PUT ETag, Azure single `Put Blob`
> `Content-MD5`) — so `--validate` confirms content, not just size, without
> pulling a byte back. A new per-export `verify: size | content` makes that
> a declarable contract. Verified end-to-end on live GCS, S3, and Azure.
>
> No breaking changes for operators: `verify` defaults to `size`, the new
> `summary.json` fields are additive, and the type pipeline is unchanged for
> existing exports.

### Type support

- **`feat(types)`** — `src/types/target.rs`: a `RivetType` → target resolver.
  `ExportTarget::{DuckDb, BigQuery, Snowflake}` each map a column to a
  `TargetColumnSpec` (native type, autoload type, status, note, recovery
  `cast_sql`). Dispatch keys off the semantic `RivetType`, not the physical
  Arrow type, so `json` / `uuid` / `enum` resolve correctly. Total and
  infallible — an unmappable column is a `status: Fail` row, never an error.
  Per-export `target:` config + `rivet check --type-report --target <t>`
  prints the autoload-vs-native table and a ready-to-run recovery
  `CREATE TABLE … AS SELECT` over the staging table.
- **`feat(types)`** — **Snowflake** target added and **live-verified**
  (`snowflake_validates_*` harness): json→TEXT/`PARSE_JSON`, uuid→BINARY/
  `HEX_ENCODE`+`REGEXP`, naive ts→NUMBER/`TO_TIMESTAMP_NTZ`, time→NUMBER/
  `TIME_FROM_PARTS`, list→VARIANT/`::ARRAY`, plus the `BINARY_AS_TEXT=FALSE`
  load-format requirement.
- **`feat(types)`** — BigQuery type-recovery SQL (L5, post-load CTAS — BQ
  rejects declared native types on load) and array recovery via
  `--parquet_enable_list_inference` + `UNNEST`.
- **`fix(types)`** — `Decimal256` parses straight into `i256`, removing the
  i128 ~38-digit bottleneck (now up to 76 digits).
- **`feat(types)`** — MySQL `DECIMAL` precision/scale read from wire metadata
  (works for any query, unlike PG's catalog-only path).
- **`fix(csv)`** — CSV fails loud on array / unsupported columns instead of
  writing a silent empty value; `uuid: string` and similar overrides honoured.

### Integrity — no-download content verification

- **`feat(validate)`** — `--validate` confirms each part's **content** by
  comparing its manifest MD5 to the checksum the store surfaces in object
  listings — **no download**. Encodings are normalised to raw digest bytes so
  GCS base64 `md5Hash` and S3 hex ETag of the same content compare equal; an
  S3 multipart composite ETag or a checksum-less object degrades to size-only.
- **`feat(destination)`** — small parts upload as a single PUT
  (`op.write`) so the store computes and stores a content checksum the listing
  exposes; this is the only way to get a `Content-MD5` on **Azure** (a single
  `Put Blob`, never `Put Block List`). A process-wide byte budget bounds the
  RAM held in one-shot buffers regardless of upload concurrency; larger parts
  stream (size-only).
- **`feat(destination)`** — `Destination::write` returns `WriteOutcome`
  carrying the store's upload-response checksum; the commit path compares it to
  the locally computed MD5 for a fail-fast, no-round-trip transit-integrity
  check (catches a part corrupted in flight at write time).
- **`feat(validate)`** — per-export **`verify: size | content`**. `content`
  fails validation for any part only size-verified, with an actionable message
  (lower `max_file_size` so parts fit a single PUT, or the backend exposes no
  checksum). The run report and `rivet validate` show coverage explicitly:
  `N verified (M md5, K size-only)`.

### Architecture — verification seam

- **`refactor(pipeline)`** — one pure `reconcile_manifest_against_listing`
  (manifest × destination listing) with two thin consumers: destination verify
  (`Presence → Failure`) and chunked resume (`Presence → ResumeDecision`).
  Replaces two near-identical walks; destination verify now derives part
  presence from a single `list_prefix` instead of per-part HEADs.
- **`refactor(validate)`** — `ManifestVerification.passed` is derived
  (`manifest_found` and no *fatal* failure — advisory `UntrackedObject` does
  not count) in one place, so a new failure variant is fatal by default rather
  than relying on every site to flip a bool. Per-run `parts_md5_verified`
  reports content coverage. The single-variant `IntegrityLevel` (a no-op after
  re-download verification was rejected) was removed.
- **`refactor(pipeline)`** — part xxh3 fingerprint + MD5 computed in a single
  streamed read (`compute_part_checksums`).

### Live verification

- Type fidelity re-confirmed on DuckDB, ClickHouse, **BigQuery**, and
  **Snowflake** after the integrity changes. Content verification + transit
  check + `verify` policy verified end-to-end on live **GCS**, **AWS S3**
  (eu-north-1), and **Azure** buckets, including manifest-tamper detection.

## 0.7.9 (2026-05-30) — Optimization Backlog + Seam Consolidation + CI Invariant Gates

> Closes the §10 optimization backlog (OPT-1…OPT-7), proves Parquet type
> fidelity end-to-end with four independent readers (DuckDB, ClickHouse,
> pyarrow, BigQuery) with native logical types for UUID/JSON, and
> consolidates the per-runner commit + post-finalize state-write paths
> behind two shared seams (`commit::record_part` for the per-part write
> ordering, `RunStore` for the cursor + progression tail) so the
> ADR-0001 / ADR-0008 ordering invariants live in interfaces rather
> than in per-runner conventions. Adds CI debug-build invariant gates
> that catch the next M1-shape bug at finalize time. Six new ADRs
> (0015–0020) document the architectural decisions made along the way
> and the deferred work (nullability propagation, PG UUID-PK
> auto-keyset).

### Architecture — seam consolidation

- **`refactor(pipeline)`** — `pipeline::commit::record_part` is the
  single home for the per-part commit ordering: I1 finalize → dest.write
  → ADR-0012 M1 manifest add → counters → journal event → I7 file-log
  warn-on-fail → fault hooks. Six runners (`single`, `keyset`,
  `chunked::run_chunked_sequential`, `chunked::run_chunked_parallel`,
  `chunked::sequential_checkpoint`, `chunked::parallel_checkpoint`)
  now share one body each instead of hand-copying. See ADR-0018.
- **`fix(pipeline)`** — `chunked::parallel_checkpoint` previously
  populated `state.file_log` per chunk but never appended to
  `summary.manifest_parts`, so the cloud manifest (ADR-0012 M1) shipped
  empty for every `parallel>1 + chunk_checkpoint:true` run. Migration
  onto `commit::record_part` (with `state=None` in the drain to avoid
  double-writing the per-chunk durable file_log) closes the gap.
- **`refactor(pipeline)`** — `pipeline::run_store::RunStore` is the
  builder facade for the post-finalize cursor + progression writes
  (`with_cursor` is fatal-on-error per ADR-0001 I3; `with_progression`
  is warn-on-fail per ADR-0008 PG2 / PG7). Four runners use it; the
  ordering contract is now an interface property, not a convention.
  See ADR-0018. Schema-drift stays in `single.rs` because it's a
  policy state machine, not a persistence ordering.
- **`refactor(tuning)`** — `tuning::Governor` extracts the OPT-2
  adaptive-concurrency loop out of an inline `thread::scope` closure
  in `chunked::exec::run_chunked_parallel`. The loop is now
  unit-testable on a fake `PressureSource` in microseconds instead of
  a 2-4 s live test. See ADR-0019.

### Extraction & memory hardening (optimization backlog)

- **`feat(pipeline)`** — **adaptive concurrency governor** (OPT-2): in chunked
  mode with `parallel > 1` and `tuning.adaptive: true`, a governor samples
  source write-pressure on a dedicated monitoring connection and resizes the
  live worker/connection count within `[min_parallel, parallel]` — backing off
  under load, recovering when it eases. Decisions land in the run journal
  (`ParallelismAdjusted`). Read-only credentials suffice.
- **`fix(pipeline)`** — **governor deadlock under chunk failure** (OPT-2):
  workers bumped the `completed` counter only on success, but the governor's
  exit condition was keyed on it — so any failing chunk left the governor
  spinning forever and `thread::scope` could never join. Workers now bump a
  separate `finished` counter on every exit path (success or failure).
- **`test(pipeline)`** — **governor concurrent-write back-off** (OPT-2):
  deterministic live coverage of the closed-loop reaction to source pressure
  — a background `UPDATE`/`CHECKPOINT` writer drives `checkpoints_req` past
  the 80 ms sampler, and the governor's `backed off` log lines fire as
  expected.
- **`feat(pipeline)`** — **MySQL keyset (seek) pagination** (OPT-4): tables with
  a UUID / string / composite (non-integer) PK now have a safe chunked shape via
  `chunk_by_key:` (auto-resolved on MySQL when there's no single-int PK but a
  usable unique key). Pages by an index-backed unique key
  (`WHERE key > last ORDER BY key LIMIT n`) — bounded RSS *and* bounded
  longest-query time, EXPLAIN-verified as an index range scan (never a
  full-scan + filesort). A non-indexed `chunk_by_key` is refused.
- **`feat(pipeline)`** — **PG UUID-PK keyset via explicit `chunk_by_key:`**:
  `extract_last_cursor_value` learned the `FixedSizeBinary(16)` arm so PG
  `uuid` columns (ADR-0014 → arrow.uuid extension → native Parquet
  `LogicalType::Uuid`) now serve as keyset cursors. Auto-resolution on PG
  remains scoped to integer PKs (see ADR-0020 for the asymmetry rationale
  vs MySQL); operators with UUID-PK tables can opt into keyset paging by
  declaring `chunk_by_key: <uuid_col>`.
- **`feat(sink)`** — **per-value size ceiling** (OPT-1): `tuning.max_value_mb`
  (default 256 MB; `0` disables) aborts with `RIVET_VALUE_TOO_LARGE` when a
  single text/JSON/blob cell would OOM the process — the average-based batch
  cap can't bound a lone giant value.
- **`test(types)`** — **proptest MySQL value round-trip** (OPT-3): 1000
  randomized values per supported type prove Rivet's MySQL value-decoder
  contract under the property-testing fuzzer.
- **`test(pipeline)`** — **subprocess crash coverage** (OPT-6): every chunked
  fault point (`after_chunk_file`, `after_chunk_complete`) now has crash-
  recovery coverage on the `parallel-export-processes` engine. Brings the two
  engines to per-fault symmetry.
- **`feat(format)`** — **stable Parquet `created_by`** (OPT-5): pinned to a
  release-stable string so per-part `content_fingerprint` survives across
  builds and the manifest dedup token is reliable.

### Supply chain

- **`docs(security)`** — documented release-checksum verification. Every release
  already publishes `SHA256SUMS.txt`; README + SECURITY.md now show
  `sha256sum -c` / `shasum -a 256 -c` (the docs previously said "rebuild from
  source"). Signing/SBOM remain on the roadmap.

### Types — native Parquet logical types + round-trip proof

- **`feat(pipeline)`** — **adaptive concurrency governor** (OPT-2): in chunked
  mode with `parallel > 1` and `tuning.adaptive: true`, a governor samples
  source write-pressure on a dedicated monitoring connection and resizes the
  live worker/connection count within `[min_parallel, parallel]` — backing off
  under load, recovering when it eases. Decisions land in the run journal
  (`ParallelismAdjusted`). Read-only credentials suffice.
- **`feat(pipeline)`** — **MySQL keyset (seek) pagination** (OPT-4): tables with
  a UUID / string / composite (non-integer) PK now have a safe chunked shape via
  `chunk_by_key:` (auto-resolved on MySQL when there's no single-int PK but a
  usable unique key). Pages by an index-backed unique key
  (`WHERE key > last ORDER BY key LIMIT n`) — bounded RSS *and* bounded
  longest-query time, EXPLAIN-verified as an index range scan (never a
  full-scan + filesort). A non-indexed `chunk_by_key` is refused.
- **`feat(sink)`** — **per-value size ceiling** (OPT-1): `tuning.max_value_mb`
  (default 256 MB; `0` disables) aborts with `RIVET_VALUE_TOO_LARGE` when a
  single text/JSON/blob cell would OOM the process — the average-based batch
  cap can't bound a lone giant value.

### Supply chain

- **`docs(security)`** — documented release-checksum verification. Every release
  already publishes `SHA256SUMS.txt`; README + SECURITY.md now show
  `sha256sum -c` / `shasum -a 256 -c` (the docs previously said "rebuild from
  source"). Signing/SBOM remain on the roadmap.

### Types — native Parquet logical types + round-trip proof

- **`feat(types)`** — UUID columns now emit native Parquet
  `LogicalType::Uuid` as `FixedSizeBinary(16)` carrying the Arrow canonical
  `arrow.uuid` extension type; JSON/JSONB carry `arrow.json`. Downstream
  engines (DuckDB → native `UUID`, ClickHouse → `Nullable(UUID)`,
  BigQuery) load these without a cast. Enabled via the parquet
  `arrow_canonical_extension_types` feature. See `src/types/mapping.rs`.
- **`test(types)`** — four-reader validator matrix: every PG/MySQL type
  round-trips through Parquet and is read back by DuckDB, ClickHouse,
  pyarrow, and (live) BigQuery to pin field metadata + row-group stats
  (`tests/type_roundtrip/`).
- **`fix(types/mysql)`** — `UNSIGNED BIGINT` (UINT64) overflows `INT64`;
  now mapped to `Decimal128` so the full range survives.

### Bug fixes — validation surface

- **`fix(pipeline/chunked)`** — the sequential checkpoint path ran
  `--validate` on every chunk file but never recorded the result, so
  `mode: chunked` + `chunk_checkpoint: true` + default `parallel: 1` runs
  stored `validated = NULL` in `export_metrics` and dropped the
  `validated: pass` line from the run summary. It now sets the flag like
  the other three export paths (regression test in
  `tests/live_chunked_recovery.rs`).
- **`fix(preflight/doctor)`** — `rivet doctor` drops a `.rivet_doctor_probe`
  writability test object at the destination and never removes it. A
  subsequent `rivet run --validate` flagged it as an `untracked_object`
  and downgraded the run to `validated: FAIL`. The probe is now a
  recognised Rivet sidecar (`manifest::DOCTOR_PROBE_FILENAME`) and skipped
  by the manifest-aware `--validate` pass (regression test in
  `src/pipeline/validate_manifest.rs`).

### Preflight + UX

- **`fix(preflight)`** — chunked / incremental exports on an indexed
  cursor / chunk column no longer report a false `DEGRADED` verdict. A
  catalog `btree` probe replaces the `EXPLAIN`-on-base-query heuristic, so
  an indexed PK reads as `ACCEPTABLE` with an `(indexed)` scan-type
  suffix.
- **`polish(ux)`** — `rivet init` explains its mode choice inline
  (`# auto: ~N rows ≥ 100K threshold and chunk column 'id' is available`)
  and scales `chunk_size` to the row estimate; skipped incremental runs
  print `status: skipped (no new rows since cursor 'X')`; the plaintext-
  password and TLS warnings fire from `doctor` / `check`; the retry-safe
  WARN is demoted to DEBUG for local destinations.

### Docs + assets

- **`docs`** — validated every command in the user-facing guides against
  the binary; fixed drift (the `file_log` state table, real `rivet doctor`
  output, the pilot walkthrough's missing `decimal(10,2)` override).
- **`docs(gifs)`** — regenerated all instructional GIFs against current
  behavior (card UI, `(indexed)` scan type, `validated: pass`).

### Invariant audit — CI gates and paper trail

- **`test(invariants)`** — `RunSummary::check_post_run_invariants` runs
  as a `cfg!(debug_assertions)` gate at the top of
  `pipeline::finalize::finalize_manifest`. Catches the next M1-shape
  bug (runner bumps `files_committed` / `bytes_written` without going
  through `commit::record_part`) the moment a debug-build test
  finishes a run. Closes gaps #2 + #3 ("completed table must have
  manifest entries"; "summary totals derivable from manifest") from
  the release-checklist invariant audit.
- **`test(invariants)`** — companion gates close gaps #1
  (`success && total_rows > 0 ⇒ files_committed > 0` — no rows
  extracted-then-dropped on the floor) and #4 (live test
  `successful_run_writes_summary_artifacts_under_dot_rivet` asserts
  `.rivet/runs/<run_id>/summary.{json,md}` exist on disk after every
  successful run, pinning ADR-0001 I8 at the on-disk layer).

### Cloud destinations — consolidate retry / runtime / read surface

- **`refactor(destination)`** — `CloudBackend` trait + generic
  `CloudDestination<B>` consolidate retry policy, blocking-operator
  wrap, prefix join, and the ADR-0013 read surface
  (`write` / `list_prefix` / `read` / `head` / `move`) across S3,
  GCS, and Azure. Per-backend modules now only supply `build_operator`
  + a label and a scheme. Net: -424 LoC duplication across the three
  cloud backends. The local filesystem destination stays separate
  (no OpenDAL runtime, partial-write semantics genuinely differ).

### CI / infra

- **`ci`** — `jlumbroso/free-disk-space@main` runs before the heavy
  build + test-profile rebuild in the `e2e` job (ci.yml) and the
  nightly-live job, freeing ~30 GB by pruning .NET / Android SDK /
  Haskell GHC / CodeQL / tool-cache (Rivet never touches them).
  Recent nightly-live failures (`Process completed with exit code
  101` with no test annotation because cargo's stderr garbled under
  ENOSPC) are the prompt; `df -h /` snapshots before and after
  surface any future regression directly in the run log.

### Architecture decisions

- **`docs(adr)`** — ADR-0015: Source introspection is a data-shape
  seam, not a trait. Documents the dismissal of the recurrent "unify
  `introspect_pg_table_for_chunking` + `introspect_mysql_table_for_chunking`
  under a trait" suggestion — the two functions share a return type
  but no implementation logic (different catalogs, dialects, quirks).
- **`docs(adr)`** — ADR-0016: Nullability propagation deferred to v0.8
  Phase A. Replaces the earlier "by design" dismissal of Gap #5 with
  an honest deferred-decision record; names the four
  `SourceColumn::simple(…, true)` hardcode sites, the per-query-shape
  resolvability matrix, the operator workaround, and the revisit
  trigger.
- **`docs(adr)`** — ADR-0017: Per-runner durability ordering map.
  Documents the asymmetric file_log timing (four runners inline
  per part; `chunked_parallel` post-scope drain;
  `parallel_checkpoint` split sync-worker + post-scope), names the
  C3 live-test invariant that forced the split, and acknowledges
  the per-chunk `StateStore::open` smell that the split kept.
- **`docs(adr)`** — ADR-0018: Builder facades for runner-level
  invariant ordering. Positive paper trail for `commit::record_part`
  + `RunStore`: why builder over single-method / type-state, why
  facades and not traits, what stays *outside* the facade (schema
  drift in single.rs, metrics in job.rs).
- **`docs(adr)`** — ADR-0019: Governor as extracted policy with
  injectable `PressureSource`. Documents the testability win, why the
  trait lives in `tuning::` not `source::`, and the deadlock-class
  regression cover.
- **`docs(adr)`** — ADR-0020: PostgreSQL UUID-PK chunking asymmetry
  vs MySQL. Two-layer gap: layer 1 (planner's PG-no-auto-keyset
  default — deferred design choice; `DECLARE CURSOR` is RAM-bounded
  but not wall-time-bounded) and layer 2 (sink runtime missing
  `FixedSizeBinary(16)` arm — closed in this release).
- **`docs(CLAUDE.md)`** — added "Verify before publishing agent-walk
  claims" process rule: when an Agent(Explore, …) walk returns
  claims with specific file paths / line numbers, the next action
  is a `Read` / graph query on the named site before writing the
  claim into a deliverable. Lesson from a real architecture-review
  walk that produced six false claims unverified.

### Dependencies

- Bumped `mach2` 0.4 → 0.6, `tikv-jemallocator` 0.6 → 0.7,
  `criterion` 0.5 → 0.8 (dev), `brotli` 8.0.2 → 8.0.3.

## 0.7.7 (2026-05-26) — Audit-Gap Closure

> Closes the five remaining audit gaps from the 0.7.6 sweep.

### Fixes

- **`fix(state/reset)`** — `state reset --export <X>` validates the export
  against the loaded config before touching state. A typo (`--export
  pa_audi` for declared `pa_audit`) now bails with a hint listing the
  declared names and a follow-up `rivet state show` command instead of
  silently DELETE-ing zero rows and printing "State reset for export ..."
  as if it worked.

### Test infrastructure

- **`test(path_matrix)`** — pin data-accounting fields (`total_rows`,
  `files_produced`, `status`, `format`, `compression`, `export_name`)
  from every `summary.json` produced by `rivet run`. Catches the class
  of regression where layout matches but row count is wrong.
- **`test(query_matrix)`** — NEW. Fourth matrix. Pins PG `EXPLAIN
  (COSTS OFF)` plan shape per representative query. Catches operator
  query wrapped in subquery / CTE, planner dropping the PK index, sort
  steps appearing without intent.
- **`test(gremlin)`** — added 5 new scenarios (G6–G10): `row_count_max`
  upper bound, `row_count_min` boundary inclusivity, NULL handling in
  `unique_columns`, chunked + sparse-ID quality, multi-export
  one-fails-others-continue.
- **`test(soak_matrix)`** — NEW. Fifth matrix. Pins order-of-magnitude
  perf and memory thresholds on a 10k-row PG table per export mode
  (full / chunked / incremental). Catches "50x slower" / "10x memory"
  regressions; tunable thresholds, deliberately generous to avoid
  CI runner noise.
- **`test(dev/matrices)`** — orchestrator + taxonomy (Surface /
  Execution / Resources / Compatibility layers) + shared `_common/lib/`
  for helpers used by ≥2 matrices. `run.sh --tier=pr|nightly|release`
  binds each matrix to a CI tier.

## 0.7.6 (2026-05-25) — Operator-Surface Test Matrices

> Focus: close the test-coverage gaps that let the 0.7.5 audit
> findings live for so long.  Tests in 0.7.6 pin the *operator
> surface* — exit codes, stderr/stdout text, file layout, log
> dedup, artifact wire format — not just function return values.
> Four new matrix harnesses under `dev/` codify what every release
> must clear.

### Bug fixes — config + preflight + source

- **`fix(source/mysql)`** — MySQL connections panicked from inside
  the `mysql` crate ("Client had asked for TLS connection but TLS
  support is disabled") whenever `tls.mode != disable`.  Switch the
  crate to `default-features = false, features = ["minimal",
  "native-tls"]` so MySQL + TLS works the same way Postgres + TLS
  already does (shared OpenSSL stack the workspace already vendors).
  Net `Cargo.lock` reduction: drops `mysql-common-derive` +
  `darling` transitive macro deps.
- **`fix(plan/build)`** — `mode: chunked` with the `table:` shortcut
  silently auto-resolved `chunk_column` from the primary key with
  no operator-visible signal (the log was `info!`, below the
  default `warn` level).  A typo'd `chunk_column` fell back to PK
  without any indication.  Elevated to `warn!` with "Set
  `chunk_column:` explicitly to silence."
- **`fix(config)`** — `query_file: ../../../etc/passwd` passed
  `rivet check` and `rivet doctor` and was only caught at plan
  time inside `ExportConfig::resolve_query`.  Syntactic checks
  (absolute path, `..` traversal) lifted into `Config::validate`
  so check/doctor reject early at config-load.  `resolve_query`
  keeps its `canonicalize`-based symlink check for the read-time
  race.
- **`fix(preflight/check)`** — `rivet check` previously skipped
  destination credential preflight: a config with
  `AWS_ACCESS_KEY_ID` unset returned rc=0 from check and died on
  run.  Doctor caught it; check did not.  `check` now calls
  `create_destination` per unique destination so env-var resolution
  and `credentials_file` existence are validated up-front.  No
  write-probe side effect — that stays doctor-only.

### Bug fixes — log dedup

- **`fix(config/resolve)`** — the F10 warning ("`--param X was not
  referenced`") fired once per code path that touched param
  resolution — twice or more per `--param` for typical exports.
  Split `warn_unused_params` out of `resolve_vars` and call it
  exactly once in `Config::load_with_params`.  Adds
  `find_unused_params` as the testable kernel; 5 new unit tests
  pin used/unused/partial/mixed/None.
- **`fix(config/models)`** — "source URL contains plaintext password
  — consider using url_env or url_file" warning emitted 3–4× per
  run.  Gated with `Once::call_once` so it fires once per process.
- **`fix(source/mod)`** — same `Once::call_once` dedup applied to
  the "TLS is not enforced" warning.

### Bug fixes — state

- **`fix(state/reset)`** — `rivet state reset --export <name>` now
  bails with an informative hint when `<name>` is not defined in
  the config (previously a silent no-op that looked like success).

### Regression harnesses (new under `dev/`)

The 0.7.5 audit revealed that unit + live tests pinned code
behaviour, not the operator-facing surface.  These four matrices
cover that gap and are wired into CI so a regression of any kind
— exit code, file layout, stderr text, version skew — blocks merge.

- **`dev/cli_matrix/`** — expanded to **88 scenarios** across
  doctor / check / run / plan / apply / state / metrics / schema /
  journal / validate / reconcile / repair / init.  New
  `check_msg.sh` adds **32 message-substring assertions**
  (positive / negative / exact-count) on stderr+stdout per
  scenario, plus state sub-actions, type-report variants, journal
  flags, frozen-plan apply.
- **`dev/cfg_matrix/`** [NEW] — **83 YAML fixtures** across 7 axes
  (source / TLS / export-mode / destination / edge / multi /
  negative) each probed with `doctor` + `check` + `plan`.  17
  msg-substring assertions pinning what the four config/preflight
  fixes above changed.
- **`dev/path_matrix/`** [NEW] — **7 scenarios** that run `rivet
  run` and diff produced file layout against frozen, timestamp-
  normalized baselines.  Catches `_SUCCESS` drops, chunk naming
  renames, `.rivet_state.db` relocation, stdout-leaks-into-out/.
  Subsequent commits added per-scenario data-accounting assertions
  from `summary.json` (rows / files / bytes / status) and EXPLAIN
  plan-shape pins per representative query.
- **`dev/cross_version_matrix/`** [NEW] — `doctor` / `check` /
  `plan` against PG 12/13/14/15/16 + MySQL 5.7/8.0; asserts rc
  agreement across versions of the same engine.  Designed for CI
  as a fast smoke gate (lighter than the full live matrix).

### Regression tests

- **`tests/artifact_legacy_compat.rs`** [NEW] + 4 frozen v0.7.5
  artifacts under `tests/fixtures/artifacts_legacy/`.  Pins the
  wire format of `plan.json` / `summary.json` so a future serde
  rename that breaks committed plan artifacts is caught before
  users hit it on disk.
- **`tests/gremlin.rs`** — 5 new boundary scenarios (G6–G10):
  - **G6** `row_count_max` symmetric with `row_count_min` (catches
    "my predicate is wrong, daily summary returned 50 000 rows").
  - **G7** Off-by-one boundary: 10 rows ≥ min=10 passes; 10 rows
    < min=11 fails.  Pins the `>=` vs `>` choice in the
    comparator.
  - **G8** NULL on a non-uniqueness column does not false-positive
    on the indexed column (SQL `NULL != NULL` convention).
  - **G9** Sparse-ID chunks aggregate at export level, not per
    chunk.  Pins aggregation semantics against per-chunk gate
    refactors.
  - **G10** Multi-export with one failing + one healthy export:
    the healthy parquet still lands even though the run exits
    non-zero.

### Notes

The 0.7.5 audit's `F-NEW-E` (reconcile/repair require `--export`
while run/check/plan do not) was reviewed in this cycle and left
as the documented contract — these commands need a single chunked
target by design.  See `dev/cli_matrix/expected_rc.txt` and
`dev/cfg_matrix/README.md` for the rationale.

## 0.7.5 (unreleased) — Plan/Apply UX Audit + Regression Harness

> Focus: drive the binary through every subcommand × flag combination
> against PostgreSQL and MySQL fixtures, capture the actual behaviour,
> and fix the inconsistencies that showed up.  Tests pinned by
> observed output, not by code reading.  The harness lives in
> `dev/cli_matrix/` and is now the regression guard for future
> releases — diff per-scenario `stdout`/`stderr`/exit codes between
> the previous and next release before tagging.

### Bug fixes (apply path)

- **`fix(pipeline/apply)`** [F1] — `--force` now correctly bypasses the
  cursor-drift gate (previously the error message claimed it would,
  but the code never honoured the flag).
- **`fix(pipeline/apply)`** [F13] — apply resolves state DB from the
  original config's directory (recorded in `PlanArtifact.config_path`
  at plan time), not the plan file's directory.  Storing a plan JSON
  separately from its config no longer produces bogus *cursor drift
  (current: None)* on every incremental apply.  Pre-0.7.5 artifacts
  fall back to the plan file's directory with a `WARN`.
- **`feat(pipeline/summary)`** [F5] — every apply run records an
  `apply_context: { plan_id, forced, force_bypassed }` block in
  `summary.json`.  Closes the audit-trail gap surfaced by the 0.7.5
  audit.

### Bug fixes (UX polish)

- **`fix(redact)`** [F-NEW-C] — `redact_url_passwords` no longer
  double-encodes multi-byte UTF-8 codepoints.  Every error message
  containing an em-dash, Cyrillic, or any non-ASCII glyph passing
  through the redactor came out mojibaked.  Pinned by tests.
- **`fix(preflight/doctor)`** [F-NEW-A] — `rivet doctor` exits
  non-zero when any probe fails.  Previously printed `[FAIL]` but
  exited 0 so cron/CI could not detect a broken environment by rc.
- **`fix(config)`** [F11, F12] — config-file-not-found and YAML
  parse errors now name the file path.
- **`fix(plan/artifact)`** [F8] — `apply` on a non-JSON file produces
  a Rivet-shaped message instead of the raw `expected ident at line
  1 column 2`.
- **`fix(pipeline/apply)`** [F6] — stale-plan error switches to days
  + creation date for ages ≥ 48 h ("2334 days old (created 2020-01-01)")
  instead of "56035 hours old".
- **`fix(plan)`** [F3] — `diagnostics.warnings` populates from
  `build_suggestion` when the verdict is non-Efficient and no specific
  warning was collected.  JSON consumers no longer see `DEGRADED`
  with `warnings: []`.
- **`fix(plan/chunked)`** [F4] — chunked `row_estimate` is derived
  from `chunk_ranges` instead of `pg_class.reltuples` (stale before
  `ANALYZE`).  PG and MySQL artifacts of the same fixture now agree.
- **`fix(config/resolve)`** [F10] — warns when `--param key=value`
  is passed but `${key}` never appears in the config.
- **`fix(pipeline/run)`** [F-NEW-B] — `run --force` without `--resume`
  warns that the flag is a no-op in this combination.
- **`feat(main)`** [F-NEW-F] — `env_logger` default level is now
  `warn` (was implicit `error`).  Every `log::warn!` surfaces by
  default; `RUST_LOG` still overrides.

### Regression harness

- **`feat(dev/cli_matrix)`** — new harness drives 75 scenarios across
  13 subcommands × {PG, MySQL} × flag combinations.  Each scenario
  captures `stdout`, `stderr`, exit code, command line, and description.
  Used as a release gate: diff per-scenario rc between previous and
  next release before tagging.  See `dev/cli_matrix/README.md`.
- **`ci`** — new `cli-matrix` job runs the harness against the docker
  compose fixtures on every PR and the nightly schedule.  Failures
  block merge.

## 0.7.4 (unreleased) — Trust Hardening + First-User Story

> Focus: close the trust-documentation layer, add a small high-leverage
> cloud-safety preflight, and remove the most common first-user
> footguns.  No new extraction modes, no new destinations.  This
> release tightens what the existing product already does and removes
> the time-to-first-success friction that previously bounced
> evaluators back to the docs.

### Highlights

- **Azure SAS-token expiry preflight.**  When a destination uses
  `sas_token_env`, Rivet now parses `se=` (signed-expiry) at
  construction time.  Already-expired tokens fail fast with a
  named-field error message; tokens within 60 minutes of expiry
  log a warning so an operator knows before kicking off a
  multi-hour export.  Unparseable `se=` values warn instead of
  crashing — the token may still authenticate.  Closes the
  known-limitation note in `docs/cloud-destinations.md` § Known
  limitations.
- **First-user-friendly error messages.**  Every config-layer
  and `rivet doctor` error a first-time operator hits now carries
  a `Hint:` line with a concrete next action — the exact `export
  VAR=…` command for missing env vars, the `tls.mode: prefer` /
  `tls.ca_file` knob for TLS handshake failures, the per-backend
  `cloud-permissions.md` link for IAM denials, the
  `az storage container generate-sas` invocation for expired SAS,
  and so on.  The wording is pinned by 15 unit tests so dropping
  a hint accidentally trips CI.
- **`docs/who-is-this-for.md`.**  Explicit Yes / No fit-check with
  named alternatives (Debezium, Airbyte, Fivetran, dbt, DuckDB,
  Trino) so visitors with the wrong problem leave fast and the
  ones who stay are pre-qualified.  Surfaced as a callout block
  at the top of the README.
- **README reorganization.**  Workflow story (`init → doctor → check
  → plan → run → validate`) now precedes the dense benchmark
  methodology section.  Hero numbers stay in the headline; the
  cross-tool tables move below "Trust contracts" so first-time
  visitors see the product narrative before the speeds-and-feeds.
- **Trust-documentation layer.**  Five new evergreen artifacts
  consolidate operator discipline that previously lived in
  individual maintainer's heads:
  - `docs/release-checklist.md` — every gate every tag must clear.
  - `docs/cloud-smoke-tests.md` — manual real-cloud verification
    matrix with last-verified dates per backend.
  - `docs/cloud-permissions.md` — least-privilege IAM / RBAC / SAS
    scopes for S3 / GCS / Azure split per Rivet command.
  - `docs/recipes/recover-interrupted-run.md` — action-first
    cookbook: resume, validate, reconcile, repair, state reset.
  - `docs/recipes/idempotent-warehouse-load.md` — manifest-driven
    BigQuery / Snowflake load patterns layered over Rivet's
    at-least-once delivery contract.

### Changes

- **`feat(destination/azure)`** — `parse_sas_expiry_status` plus
  `enforce_sas_expiry` preflight in `AzureDestination::new`.  Ten
  new unit tests cover RFC3339 parsing, URL-encoded colons,
  threshold boundaries, the no-`se=` (stored-access-policy) path,
  and the wire path through the destination constructor.
- **`feat(config/error-messages)`** — the most common first-run
  failures now carry actionable `Hint:` lines:
  - missing source block → "Add `url_env: DATABASE_URL`" with the
    full alternatives matrix (url / url_env / url_file / structured);
  - `url_env` referencing an unset env var → the concrete
    `export DATABASE_URL='postgresql://…'` shell command;
  - `password_env` referencing an unset env var → the concrete
    `export <NAME>='your-password'` shell command;
  - mixed URL + structured fields → "remove whichever block you
    don't want; mixing the two is ambiguous";
  - structured config missing `host` / `user` / `database` → the
    concrete YAML edit and the URL-based alternative.
- **`feat(preflight/doctor)`** — `source_error_hint` and
  `destination_error_hint` map a categorised error to a concrete
  next-step hint, printed below the failure line in `rivet doctor`.
  Covers TLS handshake (PG and MySQL), auth errors (`pg_hba.conf`
  for PG, `GRANT … FLUSH PRIVILEGES` for MySQL,
  `s3:PutObject` / `storage.objects.*` /
  `az storage container generate-sas` for the cloud backends),
  bucket / container "does NOT auto-create" + the exact
  `aws s3 mb` / `gcloud storage buckets create` /
  `az storage container create` invocation, and connectivity
  errors (`region:` mismatch, bastion / VPN reminders).
- **`docs(README)`** — new "Is this for you?" callout above
  `## Why Rivet`, linking to `docs/who-is-this-for.md`.  The
  "Source pressure, measured" benchmark section moves below
  "Trust contracts" so the workflow story comes first; the
  cross-reference in the Trust contracts table now uses
  `[Source pressure, measured](#…) below`.
- **`docs(who-is-this-for)`** — new doc with explicit Yes / No
  rows and named alternatives (Debezium / Estuary / Materialize
  for CDC; Airbyte / Fivetran / Stitch for connector
  marketplaces; Fivetran / Airbyte Cloud / dlt / Sling for
  managed extract+load; dbt / SQLMesh for transforms; Airflow /
  Dagster / Prefect for orchestration; DuckDB / Trino /
  ClickHouse for query-time integration).  Edge-case section
  covers very-large dumps, weak primary keys, replication lag,
  SSH bastions, and stateless runners.
- **`test`** — 15 new unit tests pin the error-message contract:
  5 in `src/config/tests.rs` (no-source-block, missing host with
  hint, missing url_env, missing password_env, mixed-fields), and
  10 in `src/preflight/mod.rs::tests` (TLS hint per engine, auth
  hint per engine, connectivity hint, no-hint for unknown errors,
  and the four destination categories with their backend-specific
  guidance).  Existing `no_url_at_all_rejected` updated to assert
  the new `connection method` + `url_env` + `DATABASE_URL`
  wording.
- **`docs(README)`** — new `## Core workflow` section between the
  30-second quickstart and "What Rivet is" surfaces the canonical
  command path (`init → doctor → check → plan → run → validate`,
  with `apply` and `reconcile`/`repair` branches).  Documentation
  table extended with rows for cloud smoke tests, release
  checklist, cloud permissions, and operator recipes.
- **`docs(reliability-matrix)`** — new "Manual / release-gated
  coverage" section names the cloud backends with their
  last-verified dates and links to `docs/cloud-smoke-tests.md`.
  Resolves the long-standing tension between "what's in CI" and
  "what was hand-verified before publish".
- **`docs(README index)`** — new "Trust contracts" rows for cloud
  smoke tests, release checklist, and cloud permissions; new
  "Operator recipes" sub-section under Production.

### Bug fixes (preflight hardening)

- **`fix(destination/azure)`** — URL-encoded `%2B` / `%2b` (plus sign) in the
  `se=` expiry value is now decoded alongside `%3A` / `%3a` (colon), so
  timezone offsets like `+00:00` in tokens from `az … -o tsv` parse
  correctly.
- **`fix(destination/azure)`** — Near-expiry threshold comparison changed from
  `<` to `<=`: a token whose remaining validity is exactly 60 minutes now
  correctly triggers the `NearExpiry` warning (previously slipped through as
  `Healthy`).
- **`fix(preflight/doctor)`** — `categorize_dest_error` now returns the
  dedicated `"sas expired"` category before the generic `"auth error"` check.
  Prior ordering let the token-keyword match in `"auth error"` win and route
  expired-SAS errors to the wrong hint.
- **`fix(preflight/doctor)`** — `destination_error_hint` signature simplified:
  the unused `err: &anyhow::Error` parameter (formerly `_err`) has been
  removed; the Azure SAS guard is now the `"sas expired"` match arm instead
  of a pre-match string scan.
- **`test`** — direct test for `categorize_dest_error` category ordering: pins
  that an expired-SAS error message returns `"sas expired"`, not `"auth
  error"`, with a descriptive assertion message that calls out the
  load-bearing nature of the ordering.
- **`chore`** — `cargo update`: 20 packages refreshed including openssl 0.10.80,
  serde_json 1.0.150, mysql_common 0.37.2, winnow 1.0.3, tokio 1.50.0.

### Notes

The Azure SAS preflight runs at destination construction, so
`rivet doctor` and `rivet run` both pick it up without any new
flag.  An expired token now produces a Rivet-shaped error message
("Azure SAS token already expired (se=…)") instead of an opaque
opendal 403 on the first PUT.  The 60-minute near-expiry threshold
is fixed in this release; making it operator-tunable is tracked
for a future minor.

## 0.7.3 (2026-05-22) — Developer Experience Polish

> Focus: make Rivet easier to configure, inspect, and try correctly.
> No new extraction modes — every change reduces first-touch friction
> for new operators.

### Highlights so far

- **JSON Schema for `rivet.yaml`** — `schemas/rivet.schema.json` (and the
  stable `schemas/latest/` mirror) ships in-tree so editors with the YAML
  Language Server (VS Code, Neovim, Helix) autocomplete fields, flag
  typos, and surface required keys.  Reference it from a config via:

      # yaml-language-server: $schema=https://raw.githubusercontent.com/panchenkoai/rivet/main/schemas/latest/rivet.schema.json

- **`rivet schema config`** — emits the JSON Schema for the running
  binary's Config types to stdout.  Pipe to a file or check it in to
  pin a per-version schema in your own repo.

### Changes

- **`feat(config)`** — `#[derive(JsonSchema)]` propagated across the
  full `Config` type tree (`SourceConfig`, `ExportConfig`,
  `DestinationConfig`, `TuningConfig`, `TlsConfig`, every nested enum).
  The schema embeds the binary's `CARGO_PKG_VERSION` in its `title` so
  drift is detectable by inspection.
- **`feat(cli)`** — new `rivet schema config` subcommand.  Output
  format: pretty-printed JSON Schema (draft 2020-12), trailing newline.
- **`docs(examples)`** — `examples/pg_full_local.yaml` now carries a
  `# yaml-language-server: $schema=…` header so editor validation is
  on by default for any operator who runs that example.
- **`test`** — `tests/schema_drift.rs` pins the in-tree schema artifact
  to the runtime output; CI fails when a Config change forgets to
  regenerate the schema.  Three guard checks: byte-equality vs the
  generated schema, byte-equality between primary and `latest/`
  mirrors, and `CARGO_PKG_VERSION` presence in the title.
- **`feat(config)`** — strict-mode YAML parsing (P1.2).  Eleven
  Config-tree structs now carry `#[serde(deny_unknown_fields)]`:
  `Config`, `SourceConfig`, `TlsConfig`, `ExportConfig`,
  `DestinationConfig`, `TuningConfig`, `QualityConfig`, `MetaColumns`,
  `ParquetConfig`, `NotificationsConfig`, `SlackConfig`.  Previously
  silent-drop typos (`acccess_key_env`, `database_name`, `profil`,
  `expoorts`) now fail fast at parse time.  The schema artifact
  reflects this: 11 new `"additionalProperties": false` declarations.
- **`feat(config)`** — did-you-mean suggestions on parse errors
  (P1.2).  New `crate::config::lints` module post-processes serde's
  `unknown field` error and appends a one-line `Did you mean \`X\`?`
  hint when the typo is lexically close to a real field name
  (Levenshtein ≤ longer/3 OR substring relation).  The
  `closest_match` heuristic prefers prefix/suffix matches (so
  `database_name` correctly suggests `database`) but stays
  conservative — no suggestion is shown when nothing is close enough.
- **`docs(examples)`** — new `examples/README.md` clarifies that the
  YAML files are CLI sample configs, not `cargo run --example`
  targets, lists each file's source/mode/destination at a glance,
  and points operators to `demo/` for turn-key Docker setups
  (roadmap P1.1; physical directory move deferred to preserve URLs
  already linked from blog posts and external docs).
- **`test`** — `tests/config_parse_errors.rs` pins the
  unknown-field + did-you-mean contract across every level operators
  can mistype (top-level, `source:`, `exports[]`, `destination:`,
  `tuning:`), plus the absence of a suggestion when nothing is
  close enough, plus the preservation of the existing dedicated
  misplaced-tuning hint.
- **`ci`** — bump `actions/checkout`, `actions/upload-artifact`, and
  `actions/download-artifact` from v4 → v5 for Node 24 compatibility
  (the Node 20 runtime is on the GitHub deprecation path).  No
  behavior change for the workflow shape itself.
- **`ci`** — `Swatinem/rust-cache@v2` now also caches the `fmt` job's
  toolchain extraction (with `cache-targets: false` since `cargo fmt`
  never touches `target/`).  Small win — one fewer cold-start cost
  on a PR push.
- **`ci(release)`** — Docker image now built on **native amd64 + arm64
  runners** instead of QEMU-emulated arm64.  The `docker-build`
  matrix pushes per-arch digests (`name=…,push-by-digest=true`); a
  follow-on `docker-manifest` job downloads both digests and stitches
  them into the final multi-arch tag via
  `docker buildx imagetools create`.  Expected arm64 build wall-time
  drops from ~25 min (QEMU) to ~6 min (native).  Pattern follows the
  upstream
  [`docker/build-push-action`](https://github.com/docker/build-push-action)
  "Distribute build across multiple runners" recipe.

## 0.7.2 (2026-05-22) — Cloud Landing Polish

> Focus: make cloud outputs historically verifiable and safer to operate.
> No new extraction modes, no new database sources — every change tightens
> the existing cloud-output contract.

### Highlights so far

- **`rivet validate --date / --run-id / --prefix`** — re-verify a prior run
  without re-running the export.  Lifts the implicit "today only" anchor
  that previously made `rivet validate` blind to yesterday's `{date}` prefix.
- **Shared placeholder resolver** (`crate::destination::placeholder`) — one
  module substitutes `{date}` / `{export}` / `{table}` / `{run_id}` for
  every command that resolves a destination prefix (`run`, `doctor`,
  `validate`, future `reconcile` / `repair`).  New `{run_id}` token; unknown
  `{token}`s are preserved verbatim so a typo fails loudly at open time.

### Changes

- **`feat(validate)`** — `rivet validate` accepts:
  - `--date YYYY-MM-DD`: anchor `{date}` substitution at a prior day.
  - `--run-id <RID>`: substitute `{run_id}` in destination templates.
    Composes with `--date`.
  - `--prefix <STRING>`: bypass placeholder resolution and verify exactly
    this prefix.  Rejected when scope spans multiple exports
    (`--prefix requires --export <name>`).
  - Resolved physical prefix is surfaced in both pretty and JSON output
    (`resolved_prefix`) so operators can confirm at a glance which bytes
    were checked.  Hard-failure error messages include it too.
- **`refactor(destination)`** — new `destination::placeholder` module with
  `PlaceholderContext::{for_today, for_date, with_run_id}` and
  `expand_destination(dest, &ctx)`.  Old `plan::build::expand_destination_templates`
  becomes a thin wrapper that delegates to the new module.
- **`test`** — `tests/validate_historical.rs` regression-tests the anchor
  scenario: "run happened yesterday, validate runs today, `--date` still
  hits the correct physical prefix".
- **`feat(redact)`** — credential redaction is now a defined invariant
  (P0.3).  New `crate::redact` module strips
  `scheme://user:password@host` userinfo from any string about to land
  in an operator-visible artifact.  Applied at the error → artifact
  boundary in `pipeline::job`, `pipeline::single`, `pipeline::repair_cmd`,
  the chunked sequential/parallel checkpoints, the top-level CLI
  `eprintln!` path, and validate's hard-failure messages.  Covers
  `summary.json` / `summary.md`, `.rivet_state.db` journal,
  Slack / webhook payloads, and CLI stderr.
- **`docs(security)`** — SECURITY.md "Redaction in errors and artifacts"
  rewritten: explicit list of redacted paths, known limitations
  (third-party driver output, in-memory secrets, shapes outside the
  URL userinfo pattern), and the test files that pin the contract.
- **`test`** — `tests/redaction_invariant.rs` proves the redactor is
  idempotent, doesn't damage non-URL prose, walks `anyhow::Context`
  chains, and that `summary.json` / `summary.md` written via the
  public run-report writer never carry the URL-embedded password.
- **`feat(destination/azure)`** — Azure SAS-token auth (P0.4).  New
  `sas_token_env` field on the destination config alongside the
  existing `account_key_env`.  Mutually exclusive with `account_key_env`
  — both being set is refused with an actionable error.  Leading `?` on
  the operator-supplied token is trimmed transparently so either the
  full `?sv=…&sig=…` query string or the raw token body works.  The
  token value receives the same `Zeroizing<String>` SecOps treatment
  as `account_key_env`.

  Example:

  ```yaml
  destination:
    type: azure
    bucket: my-container
    account_name: mystorageacct
    sas_token_env: AZURE_STORAGE_SAS_TOKEN
  ```
- **`docs(cloud-destinations)`** — new `docs/cloud-destinations.md`
  consolidates the local / S3 / GCS / Azure auth-and-output contract
  in one place: shared output contract (`manifest.json` + `_SUCCESS`),
  per-backend auth matrix (key/SAS/anonymous for Azure;
  env/profile/session-token for S3; ADC/service-account for GCS),
  resume / validate / quarantine behavior, and known limitations.

## 0.7.1 (2026-05-21)

### Highlights

- **Azure Blob Storage destination** (new) — third cloud target after S3 / GCS, opendal-backed, full M1–M9 trust-contract parity (manifest + `_SUCCESS` + resume + quarantine).  Verified end-to-end against a real Azure account (`belgiumcentral`).
- **AWS S3 STS / SSO / IAM Identity Center / AssumeRole / MFA** support via `session_token_env`.  Verified against a real S3 bucket.
- **Cross-cloud bug fix**: `rivet validate` and `rivet doctor` now substitute `{date}` / `{export}` / `{table}` placeholders in `destination.prefix` (previously only `rivet run` did, so validate/doctor mis-read prefixes with templates).
- **Cohesion pass** on `DestinationConfig`: `#[derive(Default)]` + `..Default::default()` in test fixtures.  Adding a new optional field now touches ~5 helper functions, not ~28 init sites.

### Azure Blob Storage

A new `type: azure` destination, behaviourally on par with S3 and GCS:

```yaml
destination:
  type: azure
  bucket: my-container          # Azure container name (rivet reuses the `bucket` field across S3/GCS/Azure)
  account_name: mystorageacct    # the `<acct>` in `<acct>.blob.core.windows.net`
  account_key_env: RIVET_AZURE_KEY
```

- **`feat(destination/azure)`** — new `AzureDestination` (write / list / read / head / move) on top of `opendal::services::Azblob`.  Same `RetryLayer` and `FinalizeOnClose` capability profile as GCS/S3.  Server-side copy + delete fallback for `r#move` (opendal 0.55 returns Unsupported on `rename` for Azure Blob — same as S3/GCS).
- **`feat(config)`** — new `account_name` (public string) and `account_key_env` (env-var name) fields on `DestinationConfig`.  Key is wrapped in `Zeroizing<String>` on read — same SecOps treatment as `access_key_env`.
- **`feat(destination/azure)`** — endpoint is auto-derived from `account_name` (`https://<account_name>.blob.core.windows.net`); explicit `endpoint:` still wins (needed for Azurite, sovereign clouds, custom DNS).
- **`feat(config)`** — `allow_anonymous: true` for [Azurite](https://learn.microsoft.com/azure/storage/common/storage-use-azurite) emulator and public read-only containers.  Refuses to combine with explicit `account_name` / `account_key_env`.
- **`feat(pipeline/finalize)`** — manifest's `destination.uri` field renders as `az://<container>/<prefix>` (HDFS / azcopy convention).
- **`feat(preflight/doctor)`** — Azure-aware label (`Azure(<container>)`) and error category (`container not found`).
- **`docs(cloud-auth.md)`** — new Azure section: Path A (account_key) + Path B (Azurite) + troubleshooting + use-case recommendations.  Reserved 0.7.2 surface documented: SAS token, service principal, managed identity, connection string — all additive, no breaking changes.

Not in 0.7.1 (planned for 0.7.2, additive):
- SAS token (`sas_token_env`)
- Service principal (`tenant_id` / `client_id` / `client_secret_env`)
- Managed identity (when rivet runs inside Azure VM / AKS / Functions)
- Connection string (`connection_string_env`)

### `--validate` and `doctor` now expand placeholders

Found while live-testing Azure on 2026-05-21: `rivet validate` against a
config with `prefix: "runs/{date}/{export}/"` returned `status: legacy_run`
because the verifier looked at the literal template, not the substituted
`runs/2026-05-21/orders_azure_smoke/` path where data actually lives.
`doctor` exhibited the same symptom by writing a probe at the literal
`runs/{date}/{export}/.rivet_doctor_probe`.

- **`fix(validate)`** — `run_validate_command` now applies `{date}`/`{export}`/`{table}` substitution via `plan::build::expand_destination_templates` before constructing the destination.  Same expansion `rivet run` already used.
- **`fix(doctor)`** — same substitution applied at the `check_destination_auth` probe site so doctor no longer leaves literal-template stub objects in cloud buckets.
- This is **cross-cloud** — the bug affected S3 / GCS / Azure equally.  No engine-specific code touched.
- The substitution uses **today's UTC date**.  If validate is invoked the day after a run, the operator should inline the absolute prefix in config; a planned `--run-id` / `--date` flag (0.7.2) will allow re-targeting historical runs.

### Cohesion pass on `DestinationConfig`

- **`refactor(config)`** — `#[derive(Default)]` on `DestinationType` (Local) and `DestinationConfig`.
- **`refactor(destination/s3)`** — extracted `read_credential_env(env_name, label) -> Result<Zeroizing<String>>` helper, used in all three credential paths (access key, secret key, session token).  Trimmed the 13-line inline IMDS warning down to a 4-line pointer at `docs/cloud-auth.md`.
- **`refactor(tests)`** — all 28 literal `DestinationConfig { ... }` init sites across `pipeline/*`, `plan/*`, `destination/*`, `preflight/*`, and integration tests converted to `..Default::default()`.  Net **−227 lines**.

### AWS S3 — STS/SSO/AssumeRole/MFA support + auth-flow docs

Found while live-testing 0.7.0 against a real S3 bucket (`s3://rivet-data-test/`,
`eu-north-1`): the `aws_profile:` config path uses reqsign's default-chain
loader, which silently falls through to EC2 IMDS on developer laptops when
the named profile carries an AWS IAM Identity Center / "AWS Login" session
(short-lived creds in `~/.aws/login/cache/`, not in `~/.aws/credentials`).
IMDS is unreachable off-EC2 → ~3 minutes of retries → confusing hang.

- **`feat(config)`** — new `session_token_env` field on `DestinationConfig`.
  Pair with `access_key_env` + `secret_key_env` to authenticate as a
  short-lived STS session (any access key starting with `ASIA…`):
  AWS IAM Identity Center / SSO, `aws sts assume-role`, MFA-protected
  sessions, EKS IRSA, GitHub Actions OIDC, etc.

  ```yaml
  destination:
    type: s3
    bucket: my-bucket
    region: eu-north-1
    access_key_env: AWS_ACCESS_KEY_ID
    secret_key_env: AWS_SECRET_ACCESS_KEY
    session_token_env: AWS_SESSION_TOKEN
  ```

  Bridge from AWS CLI v2 (any auth flow):
  ```bash
  eval "$(aws configure export-credentials --profile default --format env)"
  ```

- **`docs(cloud-auth.md)`** — new auth-flow matrix covering all six
  S3/GCS paths (static IAM key, STS/SSO temporary creds, `aws_profile`
  static, ADC for GCS, service-account JSON, anonymous/emulator) plus
  a troubleshooting table for the most common operator-confusing errors
  (IMDS timeout, `InvalidAccessKeyId`, region mismatch, ADC expired).

- **`docs(s3.rs)`** — added a warning at the `aws_profile` code site
  pointing at `docs/cloud-auth.md` when the operator sees an IMDS
  timeout, and clarifying the chain's failure mode.

## 0.7.0 (2026-05-21)

### Cloud manifest contract — write, verify, resume, quarantine

A trust-contract release.  Every export now leaves behind an inspectable
on-disk run report, **and** every cloud-or-local-file destination gains a
public JSON manifest + `_SUCCESS` marker that downstream consumers
(Airflow sensors, CI gating, custom verifiers) can read directly.
`--validate` and `--resume` now consult the manifest to certify the
dataset and to reconcile prior committed parts before re-running work.

ADR-0012 ("Cloud manifest contract") and ADR-0013 ("Trust flag contract")
are the wire-format and operator-facing CLI contracts respectively.
Both lock the surface so future releases can extend semantics without
breaking existing automation.

#### Per-run reports

- **`feat(report)`** — every run writes two files under
  `.rivet/runs/<run_id>/` (next to `.rivet_state.db`):
  - `summary.json` — machine-readable run report with a stable JSON
    schema (`run_id`, `status`, timing, plan, throughput counters,
    validation / reconciliation verdicts, error message, resume hint,
    manifest verification verdict).
  - `summary.md` — operator-friendly Markdown for pull requests, support
    tickets, and incident reviews.
  - Failures to write are non-fatal (ADR-0001 §I7): the pipeline keeps
    its exit code and the resume hint is still surfaced to stderr even
    when disk-full prevents the report from landing.
- **`feat(cli)`** — the stderr run-summary block is followed by a
  `report:` line pointing at the on-disk Markdown, and (on a failed run
  with at least one committed file) a `resume:` line containing a
  copy-pasteable `rivet run --config <path> --resume` command.

#### Cloud manifest + `_SUCCESS` (ADR-0012)

- **`feat(manifest)`** — every export to a non-streaming destination
  writes:
  - `<dest>/manifest.json` — versioned JSON with `run_id`, `export_name`,
    `started_at`/`finished_at`, `status`, `source.{engine,schema,table}`,
    `destination.{kind,uri}`, `format`, `compression`, `schema_fingerprint`,
    `row_count`, `part_count`, and a `parts[]` array (`part_id`, `path`,
    `rows`, `size_bytes`, `content_fingerprint`, `status`).
  - `<dest>/_SUCCESS` — single-line `xxh3:<16-hex>` body whose value is
    the xxh3 of the just-written `manifest.json` bytes.  An orchestrator
    can poll `_SUCCESS` (cheap GET) to detect manifest changes between
    runs (ADR-0012 §M2).
- **M1/M2 ordering**: parts before manifest; manifest before `_SUCCESS`.
  Both writes use the destination's atomic-PUT path (S3 / GCS) or
  `fs::copy` (local).  `_SUCCESS` is written iff `status: success`.
- **M3 fingerprints**: schema fingerprint (`xxh3` over sorted
  `[{name, type}]`) and per-part content fingerprint (`xxh3` over the
  written bytes) — both `xxh3:<16-hex>` shape, prefix reserved so future
  sha256/blake3 hashers can coexist without a schema break.
- **M4 atomicity**: a given `run_id` produces exactly one manifest;
  resumed runs that complete additional parts write a fresh manifest
  atomically (server-side replace on cloud, `rename` on local) — never
  amended in place.

#### Manifest-aware `--validate` (ADR-0012 §M5/M6, ADR-0013)

- **`feat(validate)`** — `rivet run --validate` now extends the existing
  per-file row-count check with manifest-aware verification:
  - Reads `manifest.json` from the destination.
  - For each committed part: confirms the object exists at the recorded
    `size_bytes`.
  - Verifies `_SUCCESS` body matches `xxh3(manifest.json bytes)`.
  - Surfaces self-consistency violations (declared `row_count` vs
    actual sum, duplicate `part_id`, unsupported `manifest_version`).
  - Lists the prefix and flags untracked surplus objects.
- **M6 legacy fallback**: when no manifest is present at the prefix
  (pre-0.7.0 export), the report carries `legacy_run: true` so an
  operator sees the reduced assurance explicitly — silent fallback is
  forbidden.
- **`feat(rivet validate)`** — new standalone subcommand:
  `rivet validate [--config path] [--export name] [--format pretty|json]`
  re-runs the same M5/M6 checks against an existing destination
  without performing an extraction.  Useful for between-run polling
  (Airflow sensors, CI gating, triage on a suspected-broken dataset).
  Exit 0 when every export passed (or when only legacy_run labels were
  emitted); exit non-zero on any explicit M5 failure.  Failure variants
  in the JSON report carry a `kind` discriminator for stable consumer
  parsing.

#### Manifest-aware `--reconcile`

- **`fix(reconcile)`** — `--reconcile` now compares the source's
  `SELECT COUNT(*)` against the manifest's *cumulative* row total
  (sum of committed parts), not just this run's writes.  Before this
  fix, a resume run that re-exported only a single chunk would falsely
  report MISMATCH because `total_rows` reflected just the resumed
  chunk's rows.  Now: cumulative-vs-source is the correct invariant.

#### Manifest-aware `--resume` (ADR-0012 §M8/M9)

- **`feat(--resume)`** — chunked-checkpoint resume now reconciles state
  with destination: at resume start, read `manifest.json` + listing,
  apply ADR-0012 M8's decision matrix per part:
  - `Skip` (manifest part exists at recorded size) → state row stays
    `completed`, no re-export.
  - `Rewrite` (manifest part missing) → state row reset to `pending`
    so the worker re-exports it.
  - `Quarantine` (size or fingerprint drift) → state row reset, AND
    the divergent destination object is moved to
    `_quarantine/<run_id>/<original-name>` so the active prefix stays
    clean for the new write.
  - Untracked surplus objects (under prefix but not in manifest) are
    quarantined too, never deleted.
- **M9 quarantine** is best-effort per ADR (`Destination::r#move` —
  `fs::rename` on local, server-side rewrite + delete on S3/GCS).
  Failures are logged at WARN and never fatal — a clutter problem
  is never escalated to an extraction failure.
- **`feat(--force)`** — new safety override on `rivet run`.
  Required when `--resume`'s gate refuses to start (destination prefix
  already has `_SUCCESS` from a prior completed run).  Per ADR-0013
  this is the *one* `--force` flag, scoped per-gate; future gates
  reuse the same flag rather than adding `--force-overwrite`,
  `--force-resume`, etc.

#### CLI surface

- **`rivet run`** flags: `--validate`, `--reconcile`, `--resume`,
  `--force` — pinned by ADR-0013 acceptance criterion.  M5/M6/M8/M9
  land entirely under existing flags; no new trust noun on `run`.
- **`rivet validate`** is the only new top-level subcommand.  Standalone
  driver for the manifest-verify flow (ADR-0013 "Subcommand carveouts").
- An anchor test in `tests/trust_artifacts_integration.rs` §24 pins
  the exact flag set on `rivet run --help`; future PRs that add a
  trust-related flag will trip the test until ADR-0013 is amended.

#### Internal: layer hygiene + state schema v8

- The internal SQLite file ledger was renamed from `file_manifest` to
  `file_log` (schema migration v8) to free the `manifest` name for the
  0.7.0 public JSON contract.  Existing 0.6.0 state DBs migrate
  transparently.
- Layer assignments updated in ADR-0003: a new "Trust contract types"
  category covers `manifest.rs`, `pipeline::resume_decisions`, and
  `destination::ObjectMeta` (pure data + pure functions, no L1-L4
  classification).
- `pipeline::finalize` extracted from `pipeline::job` so the four
  end-of-run hooks (manifest write, validate-against-destination, run
  report, notification) sit in one focused module.  ADR-0001 §I8
  (Finalize Order: Manifest → Verification → Report) pins the call
  order so future refactors can't silently re-order observability
  artifacts.
- `pipeline::for_tests` module — public CLI surface vs test-only window
  cleanly separated.  Tests reach internal items via
  `rivet::pipeline::for_tests::*`; the public `rivet::pipeline::*` API
  shrank to just the CLI command drivers + `RunSummary`.
- `RunSummary::stub_for_testing` + chainable setters — one canonical
  builder shared by 7+ test sites.  Adding a field to `RunSummary` now
  costs one default-value entry rather than a 9-place edit.

## 0.6.1 (folded into 0.7.0)

The trust-polish work originally scoped for 0.6.1 (per-run reports,
schema-evidence storage, resume-command hints) ships as part of 0.7.0
above.  Releasing 0.6.1 separately would have left the report
unaware of the manifest, which is most of its operator value.

#### New artifacts

- **`feat(report)`** — every run now writes two files under
  `.rivet/runs/<run_id>/` (placed next to `.rivet_state.db`):
  - `summary.json` — machine-readable run report with a stable JSON schema
    (`run_id`, `status`, timing, plan, throughput counters, validation /
    reconciliation verdicts, error message, resume hint).
  - `summary.md` — operator-friendly Markdown for pull requests, support
    tickets, and incident reviews.
  - Source: `src/pipeline/report.rs`. Failures to write are non-fatal: the
    pipeline keeps its exit code and the resume hint is still surfaced to
    stderr even when disk-full prevents the report from landing.
- **`feat(cli)`** — the stderr run-summary block is now followed by a
  `report:` line pointing at the on-disk Markdown, and (when the run failed
  after committing at least one file) a `resume:` line containing a
  copy-pasteable `rivet run --config <path> --resume` command.

#### Internal: state schema v8 — `file_manifest` → `file_log`

The internal SQLite ledger of files written by an export has been renamed
from `file_manifest` to `file_log`. The name **`manifest`** is reclaimed for
the 0.7.0 cloud-output JSON contract (a separate, public artifact); the
internal log retains the same shape and is migrated automatically on first
open via schema migration v8 (`ALTER TABLE … RENAME TO …`, plus a rename of
the supporting index).

Existing 0.6.0 state DBs are upgraded transparently; no operator action is
required. The Rust module is now `src/state/file_log.rs`; the `FileRecord`
re-export at `rivet::state::FileRecord` is unchanged.

## 0.6.0 (2026-05-19)

### Configuration ergonomics, MySQL parity, pooler-awareness, and a published cross-tool benchmark

A user-facing release. Seven new features (the `table:` config shortcut,
auto-resolved chunk columns from primary keys, memory-budgeted chunking on
both engines, `work_mem`-aware `FETCH` capping on Postgres, a `MysqlProxyKind`
classifier for ProxySQL / MaxScale, and a batch-memory-aware MySQL row
buffer); a packaging change — the MCP server is now shipped as a separate
binary, `rivet-mcp`; and a published cross-tool benchmark harness with a
steelman re-run that gives every competitor its best plausible config.

#### Breaking / packaging

- **`rivet-mcp` is now a separate binary.** Previously available as
  `rivet mcp <…>` subcommands, the MCP (Model Context Protocol) server is
  now its own crate binary under `src/bin/rivet-mcp.rs`. Homebrew, Docker,
  GitHub Release tarballs, and `cargo install rivet-cli` all install both
  `rivet` and `rivet-mcp` from 0.6.0 onwards. Claude Desktop / Claude Code
  configs that previously invoked `rivet mcp` should be updated to call
  `rivet-mcp --stdio` directly. The crate name remains `rivet-cli` on
  crates.io.

#### New features

- **`feat(config)`** — `table:` shortcut + `source.environment`. An export
  can now be expressed as `table: orders` instead of writing a full
  `query: "SELECT ... FROM orders"` block; Rivet derives the column list
  from the catalog and resolves the schema automatically.
  `source.environment` lets a single config carry per-environment defaults
  without YAML anchors.
- **`feat(chunked)`** — `chunk_column` is auto-resolved from the primary
  key on the `table:` shortcut. No more manually copying the PK name into
  the YAML.
- **`feat(chunked)`** — `chunk_size_memory_mb` (memory-budgeted chunk
  sizing) + a small-table escape path that runs sub-threshold tables in a
  single chunk instead of forcing the planner to emit a one-row range.
- **`feat(source)`** — `work_mem`-aware `FETCH` cap on the Postgres server
  side cursor. The longest single SQL statement Rivet issues on a 2 M-row
  wide table is now **0.19s** (`FETCH 142 FROM _rive`) instead of the
  multi-second hold that `FETCH FORWARD 10000` produced under tight
  `work_mem`. Run summary now includes `pg_temp_bytes` so an operator can
  see how much spill the export caused.
- **`feat(mysql)`** — full chunking parity with Postgres: auto-resolved
  `chunk_column` from the PK + `chunk_size_memory_mb` derived from
  `information_schema.TABLES.AVG_ROW_LENGTH` (with a `/3` correction
  above 8 KB to compensate InnoDB's BLOB inflation).
- **`feat(mysql)`** — batch-memory-aware `row_buf` cap. RSS on the wide
  MySQL `content_items` fixture no longer scales with chunk size: peak RSS
  stays at **280 MB** regardless of `chunk_size_memory_mb` setting.
- **`feat(mysql)`** — `MysqlProxyKind` 4-signal classifier identifies
  ProxySQL, MaxScale, and generic multiplexers at connect time and emits
  the pool-safety warning before the export starts (mirrors the existing
  Postgres pgBouncer / Odyssey PID-flip probe). ProxySQL is now wired into
  the nightly live test job.

#### Fixes

- **`fix(source)`** — use the requested `FETCH N` size for the cursor
  exhaustion check on Postgres. Previously the code compared returned-row
  count against the hard-coded default, so adaptive batch sizing could
  declare the cursor exhausted one batch early on tables whose row width
  triggered an early `work_mem` cap.
- **`fix(lib)`** — drop the blanket `#[allow(dead_code)]` on the
  `preflight` module by exposing it as `pub mod`. Eliminates 30+ legitimate
  dead-code warnings that the blanket allow was hiding.
- **`fix(clippy)`** — struct-init shorthand for `TuningConfig` across
  live tests (no behavior change).

#### Refactors

- **`refactor(mcp)`** — extract the MCP server into the `rivet-mcp` binary
  (see "Breaking / packaging" above).
- **`refactor(cli)`** — split the ~1000-line `src/cli/mod.rs` into
  `args.rs` / `validate.rs` / `params.rs` / `dispatch.rs` so each file owns
  a single concern.
- **`refactor(tuning)`** — split the 678-line `src/tuning.rs` into
  `tuning/{profile,memory,adaptive}.rs`. `next_adaptive_batch_size` from
  0.5.3 stays a pure function, now in `adaptive.rs`.
- **`refactor(chunked)`** — split the 661-line `pipeline/chunked/mod.rs`
  into sibling `sequential_checkpoint.rs` + `parallel_checkpoint.rs`,
  with chunk math extracted to `math.rs`. Cuts the largest pipeline file
  by ~75%.
- **`refactor(source)`** — extract Arrow-conversion machinery into
  `source/postgres/arrow_convert.rs` and `source/mysql/arrow_convert.rs`,
  leaving the `mod.rs` files focused on transport / cursor / chunking.
- **`refactor(chunked)`** — drop the subquery wrap on min/max/COUNT
  boundary queries for the `table:` shortcut. Eliminates a planner
  pessimization on tables with a partial index on the chunk column.
- **`refactor(mysql)`** — `AVG_ROW_LENGTH / 3` correction above 8 KB to
  compensate InnoDB BLOB inflation. Wide-MySQL `chunk_size_memory_mb`
  derivations are now within ~10% of measured per-row width.

#### Tests / CI

- **MySQL symmetry suite** — seven new live test files mirror the
  Postgres coverage: `live_mysql_chunked_recovery`,
  `live_mysql_crash_recovery`, `live_mysql_reconcile_repair`,
  `live_mysql_resume`, `live_mysql_retry_and_faults`,
  `live_mysql_schema_drift`, `live_mysql_chunked`. The MySQL twin of
  `live_oltp_load` validates retry / streaming under concurrent INSERTs.
- **`test(chunked)`** — parallel checkpoint recovery (cases C3, C4) +
  panic hooks in the parallel worker so a `panic!()` inside `BatchSink`
  no longer leaks a thread, the run aborts cleanly, and the checkpoint
  state machine is in a resumable state.
- **`ci`** — ProxySQL added to `docker-compose.yaml` (`pool` profile) and
  wired into `.github/workflows/nightly-live.yml` alongside the existing
  pgBouncer coverage.

#### Benchmarks

- **`bench`** — first published cross-tool benchmark harness in
  `docs/bench/`. Compares Rivet against `sling`, `dlt`, `duckdb`
  (`postgres_scanner` / `mysql_scanner`), `clickhouse-local`, and
  `odbc2parquet` 11.0.0 on a 22-table Postgres fixture (incl. a 2M-row ×
  20-wide-column `content_items`) and a 17-table MySQL fixture. Reports
  longest single SQL, peak RSS, wall, failure count, DB-side
  counter deltas (`pg_stat_database`, `Innodb_rows_read`, `processlist`).
  Rivet: PG 0.19s / 443 MB peak, MySQL 9s / 280 MB peak, 0 / 22 + 0 / 17
  table failures.
- **`bench(steelman)`** — second report that re-runs every competitor at
  its best plausible configuration (e.g. `odbc2parquet --batch-size-memory
  256MiB --sequential-fetching`, narrow-table `--column-length-limit`).
  On narrow tables the gap closes substantially; on wide `content_items`
  Rivet's edge survives (~58× peak RSS, ~700× longest single query).
- **`bench(odbc2parquet)`** — numbers refreshed against v11.0.0 (was
  v6.0.7). Wall improved ~15% on the full suite; architectural shape
  unchanged.

#### Docs

- **Trust contracts surface** — `docs/semantics.md § Crash semantics` +
  `§ Known non-guarantees`, `docs/reliability-matrix.md` (PR CI / nightly
  / manual breakdown), `docs/reference/compatibility.md` (exact PG 12–16,
  MySQL 5.7 / 8.0 versions exercised), `SECURITY.md § Sensitive local
  artifacts`, all linked from the README "Trust contracts" table.
- **Onboarding funnel consolidation** — one canonical document per stage:
  `getting-started.md` (first run), `docs/concepts.md` (glossary),
  `docs/pilot/README.md` (operator runbook). Removed parallel
  `pilot/quickstart-postgres.md` + `pilot/quickstart-mysql.md` whose
  content was duplicated from `getting-started.md`.
- **Architecture refresh** — `docs/architecture.md` updated for the
  `tuning/` and `chunked/` splits and the new `rivet-mcp` binary.
- **GIFs** — all 12 default scenarios (and the opt-in `pool-detect`)
  re-rendered against the 0.6.0 binary. New `coalesce-cursor.gif` shows
  `incremental_cursor_mode: coalesce` correctly tracking 30 late-arriving
  rows whose `updated_at` is `NULL`.
- **README** — claims now back-linked to measured numbers (the
  "Source pressure, measured" table is generated from
  `docs/bench/reports/REPORT_*.md`).

---

## 0.5.3 (2026-05-17)

### Architecture audit pass — fault-tolerance, observability, CI hardening

No new user-facing features. All changes are bug fixes, internal refactors,
new unit/CI coverage, and ADR-documented design decisions. The CLI surface
(flags, config schema, output formats) is unchanged.

#### Fixes

- **`fix(postgres)`** — RAII `PgTxnGuard` around the cursor txn. Closes G1
  from the DBA audit: a panic between `BEGIN` and `COMMIT` (e.g. inside a
  `BatchSink::on_batch`) used to leak the open transaction back into the
  pool. The guard's `Drop` now issues a best-effort `ROLLBACK` so the
  connection is returned clean even on unwind. Regression test
  `pg_panic_in_sink_releases_cursor_and_aborts_txn` exercises the panic
  path via `std::panic::catch_unwind`.
- **`fix(adaptive)`** — call `pg_stat_clear_snapshot()` before each
  `checkpoints_req` sample. PostgreSQL caches the stats snapshot at
  transaction start, so every adaptive sample inside the cursor txn was
  returning the frozen value from `BEGIN` time — making the feature blind
  to checkpoints that accumulated during the export. Adaptive batch sizing
  now actually reacts (verified end-to-end: a 200K-row content_items
  export under WAL pressure goes from `batches=40 min=5000 max=5000` to
  `batches=121 min=500 max=5000` with `adaptive: true`).
- **`fix(test)`** — `live_oltp_load.rs` had a long-standing precondition
  bug: `SELECT *` on a `NUMERIC(12,2)` column loses precision metadata in
  the subquery wrap. Tests now declare an explicit `amount` decimal
  override; the property under test (retry/streaming under concurrent
  inserts) is unrelated to NUMERIC inference.

#### Refactors

- **`refactor(retry)`** — `classify_error` now returns the typed
  `RetryClass { Permanent | Transient { needs_reconnect, extra_delay_ms } }`
  instead of a `(bool, bool, u64)` tuple. Positional destructuring made
  the two booleans easy to confuse; named accessors (`is_transient`,
  `needs_reconnect`, `extra_delay_ms`) are now used at every call site.
- **`refactor(source)`** — `Source::export` packs its 5 read-only
  parameters into a named `ExportRequest` struct. Call sites read like
  `ExportRequest { query, incremental, cursor, tuning, column_overrides }`
  instead of relying on positional order.
- **`refactor(journal)`** — `RunJournal`, `RunEvent`, `JournalEntry`, and
  `PlanSnapshot` move out of `pipeline::journal` to a new top-level
  `crate::journal`. This eliminates a layering inversion where
  `state::journal_store` was importing from `pipeline::*` (state →
  pipeline is the wrong direction). The `From<&ResolvedRunPlan>` impl
  moves to `pipeline/summary.rs` beside its sole caller.
- **`refactor(adaptive)`** — `next_adaptive_batch_size` extracted into a
  pure function in `tuning.rs` and shared between `PostgresSource` and
  `MysqlSource`. The shrink/grow decision is now unit-testable without a
  live database (6 unit tests covering floor, ceiling, oscillation
  convergence). `ADAPTIVE_SAMPLE_INTERVAL` and `ADAPTIVE_MIN_BATCH`
  promoted to public constants in `tuning`.
- **`refactor(sink)`** — `pipeline/sink.rs` converted to `pipeline/sink/`
  with `extract_last_cursor_value` and its 11 Arrow-type tests moved into
  `pipeline/sink/cursor.rs`. `sink/mod.rs` drops from 1525 → 1295 LOC.

#### Performance

- **`perf(chunked)`** — replace the busy-wait worker semaphore in
  `pipeline/chunked/exec.rs` (atomic + 50ms sleep loop) with a
  `Mutex<usize> + Condvar`-backed `resource::Semaphore`. Blocked
  acquirers now park in the kernel until a worker calls `release()`,
  instead of polling 20×/sec per blocked thread.

#### Tests

- **22 new unit tests** covering the previously-zero-coverage checkpoint
  state machine (`ensure_chunk_checkpoint_plan` 5-transition matrix +
  `record_chunked_commit` boundary advancement), the duplicate-write
  guard in `run_with_reconnect` (`decide_export_retry` 6-case matrix),
  the chunked quality gate (`run_chunked_quality_gate` 7 cases),
  adaptive batch sizing math, and `mcp::ascii_table` formatter.
- Coverage delta on critical pipeline files:
  - `pipeline/chunked/mod.rs`: 0% → 37.26% line coverage
  - `pipeline/single.rs`: 41% → 48.53%
  - `pipeline/job.rs`: 21.80% → 56.83%
  - Total: 66.78% → 69.73%

#### CI / Operational

- **`ci`** — live tests now run on every PR. Swap the upstream-yanked
  `bitnami/pgbouncer:latest` for `edoburu/pgbouncer:latest` in
  `docker-compose.yaml`, bring up pgBouncer in the per-PR `e2e` job, and
  filter the heavy 50K+-row `content_export` tests out of e2e (they ran
  for minutes and required a separate fixture). The full live suite
  including `content_load` runs nightly via the new
  `.github/workflows/nightly-live.yml` workflow (03:30 UTC +
  `workflow_dispatch`). 151 live tests now gate every merge to `main`.

#### Docs

- **ADR-0010** — "Two parallel execution engines": documents the
  in-process `thread::scope` engine (chunked-single-table) vs the
  subprocess engine (`parallel_children`) as a deliberate split, with
  the conditions that would trigger unification.
- **ADR-0011** — "`Source: Send` not `Sync`": records that the
  `Mutex<Client>` prototype produced a measured 1.7× slowdown on a
  4-thread chunked export, so per-worker connections remain the right
  shape for blocking SQL drivers.

---

## 0.5.2 (2026-05-15)

### Wave 2 live E2E test suite — full CLI flag coverage with behavioral assertions

56 live integration tests across 5 new test files. Every CLI flag now has at least
one end-to-end test that verifies observable behavior, not just exit code.

#### New test files

- **`tests/live_init.rs`** (I1–I5) — schema-wide discovery, single-table init,
  `--out` flag, MySQL init, unreachable-URL error message.
- **`tests/live_init_extended.rs`** (IE1–IE5) — `--source-env`, `--source-file`,
  `--schema`, `--discover` JSON artifact, unset env var error.
- **`tests/live_plan_apply.rs`** (PA-L1–PA-L8) — plan+apply round-trips (full +
  chunked), credential redaction, staleness gate, `--force`, missing plan file,
  `--param` substitution with DB row-count verification.
- **`tests/live_reconcile_repair.rs`** (RR1–RR6 + RR4b) — reconcile pretty/JSON/file
  output, repair dry-run, `--execute`, `--format json`, and `--report` flag
  exercising the precomputed reconcile JSON path.
- **`tests/live_cli_flags.rs`** (31 tests) — `rivet run`, `rivet check`,
  `rivet doctor`, `rivet state`, `rivet metrics`, `rivet journal`, `rivet completions`.

#### Assertion hardening (previously "conscious compromise")

All 8 previously weak behavioral assertions replaced with concrete checks:

| Test | Before | After |
|---|---|---|
| `run_reconcile_flag_exits_zero_when_counts_match` | exit 0 only | `total_rows==25` in JSON + `"MATCH"` in stderr |
| `check_json_flag_outputs_type_report_as_json` | parse first `{` line | parse full `ExportTypeReport`; verify export name, column names, zero violations |
| `check_param_flag_substitutes_in_query` | exit 0 only | `--json` verifies column discovery + zero violations |
| `check_type_report_shows_column_table` | `contains("id") \|\| contains("name")` | `contains("int8")` AND `contains("exact")` |
| `state_chunks_shows_checkpoint_table` | output text only | DB query: `COUNT(chunk_task WHERE status='completed') == 2` |
| `metrics_last_flag_limits_output` | fragile `!starts_with("EXPORT")` filter | run_id–based: newer present, older absent |
| `journal_shows_run_summary` | `"success" \|\| table.name()` | two `&&` assertions: both required |
| `check_mysql_basic_exits_zero` | `\|\| contains("pass")` matched "password" | removed; asserts `contains(table.name())` only |

#### Source fixes uncovered during test authoring

- `src/init/postgres.rs`: `::regclass` cast → `to_regclass()` for graceful
  table-disappear handling during schema-wide discovery.
- `src/init/mod.rs`: `introspect_all` skips "not found or has no columns" errors
  gracefully instead of aborting the entire init.

---

## 0.5.1 (2026-05-15)

### Stabilization: correctness tests, benchmark evidence, best-practice docs

This release closes the v0.5.x stabilization roadmap. No new features; all
changes are tests, documentation, and benchmark infrastructure.

#### Tests added

- **`tests/gremlin.rs`** (G1–G5) — live fault tests covering `row_count_min`
  on empty tables, exhausted incremental cursors, `unique_max_entries` cap
  warning, `auto_shrink` + quality gate correctness, and crash-before-quality-check
  recovery.
- **`tests/live_chunked_recovery.rs`** (C1–C2) — chunked pipeline crash+resume
  matrix. C1: crash after `complete_chunk_task` → resume skips completed chunk,
  no duplicates. C2: crash after file written but before commit → chunk 0 stuck
  in `running` → resume resets and re-runs it (at-least-once delivery documented).
- **Chunk-level fault injection** (`src/test_hook.rs`, `src/pipeline/chunked/mod.rs`)
  — new `maybe_panic_at_chunk("after_chunk_file", N)` and
  `maybe_panic_at_chunk("after_chunk_complete", N)` hooks, matching
  `RIVET_TEST_PANIC_AT=after_chunk_file:0` etc.

#### Benchmark evidence

Full Phase 2 benchmark suite run against live Postgres. Report:
[docs/benchmark_report_v0.5.x.md](docs/benchmark_report_v0.5.x.md).

Key results (measured, not estimated):

| Claim | Result |
|---|---|
| `balanced` vs `none`: same wall time, 2.6× smaller output | ✓ confirmed |
| `compact` adds no compression improvement over `balanced` on numeric data | ✓ confirmed |
| Smaller row group targets cut RSS with zero wall-time cost | ✓ confirmed |
| Memory policy cap: zero overhead when cap doesn't trigger | ✓ confirmed |
| `auto_shrink` on wide real-world table: 5.7× RSS reduction (878 → 154 MB) | ✓ confirmed |
| xxHash3-64 uniqueness tracking: < 1 MB overhead on 200K-row table | ✓ confirmed |

#### Benchmark infrastructure fixes

- Bench configs used `${VAR:-default}` bash syntax unsupported by Rivet's env
  interpolation; replaced with plain `${VAR}`.
- Integer fields (`target_row_group_mb`, `max_batch_memory_mb`) were quoted in
  YAML, causing `invalid type: string` parse errors; removed quotes so values
  interpolate as YAML integers.
- `run_bench.sh`: added `--export` flag support; introduced `BENCH_RUN_OUT`
  per-scenario output dir so each run writes to a clean, isolated path;
  added output-dir cleanup before each scenario to prevent file accumulation.

#### Documentation

All v0.5.x best-practice guides are complete:

- [Resource-aware extraction](docs/best-practices/resource-aware-extraction.md)
- [Parquet tuning](docs/best-practices/parquet-tuning.md)
- [Compression profiles](docs/best-practices/compression-profiles.md)
- [Quality checks](docs/best-practices/quality-checks.md)
- [Low-memory runners](docs/best-practices/low-memory-runners.md) — numbers measured, not estimated
- [Recovery and resume](docs/best-practices/recovery-and-resume.md)
- [Benchmark methodology](docs/best-practices/benchmark-methodology.md)

README `Resource-aware extraction` section added. `rivet plan` memory estimate
documented as advisory heuristic in `docs/reference/cli.md`.

---

## 0.5.0 (2026-05-15)

### Parquet row group auto tuning

A new `parquet:` block on any Parquet export controls how many rows Rivet places in each row group. Row group size affects memory usage during write, compression ratio, and downstream read performance (predicate pushdown, column skipping).

```yaml
exports:
  - name: events
    format: parquet
    parquet:
      row_group_strategy: auto      # auto | fixed_rows | fixed_memory
      target_row_group_mb: 128
      max_row_group_mb: 256
```

The `auto` strategy estimates row width from Arrow schema column types and computes rows-per-group to fit within the target memory budget. Narrow tables (IDs, timestamps) get large groups; wide tables (TEXT/JSON) get smaller groups automatically — no manual tuning required.

| Strategy | Behavior |
|---|---|
| `auto` | Compute from schema + `target_row_group_mb` (default 128 MB) |
| `fixed_rows` | Use `row_group_rows` as a literal row count |
| `fixed_memory` | Same math as `auto`, explicit label in logs |

When `parquet:` is omitted, Rivet uses the library default (1,048,576 rows/group). `rivet plan` shows the selected strategy and target when the block is present.

### Compression profiles

A new `compression_profile` field replaces the need to manually choose a codec and level. Set it on any export and Rivet picks the right `(codec, level)` pair:

| Profile | Codec | Best for |
|---|---|---|
| `none` | uncompressed | Debug / scratch |
| `fast` | snappy | Backfills, low-CPU |
| `balanced` | zstd level 3 | Production default |
| `compact` | zstd level 9 | Storage/network-sensitive |

```yaml
exports:
  - name: events
    format: parquet
    compression_profile: balanced
```

`compression_profile` takes precedence over `compression` + `compression_level`. Existing configs are unaffected — those fields still work.

### Batch memory hard cap (`max_batch_memory_mb`)

A new tuning parameter adds a **batch-level** memory guard independent of the process-level `memory_threshold_mb`:

```yaml
tuning:
  max_batch_memory_mb: 128
  on_batch_memory_exceeded: warn   # warn (default) | fail | auto_shrink
```

Rivet measures the actual Arrow buffer footprint of each batch using `get_array_memory_size()`. When a batch exceeds the limit:

- **`warn`** — logs the actual size, the limit, and a suggested `batch_size`. Export continues.
- **`fail`** — returns an error immediately. Use in CI to block oversized batches.
- **`auto_shrink`** — splits the batch in half recursively until each sub-batch fits, then writes them individually. Transparent to the rest of the pipeline — row count and output are identical.

The warning includes an actionable suggestion:

```
batch memory 184 MB exceeds max_batch_memory_mb=128 MB (5000 rows). Consider lowering batch_size to ~3478.
```

### Resource plan output

`rivet plan` now shows a **Resources** section in pretty output with per-batch memory estimates:

```
  Resources:
    Batch size   :  10,000 rows
    Batch memory : ~2 MB (narrow) – ~95 MB (wide)
    RSS guard    : 4,096 MB
    Throttle     : 50 ms between batches
```

The narrow/wide bounds bracket the expected per-batch memory at ~200 B/row and ~10 KB/row respectively. A `⚠` advisory appears when the upper bound exceeds 128 MB/batch, suggesting `batch_size_memory_mb` or a lower `batch_size`. No database connection is required to compute the estimate — it is derived from tuning settings alone.

### Quality uniqueness: typed hashing and memory cap

`unique_columns` quality checks now use **typed xxHash3-64** instead of string formatting. Numeric and binary columns are hashed directly from raw bytes — no intermediate string allocation. CPU overhead for quality-enabled runs is ~2.6–2.8× lower on Int64 and Utf8 columns.

A new **`unique_max_entries`** field caps the number of distinct values tracked per column:

```yaml
quality:
  unique_columns: [id, email]
  unique_max_entries: 1000000
```

When the cap is reached, a `Warn` issue is emitted and tracking stops for that column. Without this field, tracking is still unbounded — the cap is opt-in. This prevents uncontrolled RAM growth on high-cardinality columns (UUIDs, event IDs, email addresses) on very large tables.

### `rivet init` scaffolds `parquet:` auto-tuning

`rivet init` now includes a `parquet:` block in the generated YAML for every chunked export and any full-mode export estimated at more than 100 k rows. The block is pre-filled with the right strategy and a schema-aware target:

- **Narrow tables** (fewer than 5 text/JSON/bytea columns) → `target_row_group_mb: 128`
- **Wide tables** (5 or more text/JSON/bytea columns) → `target_row_group_mb: 64`

```yaml
# generated for content_items (2M rows, body + raw_html + metadata jsonb + …)
  - name: content_items
    mode: chunked
    format: parquet
    parquet:
      row_group_strategy: auto
      target_row_group_mb: 64
```

No action needed for existing configs — the block is only added to newly generated scaffolds.

### Fix: `--resume` with no checkpoint exits non-zero

Previously, running `rivet run --resume` on a chunked export that had no in-progress checkpoint would log a warning and silently start a fresh run. This masked operator mistakes (wrong `--config`, post-`reset-chunks` double-resume). The command now exits non-zero with an actionable message:

```
error: export 'big_table': --resume but no in-progress chunk checkpoint;
       run without --resume first or `rivet state reset-chunks --config <cfg> --export big_table`
```

---

## 0.4.0 (2026-05-14)

PostgreSQL state backend, type safety layer, destination path templates, and a set of reliability fixes.

### PostgreSQL state backend

`StateStore` now supports PostgreSQL as an alternative to the default SQLite file. Set `RIVET_STATE_URL` to a PostgreSQL connection string to activate:

```bash
export RIVET_STATE_URL=postgresql://rivet:rivet@localhost:5433/rivet_state
rivet run --config rivet.yaml
```

All state tables — cursor, metrics, manifest, schema drift, shape drift, chunk checkpoints, progression, run journal, run aggregate — are created automatically on first connect via versioned `PG_MIGRATIONS`. The same schema version sequence (`v1`–`v7`) is enforced for both backends; the migration runner verifies the final version after each run and cleans up superseded version rows.

**Parallel chunk workers** open their own short-lived connections per `claim` / `complete` / `fail` operation so they do not contend on a shared connection.

**Security:** passwords are redacted from log and error messages (`postgresql://user:***@host/db`). A `WARN` is emitted when connecting to a non-localhost host without TLS, prompting the use of `sslmode=require`.

A dedicated `postgres-state` service is included in `docker-compose.yaml` (port 5433) for local development.

### Type safety layer (`rivet check --type-report`)

New flags on `rivet check` surface the full type pipeline for every column in a query:

- `--type-report` — prints a table: column name, source native type, Rivet type, Arrow type, and fidelity level.
- `--strict` — exits non-zero if any column mapping is `lossy` or `unsupported`.
- `--json` — emits the report as newline-delimited JSON (one object per export); pipe-friendly.
- `--target bigquery` — adds `Target type` / `Status` columns showing BigQuery mapping (`NUMERIC`, `BIGNUMERIC`, `TIMESTAMP`, `REPEATED …`) with `ok` / `warn` / `fail` and inline notes for edge cases.

**Type fidelity levels:**

| Level | Meaning |
|---|---|
| `exact` | Round-trips without loss |
| `compatible` | Structurally compatible; minor representation difference |
| `logical_string` | Serialised to STRING/text — no native Arrow type available |
| `lossy` | Precision or range reduction |
| `unsupported` | No mapping; column is skipped in Parquet output |

**Column type overrides (`columns:`)** — per-column override block in the export YAML pins a decimal type when the inferred type is wider than needed:

```yaml
exports:
  - name: orders
    columns:
      amount: decimal(15,4)
```

**Complex types — Postgres and MySQL:**

- **Enum** (`pg: enum`, `mysql: ENUM/SET`) — written as `Utf8`.
- **Interval** (`pg: INTERVAL`) — written as `Utf8` ISO 8601 string (`P1Y2M3D`, `PT0S`).
- **Arrays / lists** (`pg: _text`, `_int8`, etc.) — written as Arrow `List(inner_type)`; BigQuery `REPEATED <inner>`.
- **MySQL TIME/TIME2** — written as `Time64(Microsecond)`.

**Unsupported-column errors** now collect all unmappable columns before returning (previously failed on the first one).

### `rivet run --json`

Prints the run aggregate summary as JSON to stdout after the run completes. Useful for CI pipelines and scripted post-processing. Compatible with `--summary-output` (both can be used together).

```bash
rivet run --config rivet.yaml --json | jq '.total_rows'
```

### Destination path templates

`path` (local) and `prefix` (S3/GCS) fields now support placeholders substituted at plan-build time:

| Placeholder | Value |
|---|---|
| `{date}` | UTC date as `YYYY-MM-DD` |
| `{export}` | Export name from config |
| `{table}` | Alias for `{export}` |

```yaml
destination:
  type: s3
  bucket: my-data
  prefix: exports/{date}/{export}/
```

### `rivet state reset-chunks --stuck-checkpoints`

Clears chunk checkpoint rows for every export in the config that still has `chunk_run.status = 'in_progress'` — a single command to recover from a crash or SIGKILL that left multiple exports stuck. Alias: `--failed`. Exports whose chunk run completed normally are skipped. Names present in state but removed from the YAML are skipped with a printed note.

```bash
rivet state reset-chunks --config rivet.yaml --stuck-checkpoints
rivet run --config rivet.yaml --resume
```

### `rivet init` — unbounded DECIMAL scaffolding

Plain `numeric` / `decimal` columns without `(p,s)` in the DDL now scaffold as `decimal(38,18)` (runs without manual editing), with a `# REVIEW:` marker on each affected line, a `# NOTE:` in the file header, and a `rivet: note` on stderr when writing `-o <file>`. Previously only a commented-out TODO line was emitted.

### RunJournal persistence

`RunJournal` is now persisted to the state database at the end of every export run (state DB migration **v7**: `run_journal` table). `store_journal`, `load_journal`, and `recent_journals` are available for auditing and future `rivet journal` CLI commands.

### Postgres NUMERIC catalog hints

For simple single-table `SELECT … FROM rel` queries, `rivet` now looks up `NUMERIC(p,s)` precision and scale from `information_schema` at export time. This resolves decimal types automatically without requiring hand-written `columns:` overrides in the common case.

### Changed

- **`rivet run --resume`** — when `--resume` is specified but no in-progress chunk checkpoint exists (e.g. after `reset-chunks` already cleared it), the run now starts fresh with a warning instead of exiting with an error. The previous workflow `reset-chunks && rivet run --resume` now works correctly.
- **`rivet init` unbounded DECIMAL** — see above; `decimal(38,18)` + `# REVIEW:` replaces the old commented-out `# TODO` line.

### Fixed

- **`memory_threshold_mb` defaults** — `balanced` profile now defaults to 4096 MB and `safe` to 2048 MB (was 0 = disabled). Prevents unbounded RSS growth on wide-row tables without any config change.
- **Retry safety guard** — transient-error retry fails fast when `dest.write()` already succeeded in a previous attempt. Prevents silent duplicate-row writes on retry.
- **PG state backend — migrate_pg** — migration runner now verifies the final schema version after migration and cleans up superseded version rows (parity with SQLite behaviour).
- **PG state backend — password in logs** — PostgreSQL URLs are redacted in all log and error messages. Passwords containing `@` are handled correctly via `rfind('@')`.
- **`chunk_count` validation** — `chunk_count: 0` is now rejected at plan-build time (would have caused a division by zero at run time). `chunk_count` combined with `chunk_dense: true` or `chunk_by_days` is also rejected (the options are mutually exclusive; previously `chunk_count` was silently ignored when either of the other two was set).
- **MySQL `--parallel-exports` connection exhaustion** — the `mysql` crate's default connection pool eagerly opens `min=10` connections per pool. With many exports running simultaneously each pool was created at startup, causing `Too many connections` when N×10 exceeded MySQL's `max_connections` (default 151). The pool is now configured with `min=1` so connections are opened lazily on demand.

### Performance

- **BufWriter 256 KB** — temp-file write buffer increased from 8 KB to 256 KB (32× fewer `write` syscalls per batch). −37% User CPU on a 1.5 M-row benchmark.
- **Inline cursor extraction** — `ExportSink` extracts the cursor value inline and frees all column buffers immediately after `on_batch` returns. Saves one full batch worth of RAM during post-run state writes.
- **`insert_chunk_tasks` batch transaction** — chunk task initialisation wraps all INSERTs in a single SQLite transaction (one WAL sync). Eliminates quadratic I/O on large chunk counts.
- **Quality unique tracking** — `HashSet<String>` → `HashSet<u64>` (xxh3-64). Eliminates one heap-allocated `String` per non-null row per tracked column in the hot path.

### Compatibility

- `RIVET_STATE_URL` is optional; SQLite remains the default.
- No YAML config changes required for any of the above features.
- `columns:` overrides are optional; Parquet output is unchanged without them.

---

## 0.3.5 (2026-04-30)

Polish release on top of 0.3.4: every multi-export mode (`--parallel-exports`
threads and `--parallel-export-processes` children) now renders the same live
cards UI, end-of-run summaries collapse to a single compact block instead of
seven lines per export, the chunked retry path no longer leaves stale progress
bars or zombie child processes behind, and a few rough edges around recovery
hints, `database is locked`, and transient OpenDAL errors are gone. No YAML
config changes; no on-disk artifact changes; `--single-export` and sequential
runs print exactly as before.

### `--parallel-exports` (threads) shares the cards UI

`--parallel-exports` previously rendered one `indicatif::MultiProgress` bar
per chunk worker, which interleaved with per-export `RunSummary` blocks and
left "ghost" 0/N bars behind on retries. 0.3.5 replaces that path with the
same `parent_ui::run_ui` renderer used by `--parallel-export-processes`:

- A single `mpsc::Sender<UiMessage>` is installed in `pipeline::ipc` for the
  duration of the run; chunked workers and `RunSummary::print` route their
  events (`Started`, `ProgressInit`, `Progress`, `Finished`) through that
  channel instead of writing directly to stderr.
- A dedicated UI thread drains the channel and redraws the card stack — one
  card per export — exactly as in `--parallel-export-processes`.
- Chunked progress bars under multi-export runs are `ProgressDrawTarget::hidden()`;
  `ChunkProgress` now implements `Drop` and calls `finish_and_clear()` on
  scope exit so that retries (a fresh `ChunkProgress` per attempt) don't
  accumulate orphaned bars in the renderer.

Sequential / single-export runs still draw a normal `indicatif` bar to
stderr — the cards path only activates when more than one export is in
flight.

### Compact end-of-run summaries

`RunSummary::print` used to emit a 7-line block per export (header, run_id,
status, mode, tuning, batch_size, metrics). Under multi-export mode that
turned a 15-export run into ~100 lines of scrollback even on success.
0.3.5:

- Sets a `MULTI_EXPORT_MODE` flag for the duration of any multi-export
  invocation; while it's set, `RunSummary::print` short-circuits to a new
  `render_compact()` path that produces a single status-icon + one-line
  summary per export.
- The aggregate `Run summary` block (`pipeline::aggregate::print`) strips
  per-export recovery hints (`run rivet state reset-chunks --export …`)
  from individual error messages and prints them once, consolidated, in a
  single `Recovery` section at the bottom.
- Long error messages are clamped to a fixed character budget; in
  particular, `parallel checkpoint worker errors` (which previously dumped
  every failed chunk's GCS URL into the summary) collapse to a single
  cause-line via `summary::compact_error` /
  `summary::summarize_parallel_chunk_errors`.

### Recovery hints always include `--config`

`rivet state reset-chunks --export <name>` and the `--resume` suggestions
emitted by `pipeline::chunked` previously omitted the `--config <path>`
flag, so copy-pasting them straight from the error message failed for
anyone whose YAML wasn't named `rivet.yaml`. Both error paths now go
through a shared `config_hint(config_path)` helper and emit fully-qualified
commands.

### `database is locked` on first-time `--parallel-export-processes`

Spawning N children against a brand-new `state.db` raced N copies of the
v1 schema migration on an exclusive lock; the loser printed
`migration v1 failed: database is locked` and exited. Fixed in two
places:

- `pipeline::run_exports_as_child_processes` now opens `StateStore` once
  in the parent before spawning children, so the migration runs exactly
  once and every child sees a fully-migrated DB.
- The ad-hoc connections opened by `state::checkpoint` for parallel chunk
  workers go through a new `open_connection` helper that applies
  `journal_mode=WAL` and `busy_timeout = 10_000` per connection. Brief
  contention on `chunk_task` / `export_metrics` now waits up to 10 s
  instead of surfacing `SQLITE_BUSY` immediately.

### No more zombie children in `htop`

`--parallel-export-processes` previously reaped children sequentially
(`for child in children { child.wait()?; }`), so on a 15-export config the
14 fastest children sat as defunct entries until the slowest one finished.
0.3.5 spawns one dedicated reaper thread per child (`rivet-reap-<name>`)
and joins them in any order; each child is `wait()`ed within milliseconds
of its actual exit. Visible improvement: the long stack of
`rivet --export …` rows in `htop` / Activity Monitor disappears as soon
as each card flips to its final metrics.

### OpenDAL transient retries (GCS + S3)

GCS occasionally returns `dispatch task is gone: runtime dropped the
dispatch task` and other `(temporary)` errors mid-stream; before 0.3.5 a
single hiccup tore down the chunk worker and forced a fresh connection +
re-fetch from Postgres. Two layers of fixes:

- `destination::gcs` / `destination::s3` now wrap the async `Operator`
  with `opendal::layers::RetryLayer::new().max_times(5).min_delay(200ms)
  .max_delay(10s).jitter()` before converting to `blocking::Operator`.
  Transient HTTP failures retry inside OpenDAL with no chunk-worker
  involvement.
- `pipeline::retry::classify_error` recognises `(temporary)` and
  `dispatch task is gone` / `runtime dropped the dispatch task` as
  transient-but-non-reconnecting, with a 500 ms extra delay. The chunk
  worker keeps its existing connection and retries the chunk write
  instead of falling back to the outer reconnect loop.

### Documentation

- `docs/gifs/chunked-progress.gif` and `docs/gifs/parallel-cards.gif` were
  re-recorded against 0.3.5 binaries so the demos reflect the new compact
  summary, the cleaned-up parallel cards (no interleaving, no ghost
  bars), and the consolidated recovery section.

### Compatibility

- No YAML config changes. `rivet check` / `rivet plan` behaviour
  unchanged.
- Sequential / `--single-export` runs print exactly as before.
- `--parallel-exports` and `--parallel-export-processes` produce strictly
  cleaner output; scripts that scraped the per-export `RunSummary` block
  from stderr should already be on `RIVET_IPC_EVENTS=1` + `Finished`
  events on stdout (stable since 0.3.4).

## 0.3.4 (2026-04-27)

Multi-process parallel exports get a real UI: `--parallel-export-processes`
now renders one card per export with a live progress bar, ETA, and rows, and
in-place final metrics — instead of four child processes' output stomping on
each other in the terminal. No YAML changes, no behavioural change for
single-process or `--parallel-exports` runs.

![Parallel cards UI](docs/gifs/parallel-cards.gif)

### `rivet run --parallel-export-processes` — parent-side cards UI

`--parallel-exports` runs every export as a thread in one process; it has
worked since 0.2 but shares a global allocator, a single connection pool, and
a single set of progress bars across exports. `--parallel-export-processes`
spawns one child `rivet` per export instead — full memory and connection
isolation — but until 0.3.4 each child wrote its own progress bar to stderr,
which interleaved badly with the others.

0.3.4 introduces a small NDJSON IPC protocol between parent and children and
a hand-rolled ANSI renderer in the parent that owns the screen for the
duration of the run:

- Children spawned with `RIVET_IPC_EVENTS=1` emit four event kinds on stdout
  — `Started`, `ProgressInit`, `Progress`, `Finished` — with `serde_json`,
  one event per line. Children also suppress their own progress bars
  (`ProgressDrawTarget::hidden()`) and skip the per-export stderr
  `RunSummary` block — that data is carried by `Finished` instead, so the
  parent has all the metrics without scraping logs.
- The parent reader thread per child decodes events with `serde_json` and
  forwards them through an `mpsc::Sender<UiMessage>`. A single dedicated UI
  thread drains the channel, redraws the card stack on every event, and on a
  200 ms idle timer so elapsed-time / ETA fields keep ticking even when no
  IPC arrives.
- Each card is seven lines: a header (`── orders ─────…`), five fixed-width
  meta lines (`run_id`, `status`, `mode`, `tuning`, `batch_size`), and a
  bottom line that is either a live progress bar with ETA or, once
  `Finished` arrives, the export's final metrics in place. Cards stay in
  scrollback after the run; below them the existing aggregate `Run summary`
  block prints exactly once.
- If a child's stdout closes without a `Finished` event (crash, OOM,
  `SIGKILL`), the parent marks the card `failed` with a synthetic warning
  line. The parent never silently loses an export.

The renderer is implemented as raw ANSI escape sequences (`\x1b[nA`, `\r`,
`\x1b[2K`) instead of `indicatif::MultiProgress` — same observable output in
real terminals, but deterministic across `vhs` / `ttyd` recordings and CI
pipes (where the cursor controls become harmless no-ops). See
`src/pipeline/parent_ui.rs` for the rationale and the corner cases handled.

### `Destination` is now `Send + Sync`

To make the cards UI possible, `Destination` instances are now shared across
threads via `Arc<dyn Destination + Send + Sync>` instead of being moved per
job. Every built-in destination (`local`, `s3`, `gcs`, `bigquery`) was
already thread-safe; the bound is added explicitly so out-of-tree
destinations get a clear compile-time error rather than a runtime
data-race.

### Documentation

- New `docs/gifs/parallel-cards.gif` (1280 × 780, ~30 s) recorded against a
  4-export Postgres fixture (`orders`, `users`, `events`, `sessions`,
  ~210 k rows total) seeded by `docs/gifs/render.sh`. The tape is
  reproducible from a clean Docker Compose stack — `./docs/gifs/render.sh
  parallel-cards`.
- `docs/reference/cli.md`: new `--parallel-export-processes — one card per
  export` subsection embedding `parallel-cards.gif`, with the seven-line
  card layout and a short note on the IPC protocol.
- `docs/gifs/README.md` lists the new scenario alongside the existing ten.

### Internals

- `src/pipeline/ipc.rs` — `ChildEvent` enum + `emit()` + `ipc_events_enabled()`.
- `src/pipeline/parent_ui.rs` — `UiMessage`, `Renderer`, `CardState`,
  cursor-positioned ANSI redraw loop. ~12 unit tests cover header padding,
  meta-line vertical alignment, progress-bar endpoints, number / duration
  formatting, and synthetic-failure rendering.
- `src/pipeline/progress.rs` — `ChunkProgressHandle` cloneable handle that
  emits `Progress` IPC events on each `inc()` and falls back to the visible
  `indicatif` bar when IPC is off.
- `src/pipeline/summary.rs` — `RunSummary::new` emits `Started`,
  `RunSummary::print` emits `Finished` and short-circuits the stderr block
  under `RIVET_IPC_EVENTS=1`.

### Security

- **RUSTSEC-2026-0104** — bumped transitive `rustls-webpki` 0.103.12 → 0.103.13.
  The advisory describes a reachable panic when parsing CRL extensions with a
  syntactically valid empty `BIT STRING` in the `onlySomeReasons` element of
  an `IssuingDistributionPoint`, before the CRL signature is verified. Rivet
  itself does not consume CRLs directly, but the bump closes the audit
  warning end-to-end (advisory pulled in via `rustls 0.23.38` →
  `hyper-rustls`/`tokio-rustls`/`rustls-platform-verifier` → `reqwest` /
  `opendal`). `cargo audit` is now clean across all 480 dependencies.

### Compatibility

- No YAML config changes. `rivet check` / `rivet plan` behaviour unchanged.
- `--parallel-exports` (single-process, multi-thread) prints exactly as
  before.
- `--parallel-export-processes` previously had garbled per-export output
  with no aggregate summary; the new behaviour is strictly better but the
  on-screen layout is different. Scripts that scraped the per-child
  `RunSummary` block from stderr should switch to `RIVET_IPC_EVENTS=1` +
  `Finished` events on stdout — the format is documented in
  `src/pipeline/ipc.rs` and stable for 0.3.x.

## 0.3.3 (2026-04-19)

QA test matrix + panic-safety follow-up. No YAML config deserializes
differently; no export artifact format changes. Three latent panics in the
pipeline are now graceful; four config combinations that used to be accepted
silently are now rejected at validation time (see **Fail-fast validation**
below — not a YAML-format break, but configs that relied on silent
acceptance will surface the error they were always hiding).

### Panic-safety fixes

Surfaced by the new fuzz suites (`tests/planner_fuzz.rs`,
`tests/format_fuzz.rs`) and by `src/pipeline/chunked/math.rs::mod tests`:

- **`generate_chunks` near `i64::MAX`** — `start + chunk_size - 1` overflowed
  and panicked when the cursor column reached the BIGINT upper bound. Fixed
  with saturating arithmetic and an explicit exit when `end == i64::MAX`.
  (`src/pipeline/chunked/math.rs`)
- **`build_time_window_query` on `days_window: u32::MAX`** — naive
  `now - Duration::days(u32::MAX as i64)` walks back ~12 million years and
  falls outside chrono's representable range. Replaced with
  `Duration::try_days().and_then(checked_sub_signed)` saturating at
  `DateTime::MIN_UTC`. (`src/plan/mod.rs`)
- **CSV writer on pathological `Date32` values** — `NaiveDate + Duration::days(i64)`
  panicked for values near `i32::MAX` (roughly 1.5 million years from
  1970-01-01). Uses `checked_add_signed` with a fallback to an empty cell
  (matching the null-cell convention already used by this writer).
  (`src/format/csv.rs`)

None of these reachable from sensible input, but each was a panic surface the
fuzz suites turned into deterministic regression tests.

### Fail-fast validation

`Config::validate` now rejects four combinations that previously parsed
successfully but produced broken runs at execution time:

- empty `exports: []` — used to be a silent no-op that looked like success
  in schedulers;
- duplicate export names — would silently share `export_state` /
  `file_manifest` / `chunk_run` rows (all keyed by name);
- `mode: chunked` with `parallel: 0` — zero workers never claim a task, so
  the run hung forever;
- `mode: chunked` with `chunk_size: 0` — before the saturating fix in
  `generate_chunks`, this was an infinite loop at the planner level.

All four come with actionable error messages that name the offending field.
Configs that hit any of these never produced usable output — this is a
fail-fast, not a breaking change.

### QA test matrix — `rivet_qa_backlog_v2.md` + `docs/reference/testing.md`

The full coverage of QA backlog tasks is now shipped as automated tests. See
the new `docs/reference/testing.md` for the file-level map and
`rivet_qa_backlog_v2.md`'s footer for the task-level status.

- **1096 offline tests** across 21 integration files + inline unit modules.
  Runs on every PR via `cargo test`.
- **46 live tests** across 10 `tests/live_*.rs` binaries exercising the full
  `rivet` binary against the docker-compose stack (Postgres 16 + MySQL 8 +
  MinIO + fake-gcs + Toxiproxy). Gated by `#[ignore]`; activated with
  `cargo test -- --ignored`.
- Shared harness in `tests/common/mod.rs`:
  - `require_alive(service)` — fast TCP reachability probe with actionable
    failure messages;
  - RAII `PgTable` / `MysqlTable` guards for per-test unique tables;
  - `unique_name(prefix)` — PID + atomic counter naming for race-free
    parallel runs;
  - Minimal Toxiproxy admin client over raw `TcpStream` (no blocking
    tokio runtime);
  - Cross-process `flock(2)` lock on `$TMPDIR/rivet_qa_toxiproxy.lock` so
    cargo's parallel integration binaries do not race on the shared admin
    API;
  - `ensure_minio_bucket` / `ensure_gcs_bucket` idempotent bucket creation.

### Test-only fault-injection hook

New env-var-driven hook in `src/test_hook.rs` reads `RIVET_TEST_PANIC_AT`
once at startup and panics at one of four named pipeline boundaries if the
value matches: `after_source_read`, `after_file_write`,
`after_manifest_update`, `after_cursor_commit`. The `tests/live_crash_recovery.rs`
suite injects each one, asserts the observable post-crash state, then
re-runs without the injection and asserts recovery produces the expected
final state. Zero overhead when unset (one relaxed atomic load per call).

See `dev/CRASH_MATRIX.md` for the boundary table and the invariant windows
(ADR-0001 I2–I4).

### Slack / webhook internals

- Extracted `build_slack_payload` and `should_notify` from `maybe_send` as
  `pub(crate)` pure functions so contract tests can pin payload shape
  without spinning up `reqwest`'s blocking client. Field marker test
  guarantees notifications include only `export_name` / `status` /
  `total_rows` / `duration_ms` / `error_message` — not `tuning_profile`,
  `format`, `mode`, or `compression` (guards against accidental over-
  exposure in webhooks).
- Mock HTTP receiver based on `std::net::TcpListener` exercises the
  webhook path end-to-end for `200 OK`, `429`, `500`, and "no trigger
  matched — no connection made" cases.

### CI

`.github/workflows/ci.yml`:

- `e2e` job now also starts `toxiproxy` (was only postgres/mysql/minio/fake-gcs);
- new step runs `cargo test --release -- --ignored` after the bash E2E
  script, wiring the entire live suite into branch-gate CI.

### Docs

- `docs/reference/testing.md` — new offline + live matrix reference.
- `docs/README.md` — reference link to the above.
- `dev/CRASH_MATRIX.md` — automated coverage section with the env-var hook
  boundary table.
- `rivet_roadmap.md` — Epic G (Toxiproxy) and Epic H (fault-injection hook)
  flipped from ⏳ to ✅ with evidence.

### Internal refactoring

- Collapsed `tests/v2_golden.rs` (5-in-1 mixed file) into focused domain
  files: `tests/time_window.rs`, `tests/resource_smoke.rs`, with
  validate / chunk parsing tests folded into
  `tests/validate_regression.rs` and `src/config/tests.rs`.

---

## 0.3.2 (2026-04-18)

SecOps audit follow-up plus an expanded database-version compatibility matrix.
No YAML config is deserialized differently; no export artifact changes format.
The one behavior change that could bite an existing config is the strict
environment-variable resolver — see **Breaking changes** below.

### Transport security — optional TLS for source connections

New `source.tls` block (defaults to plaintext so existing configs are
unchanged). Four modes, matching libpq semantics where it makes sense:

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tls:
    mode: verify-full         # disable | require | verify-ca | verify-full
    ca_file: /etc/ssl/certs/rds-ca-2019-root.pem
    accept_invalid_certs: false
    accept_invalid_hostnames: false
```

- Postgres via `postgres-native-tls` (new dep).
- MySQL via `OptsBuilder::ssl_opts` (existing `mysql` crate).
- When `tls` is absent Rivet emits one startup warn-level log — `credentials
  and result rows cross the network in plaintext` — so operators aren't
  silently on NoTls in prod.
- On Linux, `native-tls` statically links vendored OpenSSL, so
  `cargo install rivet-cli` works on a bare Ubuntu / Alpine / CI runner
  without `libssl-dev`. macOS uses `SecureTransport` — no OpenSSL.

### SecOps audit fixes

Addresses the findings from the credential-leak review (see commit 08c16f2).

- **Cursor values are no longer string-interpolated into SQL.** MySQL binds
  the value via `?`; Postgres embeds it via a dedicated `E'…'` literal
  helper (`escape_pg_literal`) that escapes both `'` and `\` regardless of
  `standard_conforming_strings`. Injection-attempt tests (`'; DROP TABLE …`,
  `O'Brien`, backslash payloads) now live in `src/source/query.rs`.
- **AWS_PROFILE env mutation is serialized.** Parallel exports with
  differing `aws_profile` values no longer race — a `static Mutex` plus an
  RAII guard scopes the override and restores the previous value on drop.
- **Secrets wrapped in `zeroize::Zeroizing<String>`:** AWS access/secret
  keys, GCS `client_secret` / `refresh_token` / OAuth POST body, and the
  resolved DB password. Heap buffers are zeroed on drop.
- **GCS 4xx response body no longer propagates into anyhow errors.**
  Google's `/token` endpoint occasionally echoes back `client_id` /
  `client_secret` on failure; this was landing in `summary.error_message`
  (SQLite) and Slack notifications.
- **`executing query: …` lowered from `info` to `debug`** in both source
  drivers, so `RUST_LOG=info` (the common CI / docs setting) no longer
  surfaces SQL text that can contain `${VAR}`-expanded secrets.

### `rivet init` — credentials off the command line

New `--source-env <ENV_VAR>` and `--source-file <PATH>` accept the DB URL
from an env var or a one-line file, keeping the credential out of shell
history, `ps aux`, and `/proc/<pid>/cmdline`. Mutually exclusive with the
existing `--source <URL>`, which stays supported for local dev.

```
rivet init --source-env DATABASE_URL --table orders -o orders.yaml
rivet init --source-file ~/.rivet/source.url --schema public -o pg_all.yaml
```

### Database version compatibility matrix

The full end-to-end suite now runs against every supported server version:

| Engine     | Versions                   |
|------------|----------------------------|
| PostgreSQL | 12, 13, 14, 15, 16         |
| MySQL      | 5.7, 8.0                   |

Legacy servers opt in via `docker compose --profile legacy up -d`. Ports
5412 / 5413 / 5414 / 5415 for PG 12–15; 3357 for MySQL 5.7 (amd64 platform
on Apple Silicon). Run the full matrix with:

```
docker compose up -d postgres mysql minio fake-gcs
docker compose --profile legacy up -d \
    postgres-12 postgres-13 postgres-14 postgres-15 mysql-57
cargo build --release --bin rivet --bin seed
bash dev/legacy/run_full_matrix.sh
```

Seven targets × 83 e2e assertions = 581 per-version checks, all green.
`dev/e2e/*.yaml` and `dev/fixtures/test_*.yaml` now read their URL from
`RIVET_PG_URL` / `RIVET_MYSQL_URL` (with localhost defaults) so the same
suite re-targets cleanly without YAML edits.

MySQL 5.7 compat notes (full details in `docs/reference/compatibility.md`):

- `dev/mysql/init_57.sql` ships a view-free init because MySQL 5.7 lacks
  window functions (`ROW_NUMBER() OVER (…)`); `seed` auto-detects 5.x
  and skips the corresponding `CREATE VIEW`.
- Probe uses bash `/dev/tcp/127.0.0.1/<port>` rather than `mysqladmin` —
  Homebrew's `mysql-client@9` dropped the `mysql_native_password` plugin
  library, so modern macOS clients can't connect to 5.7 servers, but the
  Rust `mysql` crate (which Rivet depends on) still can.

### Breaking changes

- **Unset `${VAR}` in config is now a hard error.** Previously
  `resolve_vars` silently substituted an empty string, so
  `postgres://u:${DB_PASS}@host/db` with `DB_PASS` unexported would
  become `postgres://u:@host/db` — a silent auth-bypass footgun. The
  loader now refuses with a clear message. An explicit empty value
  (`export DB_PASS=""`) is still accepted. Migrate by either setting the
  variable or removing the reference; add an explicit empty assignment
  only when you really mean "no password".

### Docs

- New `docs/reference/compatibility.md` — version-support policy, test
  matrix, engine-specific notes (window functions, arm64 emulation, auth
  plugins). Linked from `docs/README.md` and `docs/getting-started.md`.

### Verification

- `cargo test --lib` — 411 passed, 0 failed.
- `cargo test --tests` (serial, live DBs) — 970 passed, 0 failed.
- `dev/legacy/run_full_matrix.sh` (7 targets × 83) — 581 passed, 0 failed.
- `dev/legacy/run_legacy.sh` (compat smoke) — 44 passed, 0 failed.
- Demo pipelines — 12 PG + 8 MySQL exports succeeded.

**Total: 2026 assertions, zero failures.**

---

## 0.3.1 (2026-04-18)

Security patch release — closes five advisories raised against `v0.3.0` by
`rustsec/audit-check@v2` (CI security-audit job).

### Fixed by upgrade

- **RUSTSEC-2026-0098** — `rustls-webpki` name constraints for URI names were
  incorrectly accepted. `rustls-webpki` 0.103.10 → 0.103.12.
- **RUSTSEC-2026-0099** — `rustls-webpki` name constraints accepted for
  wildcard DNS names (similar to CVE-2025-61727). Same bump.
- **RUSTSEC-2025-0119** — `number_prefix` unmaintained. Fixed by bumping
  `indicatif` 0.17 → 0.18, which migrated to the maintained `unit-prefix`.
  `number_prefix` is no longer in `Cargo.lock`.
- **RUSTSEC-2026-0097** (×3) — `rand` unsound under custom `log::Log` that
  calls `rand::rng()` in the reseed path. Fixed by the transitive bump
  `rand` 0.8.5 / 0.9.2 / 0.10.0 → 0.8.6 / 0.9.4 / 0.10.1.

### Policy

`.cargo/audit.toml` rewritten with explicit reachability analysis for each
remaining entry. Policy:

> An advisory stays here **only** if (a) there is no upstream fix **and**
> (b) the vulnerable code path is not reachable from Rivet's runtime.

Ignore list is now down to two entries — `RUSTSEC-2023-0071` (rsa timing
sidechannel; GCS JWT signing only; not practically exploitable for a batch
CLI) and `RUSTSEC-2024-0436` (`paste` unmaintained; `proc-macro = true`
crate, zero runtime code). Each is documented in-file with the exact
preconditions that would trigger the advisory and a pointer to the upstream
fix to track.

### Other changes

- Bulk transitive `cargo update` (rustls 0.23.37 → 0.23.38, tokio 1.51.0 →
  1.52.1, wasm-bindgen family, webpki-roots, uuid, lru, pkg-config, misc.).
- No direct-dependency API changes — all crates in `Cargo.toml` are already
  at the latest stable major/minor.

### Verification

- `cargo build --release --bin rivet --bin seed` — clean.
- `cargo test --lib` — 411 passed, 0 failed.
- `cargo audit` — 479 crates scanned, 0 advisories after ignore.

---

## 0.3.0 (2026-04-18)

Source-aware planning release — Epics A–I plus credential-hardening follow-ups.

### New features

- **Source-aware extraction prioritization** (Epic A, [ADR-0006](docs/adr/0006-source-aware-prioritization.md)) — `rivet plan` now emits per-export `priority_score` / `priority_class` / `cost_class` / `risk_class` / `recommended_wave` plus explainable `reasons[]`. Multi-export plans embed a full campaign view with ordered exports, grouped waves, and `source_group` collision warnings. Pretty and JSON output.
- **Metadata-driven discovery** (Epic B) — `rivet init --discover -o out.json` emits a machine-readable artifact with ranked cursor + chunk candidates, nullability, total bytes, and automatic `coalesce` fallback hints when the best cursor is NULL-able.
- **Composite cursor** (Epic D, [ADR-0007](docs/adr/0007-cursor-policy-contracts.md)) — `incremental_cursor_mode: coalesce` progresses on `COALESCE(primary, fallback)` for tables with a nullable `updated_at`. Synthetic `_rivet_coalesced_cursor` column is stripped before Parquet/CSV write (CC5). Single-level SQL with outer `ORDER BY` so the last batch carries the max coalesced value (CC6).
- **Partition / window reconciliation** (Epic F, [ADR-0009](docs/adr/0009-reconcile-and-repair-contracts.md)) — new `rivet reconcile -c <cfg> -e <export>` re-counts every chunk partition on the source and emits a structured `ReconcileReport`. Requires `chunk_checkpoint: true` (v1).
- **Committed / verified progression** (Epic G, [ADR-0008](docs/adr/0008-export-progression.md)) — new schema v4 migration for `export_progression` table plus `rivet state progression` command that surfaces both boundaries per export.
- **Targeted repair** (Epic H) — `rivet repair -c <cfg> -e <export> [--report rec.json] [--execute]` derives a `RepairPlan` from a `ReconcileReport` and re-runs only the flagged chunk ranges. New files land alongside originals; committed boundary is not re-stamped (RR4).
- **Historical recommendation refinement** (Epic I) — `rivet plan` folds the last ~20 rows of `export_metrics` into scoring with bounded contribution (≤ ~15 points combined). Adds `high_retry_rate_history`, `recent_failure_history`, `slow_history` reason kinds.

### Security / hardening

- **PA9 — Artifact Credential Redaction** ([ADR-0005](docs/adr/0005-plan-apply-contracts.md#pa9--artifact-credential-redaction-acr)) — `PlanArtifact::new` silently strips plaintext `password:` and rewrites `scheme://user:pass@…` → `scheme://REDACTED@…` before serialization. Operators see a WARN log so they know to migrate to `password_env:` / `url_env:`.
- Composite-cursor coalesce mode: `@` inside path/query strings is no longer confused with userinfo (dedicated path-aware parser).

### Configuration additions

- `exports[].source_group: <string>` — logical shared-source label driving campaign-level warnings (Epic A).
- `exports[].reconcile_required: bool` — advisory flag feeding into prioritization risk class (Epic C).
- `exports[].cursor_fallback_column`, `exports[].incremental_cursor_mode` — composite cursor policy (Epic D).

### CLI additions

- `rivet reconcile`
- `rivet repair`
- `rivet state progression`
- `rivet init --discover`

### Demo assets

- `demo/setup_demo_tables.sql` + `demo/setup_demo_tables_mysql.sql` — reproducible 7-table fixture with varied scale (500 → 800k rows), nullable-cursor coalesce cases, and shared-source collisions.
- `demo/demo_pipeline.yaml` / `demo_pipeline_mysql.yaml` — 12/8-export showcase configs with `source_group` declarations.
- `docs/pilot/demo-quickstart.md` — 10-minute scripted pilot demo (discovery → plan → apply → reconcile → repair → verified).

### Documentation

- New ADRs: 0006 (prioritization), 0007 (cursor policy), 0008 (progression), 0009 (reconcile & repair).
- New pilot guide: `docs/pilot/pilot-walkthrough.md` end-to-end on user data; `docs/pilot/demo-quickstart.md` for the pre-seeded demo.
- New reference: `docs/modes/incremental-coalesce.md`.
- Moved planning working docs into `docs/planning/`.
- PRODUCT.md: v5 (plan/apply) + v6 (Epics A–I) + v6.1 (SecOps) sections.

### Bug fixes

- `ExportSink` was stripping the synthetic coalesce cursor column before capturing `last_batch`/`schema`, so incremental cursors never advanced in `coalesce` mode. Fixed by keeping the raw (with-synthetic) batch + schema for cursor extraction and building a stripped `dest_batch`/`dest_schema` on the fly for the file writer.
- `on_schema` with an empty schema (zero-row runs) no longer errors when attempting to strip a missing synthetic column.

### Tests

- `cargo test --lib`: 411 passed.
- `cargo test --tests`: 434 passed.
- Integration suites (chunked_sparse_ids, format_golden, invariants, journal_invariants, recovery, retry_integration, schema_evolution, v2_golden, validate_regression): 125 passed.
- Zero failures, zero warnings.

---

## 0.2.0-beta.6 (2026-04-11)

### Fixes

- **Docker image:** install `build-essential` in the builder stage so `tikv-jemalloc-sys` can run `make` (slim images previously failed with `ENOENT` during `cargo build --release --locked`).
- **`.dockerignore`** — ignore `target/`, `.git/`, `.github/` so `docker build` / `buildx` context stays small.

### Documentation

- **`packaging/homebrew/README.md`** — troubleshooting for tap push `Authentication failed` / invalid PAT.

---

## 0.2.0-beta.4 (2026-04-12)

### New features

**`rivet init` — YAML scaffolding from a live database**

- **`--table`** — introspect one table (`schema.table` supported on PostgreSQL) and emit a single export with suggested `mode` (`full` / `incremental` / `chunked`) from metadata and row estimates.
- Omit **`--table`** — emit **one YAML** with an export per **base table and view** in a PostgreSQL schema (default `--schema public`) or in a MySQL database (from the URL path or `--schema` when the URL has no database).
- Output uses **`url_env: DATABASE_URL`** by default so passwords are not written into the file.

**Chunked export progress bar**

- Terminal progress (chunks completed, cumulative rows, ETA) during **`mode: chunked`** runs when stderr is a TTY (`indicatif`).

### Documentation

- [docs/reference/init.md](docs/reference/init.md) — full `rivet init` guide (Docker Compose, `dev/scripts/regenerate_docker_init_configs.sh`)
- [docs/reference/cli.md](docs/reference/cli.md) — `rivet init` command table
- [docs/getting-started.md](docs/getting-started.md) — optional “Scaffold with rivet init” step
- [README.md](README.md) — CLI quick reference; product vs `rivet-cli` crate name; chunked progress + `dev/scenarios/chunked_postgres_bench.yaml` example
- [USER_GUIDE.md](USER_GUIDE.md) — `rivet init` optional section
- [docs/modes/chunked.md](docs/modes/chunked.md) — progress bar (independent of `RUST_LOG`), bench config examples
- [docs/README.md](docs/README.md) — `rivet init` and chunked progress pointers
- E2E: `dev/e2e/run_e2e.sh` section 16 — `rivet init` against docker-compose Postgres/MySQL

### Fixes

**PostgreSQL `query_scalar` and date-based chunking**

`MIN`/`MAX` on `timestamp` / `timestamptz` / `date` columns were not decoded in `PostgresSource::query_scalar` (only numeric and plain text types were). That returned a false empty result and broke **`chunk_by_days`** (and any path using time-column scalars). Chrono types are now formatted to strings that `parse_date_flexible` accepts.

### Other

- `Cargo.toml` `[package] exclude` moved from invalid `[[bin]]` key to `[package]`
- `dev/scripts/regenerate_docker_init_configs.sh` — populates gitignored `dev/init_generated/` locally from docker-compose schemas
- `.gitignore` — `dev/e2e/.init_e2e_scratch/`

---

## 0.2.0-beta.3 (2026-04-12)

### New features

**Connection limit warning in `rivet check`**

`rivet check` now warns when `parallel` meets or exceeds the database's `max_connections` limit. The warning includes exact numbers and a safe recommendation (headroom of 3 reserved connections for monitoring and admin traffic).

```
WARNING: parallel=20 meets or exceeds DB max_connections=20 —
workers will compete for connections and some may fail.
Reduce parallel to at most 17.
```

If `max_connections` cannot be fetched (restricted user), rivet shows an informative "check skipped" message rather than silently passing.

Works for PostgreSQL (`current_setting('max_connections')`) and MySQL (`@@max_connections`).

**Date-native chunking (`chunk_by_days`)**

New `chunk_by_days` field on chunked exports. Partitions a table into calendar windows on a DATE or TIMESTAMP column — no unix-epoch arithmetic, correct open-end semantics for timestamps.

```yaml
exports:
  - name: orders_by_year
    query: "SELECT id, user_id, product, price, ordered_at FROM orders"
    mode: chunked
    chunk_column: ordered_at
    chunk_by_days: 365
    parallel: 4
    format: parquet
    destination:
      type: local
      path: ./output
```

Generated SQL per chunk:
```sql
WHERE ordered_at >= '2023-01-01' AND ordered_at < '2024-01-01'
```

- Works with `parallel: N` for concurrent date-window workers
- Compatible with `chunk_checkpoint` / `--resume`
- `rivet check` reports strategy as `date-chunked(ordered_at, 365d)`
- `chunk_dense: true` cannot be combined with `chunk_by_days` (rejected at config validation)
- Sparse-range check is skipped for date mode (calendar gaps ≠ numeric ID sparsity)

### Documentation

- `docs/modes/chunked.md` — new "Date-based chunking" section with SQL example and when-to-use guidance
- `docs/reference/config.md` — `chunk_by_days` field documented
- `USER_GUIDE.md` — date chunking section added
- `examples/pg_date_chunked_local.yaml` — two export examples (orders by year, events by month with parallel + checkpoint)

### Tests

- 11 new unit tests: `check_connection_limit` (7) + `parse_date_flexible` and date chunk query building (4+)
- 4 config validation tests for `chunk_by_days` edge cases
- E2E Section 14: connection limit warnings (PG + MySQL, safe and exceeded cases)
- E2E Section 15: date-chunked run, preflight strategy, `chunk_by_days + chunk_dense` rejection (PG + MySQL)

---

## 0.2.0-beta.2 (2026-03-28)

### New features

- **Homebrew tap** — `brew install panchenkoai/rivet/rivet-cli`
- **Docker image** — `ghcr.io/panchenkoai/rivet`
- **`cargo install rivet-cli`** — published to crates.io (crate renamed from `rivet` which was already taken)

### Fixes

- Homebrew tap workflow: moved `HOMEBREW_TAP_GITHUB_TOKEN` to job-level env to pass workflow validation
- `fastrand` updated to 2.4.1 (2.4.0 was yanked)

### Documentation

- README: added `cargo install` section

---

## 0.2.0-beta.1 (2026-04-05)

### Architecture

- **Split `pipeline.rs` (2447 lines) into `pipeline/` module** with 7 focused submodules:
  `chunked`, `cli`, `mod` (orchestration), `retry`, `single`, `sink`, `validate`.
- **Split `config.rs` (1708 lines) into `config/` module** with 4 submodules:
  `models`, `resolve`, `tests`, `mod` (validation & loading).
- **Split `preflight.rs` (1425 lines) into `preflight/` module** with 5 submodules:
  `analysis`, `doctor`, `mod` (orchestration), `mysql`, `postgres`.
- All public API paths unchanged — external callers unaffected.

### Reliability

- **Export failures now propagate to CLI exit code**: `run_export_job` returns
  `Result<()>` and failures are collected; `rivet run` exits with non-zero when
  any export fails (critical for CI, cron, and orchestrators).
- **SQLite migration errors are fatal**: `migrate()` returns `Result` and
  `StateStore::open()` fails if any migration step errors, preventing silent
  partial schema states.
- **Typed error classification**: `classify_error` now checks Postgres `SqlState`
  codes and MySQL numeric error codes before falling back to string matching,
  giving more precise transient-vs-permanent classification for retries.
- **Replaced production `unwrap()` calls** with `expect()` and descriptive messages
  across `pipeline/`, `config/`, `state.rs`, `format/csv.rs`, and `source/`.
- **Versioned SQLite schema migrations**: `schema_version` table tracks applied
  migrations; new databases start at v3, legacy databases are detected and upgraded
  automatically.  Future schema changes only require adding a new migration entry.
- **Graceful mutex poison handling**: parallel chunked workers use
  `unwrap_or_else(|e| e.into_inner())` instead of `expect()`, preventing
  cascading panics if a worker thread panics.

### Code quality

- **Zero clippy warnings**: resolved all `collapsible_if`, `too_many_arguments`,
  `derivable_impl`, `manual_clamp`, `if_let_some_result`, `manual_range_contains`,
  `write_literal`, `is_multiple_of`, unused-import, and needless-borrow lints.
- Added `// SAFETY:` documentation on the sole `unsafe` block (`resource.rs` macOS RSS).
- Added crate-level `//!` documentation to `lib.rs`.
- **Tuning `profile_name()` now returns the configured profile** rather than
  inferring from numeric fields, ensuring metrics and logs match the YAML config.

### Memory optimization

- **Streaming cloud uploads**: S3, GCS, and stdout destinations now use
  `std::io::copy` instead of loading entire temporary files into RAM. Memory
  footprint during upload is O(buffer) instead of O(file_size).
- **Early `drop(rows)` in Postgres source**: raw `Vec<Row>` is freed
  immediately after conversion to Arrow `RecordBatch`, reducing transient
  memory overlap.
- **jemalloc** (`tikv-jemallocator`) added as an optional default-on allocator.
  jemalloc aggressively returns freed pages to the OS, reducing peak RSS by
  ~30–40% at smaller batch sizes compared to the system allocator.

### Config validation

- **Misplaced tuning field detection**: if `batch_size`, `profile`,
  `throttle_ms`, or other tuning fields are placed directly under `source:`
  or in an `exports[]` entry instead of inside `tuning:`, Rivet now rejects
  the config with a clear error and a fix suggestion. Previously, these
  fields were silently ignored by serde, causing unexpected defaults.

### Testing

- **617 tests** (537 unit + 80 integration), up from 274.
- New test coverage for: cursor extraction (all Arrow types), strip internal
  column, quality tracking, validate_output (corrupt/empty/missing files),
  CSV golden tests (Binary, Float32, Int16, Boolean+nulls, multi-batch),
  Parquet nullable + multi-batch roundtrip, resolve_vars edge cases,
  parse_file_size regressions, notify trigger matching, quality multi-batch
  aggregation, parse_params, format_bytes boundary values.

### Dependencies

- **Replaced deprecated `serde_yaml`** with `serde_yml` 0.0.12.
- Updated 52 transitive dependencies (tokio 1.51, hyper 1.9, postgres 0.19.13,
  libc 0.2.184, and others).

### Documentation

- **USER_GUIDE.md**: added jemalloc section, memory optimization tips, streaming
  upload notes, misplaced tuning field detection, troubleshooting section,
  documented `--export` and `--last` flags for `metrics` and `state files`.
- **README.md**: added stdout destination to config reference.

### Packaging

- Added `license = "MIT"`, `repository`, `rust-version = "1.94"` to `Cargo.toml`.
- Added `LICENSE` (MIT) file.
- Added `rust-toolchain.toml` pinning toolchain to 1.94 with rustfmt + clippy.
- Added `exclude` list to `Cargo.toml` for clean `cargo publish` (excludes `dev/`,
  `tests/`, `.github/`, `USER_TEST_PLAN.md`).

### CI

- `.github/workflows/ci.yml` with five jobs: `rustfmt`, `clippy -D warnings`,
  `cargo test`, `cargo build --release`, and **`cargo audit`** (security).
- All jobs pinned to Rust **1.94** (matches `rust-version` and `rust-toolchain.toml`).

## 0.1.0

Initial release.
