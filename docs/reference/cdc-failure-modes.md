# CDC failure modes & recovery

What rivet does when a CDC run hits an operational failure, what you do to
recover, and how to prevent it. Two guarantees frame every row:

- **Loud stop, never a silent gap.** When the source can no longer supply the
  changes since the checkpoint (a dropped/invalidated slot, purged binlog,
  aged-out change table), rivet **fails the run with a specific error and a
  recovery hint** — it never silently re-anchors at "now" and skips the gap.
  The cost is a re-snapshot; the benefit is you always know the numbers are
  right.
- **At-least-once, so a crash or outage is a delay, not a loss.** rivet reads,
  durably writes, then acks (`peek → flush → ack`). A crash between the write
  and the checkpoint re-reads the un-acked changes on the next run. Duplicates
  are the downstream MERGE's job; loss does not happen.

**`rivet doctor -c rivet.yaml` is the preventive layer.** For `mode: cdc` exports
it probes the engine and turns most of the rows below from an incident into a
warning *before* the run — run it in your scheduler's pre-flight step.

## The table

| Symptom | What rivet does | Operator recovery | Prevention |
|---|---|---|---|
| **PostgreSQL slot dropped or invalidated** (with a resume checkpoint present) | **Fails loud** (`RIVET_SOURCE_CDC_LOG_GAP`, exit 5) — refuses to re-create the slot (a fresh slot would anchor at *current* and skip everything since the drop). Error names the re-baseline. Without a checkpoint or a completed baseline, rivet cannot tell a dropped slot from a first run: it creates the slot and **warns** with the same re-baseline. | [Re-baseline](#the-shape-of-every-recovery). The WAL since the drop is gone — no tool can recover it. | `rivet doctor` flags a slot holding **> 1 GiB** retained WAL; set `max_slot_wal_keep_size` (PG 13+) so PG invalidates the slot instead of filling the disk. |
| **PostgreSQL slot filling the source disk** (consumer stopped / cadence too slow) | The slot pins WAL until consumed — this is PostgreSQL behavior; rivet does not fill it, but an abandoned slot will. | Resume draining (the slot advances on ack), or drop the slot and [re-baseline](#the-shape-of-every-recovery) if it is beyond retention. | `rivet doctor` fails the slot check above 1 GiB retained WAL; monitor `pg_replication_slots.restart_lsn` vs current LSN; cap with `max_slot_wal_keep_size`. |
| **An abandoned *other* slot pinning WAL** (left by a previous tool) | Not rivet's slot, but it fills the same disk — the #1 CDC foot-gun. | `SELECT pg_drop_replication_slot('slot_name')` for the dead slot. | `rivet doctor` reports **every** inactive slot pinning WAL, not just the export's own. |
| **MySQL binlog purged** (retention shorter than the drain cadence) | The next run is refused as `RIVET_SOURCE_CDC_LOG_GAP` (exit 5), quoting the server's **`ERROR 1236`** (requested position no longer in the binlog) and the re-baseline. Loud, not silent. A log that a run read to its end can be purged safely, also when it held no change: the checkpoint is past it. | [Re-baseline](#the-shape-of-every-recovery). | Size `binlog_expire_logs_seconds` **above** your CDC cadence; `rivet doctor` predicts it — flags a checkpoint already below retention before the run fails. |
| **SQL Server change table aged out, or the capture instance re-created** (checkpoint LSN below `fn_cdc_get_min_lsn`) | Loud stop (exit 5, `RIVET_SOURCE_CDC_LOG_GAP`), from the first run after the baseline — the saved LSN is below the capture instance's minimum retained LSN. | [Re-baseline](#the-shape-of-every-recovery). | Size the CDC retention (`sys.sp_cdc_change_job @retention`) above your cadence; `rivet doctor` checks the checkpoint stays above `fn_cdc_get_min_lsn`. |
| **SQL Server Agent stopped** | Capture freezes — no new change-table rows are produced; a run drains what exists and then sees nothing new. | Start SQL Server Agent; capture resumes and the next run catches up. | `rivet doctor` reports the Agent service state; a stopped Agent is flagged. |
| **SQL Server delete over a `text`, `ntext` or `image` column** | The change table holds NULL for these three legacy types in a delete row, so the delete cannot be delivered without writing NULL over a value the source held. The run is refused at the delete (exit 1, `RIVET_SOURCE_CDC_PREREQUISITE`) and the checkpoint stays before it; inserts and updates of the same table, and deletes over `varchar(max)`, `nvarchar(max)`, `varbinary(max)` and `xml`, are delivered as before. | Convert the column to `varchar(max)`, `nvarchar(max)` or `varbinary(max)`, create a new capture instance (`sys.sp_cdc_enable_table` with a new `@capture_instance`), set the export's `cdc.capture_instance` to it, then [re-baseline](#the-shape-of-every-recovery): the old capture instance refuses every later delete. The refused delete itself is not delivered; deletes made after the remedy deliver their values. | The refusal names the table, the columns and these steps. Convert the legacy columns before enabling CDC. |
| **Corrupt or unreadable checkpoint file** | **Fails loud** (`RIVET_SOURCE_CDC_CHECKPOINT_INVALID`, exit 5) on garbage / truncated / empty checkpoints (invalid JSON; never a silent re-anchor). Deleting the file alone does not clear it once the stream has a baseline, or once the state DB records that the export wrote the checkpoint on an earlier run (MySQL, SQL Server, MongoDB, Oracle): the missing checkpoint is refused under the same code, with `rivet state reset -c <config> -e <export>` as the way to accept the gap and anchor at the current position. A wrong-engine checkpoint that is still *valid JSON* passes the shared loader (the position is stored as an opaque JSON blob) and only fails when the engine interprets it — don't rely on that as a guard. | Restore the checkpoint from backup, or [re-baseline](#the-shape-of-every-recovery). | Keep the checkpoint on durable, non-ephemeral storage; back it up alongside the destination. |
| **MongoDB oplog rolled past the resume token** (oplog window shorter than the drain cadence) | The next run is refused as `RIVET_SOURCE_CDC_LOG_GAP` (exit 5), quoting the server's `ChangeStreamHistoryLost` (error 286) and the re-baseline. Writes to other databases roll the same oplog; each bounded run moves the token past them, so a quiet database is refused only when no run came within the oplog window. | [Re-baseline](#the-shape-of-every-recovery). | Size the oplog (`replSetResizeOplog`, `minRetentionHours`) above your CDC cadence. |
| **A captured table TRUNCATEd or DROPped** (MySQL: also its database dropped, or a partition of it truncated, dropped or exchanged; SQL Server: its rows moved out or in by `ALTER TABLE ... SWITCH`; MongoDB: a captured collection or its database dropped) | Refused as `RIVET_SOURCE_CDC_TRUNCATED` (exit 5): the removed rows have no change events, so skipping it would leave them live in the destination. Every re-run stops at the same event. MySQL reads the statement with the server's own case fold, so a `TRUNCATE` spelled in another case on a `lower_case_table_names` = 1 server stops too. | [Re-baseline](#the-shape-of-every-recovery) (PostgreSQL: first advance the slot past the truncate, as the error says). | Empty a captured table with `DELETE`, which is logged row by row. SQL Server: enable a partitioned table with `@allow_partition_switch = 0`, and the server refuses the `SWITCH`. |
| **A captured table dropped, and still gone when the next run starts** (PostgreSQL, MySQL, SQL Server; a dropped partition captured by name, and a dropped MySQL database, are the same) | `rivet run` is refused as `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1) before any change is read, not as the row above: a table that is gone cannot be told from a wrong name. Changes made after the last run and before the drop are not delivered (SQL Server deletes the capture instance with the table), and the rows delivered earlier stay in the destination. | Take the table out of the config, and delete its rows in the destination if they must go. If the table is back under the same name, [re-baseline](#the-shape-of-every-recovery). | Run once more before you drop a captured table. |
| **Another table under a captured name** (`t` renamed away or dropped, another table renamed or created as `t`) | Refused as `RIVET_SOURCE_CDC_TRUNCATED` (exit 5): the log carries no row change for the swap, so reading on would keep the old table's rows and miss the rows the new one already held. MongoDB and MySQL see the rename in their log; MySQL reads the cut-over of gh-ost (`_<t>_gho`) and pt-online-schema-change (`_<t>_new`) on. PostgreSQL and Oracle logs do not show it, so rivet keeps the catalog's number of each captured table (`oid`, `OBJECT_ID`) in the state DB and compares it when a run starts. SQL Server's capture instance follows the old table, and the run is refused with `RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH` or `RIVET_SOURCE_CDC_PREREQUISITE` (exit 1). | [Re-baseline](#the-shape-of-every-recovery) (PostgreSQL: first drop a `pgoutput` slot, or advance a `test_decoding` one, as the error says). PostgreSQL on a `test_decoding` slot, when the new table is a copy with the same rows: `rivet state accept -c <config> --export <name>` and the stream goes on. | Change a table in place (`ALTER TABLE`), or swap a copy with gh-ost or pt-osc on MySQL. [Limits](cdc.md#another-table-under-a-captured-name). |
| **The warehouse table and its `__changes` log are gone** (dropped, renamed, or `load:` names another database), and the load does not read the files of the runs loaded before again | `rivet load` **refuses** (`RIVET_LOAD_TARGET_MISSING`, exit 5) before any write, also with nothing new to load; an emptied table is loaded with a warning | Put the table or the database back. Otherwise set a new `destination.prefix` that is not inside the old one, `rivet run`, `rivet load`: the run takes a new baseline where the export has `cdc.backfill:` or `cdc.initial: snapshot`. `rivet state reset` does not re-baseline a stream. Another table of the same stream that is still loaded is refused once with the `TRUNCATE` of its log to run first | Rename or move a loaded table only together with the export that loads it |
| **Missing checkpoint parent directory** (first run) | The checkpoint save **creates parent directories** — the scaffolded `./cdc/TABLE.ckpt` no longer fails a fresh quickstart (fixed in 0.16.5). | None — handled. | — |
| **DDL inside a capture window** | PostgreSQL & SQL Server map images **by column name** — a `DROP COLUMN` between runs captures correctly. A change that carries a column the table no longer has, where the table has a new one in its place, is refused on PostgreSQL and MySQL (`RIVET_SOURCE_CDC_UNDECODABLE`, exit 5): the log is the same after a `RENAME` and after a `DROP`+`ADD`. A column **added while a run is open** (a continuous run) closes the table's part under the old schema, is judged by `on_schema_drift` (`fail` stops before the change is acknowledged), and continues in a new part with its values; a column **retyped** while a run is open is met the same way (a stop right after that roll resumes at the commit before the change that carried the column, which is read again); `rivet load` takes both schemas into one change log. **SQL Server** cannot carry it (a capture instance keeps the columns it was created with): the run stops with `RIVET_SOURCE_CDC_PREREQUISITE` (the refusal a run opening on that instance meets) instead of ending clean. MySQL behaves the same under `binlog_row_metadata=FULL`, which rivet requires: a server at `MINIMAL` is refused at open (`RIVET_SOURCE_CDC_PREREQUISITE`), and an event written under `MINIMAL` is refused when read (`RIVET_SOURCE_CDC_UNDECODABLE`, naming the table and binlog position), never mapped by position. | For a `MINIMAL` backlog: switch to FULL, then [re-baseline](#the-shape-of-every-recovery). SQL Server after an `ADD COLUMN`: re-enable the table with the full column list (a new capture instance, `capture_instance:` pointed at it), then [re-baseline](#the-shape-of-every-recovery) the table. For a renamed or replaced column: add the old column back with the type it had, run until caught up, then drop it again; every change is delivered under the name it was written by. | Set `binlog_row_metadata=FULL` (MySQL 8.0.1+); let the export catch up right before renaming a captured column; run migrations that change stored values + their backfills through a [re-baseline](#the-shape-of-every-recovery). |
| **A single transaction larger than memory** | The MySQL adapter buffers a whole transaction until its COMMIT (never splits it — the resume invariant); memory is **O(largest transaction)**, ~1.4 KB RSS per buffered row (100k rows ≈ 170 MB). Hard per-transaction caps bail loudly before OOM: 5M buffered rows and 2 GiB estimated bytes by default (`RIVET_CDC_MAX_TX_ROWS` / `RIVET_CDC_MAX_TX_BYTES` override them — raise only when a transaction this large is genuinely expected). | Split bulk backfills into batched transactions, or run them through `mode: full` / `initial: snapshot` (the batch path streams). | Do bulk operations in batches. Opt-in spilling exists: set `RIVET_CDC_SPILL_DIR` (a directory — relative forms resolve against the config's directory — or `1` to place it beside the checkpoint, falling back to `<config dir>/.rivet/spill` when the export has none) and a transaction past the cap spills its tail to disk instead of failing — the transaction is still delivered whole. (PostgreSQL, MySQL and SQL Server; Oracle ignores the variable and always refuses at the cap.) Note the measured limit: this moves the *adapter's* copy only (~11% of peak RSS on a 100k-row transaction); the sink still buffers a whole transaction, so the caps stay the honest guard and spilling off stays the default. |
| **Destination outage mid-drain** (S3/GCS/Azure unreachable) | **No loss** — `peek → flush → ack`: an un-flushed part is not acked, so the next run re-reads those changes. The run fails loud on the write error. | Restore the destination and re-run; the un-acked changes replay. | Alert on run failure; the at-least-once contract makes this a delay, not a loss. |
| **Process crash mid-drain** (`kill -9`, OOM, node reboot) | **No loss** — the checkpoint advances only after parts are durably committed and acked; a crash re-reads the un-acked tail. Verified: kill mid-5k-drain → resume captures all 5,000. | Re-run; resume continues from the last committed position. | — |
| **Destination disk full (ENOSPC)** | **Fails loud** naming the full disk; the checkpoint does **not** move. | Free space or point the export at a roomy destination; the full backlog is captured after healing (verified). | Monitor destination capacity; a full disk is a delay, not a loss. |
| **`REPLICATION` grant revoked mid-stream** | **Fails loud** pointing at the grants; the checkpoint does not move. | Restore the grant; the next run resumes with zero loss. | Alert on run failure; the checkpoint freeze makes this recoverable. |
| **A batch and a CDC export share one destination prefix** | **Fails loud** before the first part lands — refuses to overwrite the other shape's `manifest.json` (which would orphan its parts from `rivet validate`). | Give each export its own prefix; the CDC scaffold uses `exports/TABLE/cdc/`. | Keep one shape per prefix (the scaffold does this by default). |
| **MySQL 8.4** (`SHOW MASTER STATUS` removed) | Handled transparently — rivet uses `SHOW BINARY LOG STATUS` (8.2+) with a legacy fallback. | None. | — |

## The shape of every recovery

Two recovery paths cover the table:

1. **Re-baseline** — when the source no longer has the changes since the
   checkpoint (slot invalidated, binlog purged, change table aged out, a
   same-arity type change, a TRUNCATE). The gap is not recoverable from the
   log; the fix is a new baseline taken by the stream itself, in one run:
   - delete the checkpoint file if there is one (PostgreSQL after a TRUNCATE:
     first move the slot past it with `pg_replication_slot_advance`, as the
     error says);
   - move every file out of the export's destination (for a `tables:` export,
     every table's directory under it). The parts there still hold rows the
     source may no longer have — a row the TRUNCATE removed, or one deleted
     during the gap, has no event that retracts it — so a reader of the prefix
     would keep serving it. Each table's `snapshot/_SUCCESS` marker goes with
     them. A reader that already copied earlier parts elsewhere drops them too;
   - delete the export's `cdc_snapshot` rows from the state DB, one per table:
     `DELETE FROM cdc_snapshot WHERE export_name = '<export>' AND (prefix = ''
     OR prefix LIKE '%<destination path or prefix>%')`. The `prefix` clause
     matters on a state DB that several configs share: `export_name` alone
     also matches another config's export of the same name. The state row and
     the marker are OR-ed: either one left in place skips that table's
     baseline;
   - give the export `cdc.initial: snapshot` if it has none;
   - if a warehouse load consumes this stream, truncate its `<table>__changes`
     table before the next load. A key deleted during the gap has no row in the
     new baseline, so its older change rows would stay live; on PostgreSQL, and
     under `layout: base_buffer`, the baseline rows also carry no `__pos`, so
     every older change outranks them. The load refuses the baseline until the
     log is empty;
   - re-run. The run anchors FIRST and re-reads every table after, so nothing
     falls between the two.

   A separate `mode: full` export is not a re-baseline. With the `cdc:` block
   kept it is refused (`a cdc: block is only valid with mode: cdc`); as a batch
   export into the stream's destination it is refused (`destination already
   holds a 'cdc' manifest`); and a snapshot taken before the new anchor leaves
   the changes in between in neither.
2. **Re-run** — when the changes are still in the source but a write or process
   failed (destination outage, crash, ENOSPC, revoked grant). The at-least-once
   contract replays the un-acked tail; no baseline needed.

The rule of thumb: **source-side loss ⇒ re-baseline; sink-side or process
failure ⇒ re-run.** rivet always fails loud enough to tell you which.
