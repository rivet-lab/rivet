# State database

rivet keeps its progress (incremental cursors, chunk checkpoints, the ledger of parts and loads,
the positions of CDC streams) in a state database: the SQLite file `.rivet_state.db` beside the config, or the
PostgreSQL database `RIVET_STATE_URL` names. The state has a schema version that moves with
releases. A newer rivet migrates an older state the first time it opens it; an older rivet refuses
a newer state with `RIVET_STATE_SCHEMA_NEWER` (exit 5) and never rewrites it.

## Where the state lives

- `RIVET_STATE_URL` unset or empty: the SQLite file `.rivet_state.db` beside the config.
- `RIVET_STATE_URL=postgres://...` / `postgresql://...`: that PostgreSQL database (see the TLS rule
  in [cli.md](cli.md#security)).
- `RIVET_STATE_URL=sqlite:<path>`: that SQLite file, for every command (`init`, `run`, `load`,
  `state ...`). An absolute path is used as written (`sqlite:/var/lib/rivet/app.db`, or
  `sqlite:///var/lib/rivet/app.db`); a relative one is anchored to the config's directory, like the
  default file, so it does not move with the working directory. Nothing is created beside the
  config.

Moving a config's state to a `sqlite:` path is refused, `RIVET_STATE_URL_LEAVES_STATE_BEHIND`
(exit 5), while the file beside the config holds its cursors or runs and the new path holds none:
copy the state first, with every run stopped (`sqlite3 .rivet_state.db ".backup <new path>"`, which
takes the `-wal` file with it), or unset the variable.

## Moving a SQLite state to PostgreSQL (`rivet state copy`)

```sh
rivet state copy -c rivet.yaml --to 'postgresql://rivet@db:5432/rivet_app?sslmode=require'
```

With every run of the config stopped, `rivet state copy` reads the config's SQLite state (the
file beside the config, or the `sqlite:` path `RIVET_STATE_URL` names) and writes every table of it
into the PostgreSQL state `--to` names (or a PostgreSQL `RIVET_STATE_URL`): cursors, chunk
checkpoints, the positions and snapshot records of the CDC streams, the load journal and load specs, metrics and run history.

- A state of an older release is brought to this release's schema on an in-memory copy; the file
  itself is only read, and keeps its schema version. It is the way back: unset `RIVET_STATE_URL`
  and delete the mark below to use it again (it does not see what the runs did after the copy).
- The copy leaves a mark beside the file, `.rivet_state.db.copied`, that names the PostgreSQL state.
  While it is there, a command that would use the file (a job that was not given `RIVET_STATE_URL`)
  is refused, `RIVET_STATE_COPIED_AWAY` (exit 5), before it reads or writes anything. A copy that
  failed takes its mark back; one that was killed leaves it, and is run again.
- A run or load that is live on the SQLite state refuses the copy, `RIVET_STATE_COPY_BESIDE_LIVE_RUN`
  (exit 2): what it records after the copy would stay in the file.
- The copy is one transaction. Each table's row count is compared with the source before the
  commit (`RIVET_STATE_COPY_COUNT_MISMATCH`, exit 3, commits nothing).
- The target must hold no rivet state: a database, or a schema reached through `search_path`
  (`?options=-csearch_path%3D<schema>`), of its own. One with state rows is refused,
  `RIVET_STATE_COPY_TARGET_NOT_EMPTY` (exit 5), naming the tables that hold them.
- After the copy, run every command of the config with `RIVET_STATE_URL` set to the PostgreSQL
  state. The next run continues each cursor and each CDC stream; `rivet load` and `rivet compact`
  find the tables earlier loads wrote in the journal they now read, so they do not refuse them as
  someone else's.
- **The position of a CDC stream is a state row** and is copied with the rest, so a worker needs no
  disk of its own for it. A stream that has not run since 0.35 still has its position in the file
  `cdc.checkpoint` names: its next run, on either state, moves it into the state
  ([below](#the-position-of-a-cdc-stream-v45)).

## Load specs on a shared state (v38)

The columns and key a run records for `rivet load` (`export_load_spec`) are kept per export name,
table and source since v38, so configs of one export name reading different databases on one
state each load by their own spec and their own `rivet init` key. A row written before v38 has no
source and stays the spec of any source of that name until the source records its own; the v38
migration rebuilds the table, and the copy it leaves behind restores the v37 shape.

## When the PostgreSQL state server goes away

A session the server closed (a restart, a failover, an idle timeout) is opened again before the next
statement, and the run goes on; a statement that was inside a transaction fails, and the transaction is
not repeated. When a statement has no answer for 30 seconds, rivet opens a second connection and asks
the server there. A server that answers is waited for, so a slow statement or a lock is never cut short.
One that does not answer ends the command with exit 2: `RIVET_STATE_BACKEND_FAILED`, or
`RIVET_STATE_RUN_LEASE_LOST` when the run's lease expired meanwhile. Such a run publishes no manifest;
run the export again once the server answers.

The state connection asks an idle server for a sign of life after 30 seconds (`tcp_user_timeout` and
TCP keepalive). Settings of your own in the state URL (`keepalives`, `keepalives_idle`,
`tcp_user_timeout`) are kept.

## A NUL character in the PostgreSQL state

PostgreSQL text cannot hold the character U+0000. A cursor or key that holds one is stored in the
PostgreSQL state as `rivet:escaped:` and the text with `\0` for the character and `\\` for a
backslash. Every `rivet` command shows the text itself; only a query of your own against the state
tables sees the escape. Every other text is stored as it is.

## The shape a run was opened with (v39)

A run that checkpoints its progress (range chunks, keyset, parallel keyset) records the byte-shaping
settings it was opened with in `run_shape`, one digest per setting, and every continuation of the run
(`run --resume`, the next run over an unfinished one, `reconcile`, `repair`) compares them with the
config. A setting that differs is refused, `RIVET_STATE_RUN_SHAPE_CHANGED` (exit 5), naming the
setting and the command that abandons the run. A run opened before v39 has no record: the first
continuation adopts the config as it is then, with a warning, and every later edit is refused. The
v39 migration only adds the table; the copy it leaves behind restores v38, and the table is left
in place by a rollback (the previous release ignores it).

## Which runs stop on a lost lease (v40)

`run_status.stops_on_lost_lease` is set to 1 when a run opens its row. A run that finds its export
lease taken over while it was stalled stops with `RIVET_STATE_RUN_LEASE_LOST`; an older release does
not, so its row has no value. A batch run removes the unpublished parts of an earlier dead run (a `time_window` run only those of a `time_window` run of the same UTC day)
only when that run's row carries the mark; the parts of an unmarked run (including a row written before
rows carried a source) stay in the destination, outside every manifest, and the run logs a WARN naming them.
The removal runs before the new run opens its row, and the dead row is closed only after it. A dead row closed without a removal (by a `time_window` or `cdc` run, by a run into another destination, by `rivet state finish-run`, or by a run that failed, also because the destination was away) is not forgotten: every next run of a mode that removes parts, into the destination the dead run wrote to, looks for them until one of those runs succeeds. The parts of a run that recorded its own failure are looked for in the same way, under the same mark, also when the run wrote a manifest: a manifest with the status `failed` delivers nothing. The parts of a run that `--resume` goes on with stay. A run that succeeds into an empty folder in place of an unmounted disk counts too, so check the mount first. The v40 migration only adds the column, and the
rows it finds keep no value. The copy it leaves behind restores v39, and the previous release refuses a
v40 state until that copy is put back ("Rolling back an upgrade").

## The checksum of every part (v41)

`file_log.content_fingerprint` and `file_log.content_md5` hold the checksums rivet took of a part when it
wrote it. A run that continues after a crash declares the parts written before the crash with them, so
`rivet validate` compares every part of the manifest with what rivet wrote, on every destination. A row an
older release wrote has none, and such a part stays declared without a checksum. The v41 migration only adds
the two columns. The copy it leaves behind restores v40, and the previous release refuses a v41 state until
that copy is put back ("Rolling back an upgrade").

## The server a run was loaded into (v42)

`load_run.target_server` and `loaded_source_run.target_server` name the server a run was loaded into: the
lowercase host and port of `load.url` for ClickHouse, the account for Snowflake, and nothing for BigQuery,
whose table name already holds the project. A run loaded into one server no longer counts as loaded into
another. The v42 migration keeps every row and leaves its server empty, and an empty server counts as the
one the next load writes to. `rivet state loads` shows the server, and `rivet state move-target` records
that a server has a new address. The copy the migration leaves behind restores v41, and the previous release
refuses a v42 state until that copy is put back ("Rolling back an upgrade").

## The position of a CDC stream (v45)

`cdc_position` holds the position each change stream goes on from, one row per stream. It is the only record of it: rivet writes no checkpoint file for a `mode: cdc` export.
(`rivet cdc`, which has no config and no state, keeps the file `--checkpoint` names.) The state must
therefore outlive the run, as it must for an incremental cursor: on a worker whose disk does not, use
`RIVET_STATE_URL`. A volume that held only the checkpoint file is not enough any more.

- **The upgrade.** The first run of a stream after the upgrade reads the file `cdc.checkpoint` names,
  writes its position into the state and renames the file to `<file>.moved-to-state`. Nothing is to be
  done. The `checkpoint:` line can stay in the config or go; when it goes before that first run, the
  position in the file is not found. `check`, `doctor` and `plan` read the file and move nothing.
- **Whose position it is.** A `checkpoint:` line names the position, as it named the file before: whatever
  the export name, the destination, the address or the values of variables are, a run goes on from what
  the last run kept under that path. With the state in a SQLite file the path itself is the name. Two paths
  are one when they lead to one place (`./ck`, `ck`, the full path), and a folder that is moved with its
  config and state keeps its positions. A state in PostgreSQL may serve several hosts, each with that path on
  a disk of its own, so there the first run leaves a small file beside it, `<checkpoint>.stream`. It holds an
  id and no position, and the position is kept under that id. Without a `checkpoint:` line a stream is
  an export name, a source (engine, host, port and database) and a destination with its variables filled in,
  and no file is left.
- **A stream without a position of its own** takes over an earlier one only when all of this holds: the
  config did not change more than one of the name, the source and the destination, the earlier stream read
  one of its tables, no config reads that stream any more, and it read through the same slot or from this
  config file. The `checkpoint:` line may be changed, added or taken out. A config that cannot be
  loaded where the run is (a variable or a secret only another job has) reads its streams as long as its
  text names them. So an edited name, destination or address goes on, and of two streams joined
  into one, under a new name or an old one, the position that stands first in the log counts: a change
  may be delivered twice, none is skipped.
- **Hosts that share a state.** With a `checkpoint:` line and a state in PostgreSQL each host keeps its own
  position, told by the `.stream` file on its disk. A run that finds no such file, and no old checkpoint
  file, looks at what the state holds. A stream of the same name, source and destination in a bucket is taken
  over, as a worker that keeps no disk needs it. On a PostgreSQL source the slot says where to go on. Any
  other earlier stream that read the same may be another host's, so the run is refused,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5), and says what to do: give this host an export name of its
  own, put the file back, take the `checkpoint:` line out where no disk outlives a run, or start anew with
  `rivet state reset`, which starts over the one stream it is run for. The same happens when the path in `checkpoint:` is changed after its `.stream` file was
  deleted. Do not copy that file to another host: the two would be one stream, and each would get only what
  the other did not read. Hosts that mount one folder with the config and a SQLite state are one stream too;
  one whose old file holds another position than the state is refused with the same code.
- **Hosts without a `checkpoint:` line.** With the state in PostgreSQL and a destination of one host alone (a
  local folder, stdout or a store on localhost) nothing would tell two hosts with one config apart, and each would skip what the
  other read. So on MySQL, SQL Server, Oracle and MongoDB such a run is refused before it reads,
  `RIVET_CONFIG_MODE_SETTING_INVALID` (exit 1), also on a single host: add `checkpoint: ./cdc.ckpt` under
  `cdc:`. No position is kept there, only the `.stream` file. A SQLite state or a destination in a bucket
  needs no such line, and on PostgreSQL the slot has one reader: give each host a slot of its own. Name a
  checkpoint too where each host has a store of its own under one address (`http://minio:9000` in a compose
  file): rivet cannot see that these are two.
- **An edit taken back.** With a position named by `checkpoint:` the run just goes on from it.
  Without that line an edited name put back goes on from where the stream stands by then, as the
  destination holds what was read in between. A destination put back goes on from its own position, and
  gets the changes the other place was given too: the state cannot tell this from two hosts that each run
  a config at the same path into a place of its own, where anything else would skip changes. For the same
  reason a name put back over a local folder goes on from its own position when the state is in PostgreSQL.
  On a PostgreSQL source the slot no longer holds those changes, so the run is refused,
  `RIVET_SOURCE_CDC_LOG_GAP` (exit 5), and names the other place: move its files, then run `rivet state
  reset`. The `endpoint` and the `account_name` are part of the place, so another address of the same
  store that is taken back counts as another place too. A second place begins where the first one stands,
  also on SQL Server, where 0.35 gave it every retained change.
- **Streams joined, split and told apart.** On PostgreSQL each slot has its own log, so a changes-only
  stream that joins streams of several slots is refused, `RIVET_SOURCE_CDC_LOG_GAP` (exit 5): put the
  earlier exports back, re-baseline, or accept the gap with `rivet state reset`. Everything else is
  a new stream and starts as a first run does.
  One config file run into several places by a variable in `name:` or in the destination (`out/${D}`) is
  a stream for each value. After an edit rivet may not be able to tell which of these streams a place was
  (a renamed variable, a new value, a variable taken out). It then goes on from the earliest position any
  of them stands at, so a place may get a change twice and never skips one. A place that is named anew
  each day should use `{date}`, which is one stream; a variable whose value begins with a date
  (`2027-01-31`, `20270131`) is read the same way, each day from where the day before stopped, and so is
  any variable of a config whose `checkpoint:` line does not take it, also when its values come back, as
  weekdays do. Without a `checkpoint:` line a value that comes back goes on from its own position: its place
  gets the changes of the other values too, and on a PostgreSQL source with one slot the run is refused,
  `RIVET_SOURCE_CDC_LOG_GAP` (exit 5). Use `{date}` for the day there, or name a checkpoint. A variable
  the checkpoint does take (`checkpoint: ./ck_${REGION}`)
  keeps a position for each value, also when the destination takes another variable in its place: a new
  value starts as a new stream does, and with a destination
  `out/${REGION}/${RUN}` each run goes on from the last one of its region. So keep a `checkpoint:` line
  that takes a variable, also once its files are moved into the state.
  A table that leaves an export which keeps its name (`shop: [t1, t2]` becomes `shop: [t1]` and
  `moved: [t2]`) brings its position too, whichever of the two runs first and wherever the new export
  delivers: the row of `shop` keeps what it held for `t2` (`left_behind`), and the export that reads the
  table goes on from there, as `shop` does when the table is put back. The same holds for a table whose
  export is gone from the config, or got a new name and a new destination in one edit: the export of this
  config that reads it now goes on from there. On PostgreSQL the new export has a
  slot of its own, which does not hold those changes, so it is refused, `RIVET_SOURCE_CDC_LOG_GAP`
  (exit 5): give it `initial: snapshot`, or accept the gap with `rivet state reset`. An export with a
  baseline reads the table in full instead. The state knows this only of exports that ran on this release,
  so after an upgrade run every export once before you move a table. A second export of a table another
  one still reads is a new stream, and so is an export in another config file, unless it keeps the
  destination as written. After a changed destination the run warns that the changes
  delivered before stay in the old place: move those files too, or take a new baseline.
- **Another server at the address.** The position names its server's log (on MongoDB, a place only that
  log holds), so a stream whose address now leads to another server is refused. On PostgreSQL that is
  what a missing slot is refused by, so a failover to a server without the slot stops instead of losing
  the changes between.
- **Never back.** A position that stands before the one kept, in the same log, is not written: the later
  one stays. This holds for the file of `rivet cdc` too. After `rivet state reset` any place is new.
- **A position that is gone.** When the state shows that the stream ran before and the position is not
  there, the run is refused, `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5), and reads nothing. Put the
  state back, [re-baseline](cdc-failure-modes.md#the-shape-of-every-recovery) the stream, or accept the
  gap with `rivet state reset -c <config> -e <export>`: the next run starts at the current position.
  A damaged record of the captured tables stops the run too, `RIVET_STATE_RECORD_UNREADABLE` (exit 1),
  with the same ways out.
  On PostgreSQL the slot still holds the position, so the stream goes on.
- **Two configs on one stream.** Two configs that give one export name, source and destination to other
  tables are refused, `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` (exit 5).

On PostgreSQL the row is what the slot is compared with: a slot that stands past it is refused with
`RIVET_SOURCE_CDC_LOG_GAP`, as another reader took the changes between. The v45 migration moves the rows
of `cdc_slot_position` (v43, PostgreSQL slots only) into the new table. The v46 migration adds
the column `left_behind`. The copy it leaves behind restores
the state before it, and the previous release refuses a v46 state until that copy is put back ("Rolling
back an upgrade").

## An upgrade beside a live run of the older release

A migration changes the schema under every process that has the state open, and the older release
refuses a newer state (`RIVET_STATE_SCHEMA_NEWER`). So before it migrates, rivet asks whether another
live process holds a lease on the state: on SQLite, a locked `<state>.lease-*` file beside it; on
PostgreSQL, an unexpired `state_lease` row whose holder is not a dead pid in this container (or on this host, outside containers). While one
does, rivet waits up to `--lock-wait` seconds, then stops with `RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN`
(exit 2, retryable), naming the lease (the export or table whose run or load holds it) and its
holder (pid and host on PostgreSQL; on SQLite an `flock` records no pid, and neither records the
holder's release): nothing is migrated and nothing is written, so the older release keeps running on
its state. Stop or wait for that run of the older release, then run again.

## The copy a migration leaves behind

Before a migration runs its first statement, inside the migration lock, rivet writes a copy of the
state as the previous release left it, and prints one line naming it:

- **SQLite**: the file `<state>.v<old version>.<UTC time>.bak` beside the state, for example
  `.rivet_state.db.v32.20261017T101530Z.bak`.
- **PostgreSQL**: the schema `rivet_state_backup_v<old version>_<oid>` in the state database, for
  example `rivet_state_backup_v42_2200`, where `<oid>` is the oid of the schema the state is in, so
  two states in two schemas of one database have a copy each. It holds every state table with its
  rows, keys, indexes and defaults (a serial column gets a sequence of its own, at the same position). The copy is written in the
  migration's transaction. A schema of that name that already exists (a second migration attempt
  from the same version) is kept as it is, and the line says so.

If the copy cannot be written (no disk space, a read-only directory, a role without `CREATE` on the
database), the migration does not run: rivet stops with `RIVET_STATE_BACKUP_FAILED` (exit 1), the
state stays as the previous release left it, and the previous release still opens it.

The same holds when the last step, the commit, cannot be stored. A SQLite state that is not in WAL
mode (one just put back from a `.bak` copy, or one on a filesystem without WAL) cannot be migrated
while another program keeps it open for reading, for example a backup or a database browser: rivet
waits about 15 seconds, then stops with `RIVET_STATE_MIGRATION_LOCKED` (exit 2, retryable). Close
that program or wait for it, then run again. The copy made for the failed attempt is deleted.

rivet never deletes the copy of a migration that was stored. Delete it yourself once the upgrade is
accepted.

## Rolling back an upgrade

1. Stop every scheduler, cron entry and operator session that runs rivet against this state.
2. With the newer release still installed, write down the warehouse tables its loads know, for
   every config that loads (step 5 needs it):

   ```sh
   rivet state loads -c <config> --last 1000000 | awk 'NR > 1 { print $NF }' | sort -u > targets-after.txt
   ```

3. Install the previous release.
4. Put the copy back (below), then list the tables the restored ledger knows, the same way:

   ```sh
   rivet state loads -c <config> --last 1000000 | awk 'NR > 1 { print $NF }' | sort -u > targets-before.txt
   comm -23 targets-after.txt targets-before.txt   # tables the newer release created
   ```

5. Each table `comm` prints was created by a load of the newer release, and the restored ledger
   has no record of loading it: the previous release refuses it on every load ("no record of rivet
   loading it", exit 1). Drop it (and its `__changes` log and view, when it has them). Its rows
   come back: the runs it was loaded from are still under the export's prefix and the restored
   ledger counts none of them as loaded, so the previous release's next load lands them again.
   Under `load.cleanup_source: true` those parts were deleted after the load: rename the table
   aside instead of dropping it, and copy into the new table the rows only the renamed one holds.
6. Run the previous release once by hand: `rivet run`, then `rivet load`.

### SQLite

In the directory that holds the config, with `RIVET_STATE_URL` as the config's runs have it. The
state file is `.rivet_state.db` there, or the file a `RIVET_STATE_URL=sqlite:<path>` names (a
relative path is taken from the config's directory). Its copies are
`<state file>.v<old version>.<UTC time>.bak` beside it; the newest UTC time is the state as it was
before the last migration.

```sh
case "${RIVET_STATE_URL:-}" in
  "")       STATE=.rivet_state.db ;;
  sqlite:*) P="${RIVET_STATE_URL#sqlite:}"; P="${P#//}"; STATE="$P" ;;
  *)        echo "RIVET_STATE_URL is not a SQLite state: use the PostgreSQL block" >&2; exit 1 ;;
esac
COPY="$({ ls -1 "$STATE".v*.bak 2>/dev/null || true; } | awk -F. '{ print $(NF-1) "\t" $0 }' | sort | tail -n 1 | cut -f2-)"
[ -n "$COPY" ] || { echo "no copy of $STATE: nothing to roll back to" >&2; exit 1; }
cp -p "$COPY" "$STATE"
rm -f "$STATE-wal" "$STATE-shm"
```

### PostgreSQL

Connect exactly as rivet does (`psql "$RIVET_STATE_URL" -v ON_ERROR_STOP=1`): the same database
and the same `search_path`, so that `current_schema()` below is the schema rivet's tables live in.
The block drops every table the newer release migrated and moves the copies back; of this state's
copies, the one of the highest version is the one the last migration wrote. It stops without changing
anything when `current_schema()` holds no rivet state, or when that state has no copy. A copy
without an oid in its name (`rivet_state_backup_v41`) was written by an upgrade to 0.35 or earlier
and does not say whose it is: the block leaves it alone.

```sql
BEGIN;
DO $$
DECLARE
  copy text := (SELECT c.nspname FROM pg_namespace c, pg_namespace s
                WHERE s.nspname = current_schema()
                  AND c.nspname ~ ('^rivet_state_backup_v[0-9]+_' || s.oid || '$')
                ORDER BY substring(c.nspname FROM 'v([0-9]+)_[0-9]+$')::int DESC LIMIT 1);
  t text;
  n int := 0;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema()
                 AND tablename = 'export_state') THEN
    RAISE EXCEPTION 'schema % holds no rivet state: connect with the search_path rivet uses',
      current_schema();
  END IF;
  IF copy IS NULL THEN
    RAISE EXCEPTION 'no copy of the state in schema %: nothing to roll back to', current_schema();
  END IF;
  FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = copy ORDER BY 1 LOOP
    EXECUTE format('DROP TABLE IF EXISTS %I.%I CASCADE', current_schema(), t);
    EXECUTE format('ALTER TABLE %I.%I SET SCHEMA %I', copy, t, current_schema());
    n := n + 1;
  END LOOP;
  EXECUTE format('DROP SCHEMA %I', copy);
  RAISE NOTICE 'restored % tables from %', n, copy;
END $$;
COMMIT;
```

A table the newer release created and the copy does not hold (`run_shape` since v39, none between v32 and v38) is left in
place; the previous release ignores it. Drop it before upgrading again.

### What it costs

Everything rivet wrote to the state after the upgrade is gone: cursors, checkpoints, the ledger of
parts and loads. What rivet delivered to the destination after the upgrade stays there. The
previous release resumes from where its own state left off, so the rows delivered between the
upgrade and the rollback are delivered again: at least once, never lost. Per mode:

- **incremental**, **keyset_incremental**: the rows above the restored cursor or key are exported
  again into new parts under the same prefix. A reader of the whole prefix sees them twice; the
  latest value per key is right in both.
- **full**, **chunked**: a run that finished after the upgrade is forgotten and the next run is a
  full pass again. A checkpointed run the newer release left unfinished is not resumed by the
  previous release: it starts over.
- **cdc**: the restore puts back the state's CDC rows (which tables' snapshots are done). The
  previous release reads the stream's position from elsewhere. Per engine:
  - **PostgreSQL**: the position is the replication slot's, on the server; it does not move back,
    and nothing is captured twice. The restored state says an older one, so the previous release refuses
    the slot (`RIVET_SOURCE_CDC_LOG_GAP`, "another reader consumed the changes"): the newer release was
    that reader and delivered them. Leave `<file>.moved-to-state` as it is and run
    `rivet state reset -c <config> -e <export>` with the previous release once; the stream goes on from
    the slot.
  - **MySQL, SQL Server, MongoDB, Oracle**: 0.35 and older read the file `cdc.checkpoint` names.
    The upgrade renamed it, so name it back: `mv <file>.moved-to-state <file>`. It holds the position
    of the last run before the upgrade, and the previous release captures again the changes made since,
    as long as the server still holds them (a purged position is refused as a log gap, see
    [Failure modes & recovery](cdc-failure-modes.md)). A stream that first ran after the upgrade has no
    such file: re-baseline it under the previous release.
- **`rivet load`**: the parts loaded after the upgrade are no longer in the load ledger, and the next
  load loads them again. A table the newer release created is unknown to the restored ledger and
  is refused until step 5 drops it. Into a table rivet appends to (an incremental or continued-key export)
  the rows land a second time; a full export's load overwrites, and a `compact` merges by key, so
  nothing doubles there.
