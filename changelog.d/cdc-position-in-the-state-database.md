- **The position of a CDC stream is kept in the state database, no longer in a checkpoint file.** Since CDC
  exists, a `mode: cdc` export kept its position in the file `cdc.checkpoint` names, beside a state
  database that held everything else, so a worker that lost its disk lost the stream, and two records
  of one stream could disagree. **Now** the position is one row of the state database (SQLite or
  PostgreSQL) on all five sources, and no file holds one. `cdc.checkpoint` is optional but for
  the one case below, also for `cdc.initial: snapshot` and `cdc.backfill:`, and `rivet init` does not write it. A config with a
  `checkpoint:` line goes on from the position of that path, as from the file
  before, whatever else in the config is changed and changed back. With the state in PostgreSQL, which several
  hosts may share, a small file `<checkpoint>.stream` on the disk of each says whose position is whose; it
  holds an id and no position. Without that line a changed export name, destination or source address finds the position the stream had before.
  There a changed name that is put back goes on from where the stream stands by then; a changed destination
  that is put back goes on from its own position, so it also gets what the other place was given, and on a
  PostgreSQL source, where the slot no longer holds that, the run is refused with
  `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) until `rivet state reset`. A run after a changed destination warns that the changes delivered before stay in the
  old place. Two streams joined into one export go on from the earlier of their positions, where 0.35
  started at the current one and lost the changes between; on PostgreSQL, where each had a slot of its
  own, a changes-only stream is refused with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) instead, as no slot
  holds what the other left (docs/reference/state.md, "Whose position it is"). One config file run into two places by a variable
  stays two streams. `rivet state reset` clears it. A position that stands before the one kept is never written over it, on any source. A SQL Server
  export without a `checkpoint:` line, which read every retained change again in each run, now goes on from
  where the last run stopped. `rivet cdc --checkpoint` keeps its file. `rivet state reset` starts over the one stream it is run for and names the others of the export, those of other values of a variable and of other hosts, which read on. **What to do:** nothing for most setups: the first
  run moves the position out of the old file and renames it to `<file>.moved-to-state`, which is the way
  back to 0.35 (docs/reference/state.md, "Rolling back an upgrade"); keep the `checkpoint:` line until
  every stream ran once, and for good where it takes a variable (`./ck_${REGION}`), as it then says which
  values are streams of their own. **Check three things:** a MySQL, SQL Server, Oracle or MongoDB
  stream with the state in PostgreSQL and a local folder, stdout or a store on localhost as its destination needs a `checkpoint:` line, as
  nothing else tells its hosts apart: without it the run stops with
  `RIVET_CONFIG_MODE_SETTING_INVALID` (exit 1), which on SQL Server is new; a host that
  joins others on one state in PostgreSQL with the same config is refused once with
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5) when nothing tells it from them, as 0.35 refused it where both
  deliver to one destination as written, and the message says how to go on; and the state database must outlive the run. A pod whose
  only volume held the checkpoint file needs the state there too, or `RIVET_STATE_URL`.
- **A CDC stream that lost the whole state database stops instead of starting again at the current
  position.** The state now holds the position, so a MySQL, SQL Server, Oracle or MongoDB stream without
  a baseline would skip every change since the lost one. **Now** the run is refused with
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5), as it was for a lost checkpoint file, also when only
  the manifests at the destination or the renamed checkpoint file show that the stream ran before.
  **What to do:** put the state back, take a new baseline as the message says, or accept the gap with
  `rivet state reset -c <config> -e <export>`.
- **A PostgreSQL CDC stream without a checkpoint file stops when its slot is gone.** With no
  `cdc.checkpoint` a dropped slot, another `slot:` in the config or a failover to a server without the
  slot made a new slot at the current position with one warning, and the changes between were never
  delivered. **Now** the position in the state shows that the stream ran before, and the run is refused
  with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5), as it was for a stream with a checkpoint file. **What to do:**
  put the slot back, re-baseline as the message says, or accept the gap with
  `rivet state reset -c <config> -e <export>`.
- **A CDC stream stops when the record of the tables it captured is damaged.** Such a record was read as
  "never ran before", so a stream that had also lost its position started at the current one, exit 0, and
  the changes between were never delivered. **Now** the run is refused with
  `RIVET_STATE_RECORD_UNREADABLE` (exit 1). **What to do:** restore the state database, or accept the gap
  with `rivet state reset -c <config> -e <export>`.
