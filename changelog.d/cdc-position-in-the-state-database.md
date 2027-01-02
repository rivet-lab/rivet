- **The position of a CDC stream is kept in the state database, no longer in a checkpoint file.** Since CDC
  exists, a `mode: cdc` export kept its position in the file `cdc.checkpoint` names, beside a state
  database that held everything else, so a worker that lost its disk lost the stream, and two records
  of one stream could disagree. **Now** the position is one row of the state database (SQLite or
  PostgreSQL) on all five sources, and no file holds one. The row is named by the export, the source and the
  `checkpoint:` line, which stays required where it was and is a name now. Any host with the config goes on
  from it, so a worker needs no disk of its own. A changed destination or table list goes on, and so does
  a changed export name or source address while the line stays. A position that stands before the one kept is
  never written over it, on any source. A SQL Server export without a `checkpoint:` line, which read every
  retained change again in each run, now goes on from where the last run stopped. `rivet state reset` clears
  the position. `rivet cdc --checkpoint` keeps its file. **What to do:** nothing for most setups: the first
  run moves the position out of the old file and renames it to `<file>.moved-to-state`, which is the way
  back to 0.35 (docs/reference/state.md, "Rolling back an upgrade"); keep the `checkpoint:` line.
  **Check two things:** the state database must outlive the run (a pod whose only volume held the
  checkpoint file needs the state there too, or `RIVET_STATE_URL`); and two configs that share one state and
  read one source into two places need two export names. With one name the second is refused with
  `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` or, where each has an old checkpoint file of its own,
  `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (exit 5), and the message says so; containers that run one config
  path with one export name are one stream to rivet, whatever differs inside.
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
