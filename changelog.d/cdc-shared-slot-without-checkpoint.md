- **Two PostgreSQL CDC configs on one slot could each lose changes, exit 0.** A slot gives every change
  to one reader. With a `checkpoint:` the stream whose changes the other had taken was refused; without
  one nothing was compared, in every release with PostgreSQL CDC. `rivet init --mode cdc` for a whole
  schema wrote such configs: run in two directories, or to stdout, it gave both the same slot and no
  `checkpoint:`. **Now** rivet also records the last position it confirmed in the state database, and a
  stream whose slot stands past it is refused with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5) by `run`, `check`
  and `doctor`. `rivet init` writes `checkpoint:` for a whole-schema stream too. **What to do:** give each
  config its own `slot:`, and re-baseline a refused stream. If you moved the slot by hand, or accept the
  loss, run `rivet state reset` for the export and it goes on from the slot. Machines that take turns on
  one slot need one state database (`RIVET_STATE_URL`), or the one that waited is refused. A lost state
  database cannot tell that changes are missing. The state schema moves to v43, so rivet 0.34.0 and
  older no longer open the state; the copy the upgrade writes is described in docs/reference/state.md.
