- **A full or failing disk at the start of a state upgrade was reported as another rivet process
  (`RIVET_STATE_MIGRATION_LOCKED`, exit 2, "wait and retry").** **Now** only a lock that is really
  held is reported so. A disk error stops with `RIVET_STATE_BACKEND_FAILED`, exit 1, and names the
  state database and the error SQLite gave; nothing is migrated, as before. **What to do:** free
  or repair the disk that holds the state database, then run again.
