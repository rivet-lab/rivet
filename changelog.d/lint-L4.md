- **A `--last` past 9223372036854775807 failed on a Postgres state.** Since the Postgres state
  backend, a history limit that large was bound as a negative `LIMIT` and Postgres refused the
  read. **Now** it reads every row, as it already did on a SQLite state. **What to do:** nothing.
