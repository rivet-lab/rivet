- **`rivet init` on PostgreSQL could write a config that exports another table than the one it was asked for.**
  A table of the schema `public` was always written without its schema. When the login's `search_path` finds a table
  of the same name in another schema first, `rivet run` read that one, at exit 0. **Now** such a table is written as
  `public.<table>`; so is one whose `search_path` leaves `public` out, where the config used to fail. A table that
  the login finds by its bare name is written as before. **What to do:** nothing, if only one schema holds the name.
  Otherwise compare `table:` in the configs `init` wrote with the table you meant. A config made again reads
  `public.<table>`: an incremental export refuses the old progress by `RIVET_STATE_CURSOR_STREAM_MISMATCH`, and
  `rivet load` puts the rows in the table `public_<table>`.
