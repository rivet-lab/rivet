- **A parallel keyset run with a damaged checkpoint no longer loses rows.** With `chunk_checkpoint: true` and
  `parallel:` over 1, a crashed run is continued from the key ranges kept in the state (`keyset_range`). When
  those rows had been edited or damaged so that a range was missing, left a hole, or was marked done with no
  part behind it, the next run read only what was left and exited 0 with rows missing. **Now** the run compares
  the ranges with each other and with the parts they logged. If they do not cover the whole table, it warns,
  removes the parts of the interrupted run and reads the table again; a range marked done with no part is read
  again alone. An ordinary crash is continued as before.
