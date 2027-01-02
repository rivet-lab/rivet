- **MySQL CDC kept text the source had lost after a change of character set.** Without strict mode an
  `ALTER` that moves a text column to a set with fewer letters (`utf8mb4` to `latin1`) writes `?` for
  the letters it lacks and logs no change of a row, so the warehouse kept the old text, exit 0.
  0.35.0 does this. **Now** the run stops with `RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED`, also where the
  set was changed and changed back between two runs. Strict mode refuses such an `ALTER` when a
  letter would be lost; where it passed, the stream stops too, because the log alone cannot prove it.
  A change to a set that has every letter (`latin1` to `utf8mb4`) goes on. The character set is kept
  with the column from the first run of this version on; a change made before that run is not
  noticed. **What to do:** take a new snapshot, or run `rivet state accept` where the delivered text
  is right.
