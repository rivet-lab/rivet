- **Two databases no longer share one stored position when the source password holds `;pwd=` or `;password=`; before,
  rows could be lost at exit 0 (all engines).** `rivet` cut the server out of the URL after it masked the password, and
  the mask took the `@` and the server with it. A PostgreSQL URL with a raw `/`, `?` or `#` in the password and an `@`
  in the query was cut the same way. Two configs with the same export name and such a password then shared one cursor:
  the second delivered only the rows above the first one's cursor. v0.34.0 does this too. **Now** each server and
  database has its own position. **What to do:** nothing for other URLs, their stored position is found as before. For
  the URLs above the first run after the update stops with `RIVET_STATE_CURSOR_SOURCE_RESPELLED` (exit 5) when the
  export holds a cursor or an interrupted run: `rivet state accept -c <config> --export <name>` moves it and the next
  run continues; this also holds when the password was percent-encoded, changed or moved to the structured fields
  first. A `rivet load` before that run stops with `RIVET_LOAD_SPEC_MISSING`; run the export first. If two
  databases did share a position, run the second one in full.
- **A URL that can be read as two different servers is refused with `RIVET_CONFIG_SOURCE_URL_INVALID` (exit 1).** For
  example `u:1234;pwd=y@host`, or a PostgreSQL password with a raw `/` followed by a second `@`. Such a URL could store
  the position of one server under the name of another. The SQL Server form `host:1433;database=db;user=u@srv;password=p`
  is refused with the same text; it could not connect before either. **What to do:** percent-encode `@ / ? # ;` in the
  user and the password, or use the structured fields.
- **`--resume` no longer exports a complete export again because another source's run failed.** Two sources that share an
  export name and a state database shared one run history, so when the run of the second was killed or failed, `rivet run
  --resume` and `rivet apply --resume` of the first wrote all its rows a second time (exit 0). **Now** the history is
  read per source, and the complete export is refused with `RIVET_DEST_ALREADY_COMPLETE` (exit 5) or skipped by `apply`.
  This also holds for a failed run whose URL named another host. **What to do:** nothing; to export again, run without
  `--resume`.
