- **Behaviour change: two databases whose names differ only in letter case keep their progress apart.** The
  state keys a source by its database name in lower case. When the `url:` of an incremental export moved from
  `LabApp` to `labapp` and the server held both, the run went on from the cursor of the first database, left
  out every row of the second one below it and ended with exit 0. **Now** the database is compared as the
  server holds it (PostgreSQL, SQL Server) or as the URL spells it (MySQL), and another one is refused as
  another stream: `RIVET_STATE_CURSOR_STREAM_MISMATCH`, or `RIVET_STATE_RUN_SHAPE_CHANGED` for an interrupted
  chunked run. Progress written by an older release is bound to the database of the first run after the
  upgrade. An Oracle service name and a MongoDB database have no such pair. **What to do:** nothing, unless the
  stop appears; then restore the URL, or use `rivet state reset` or `rivet state accept` as the message says.
  A MySQL server that ignores the letter case of names stops once too when only the spelling in the URL
  changes, and `rivet state accept` keeps the cursor.
