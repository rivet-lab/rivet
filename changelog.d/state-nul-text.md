- **With the state in PostgreSQL, an export whose text cursor or key held a NUL character (U+0000) failed on every run.**
  PostgreSQL text cannot hold the character, so the run delivered its files and could not store where it stopped: `invalid
  byte sequence for encoding "UTF8": 0x00`. It could happen with MySQL, SQL Server and Oracle sources; a SQLite state was
  not affected, but `rivet state copy` of such a state was refused. **Now** such a text is stored escaped, behind the
  prefix `rivet:escaped:`, and read back as it was. **What to do:** nothing.
