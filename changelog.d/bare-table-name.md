- **A `table:` written without a schema is now planned as the login reads it; before, a chunked export could lose rows
  at exit 0 (PostgreSQL, SQL Server).** When `public` (or `dbo`) and the login's own schema both held a table of that
  name, `rivet` looked up the chunk key in `public` / `dbo` while the export read the login's table. A `chunk_by_key`
  column that is unique in the first and repeats in the second was accepted, and the repeated rows beyond a page
  boundary were skipped: `check` said good and the run exited 0. On SQL Server a nullable `cursor_column` was accepted
  the same way, and a decimal could take the scale of the other table. **Now** every catalog question is asked about
  the table the login's `SELECT` finds: such a key is refused with `RIVET_PLAN_CHUNK_KEY_UNUSABLE`, such a cursor with
  `RIVET_PLAN_CURSOR_NULLABLE`, and a table that only the login's schema holds can be chunked. A chunked export of a
  keyless table that names no key is refused too, as it always was with the schema written; it used to be split by the
  other table's key. MySQL and Oracle were not affected. **What to do:** if an export names its table without a
  schema, pages by a key or a cursor, and the same name exists in two schemas, run it again in full after the update.
  Writing `table: schema.table` avoids the problem on older versions.
- **A MySQL URL without a database no longer crashes `check` and `run` of a chunked export (exit 101).** **Now**
  `table: db.table` is exported, and a bare `table:` is refused with `RIVET_CONFIG_SOURCE_URL_INVALID`, which says
  to write the database in `table:` or in `source.url`.
