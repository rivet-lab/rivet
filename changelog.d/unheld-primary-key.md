- **Rows were lost where the source table's primary key is not held by the server.** A key that is
  switched off (Oracle `DISABLE`, SQL Server `ALTER INDEX ... DISABLE`), one added with `NOVALIDATE`,
  and the key of a PostgreSQL parent table with `INHERITS` children can repeat. `rivet load` of an
  incremental or CDC export still merged rows by it, and a `chunk_by_key` list (on PostgreSQL a
  single key too) read past the second row of a page end; both exited 0. 0.35.0 does this. **Now**
  such a key does not count: `chunk_by_key` stops with `RIVET_PLAN_CHUNK_KEY_UNUSABLE`, and a load
  without `pk:` stops with `RIVET_LOAD_PRIMARY_KEY_MISSING` and leaves the warehouse as it was. Ranges
  over an integer key (`chunk_column:`, or `mode: chunked` alone) read as before. **What to do:** when
  a load stops, write the columns that tell the rows apart in the export's `load:` block
  (`pk: [region, id]`); the next load rebuilds the table from its change log with the rows that were
  missing. A `pk:` you wrote yourself is taken as it is.
