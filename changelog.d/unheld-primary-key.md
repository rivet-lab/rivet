- **Rows were lost where the source table's primary key is not held by the server.** A key that is
  switched off (Oracle `DISABLE`, SQL Server `ALTER INDEX ... DISABLE`), one added with `NOVALIDATE`,
  and the key of a PostgreSQL parent table with `INHERITS` children or of a MySQL MERGE table can
  repeat. `rivet load` of an
  incremental or CDC export still merged rows by it, and a `chunk_by_key` list (on PostgreSQL a
  single key too) read past the second row of a page end; both exited 0. 0.35.0 does this. **Now**
  such a key does not count: `chunk_by_key` stops with `RIVET_PLAN_CHUNK_KEY_UNUSABLE`, and a load
  without `pk:` stops with `RIVET_LOAD_PRIMARY_KEY_MISSING` and leaves the warehouse as it was. Ranges
  over an integer key (`chunk_column:`, or `mode: chunked` alone) read as before, and so does a
  TimescaleDB hypertable, whose key covers its chunks. **What to do:** when
  a load stops, write the columns that tell the rows apart in the export's `load:` block
  (`pk: [region, id]`); the next load rebuilds the table from its change log with the rows that were
  missing. A `pk:` you wrote yourself is taken as it is. Files that 0.35.0 wrote and did not load carry
  the key it took, so the first load after the upgrade still merges by it; the next one stops, and
  `pk:` brings those rows back too.
- **A PostgreSQL primary key with `INCLUDE` was read with the columns it only carries.** A load
  merged by `(id, v)` for `PRIMARY KEY (id) INCLUDE (v)`, so each row whose `v` changed stood twice
  in the warehouse, exit 0. **Now** the key is `id`.
- **PostgreSQL 18: `chunk_by_key` lost rows where `NOT NULL` was added with `NOT VALID`.** The column
  still holds the NULLs it had, and no page reads them. **Now** it stops with
  `RIVET_PLAN_CHUNK_KEY_UNUSABLE`; fill the NULLs and run `ALTER TABLE ... VALIDATE CONSTRAINT`.
