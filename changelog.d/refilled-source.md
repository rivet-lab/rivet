- **An incremental export over a source table that was emptied and filled again said it was up to date.**
  The stored cursor stood past every row, so no new row was ever delivered, at exit 0. **Now** a run
  of an `incremental`, `keyset_incremental` or MongoDB `resume` export that reads no row looks for one
  at or past its cursor, and `rivet check` and `rivet plan` do too; when the source holds none, they
  stop with `RIVET_STATE_CURSOR_PAST_SOURCE` (exit 5) and the cursor is kept. Deleting only the newest
  row stops the export as well. **What to do:** after such a delete, `rivet state accept -c <config>
  --export <name>` moves the cursor back to the newest row left; after a refill, `rivet state reset`
  starts over with a full pass, whose load replaces the warehouse rows that have the same key. Not
  noticed: a refill that already reached past the cursor, and an emptied source of a `query:` that
  reads more than one table or renames its cursor column.
