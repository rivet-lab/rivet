- **A repeated incremental run told the operator to delete rows it would not read again.** Every second run of
  `mode: incremental`, `keyset_incremental: true` or MongoDB `resume: true` into the same prefix warned that a
  prior run had completed there and said "clear the prefix (or use a new one) before re-running". Such a run reads
  only what lies past its stored cursor, so clearing the prefix before a load lost the earlier rows, at exit 0.
  **Now** a run that continues from a stored cursor does not print this warning; a run that reads the whole table
  again still does. **What to do:** nothing; do not clear the prefix of such an export before its rows are loaded.
