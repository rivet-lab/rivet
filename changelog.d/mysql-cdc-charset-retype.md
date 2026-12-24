- **MySQL CDC: a change written before its column was altered could land as another value when the
  column's character set is not UTF-8, exit 0.** Three cases: `ENUM` or `SET` labels outside ASCII
  (`latin1` `ENUM('a','é')`) were read from the catalog, so a change written before they were
  reordered took the wrong label; a text column retyped to `VARBINARY` or `BLOB` delivered the UTF-8 of
  its text and not the bytes the column holds; and a binary column retyped to such a text column
  delivered its raw bytes. **Now** each lands as the server's own conversion makes it. A run that meets
  a binary column, or a text or label in such a character set, opens one more connection and asks once
  for the table's columns. **What to do:** re-baseline a stream where one of these happened.
