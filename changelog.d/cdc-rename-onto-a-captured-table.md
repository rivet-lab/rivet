- **A rename that replaced a captured collection or table was delivered as if nothing had
  happened.** MongoDB `renameCollection` of another collection onto a captured one with
  `dropTarget: true`, and on MySQL without `columns_from: grants` a `RENAME TABLE` or
  `ALTER TABLE ... RENAME` whose old or new name is a captured table, ended with exit 0. The
  destination kept the rows the replaced table held and never received the rows of the table
  now under the name (#1356). **Now** the run stops before the statement with
  `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), naming the collection or table, and the checkpoint
  stays before it. **What to do:** re-baseline the export as the message says. A rename between
  collections or tables the export does not capture is read as before.
