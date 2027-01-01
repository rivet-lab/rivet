- **Oracle CDC refused a whole table for one `INTERVAL` or `ROWID` column.** LogMiner gives both exactly, but rivet
  stopped with `RIVET_SOURCE_CDC_TABLE_UNSUPPORTED`. **Now** a change stream delivers `INTERVAL YEAR TO MONTH`,
  `INTERVAL DAY TO SECOND` and `ROWID` with the values of a batch export. An interval finer than a microsecond stops
  the stream with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, as it stops a batch export. `UROWID` is still refused, because
  LogMiner returns no value for it. **What to do:** nothing; a table you left out for such a column can be added to
  the stream.
