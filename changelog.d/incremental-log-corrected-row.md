- **A row inserted into `<table>__changes` to correct an incremental load could stay hidden.** The
  view and `rivet compact` pick the greatest cursor per key, so a corrected row with the same or an
  older `cursor_column` value lost to the wrong one. **Now** such a row can carry `__pos` (the cursor
  value it replaces, as text) and `__seq` (1 or more, above every `__seq` the log holds): it wins
  over every version up to that cursor. The next load with a greater cursor wins over it, and so does
  a whole table read again. **What to do:** nothing; an existing view takes the
  new order at its next load.
