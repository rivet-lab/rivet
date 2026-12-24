- **A row inserted into `<table>__changes` to correct an incremental load could stay hidden.** The
  view and `rivet compact` pick the greatest cursor per key, so a corrected row with the same or an
  older `cursor_column` value lost to the wrong one. **Now** such a row can carry `__pos` (the cursor
  value it replaces, as text) and `__seq` (1, 2, … for repeated corrections): it wins over every
  version up to that cursor, and the next load with a greater cursor wins over it. Rows that `rivet
  load` writes carry neither and rank as before. **What to do:** nothing; an existing view takes the
  new order at its next load.
