- **Oracle: two values rivet refused are delivered.** An `INTERVAL DAY TO SECOND(7..9)` with a
  fraction finer than a microsecond stopped the run, though the column is text that holds it.
  A `NUMBER` of exactly `1E125` stopped a batch run as infinity, while a CDC run delivered it.
  **Now** the interval has nine fraction digits when it needs them (`P1DT2H3M4.000000005S`), six
  otherwise as before, and `1E125` is told from infinity, which is still refused.
  **What to do:** nothing; a `TO_CHAR(col)` written for these values keeps working. Its text is not
  the one rivet gives (`-000000001 12:34:06.000000000` against `P-1DT-12H-34M-6S`), so if you remove it
  from an incremental or CDC export, reload the whole table: `rivet state reset` for an incremental
  one, a new baseline for a CDC one. Otherwise old and new rows hold two forms in one column.
