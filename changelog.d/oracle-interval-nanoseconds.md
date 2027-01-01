- **Oracle: two values rivet refused are delivered.** An `INTERVAL DAY TO SECOND(7..9)` with a
  fraction finer than a microsecond stopped the run, though the column is text that holds it.
  A `NUMBER` of exactly `1E125` stopped a batch run as infinity, while a CDC run delivered it.
  **Now** the interval has nine fraction digits when it needs them (`P1DT2H3M4.000000005S`), six
  otherwise as before, and `1E125` is told from infinity, which is still refused.
  **What to do:** a `TO_CHAR(col)` written for these values can go; it keeps working.
