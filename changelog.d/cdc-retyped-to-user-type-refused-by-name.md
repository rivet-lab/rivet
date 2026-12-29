- **A PostgreSQL CDC run stopped with `current transaction is aborted` where a column was turned into
  an enum that lacks a value written earlier.** Never released: it came with the catalog question for
  all captured tables. The run also stopped where only the row's old value was missing from the enum,
  which must be delivered. Nothing wrong was written. **Now** the run names the column and the way
  back, as before, and a change that holds such a value only as the old one is delivered. **What to
  do:** nothing.
