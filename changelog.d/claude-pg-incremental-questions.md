- **An incremental PostgreSQL export asked for the description of its table three times in every run.**
  The cursor check, the column check and the read each asked on their own, and each asked the
  catalog again for the digits of NUMERIC columns. **Now** the table is described once, the read tells
  its own types, and the other catalog questions take one exchange each: 15 exchanges a table
  instead of 31. Twenty small tables over a network with 40 ms of delay take 13.8 s instead of 29.0 s.
  Values, file types and refusals stay the same. **What to do:** nothing.
