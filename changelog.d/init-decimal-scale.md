- **`rivet init` writes a decimal that `rivet run` accepts for a column whose scale is larger than its precision or
  negative.** `NUMBER(5,7)` was written as `decimal(5,7)` and `numeric(5,-2)` on PostgreSQL as `decimal(5,2046)`,
  which the run refused, and `NUMBER(36,-2)` on Oracle as `decimal(38,18)`, too small for its values. **Now** the line is
  `decimal(7,7)`, `decimal(7,0)` and `decimal(38,0)`; a column that no such decimal holds gets no line and is exported
  as text. **What to do:** nothing; correct such a line by hand in a config an earlier `init` wrote.
