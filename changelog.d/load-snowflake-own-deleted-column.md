- **A source column named `__is_deleted` is loaded into Snowflake as it is.** With `mode: full` such a column of your own
  is allowed, but the load read it as rivet's delete flag: an Oracle `NUMBER(1)` column stopped the load with a type
  error, and a NULL in a boolean column became `FALSE` (0.34.0 does the same). **Now** the column keeps its type and its
  NULLs. **What to do:** if you load such a boolean column with NULLs, load the table again.
