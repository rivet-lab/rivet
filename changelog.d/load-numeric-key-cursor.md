- **A `source.mongo.resume: true` export of a collection with whole-number `_id`s could not be loaded.**
  The load refused `_id` as a cursor that lands as text (`RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5),
  and the `columns:` it asked for is refused by the next `rivet run`. **Now** a cursor that is a column
  of the load's key is admitted: the versions of one row share its value, so its order decides nothing.
  The same holds for a table whose key and cursor is a number that lands as text: a bare PostgreSQL
  `numeric` or a bare Oracle `NUMBER`. A cursor outside the key is refused as before. **What to do:**
  nothing; the next load takes the runs already staged.
