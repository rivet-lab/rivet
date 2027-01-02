- **A `source.mongo.resume: true` export of a collection with whole-number `_id`s could not be loaded.**
  The load refused `_id` as a cursor that lands as text (`RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5),
  and the `columns:` it asked for is refused by the next `rivet run`. **Now** a cursor that is a column
  of the load's key is admitted: the versions of one row share its value, so its order decides nothing.
  The same holds for a table whose key and cursor is a number that lands as text: a bare PostgreSQL
  `numeric` or a bare Oracle `NUMBER`. A cursor outside the key is refused as before. **What to do:**
  nothing; the next load takes the runs already staged.
- **A load could order its view by a text cursor when the table has the same column name in two letter cases.**
  With both `ver` and `VER`, the check of the cursor `VER` looked at `ver`, and the view kept an old version
  of an updated row, exit 0. **Now** the check looks at the column the config names and refuses the load
  (`RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5). **What to do:** follow the message.
- **`rivet check` passed a PostgreSQL export whose cursor is a bare `numeric` outside the key, and `rivet load` refused it after the run.**
  **Now** `check` gives the refusal of the load (`RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT`, exit 5) before
  anything is exported. **What to do:** follow the message.
