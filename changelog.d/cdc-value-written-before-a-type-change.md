- **Behaviour change: a CDC value written before its column's type was altered lands as the server converts it.**
  When a column was altered between a write and the run that read it, the change could be delivered as its log
  form read by the new type, at exit 0: on PostgreSQL a `uuid` or `bytea` turned into text gave raw bytes and a
  `timestamptz` lost its offset; on MySQL a `DATE` turned into text gained ` 00:00:00` and a `FLOAT` its long
  digits; on SQL Server the same happened between the `ALTER` and the capture job's own. **Now** PostgreSQL casts
  the value itself, MySQL's conversions are reproduced where that is exact, and a SQL Server run waits for the
  capture job. A value that cannot be had this way stops the run with `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`, or
  with `RIVET_SOURCE_CDC_PREREQUISITE` when the capture job does not catch up in a minute. **What to do after
  such a stop:** alter the column back, run until the stream has caught up, alter it again; or start the capture
  job. Cost: one more catalog read per captured table a run on PostgreSQL, one query at open on MySQL, one per
  poll that holds changes on SQL Server. Oracle refused such a change before, and MongoDB delivers it as written;
  neither is changed.
