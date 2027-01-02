- **A SQL Server run set the lock limit of its session again before every table, and could take it back in between.** Each
  `SET LOCK_TIMEOUT` is a request of its own: 20 tables took 171 requests in 0.35.0. **Now** the limit is sent only when
  the next statement needs another one than the session has, so the same run takes 151. The limits themselves act as
  before. **What to do:** nothing.
