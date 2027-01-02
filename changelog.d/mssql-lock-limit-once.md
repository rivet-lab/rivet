- **A SQL Server run set the lock limit of its session again before every table, and could take it back in between.** Each
  `SET LOCK_TIMEOUT` is a request of its own: 20 tables took 171 requests in 0.35.0. **Now** SQL Server and MySQL are sent
  the limit only when the next statement needs another one than the session has, so the same run takes 151, and a MySQL
  key read with `parallel: 2` of five tables 2250 requests instead of 2550. **What to do:** nothing.
