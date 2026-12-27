### Changed

- **A server that accepts the connection and stays silent no longer holds rivet without end
  (behaviour change).** PostgreSQL (source and state store), MySQL and Oracle waited for as long
  as the socket stayed open, for example behind a dead proxy or a stuck listener. One connect now
  waits at most 60 seconds for the login, then fails with `RIVET_SOURCE_CONNECT_FAILED`, "no answer
  from host:port", and is retried as before. SQL Server (15 s) and MongoDB (10 s) already had a
  bound. An address that does not take the TCP connection at all is given up after 15 seconds
  instead of about 135 on PostgreSQL, MySQL, SQL Server and Oracle. If your server needs longer
  to wake up, set `connect_timeout=<seconds>` in a PostgreSQL URL or
  `tcp_connect_timeout_ms=<milliseconds>` in a MySQL URL: a value over 60 seconds is also the
  longest wait for the login.
