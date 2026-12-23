- **A query that fails while its rows are being read reports Oracle's own error.** With the driver
  `oracledb 26.0.0-beta.4` such a query could end in "unknown TTC message type", an invalid UTF-8
  message, or a crash. **Now** rivet uses `26.0.0-beta.7` and prints the server's error, for example
  `ORA-01476`. A session ended by the server's idle limit (`ORA-02396`) is now retried as a lost
  connection. **What to do:** nothing.
