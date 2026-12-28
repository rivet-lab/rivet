- **CDC on SQL Server held every row of a poll twice.** The driver's rows stayed in memory until the last one of the poll
  was a change, and each change had its own copy of the table's column names. One transaction of 200,000 changes peaked
  at 904 MB, and small transactions of the same size together at 471 MB. **Now** each row is let go as its change is
  made, and the changes of a poll share the names: 438 MB and 260 MB, with the same files. A transaction is still kept
  whole until its last change, and past `RIVET_CDC_MAX_TX_ROWS` or `RIVET_CDC_MAX_TX_BYTES` it goes to disk or is refused
  as before. **What to do:** nothing.
