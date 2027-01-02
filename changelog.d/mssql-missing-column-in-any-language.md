- **`rivet check` on SQL Server missed a column that does not exist when the server answers in another language.** For a
  login whose language is not English it told the strategy and `ACCEPTABLE` before it refused the export. **Now** it reads
  the server's error number and says that a column in the export's query does not exist, as it does for an English login.
  The exit code stays 1. **What to do:** nothing.
