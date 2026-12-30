- **Oracle CDC asked LogMiner three questions for every column of every change.** On a wide table
  nearly all of the capture time went there (0.34.0 does this too). **Now** rivet reads the SQL text
  LogMiner prints for the change, once, and asks column by column only when that text has a shape it
  does not know. The delivered values are the same. **What to do:** nothing.
