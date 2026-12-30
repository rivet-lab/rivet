- **A load into ClickHouse held each file whole in memory, and a connection that broke while a file
  was being sent failed the load.** **Now** rivet sends a file while it reads it from the store, so
  the memory of a load does not follow the size of the files, and an insert whose connection broke
  before the end of the file is sent again, up to five attempts: ClickHouse inserts nothing from
  half a file. An insert whose answer was lost is still not repeated. **What to do:** nothing.
