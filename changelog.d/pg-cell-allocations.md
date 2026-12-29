- **PostgreSQL exports copied values they only needed to read.** Every integer cell built the name of its type for a
  message that is almost never printed, and every `uuid`, `bytea`, enum and `numeric` cell was copied or turned into
  text on its way to the file. **Now** they are read in place. The files hold the same values. **What to do:** nothing.
