- **Harness: a live test of two loads of one table missed the lease it waits for.** Since the table
  lease names the server, the test found no holder and failed on every run. **Now** it reads the
  lease of the table on any server. **What to do:** nothing.
