- **Known issue: on an Oracle server short of shared pool memory, a CDC run reads more of the dictionary than in
  0.34.0.** Such a server drops the descriptions of tables from memory and reads them again in every run. A CDC run
  then reads tens of thousands of logical blocks instead of hundreds, 1.3 to 2.3 times as many as 0.34.0 did on the
  same server (measured on Oracle 26ai Free). The delivered data is the same, and the run took about as long.
  LogMiner itself reads 10,000 blocks or more there, with or without rivet. With enough memory a run reads hundreds
  of blocks, as before. **How to tell:** `SELECT SUM(getmisses) FROM v$rowcache` in `CDB$ROOT` grows by hundreds or
  thousands over every CDC run, not only over the first one after the server started. **What to do:** give the shared
  pool more memory (`shared_pool_size`, which is a lower bound when `sga_target` is set). A later release will ask
  the dictionary for less.
