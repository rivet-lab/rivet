- **`rivet load` into ClickHouse was slower in 0.35.0 than in 0.34.0 when many small files were waiting.**
  For each file it asked the bucket up to eight times, one question after another: twice for the footer and
  again for the bytes. With 100 ms per request, 12 new files took 9.6 s instead of 3.7 s. **Now** a file is
  checked once and then read, and the same load takes 3.8 s; no more than 4 MB of a file waits in memory, as
  before. A file that is written again between its check and its insert is not loaded: the load stops with
  `RIVET_LOAD_RUN_LANDED_DURING_LOAD`. **What to do:** nothing; after such a stop run `rivet load` again.
