- **CDC on PostgreSQL held every change of a slot read, and so every change of a transaction, in memory.** One
  transaction of 600,000 rows took 991 MB through `pgoutput` and 1,859 MB through `test_decoding`, one of 1,200,000 rows
  took 1,954 MB and was refused through `test_decoding` (`RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE`), and 600,000 small
  changes took 173 and 280 MB. **Now** the first 5,000 rows or 16 MiB stay in memory and the rest waits in a file under
  `.rivet-spill` beside the checkpoint, as on MySQL: 82 and 83 MB for 600,000 rows, 89 and 95 MB for 1,200,000, 74 and
  87 MB for small changes, with the same files. A transaction is still one part, nothing of it reaches the destination
  before its COMMIT, and the slot moves after the part and its manifest, as before. A large transaction takes about 10%
  longer through `pgoutput` and about 17% longer through `test_decoding`. **Behaviour change:** `RIVET_CDC_SPILL_DIR`
  unset or empty now spills on PostgreSQL (it used to mean off), so a transaction past `RIVET_CDC_MAX_TX_ROWS` or
  `RIVET_CDC_MAX_TX_BYTES` is delivered instead of refused; `RIVET_CDC_SPILL_DIR=0` restores the refusal. **What to do:**
  leave free disk beside the checkpoint for two copies of the largest transaction, or point `RIVET_CDC_SPILL_DIR` at a
  directory with room; if the directory cannot be used, rivet warns and keeps the changes in memory.
