- **CDC on SQL Server held every change of a poll, and so every change of a large transaction, in memory.** One
  transaction of 600,000 rows took 840 MB and one of 1,200,000 rows took 1,650 MB. **Now** the first 5,000 rows or
  16 MiB stay in memory and more goes to a file under `.rivet-spill` beside the checkpoint, as on MySQL and PostgreSQL:
  74 and 79 MB, with the same files and in the same time. A transaction is still one part, and the position moves after
  the part and its manifest, as before. **Behaviour change:** `RIVET_CDC_SPILL_DIR` unset or empty now spills on SQL
  Server, so a poll past `RIVET_CDC_MAX_TX_ROWS` or `RIVET_CDC_MAX_TX_BYTES` is delivered instead of refused;
  `RIVET_CDC_SPILL_DIR=0` restores the refusal. **What to do:** leave free disk beside the checkpoint for the largest
  transaction, or point `RIVET_CDC_SPILL_DIR` at a directory with room; if the directory cannot be used, rivet warns and
  keeps the changes in memory.
