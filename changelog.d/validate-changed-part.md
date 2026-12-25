- **`rivet validate` passed some damaged files.** Behaviour change. On a store that lists no MD5 (local disk, S3) a
  file changed after the run, with its size kept, could still give `PASSED` and exit 0: a changed cell in a CSV part,
  a damaged footer or `_rivet_row_hash` cell in a Parquet part, a damaged change file of a CDC export. A few changes
  crashed the command (exit 101). **Now** `rivet validate` at `--depth full` (the default) compares every part it reads
  with the fingerprint the run recorded in the manifest, before it opens the part, and stops with
  `RIVET_VERIFY_PART_CHECKSUM_MISMATCH` (exit 3). Damage that was already found as `RIVET_VERIFY_VALUE_CHECKSUM`,
  `RIVET_VERIFY_PART_ROW_COUNT` or `RIVET_VERIFY_CDC_POSITION` gets this code too, with the same exit. No part is read
  more often than before. **What to do:** restore the file from a backup, or export it again.
