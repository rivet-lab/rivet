- **`--resume` over a delivery whose files were taken away no longer claims that the prefix holds `_SUCCESS`.** The
  refusal `RIVET_DEST_COMMITTED_PART_GONE` said so even when a later failed run had removed the marker or the whole
  prefix was empty. **Now** it says that parts of the last successful run are gone or changed, and names them. The
  exit code (5) and the way out are the same. **What to do:** nothing.
