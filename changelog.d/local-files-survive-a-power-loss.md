- **A power loss right after a successful run could lose rows from a local destination, at exit 0.**
  Local files (parts, `manifest.json`, `_SUCCESS`) and the `cdc.checkpoint` file were renamed into
  place without waiting for the disk, while the stored cursor or position was already on it: after
  the restart a part was empty and the next run continued past its rows, in `mode: cdc` and
  `mode: incremental`, on every source. On some file systems the checkpoint itself came back empty
  and the next run refused it. **Now** each of these files and its name are on the disk before
  progress is stored. A run that writes very many small parts, or `rivet cdc --checkpoint` printing
  very many small transactions, waits for the disk once per file; other runs take the same time.
  **What to do:** nothing.
