- **SQL Server: an export that continues from, or pages by, a `datetime` column no longer stops or
  repeats rows.** A `datetime` keeps ticks of 1/300 s, and rivet compared it with its printed
  microseconds. In 0.35.0 (older releases were not checked) an incremental run over an unchanged
  table was refused with `RIVET_STATE_CURSOR_PAST_SOURCE` when the newest row ended in 7 ms, and
  delivered that row again on every run when it ended in 3 ms; `chunk_by_key` on a `datetime`
  delivered some rows twice with exit 0, or stopped with `RIVET_SOURCE_KEYSET_KEY_COARSE`. **Now**
  the value is compared in the column's own type. **What to do:** nothing for the cursor, a stored
  one continues as it is; rows already delivered twice stay in the destination until it is
  deduplicated by key or exported again in full.
