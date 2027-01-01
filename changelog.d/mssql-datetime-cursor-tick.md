- **SQL Server: an export that continues from, or pages by, a `datetime` column no longer loses,
  repeats or refuses rows.** A `datetime` keeps ticks of 1/300 s, and rivet compared it with its
  printed microseconds. In 0.35.0 (older releases were not checked) a `chunk_by_key` of several
  columns with a `datetime` among them **lost rows with exit 0** when a page ended between rows of
  one `datetime`; a `chunk_by_key` on one `datetime` delivered some rows twice with exit 0, or
  stopped with `RIVET_SOURCE_KEYSET_KEY_COARSE`; an incremental run over an unchanged table was
  refused with `RIVET_STATE_CURSOR_PAST_SOURCE` when the newest row ended in 7 ms, and delivered
  that row again on every run when it ended in 3 ms. **Now** the value is compared in the column's
  own type, and a `chunk_checkpoint` run an older release left unfinished over a date and time key
  starts again with a warning instead of going on. A `keyset_incremental` run goes on and loses no
  row; rows the older release wrote twice in it stay. **What to do:** export again every table read
  by a composite `chunk_by_key` with a `datetime` in it. A stored cursor continues as it is; rows
  already delivered twice stay in the destination until it is deduplicated by key or exported again.
