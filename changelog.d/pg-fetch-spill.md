- **A PostgreSQL export no longer spills its fetches to temp files on the source.** The server holds the rows of one
  `FETCH` in `work_mem` and rounds each up to a power of two; rivet sized the fetch by the plain row width, so rows
  between two powers outgrew `work_mem` and every fetch went through a temp file: a 618 MB table cost the source
  550 MB of temp writes, with a `temp_bytes spill` warning (see #1861). **Now** the fetch leaves room for the rounding.
  **What to do:** nothing; a `tuning.batch_size` set to silence the warning can go.
