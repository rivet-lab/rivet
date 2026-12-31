- **PostgreSQL CDC wrote changes older than a new baseline over its rows.** When the slot was there before the run that
  takes the baseline (made by hand, or kept through a re-baseline), the changes it still held were replayed after the
  baseline, exit 0. A column added with a `DEFAULT` in between became NULL in the rows changed before the `ALTER`
  (0.34.0 does the same). **Now** a stream that starts over moves its slot to the present before it reads the tables.
  **What to do:** if you took a baseline over an existing slot around an `ADD COLUMN`, look for NULLs in that column;
  where there are any, re-baseline the stream.
