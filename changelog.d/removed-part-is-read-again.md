- **A delivered file that was removed cost the whole export.** `rivet run --resume` and `rivet apply --resume`
  refused a finished export with a gone file (`RIVET_DEST_COMMITTED_PART_GONE`), and the only way out was a full
  export into another prefix. **Now** they read the rows of that file again: the chunk, the page, or the rows of
  that one run, as the source holds them now, and put them in the manifest of the run that delivered them; an
  incremental export then goes on with its new rows. The refusal stays where no record tells which rows the file
  held, for example `mode: full`. **What to do:** after a file is lost, run `rivet run --resume`. A row deleted
  from the source since is then absent, and a row changed since has its new values.
