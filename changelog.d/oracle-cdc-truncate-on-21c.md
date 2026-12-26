- **Oracle CDC passed over a `TRUNCATE` of a captured table on Oracle 21c.** The run exited 0 and the
  removed rows stayed in the destination: that server's LogMiner gives a DDL no commit SCN, and rivet
  dropped such a row. **Now** the run stops with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), as it already did on
  26ai. **What to do:** if a captured table on a 21c server was truncated, re-baseline the stream.
