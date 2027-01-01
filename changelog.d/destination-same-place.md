- **An export went on in a new place after its old one was left behind, with exit 0.** Two checks that compare the
  destination with the place the stored progress was made for missed a case each. An upgrade from before 0.32 moves a
  relative `path` beside the config, and the refusal for it did not see the files of a `{date}` path, of a
  `partition_by` export, of an export split into parts, or of a change stream. And `{date}` replaced by a fixed folder counted as the
  same destination. In both cases the new place got only the new rows. **Now** both checks use one rule for what is
  the same place: the first stops with `RIVET_DEST_RELATIVE_PATH_MOVED`, the second with
  `RIVET_STATE_CURSOR_DESTINATION_MISMATCH` (exit 5). **What to do:** move the files beside the config or make the path
  absolute; for a changed folder put the old path back, or run `rivet state reset` for a full pass.
- **A PostgreSQL change stream with `initial: snapshot`, no `checkpoint:` and `{date}`, `{export}` or `{table}` in its destination was refused from the second run
  on.** It stopped with `RIVET_SOURCE_CDC_LOG_GAP` although no change was lost, and neither `rivet state accept` nor
  `rivet state reset` helped. **Now** the stream goes on, also one that 0.35.0 stopped. **What to do:** nothing.
