- **Behaviour change: a MySQL CDC stream stops at a table swapped in by hand under the name of a tool's copy.** A
  captured table `t` replaced by a table a person made and filled as `_t_new` or `_t_gho` was taken for the swap of
  pt-online-schema-change or gh-ost: the stream went on with exit 0, and the rows the new table already held were
  never delivered. **Now** the tool is told by what it writes to the binary log (the comment `/* gh-ost */`, the
  triggers `pt_osc_...`), and a swap by hand is refused with `RIVET_SOURCE_CDC_TRUNCATED` (exit 5), as one under any
  other name is. The checkpoint keeps who made a copy, so a run that starts between the making and the swap knows
  it, and a retry after the stop stops again. Where the log the stream has read shows neither the tool nor how the
  copy was made, the stream goes on with a warning. **What to do:** after a stop, re-baseline as the message says.
