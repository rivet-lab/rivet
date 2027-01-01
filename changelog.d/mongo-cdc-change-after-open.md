- **A MongoDB CDC run with `until_current: true`, the default, could lose a change without an error.**
  Affected: 0.35.0 only. A change made after the run opened, followed by a quiet moment, was read,
  left for the next run, and then passed by the saved checkpoint, so no run delivered it. **Now** the
  run stops reading at the first such change, and the checkpoint stays before it. **What to do:** if
  you ran MongoDB CDC on 0.35.0, compare the target with the source. Where a change is missing, take
  a new baseline: `cdc.initial: snapshot`, a new `cdc.checkpoint` and a new `destination.prefix`.
