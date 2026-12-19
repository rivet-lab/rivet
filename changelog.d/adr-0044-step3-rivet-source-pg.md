- **The PostgreSQL source engine is its own crate, `rivet-source-pg` (ADR-0044 step 3, part 3).**
  Its reader, decoders, CDC reader, catalog SQL text and the pinned PostgreSQL reads
  (`source::postgres`, `connect::postgres`) move to `crates/rivet-source-pg/`, which depends on
  `rivet-source` and the crates below it only; `rivet` re-exports both under their old paths.
  **Now** the manifest refuses a dependency of this engine on another engine or on the binary;
  commands, stdout, stderr, log targets (`rivet::source::postgres::…`, `rivet::connect::postgres`),
  exit codes and the state are unchanged. **What to do:** nothing.
