- **The config and state layers are their own crates, `rivet-config` and `rivet-state`, in the
  same workspace (ADR-0044 step 2).** The config model, tuning profiles, enrichment, quality
  checks and the run journal move to `crates/rivet-config/`, the state store to
  `crates/rivet-state/`; `rivet` depends on both and re-exports each module under its old path.
  **Now** the compiler refuses an import from those modules into a higher layer; commands,
  stdout, stderr, log targets (`rivet::config::…`, `rivet::state::…`), exit codes and the state
  are unchanged. **What to do:** nothing; a build from source builds every crate with the same
  `cargo build`.
