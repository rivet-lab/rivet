- **The source layer is its own crate, `rivet-source`, in the same workspace (ADR-0044 step 3,
  first part).** The `Source` trait, the shared source code, the five engine readers and the
  connection seam (`source`, `connect`) move to `crates/rivet-source/`; `rivet` depends on it and
  re-exports each module under its old path. **Now** the compiler refuses an import from those
  modules into a higher layer; commands, stdout, stderr, log targets (`rivet::source::…`,
  `rivet::connect::…`), exit codes and the state are unchanged. **What to do:** nothing; a build
  from source builds every crate with the same `cargo build`.
