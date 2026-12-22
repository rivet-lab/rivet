- **The Oracle engine is its own crate, `rivet-source-oracle`, in the same workspace (ADR-0044 step 3,
  third part).** The Oracle reader, decoders, LogMiner CDC reader and catalog SQL move from
  `crates/rivet-source/` to `crates/rivet-source-oracle/`, which depends on `rivet-source` and the
  crates below it only; the `oracle` feature of `rivet` enables it and `rivet` re-exports it under its
  old path. **Now** the compiler refuses an import from shared source code into the Oracle engine;
  commands, stdout, stderr, log targets (`rivet::source::oracle…`), exit codes and the state are
  unchanged. **What to do:** nothing; `cargo build --no-default-features --features jemalloc` still
  builds without Oracle.
