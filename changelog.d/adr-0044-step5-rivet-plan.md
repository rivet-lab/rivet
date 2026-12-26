- **The plan layer is its own crate, `rivet-plan`, in the same workspace (ADR-0044 step 5).** The
  resolved plan of a run, its artifacts, the cursor admission and the plan diagnostics move to
  `crates/rivet-plan/`; the bin hands the plan the engine assembly as a value and re-exports the
  module under its old path. **Now** the compiler refuses an import from the plan into the pipeline,
  the preflight report or an engine module; commands, stdout, stderr, log targets (`rivet::plan::…`),
  exit codes, source statements, delivered files and the state are unchanged. **What to do:**
  nothing; a build from source builds every crate with the same `cargo build`.
