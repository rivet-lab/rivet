- **The crash points and the batch runners are named in `rivet-core` (ADR-0044 step 6, preparation).** `UnitPhase`,
  `BatchRunner` and `for_each_unit_phase!` move from `src/pipeline/unit_driver.rs` to `crates/rivet-core/src/runner.rs`,
  and what a runner needs of an engine to the capability seam in `rivet-config` (`RunnerCapabilities`). **Now** the crash
  cells and the runner ledgers read their axes from the lowest crate; commands, stdout, stderr, exit codes, crash hook
  names, files and the state are unchanged. **What to do:** nothing.
