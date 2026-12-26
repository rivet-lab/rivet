- **The shared warehouse load code and each warehouse target are their own crates, `rivet-load`,
  `rivet-load-bigquery`, `rivet-load-snowflake` and `rivet-load-clickhouse`, in the same workspace
  (ADR-0044 step 4, part 2).** The load driver, planning, the ledger and the `Warehouse` interface move
  to `crates/rivet-load/`, each target to its own crate that depends on `rivet-load` and never on
  another target; the bin keeps the choice of target and re-exports every module under its old path.
  **Now** the compiler refuses an import from one target into another; commands, stdout, stderr, log
  targets (`rivet::load::…`), exit codes, warehouse statements, delivered files and the state are
  unchanged. **What to do:** nothing; a build from source builds every crate with the same
  `cargo build`.
