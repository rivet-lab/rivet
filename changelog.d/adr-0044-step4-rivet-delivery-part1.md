- **The file formats, storage destinations and run manifest are their own crate, `rivet-delivery`, in the
  same workspace (ADR-0044 step 4, part 1).** The Parquet and CSV writers, the local, S3, GCS, Azure
  and stdout destinations and the run manifest move to `crates/rivet-delivery/`; `rivet` depends on it
  and re-exports each module under its old path. **Now** the compiler refuses an import from those
  modules into a higher layer; commands, stdout, stderr, log targets (`rivet::destination::…`),
  exit codes, delivered files, manifests and the state are unchanged. **What to do:** nothing; a
  build from source builds every crate with the same `cargo build`.
