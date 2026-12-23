- **`cargo install rivet-cli` would have stopped at 0.34.0: `rivet-cli` now depends on workspace crates
  that crates.io does not hold.** **Now** each release publishes them too, as `rivet-cli-core`,
  `rivet-cli-config` and so on, all at the version of `rivet-cli`. They are internal and have no stable
  API. **What to do:** nothing; do not depend on them directly.
