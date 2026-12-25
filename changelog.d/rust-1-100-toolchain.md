- **Building from source needs Rust 1.95 or newer.** The minimum was 1.94. **Now** `cargo install
  rivet-cli` on 1.94 stops with cargo's own message about the required version, and the released
  binaries, wheels and Docker image are built with Rust 1.100. **What to do:** run `rustup update`
  before `cargo install`; nothing if you use a released binary, a wheel or the image.
