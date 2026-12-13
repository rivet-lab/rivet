//! The shared live-test skip recorder, defined once in `src/skip_log.rs`.

#[path = "../../src/skip_log.rs"]
mod skip_log;
pub use skip_log::skip_live;
