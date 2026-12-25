//! Resolution of `SourceTuning` from YAML ([`profile`]), schema-based memory estimation ([`memory`]) and live batch sizing ([`adaptive`]).

mod adaptive;
pub(crate) mod memory;
mod profile;

/// The governor's sampling seam: production samples through `MonitorPressure` (crates/rivet-pipeline/src/pipeline/governor.rs), a test through a fake sampler.
pub use adaptive::PressureSource;
pub use adaptive::{
    ADAPTIVE_SAMPLE_INTERVAL, BlindSignal, DecisionCause, Governor, next_adaptive_batch_size,
};
pub use memory::estimate_row_bytes;
pub(crate) use memory::rows_within;
pub use profile::retry_backoff_ms;
pub use profile::{
    BatchMemoryPolicy, SourceTuning, StatementLimits, TuningConfig, TuningProfile,
    merge_tuning_config,
};
