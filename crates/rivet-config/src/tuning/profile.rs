//! The three tuning profiles (`Fast`, `Balanced`, `Safe`) and the resolved `SourceTuning` config.

use arrow::datatypes::SchemaRef;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::tuning::memory::{
    DEFAULT_BATCH_TARGET_MB, compute_batch_size_from_memory, estimate_row_bytes,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceTuning {
    pub batch_size: usize,
    pub batch_size_memory_mb: Option<usize>,
    pub throttle_ms: u64,
    pub statement_timeout_s: u64,
    pub max_retries: u32,
    pub retry_backoff_ms: u64,
    pub lock_timeout_s: u64,
    /// RSS limit in MB before chunk processing throttles. `0` = no limit (disabled).
    pub memory_threshold_mb: usize,
    /// Hard cap on a single Arrow batch in MB. `None` = no cap.
    pub max_batch_memory_mb: Option<usize>,
    pub on_batch_memory_exceeded: BatchMemoryPolicy,
    /// Sample DB pressure every [`super::ADAPTIVE_SAMPLE_INTERVAL`] batches and adapt the fetch size; default false.
    pub adaptive: bool,
    /// Lowest worker count the concurrency governor backs down to when `adaptive` is on; `None` means 1.
    pub min_parallel: Option<usize>,
    /// Ceiling on a single value in MB: a larger one stops the run with `RIVET_SOURCE_VALUE_TOO_LARGE`; 0 or `None` disables it.
    pub max_value_mb: Option<usize>,
    configured_profile: TuningProfile,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TuningProfile {
    Fast,
    Balanced,
    Safe,
}

/// Action taken when a single Arrow batch exceeds `max_batch_memory_mb`.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum BatchMemoryPolicy {
    /// Log a warning and continue. (default)
    #[default]
    Warn,
    /// Return an error — the export fails immediately.
    Fail,
    /// Split the oversized batch in half recursively until each sub-batch fits,
    /// then process them individually. Transparent to the rest of the pipeline.
    AutoShrink,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct TuningConfig {
    pub profile: Option<TuningProfile>,
    pub batch_size: Option<usize>,
    /// Target memory per batch in MB. Mutually exclusive with batch_size.
    pub batch_size_memory_mb: Option<usize>,
    pub throttle_ms: Option<u64>,
    pub statement_timeout_s: Option<u64>,
    pub max_retries: Option<u32>,
    pub retry_backoff_ms: Option<u64>,
    pub lock_timeout_s: Option<u64>,
    pub memory_threshold_mb: Option<usize>,
    /// Hard cap on Arrow batch memory in MB. When a batch exceeds this limit,
    /// `on_batch_memory_exceeded` determines the response.
    pub max_batch_memory_mb: Option<usize>,
    /// Policy applied when a batch exceeds `max_batch_memory_mb`. Default: `warn`.
    pub on_batch_memory_exceeded: Option<BatchMemoryPolicy>,
    /// Enable real-time batch size adaptation based on DB pressure metrics.
    /// The batch loop samples the export's OWN extraction pressure: Postgres
    /// `pg_stat_bgwriter` checkpoint pressure; MySQL the read-spill pair
    /// `Created_tmp_disk_tables` and `Innodb_buffer_pool_wait_free`. SQL Server
    /// takes no batch sample — its batch size comes from the memory cap alone.
    ///
    /// It also arms the OPT-2 concurrency governor when `parallel > 1`. The
    /// governor samples a DIFFERENT, write-driven signal on its own monitoring
    /// connection — one a read-only export cannot inflate, so it can never shed
    /// its own workers over its own reads: Postgres `checkpoints_req`, MySQL
    /// `Innodb_log_waits`, SQL Server `Log Flush Waits/sec` (`_Total`).
    pub adaptive: Option<bool>,
    /// Floor for the concurrency governor (lowest parallelism under pressure).
    /// Default 1. Ceiling is the export's `parallel`.
    pub min_parallel: Option<usize>,
    /// Hard per-value size ceiling in MB. A single text/JSON/blob cell larger
    /// than this aborts the run with `RIVET_SOURCE_VALUE_TOO_LARGE`. `0` disables the
    /// guard. Default: 256.
    pub max_value_mb: Option<usize>,
}

/// Layer `export` on top of `source`, field by field; `None` only when both inputs are `None`.
pub fn merge_tuning_config(
    source: Option<&TuningConfig>,
    export: Option<&TuningConfig>,
) -> Option<TuningConfig> {
    match (source, export) {
        (None, None) => None,
        (Some(s), None) => Some(s.clone()),
        (None, Some(e)) => Some(e.clone()),
        (Some(s), Some(e)) => Some(TuningConfig {
            profile: e.profile.or(s.profile),
            batch_size: e.batch_size.or(s.batch_size),
            batch_size_memory_mb: e.batch_size_memory_mb.or(s.batch_size_memory_mb),
            throttle_ms: e.throttle_ms.or(s.throttle_ms),
            statement_timeout_s: e.statement_timeout_s.or(s.statement_timeout_s),
            max_retries: e.max_retries.or(s.max_retries),
            retry_backoff_ms: e.retry_backoff_ms.or(s.retry_backoff_ms),
            lock_timeout_s: e.lock_timeout_s.or(s.lock_timeout_s),
            memory_threshold_mb: e.memory_threshold_mb.or(s.memory_threshold_mb),
            max_batch_memory_mb: e.max_batch_memory_mb.or(s.max_batch_memory_mb),
            on_batch_memory_exceeded: e.on_batch_memory_exceeded.or(s.on_batch_memory_exceeded),
            adaptive: e.adaptive.or(s.adaptive),
            min_parallel: e.min_parallel.or(s.min_parallel),
            max_value_mb: e.max_value_mb.or(s.max_value_mb),
        }),
    }
}

/// The time limits one export puts on the statements it sends (0 = none).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementLimits {
    pub statement_timeout_s: u64,
    pub lock_timeout_s: u64,
}

impl SourceTuning {
    /// The limits of the export's own read.
    pub fn limits(&self) -> StatementLimits {
        StatementLimits {
            statement_timeout_s: self.statement_timeout_s,
            lock_timeout_s: self.lock_timeout_s,
        }
    }

    /// The limits of the statements that describe the export's query.
    pub fn probe_limits(&self) -> StatementLimits {
        if seeded!("probes-run-without-the-limits", true, false) {
            return StatementLimits::default();
        }
        self.limits()
    }

    /// The per-value byte ceiling: `max_value_mb` in bytes, where `Some(0)` / `None` mean "disabled".
    pub fn max_value_bytes(&self) -> Option<usize> {
        self.max_value_mb
            .filter(|&mb| mb > 0)
            .map(|mb| mb * 1024 * 1024)
    }

    /// Build tuning with the legacy `Balanced` fallback.
    #[allow(dead_code)]
    pub fn from_config(config: Option<&TuningConfig>) -> Self {
        Self::from_config_with_default_profile(config, TuningProfile::Balanced)
    }

    /// Like [`Self::from_config`] but lets the caller override the fallback profile used when `config.profile` is unset.
    pub fn from_config_with_default_profile(
        config: Option<&TuningConfig>,
        fallback_profile: TuningProfile,
    ) -> Self {
        let profile = config.and_then(|c| c.profile).unwrap_or(fallback_profile);

        let mut tuning = Self::from_profile(profile);
        tuning.configured_profile = profile;

        if let Some(cfg) = config {
            if let Some(v) = cfg.batch_size {
                tuning.batch_size = v;
            }
            if cfg.batch_size_memory_mb.is_some() {
                tuning.batch_size_memory_mb = cfg.batch_size_memory_mb;
            } else if cfg.batch_size.is_some() {
                tuning.batch_size_memory_mb = None;
            }
            if let Some(v) = cfg.throttle_ms {
                tuning.throttle_ms = v;
            }
            if let Some(v) = cfg.statement_timeout_s {
                tuning.statement_timeout_s = v;
            }
            if let Some(v) = cfg.max_retries {
                tuning.max_retries = v;
            }
            if let Some(v) = cfg.retry_backoff_ms {
                tuning.retry_backoff_ms = v;
            }
            if let Some(v) = cfg.lock_timeout_s {
                tuning.lock_timeout_s = v;
            }
            if let Some(v) = cfg.memory_threshold_mb {
                tuning.memory_threshold_mb = v;
            }
            tuning.max_batch_memory_mb = cfg.max_batch_memory_mb;
            if let Some(v) = cfg.on_batch_memory_exceeded {
                tuning.on_batch_memory_exceeded = v;
            }
            if let Some(v) = cfg.adaptive {
                tuning.adaptive = v;
            }
            if cfg.min_parallel.is_some() {
                tuning.min_parallel = cfg.min_parallel;
            }
            if cfg.max_value_mb.is_some() {
                tuning.max_value_mb = cfg.max_value_mb;
            }
        }

        tuning
    }

    /// The budget one batch is sized by: `batch_size_memory_mb`, and half of a `max_batch_memory_mb` that is tighter, so a wider row later still fits.
    pub fn batch_budget_mb(&self) -> usize {
        let budget = self.batch_size_memory_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB);
        self.max_batch_memory_mb
            .map_or(budget, |max| budget.min(max.div_ceil(2)))
    }

    /// `rows` as the batch size of the default profile where `config` names neither one nor a batch limit it was chosen under.
    pub fn with_default_rows(mut self, config: Option<&TuningConfig>, rows: usize) -> Self {
        let named =
            config.is_some_and(|c| c.batch_size.is_some() || c.max_batch_memory_mb.is_some());
        if !named && self.configured_profile == TuningProfile::Balanced {
            self.batch_size = rows;
        }
        self
    }

    fn from_profile(profile: TuningProfile) -> Self {
        match profile {
            TuningProfile::Fast => Self {
                batch_size: 50_000,
                batch_size_memory_mb: Some(64),
                throttle_ms: 0,
                statement_timeout_s: 0,
                max_retries: 1,
                retry_backoff_ms: 1_000,
                lock_timeout_s: 0,
                memory_threshold_mb: 0,
                max_batch_memory_mb: None,
                on_batch_memory_exceeded: BatchMemoryPolicy::Warn,
                adaptive: false,
                min_parallel: None,
                max_value_mb: Some(256),
                configured_profile: TuningProfile::Fast,
            },
            TuningProfile::Balanced => Self {
                batch_size: 10_000,
                batch_size_memory_mb: Some(32),
                throttle_ms: 50,
                statement_timeout_s: 300,
                max_retries: 3,
                retry_backoff_ms: 2_000,
                lock_timeout_s: 30,
                memory_threshold_mb: 4_096,
                max_batch_memory_mb: None,
                on_batch_memory_exceeded: BatchMemoryPolicy::Warn,
                adaptive: false,
                min_parallel: None,
                max_value_mb: Some(256),
                configured_profile: TuningProfile::Balanced,
            },
            TuningProfile::Safe => Self {
                batch_size: 2_000,
                batch_size_memory_mb: None,
                throttle_ms: 500,
                statement_timeout_s: 120,
                max_retries: 10,
                retry_backoff_ms: 5_000,
                lock_timeout_s: 10,
                memory_threshold_mb: 2_048,
                max_batch_memory_mb: None,
                on_batch_memory_exceeded: BatchMemoryPolicy::Warn,
                adaptive: false,
                min_parallel: None,
                max_value_mb: Some(256),
                configured_profile: TuningProfile::Safe,
            },
        }
    }

    pub fn profile_name(&self) -> &'static str {
        match self.configured_profile {
            TuningProfile::Fast => "fast",
            TuningProfile::Balanced => "balanced",
            TuningProfile::Safe => "safe",
        }
    }

    /// The `batch_size` for `schema` under `batch_size_memory_mb` when it is set, otherwise the configured `batch_size`.
    pub fn effective_batch_size(&self, schema: Option<&SchemaRef>) -> usize {
        if let (Some(mem_mb), Some(schema)) = (self.batch_size_memory_mb, schema) {
            let computed = compute_batch_size_from_memory(mem_mb, schema);
            log::info!(target: "rivet::tuning::profile",
                "batch_size_memory_mb={}: estimated row ~{}B, computed batch_size={}",
                mem_mb,
                estimate_row_bytes(schema),
                computed
            );
            computed
        } else {
            self.batch_size
        }
    }

    /// These settings for a read the runner pauses after, not inside.
    pub fn without_pauses(&self) -> Self {
        Self {
            throttle_ms: seeded!("pause-inside-the-read", self.throttle_ms, 0),
            ..self.clone()
        }
    }

    /// How long the source rests after a read of `rows` rows: `throttle_ms` for every batch's worth of them.
    pub fn pause_after(&self, rows: usize, schema: Option<&SchemaRef>) -> std::time::Duration {
        let batch = match (self.batch_size_memory_mb, schema) {
            (Some(mb), Some(schema)) => compute_batch_size_from_memory(mb, schema),
            _ => self.batch_size,
        };
        let micros =
            (u128::from(self.throttle_ms) * 1_000 * u128::try_from(rows).unwrap_or(u128::MAX))
                .checked_div(u128::try_from(batch).unwrap_or(u128::MAX))
                .unwrap_or(0);
        std::time::Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
    }

    /// The Arrow memory footprint of a batch in bytes: `get_array_memory_size()` summed over its columns.
    pub fn batch_memory_bytes(batch: &arrow::record_batch::RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|col| col.get_array_memory_size())
            .sum()
    }

    /// Produce a `ResourceSummary` from the resolved tuning settings, without a database connection.
    pub fn resource_summary(&self) -> ResourceSummary {
        const NARROW_BYTES: f64 = 200.0;
        const WIDE_BYTES: f64 = 10_240.0;
        #[expect(clippy::as_conversions)]
        let batch = self.batch_size as f64;
        let batch_narrow_mb = batch * NARROW_BYTES / (1024.0 * 1024.0);
        let batch_wide_mb = batch * WIDE_BYTES / (1024.0 * 1024.0);
        ResourceSummary {
            profile: self.profile_name().to_string(),
            batch_size: self.batch_size,
            batch_size_memory_mb: self.batch_size_memory_mb,
            memory_threshold_mb: self.memory_threshold_mb,
            throttle_ms: self.throttle_ms,
            batch_narrow_mb,
            batch_wide_mb,
            wide_table_risk: batch_wide_mb > 128.0,
        }
    }
}

impl std::fmt::Display for SourceTuning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "profile={}, batch_size={}, throttle={}ms, timeout={}s, retries={}, lock_timeout={}s",
            self.profile_name(),
            self.batch_size,
            self.throttle_ms,
            self.statement_timeout_s,
            self.max_retries,
            self.lock_timeout_s,
        )
    }
}

/// Batch memory bounds computed from tuning settings alone: narrow is ~200 B/row, wide is ~10 KB/row.
#[derive(Debug, Clone)]
pub struct ResourceSummary {
    #[allow(dead_code)]
    pub profile: String,
    pub batch_size: usize,
    pub batch_size_memory_mb: Option<usize>,
    pub memory_threshold_mb: usize,
    pub throttle_ms: u64,
    pub batch_narrow_mb: f64,
    pub batch_wide_mb: f64,
    pub wide_table_risk: bool,
}

/// Ceiling on a single retry's exponential backoff.
pub(crate) const MAX_RETRY_BACKOFF_MS: u64 = 60_000;

/// Backoff (ms) for 1-based retry `attempt`: `base * 2^(attempt-1)` clamped to [`MAX_RETRY_BACKOFF_MS`], plus `extra_ms`.
pub fn retry_backoff_ms(base_ms: u64, attempt: u32, extra_ms: u64) -> u64 {
    let past_the_ceiling = MAX_RETRY_BACKOFF_MS.ilog2() + 1;
    let factor = 1u64 << (attempt.max(1) - 1).min(past_the_ceiling);
    (base_ms.min(MAX_RETRY_BACKOFF_MS) * factor).min(MAX_RETRY_BACKOFF_MS) + extra_ms
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with_profile(profile: TuningProfile) -> TuningConfig {
        TuningConfig {
            profile: Some(profile),
            ..Default::default()
        }
    }

    #[test]
    fn default_config_uses_balanced_profile() {
        let t = SourceTuning::from_config(None);
        assert_eq!(t.batch_size, 10_000);
        assert_eq!(t.throttle_ms, 50);
        assert_eq!(t.statement_timeout_s, 300);
        assert_eq!(t.max_retries, 3);
        assert_eq!(t.retry_backoff_ms, 2_000);
        assert_eq!(t.lock_timeout_s, 30);
    }

    #[test]
    fn fallback_profile_used_when_no_profile_in_config() {
        let t = SourceTuning::from_config_with_default_profile(None, TuningProfile::Fast);
        assert_eq!(t.batch_size, 50_000);
        assert_eq!(t.throttle_ms, 0, "fallback to Fast must zero the throttle");
        assert_eq!(t.profile_name(), "fast");

        let t = SourceTuning::from_config_with_default_profile(None, TuningProfile::Safe);
        assert_eq!(t.throttle_ms, 500);
        assert_eq!(t.profile_name(), "safe");
    }

    #[test]
    fn explicit_profile_wins_over_fallback() {
        let cfg = cfg_with_profile(TuningProfile::Balanced);
        let t = SourceTuning::from_config_with_default_profile(Some(&cfg), TuningProfile::Fast);
        assert_eq!(
            t.throttle_ms, 50,
            "explicit balanced profile must keep its throttle"
        );
        assert_eq!(t.profile_name(), "balanced");
    }

    #[test]
    fn fast_profile_favors_throughput() {
        let t = SourceTuning::from_config(Some(&cfg_with_profile(TuningProfile::Fast)));
        assert_eq!(t.batch_size, 50_000);
        assert_eq!(t.throttle_ms, 0);
        assert_eq!(t.statement_timeout_s, 0);
        assert_eq!(t.max_retries, 1);
    }

    #[test]
    fn safe_profile_limits_impact() {
        let t = SourceTuning::from_config(Some(&cfg_with_profile(TuningProfile::Safe)));
        assert_eq!(t.batch_size, 2_000);
        assert_eq!(t.throttle_ms, 500);
        assert_eq!(t.statement_timeout_s, 120);
        assert_eq!(t.max_retries, 10);
        assert_eq!(t.retry_backoff_ms, 5_000);
        assert_eq!(t.lock_timeout_s, 10);
    }

    #[test]
    fn explicit_fields_override_profile_defaults() {
        let cfg = TuningConfig {
            profile: Some(TuningProfile::Safe),
            batch_size: Some(3_000),
            throttle_ms: Some(250),
            ..Default::default()
        };
        let t = SourceTuning::from_config(Some(&cfg));
        assert_eq!(t.batch_size, 3_000, "explicit batch_size should win");
        assert_eq!(t.throttle_ms, 250, "explicit throttle_ms should win");
        assert_eq!(
            t.statement_timeout_s, 120,
            "non-overridden field stays at safe default"
        );
        assert_eq!(
            t.max_retries, 10,
            "non-overridden field stays at safe default"
        );
    }

    #[test]
    fn profile_name_fast() {
        let t = SourceTuning::from_config(Some(&cfg_with_profile(TuningProfile::Fast)));
        assert_eq!(t.profile_name(), "fast");
    }

    #[test]
    fn profile_name_balanced() {
        let t = SourceTuning::from_config(None);
        assert_eq!(t.profile_name(), "balanced");
    }

    #[test]
    fn profile_name_safe() {
        let t = SourceTuning::from_config(Some(&cfg_with_profile(TuningProfile::Safe)));
        assert_eq!(t.profile_name(), "safe");
    }

    #[test]
    fn display_contains_all_fields() {
        let t = SourceTuning::from_config(None);
        let s = t.to_string();
        assert!(s.contains("profile=balanced"), "missing profile in: {s}");
        assert!(s.contains("batch_size=10000"), "missing batch_size in: {s}");
        assert!(s.contains("throttle=50ms"), "missing throttle in: {s}");
        assert!(s.contains("timeout=300s"), "missing timeout in: {s}");
        assert!(s.contains("retries=3"), "missing retries in: {s}");
        assert!(
            s.contains("lock_timeout=30s"),
            "missing lock_timeout in: {s}"
        );
    }

    #[test]
    fn merge_tuning_export_overrides_source_fields() {
        let source = TuningConfig {
            profile: Some(TuningProfile::Fast),
            batch_size: Some(1_000),
            throttle_ms: Some(0),
            ..Default::default()
        };
        let export = TuningConfig {
            profile: Some(TuningProfile::Safe),
            batch_size: None,
            ..Default::default()
        };
        let m = merge_tuning_config(Some(&source), Some(&export)).expect("merged");
        assert_eq!(m.profile, Some(TuningProfile::Safe));
        assert_eq!(
            m.batch_size,
            Some(1_000),
            "export omitted batch_size -> keep source"
        );
        assert_eq!(m.throttle_ms, Some(0));
    }

    #[test]
    fn merge_tuning_export_only() {
        let e = cfg_with_profile(TuningProfile::Fast);
        let m = merge_tuning_config(None, Some(&e)).expect("merged");
        assert_eq!(m.profile, Some(TuningProfile::Fast));
    }

    #[test]
    fn the_pause_after_a_read_grows_with_its_rows() {
        let ms = |throttle_ms, rows| {
            SourceTuning::from_config(Some(&TuningConfig {
                throttle_ms: Some(throttle_ms),
                batch_size: Some(10_000),
                ..Default::default()
            }))
            .pause_after(rows, None)
            .as_micros()
        };
        assert_eq!(ms(50, 10_000), 50_000);
        assert_eq!(ms(50, 420), 2_100);
        assert_eq!(ms(500, 1_000_000), 50_000_000);
        assert_eq!(ms(0, 10_000), 0);
        assert_eq!(ms(50, 0), 0);
    }

    #[test]
    fn a_read_without_pauses_keeps_every_other_setting() {
        let set = SourceTuning::from_config(Some(&TuningConfig {
            throttle_ms: Some(50),
            batch_size: Some(123),
            ..Default::default()
        }));
        let read = set.without_pauses();
        assert_eq!((set.throttle_ms, read.throttle_ms), (50, 0));
        assert_eq!(read.batch_size, 123);
    }

    #[test]
    fn the_pause_counts_batches_of_the_size_the_memory_target_gives() {
        let schema: SchemaRef = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
        ]));
        let t = SourceTuning::from_config(None);
        let batch = t.effective_batch_size(Some(&schema));
        assert_ne!(batch, t.batch_size);
        assert_eq!(t.pause_after(batch, Some(&schema)).as_millis(), 50);
        assert_eq!(t.pause_after(t.batch_size, None).as_millis(), 50);
    }

    #[test]
    fn the_default_rows_yield_to_a_named_batch_size_and_to_another_profile() {
        let batch = |cfg: TuningConfig| {
            let t = SourceTuning::from_config(Some(&cfg)).with_default_rows(Some(&cfg), 50_000);
            (t.batch_size, t.batch_size_memory_mb)
        };
        let safe = TuningConfig {
            profile: Some(TuningProfile::Safe),
            ..Default::default()
        };
        let named = TuningConfig {
            batch_size: Some(700),
            ..Default::default()
        };
        let limited = TuningConfig {
            max_batch_memory_mb: Some(8),
            ..Default::default()
        };
        let budget = TuningConfig {
            batch_size_memory_mb: Some(16),
            ..Default::default()
        };
        assert_eq!(batch(TuningConfig::default()), (50_000, Some(32)));
        assert_eq!(batch(budget), (50_000, Some(16)));
        assert_eq!(batch(named), (700, None));
        assert_eq!(batch(limited), (10_000, Some(32)));
        assert_eq!(batch(safe), (2_000, None));
        let unset = SourceTuning::from_config(None).with_default_rows(None, 50_000);
        assert_eq!(unset.batch_size, 50_000);
    }

    #[test]
    fn a_batch_is_sized_under_half_of_a_tighter_batch_limit() {
        let mb = |budget, max| {
            SourceTuning {
                batch_size_memory_mb: budget,
                max_batch_memory_mb: max,
                ..SourceTuning::from_config(None)
            }
            .batch_budget_mb()
        };
        assert_eq!(mb(Some(16), None), 16);
        assert_eq!(mb(None, None), DEFAULT_BATCH_TARGET_MB);
        assert_eq!(mb(Some(16), Some(9)), 5);
        assert_eq!(mb(Some(16), Some(64)), 16);
    }

    #[test]
    fn effective_batch_size_without_memory() {
        let t = SourceTuning::from_config(None);
        assert_eq!(t.effective_batch_size(None), 10_000);
    }

    #[test]
    fn effective_batch_size_with_memory() {
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let cfg = TuningConfig {
            batch_size_memory_mb: Some(256),
            ..Default::default()
        };
        let t = SourceTuning::from_config(Some(&cfg));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let bs = t.effective_batch_size(Some(&schema));
        assert!((1_000..=150_000).contains(&bs), "got {bs}");
        assert_eq!(bs, 150_000);
    }

    #[test]
    fn a_tuning_block_omitting_batch_size_memory_mb_keeps_the_profile_default() {
        let only_throttle = TuningConfig {
            throttle_ms: Some(50),
            ..Default::default()
        };
        assert_eq!(
            SourceTuning::from_config(Some(&only_throttle)).batch_size_memory_mb,
            Some(32),
            "an unrelated tuning field must not disable Balanced's memory cap"
        );
        let fast = TuningConfig {
            profile: Some(TuningProfile::Fast),
            ..Default::default()
        };
        assert_eq!(
            SourceTuning::from_config(Some(&fast)).batch_size_memory_mb,
            Some(64),
            "naming the Fast profile must keep its Some(64) memory cap"
        );
        let rowcap = TuningConfig {
            batch_size: Some(5_000),
            ..Default::default()
        };
        assert_eq!(
            SourceTuning::from_config(Some(&rowcap)).batch_size_memory_mb,
            None,
            "an explicit batch_size drops the memory cap so the row cap wins"
        );
        let memcap = TuningConfig {
            batch_size_memory_mb: Some(16),
            ..Default::default()
        };
        assert_eq!(
            SourceTuning::from_config(Some(&memcap)).batch_size_memory_mb,
            Some(16)
        );
    }

    #[test]
    fn resource_summary_balanced_profile() {
        let t = SourceTuning::from_config(None);
        let r = t.resource_summary();
        assert_eq!(r.profile, "balanced");
        assert_eq!(r.batch_size, 10_000);
        assert_eq!(r.batch_size_memory_mb, Some(32));
        assert_eq!(r.memory_threshold_mb, 4_096);
        assert_eq!(r.throttle_ms, 50);
        assert!(
            r.batch_narrow_mb < 5.0,
            "narrow too high: {}",
            r.batch_narrow_mb
        );
        assert!(
            !r.wide_table_risk,
            "balanced 10k should not trigger wide_table_risk"
        );
    }

    #[test]
    fn resource_summary_fast_profile_triggers_wide_table_risk() {
        let t = SourceTuning::from_config(Some(&TuningConfig {
            profile: Some(TuningProfile::Fast),
            ..Default::default()
        }));
        let r = t.resource_summary();
        assert_eq!(r.batch_size, 50_000);
        assert!(r.wide_table_risk, "fast 50k should trigger wide_table_risk");
    }

    #[test]
    fn resource_summary_with_adaptive_batch() {
        let cfg = TuningConfig {
            batch_size_memory_mb: Some(64),
            ..Default::default()
        };
        let t = SourceTuning::from_config(Some(&cfg));
        let r = t.resource_summary();
        assert_eq!(r.batch_size_memory_mb, Some(64));
    }

    /// `max_value_mb` converts to bytes; 0 and unset both disable the ceiling.
    #[test]
    fn max_value_bytes_converts_megabytes_and_zero_disables() {
        let mut t = SourceTuning::from_config(None);
        t.max_value_mb = Some(3);
        assert_eq!(t.max_value_bytes(), Some(3 * 1024 * 1024));
        t.max_value_mb = Some(1);
        assert_eq!(t.max_value_bytes(), Some(1024 * 1024));
        t.max_value_mb = Some(0);
        assert_eq!(t.max_value_bytes(), None);
        t.max_value_mb = None;
        assert_eq!(t.max_value_bytes(), None);
    }
}

#[cfg(test)]
mod retry_backoff_tests {
    use crate::tuning::profile::{MAX_RETRY_BACKOFF_MS, retry_backoff_ms};

    #[test]
    fn retry_backoff_doubles_then_caps_and_never_overflows() {
        assert_eq!(retry_backoff_ms(5_000, 1, 0), 5_000);
        assert_eq!(retry_backoff_ms(5_000, 2, 0), 10_000);
        assert_eq!(retry_backoff_ms(5_000, 3, 0), 20_000);
        assert_eq!(retry_backoff_ms(5_000, 4, 0), 40_000);
        assert_eq!(retry_backoff_ms(5_000, 5, 0), MAX_RETRY_BACKOFF_MS);
        assert_eq!(retry_backoff_ms(5_000, 10, 0), MAX_RETRY_BACKOFF_MS);
        assert_eq!(retry_backoff_ms(5_000, 10, 500), MAX_RETRY_BACKOFF_MS + 500);
        assert_eq!(retry_backoff_ms(5_000, 0, 0), 5_000);
        assert_eq!(retry_backoff_ms(1, 16, 0), 32_768);
        assert_eq!(retry_backoff_ms(1, 17, 0), MAX_RETRY_BACKOFF_MS);
        assert_eq!(
            retry_backoff_ms(u64::MAX, u32::MAX, 0),
            MAX_RETRY_BACKOFF_MS
        );
        assert_eq!(retry_backoff_ms(0, u32::MAX, 7), 7);
        assert_eq!(retry_backoff_ms(5_000, 100, 0), MAX_RETRY_BACKOFF_MS);
    }
}
