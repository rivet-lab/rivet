//! The `tuning:` block of a config and the resolved `SourceTuning`.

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
    /// The `statement_timeout_s` the config writes, 0 where it writes none: it alone stops a question asked before the read.
    #[serde(default)]
    pub question_timeout_s: u64,
    /// The `lock_timeout_s` the config writes, 0 where it writes none.
    #[serde(default)]
    pub question_lock_timeout_s: u64,
    pub max_retries: u32,
    pub lock_timeout_s: u64,
    /// Sample DB pressure every [`super::ADAPTIVE_SAMPLE_INTERVAL`] batches and adapt the fetch size; default false.
    pub adaptive: bool,
    /// Ceiling on a single value in MB: a larger one stops the run with `RIVET_SOURCE_VALUE_TOO_LARGE`; 0 or `None` disables it.
    pub max_value_mb: Option<usize>,
}

/// The value of an `environment` an older rivet read.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OlderEnvironment {
    Local,
    Replica,
    Production,
}

/// The value of a `profile` an older rivet read.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OlderProfile {
    Fast,
    Balanced,
    Safe,
}

/// A key that is accepted and not read.
pub(super) type Unread = Option<serde::de::IgnoredAny>;

#[derive(Debug, Deserialize, Serialize, JsonSchema, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct TuningConfig {
    pub batch_size: Option<usize>,
    /// Size batch_size from the width of the first rows: that many rows take about this many MB. Peak memory does not grow with it. Mutually exclusive with batch_size.
    pub batch_size_memory_mb: Option<usize>,
    pub throttle_ms: Option<u64>,
    pub statement_timeout_s: Option<u64>,
    pub max_retries: Option<u32>,
    pub lock_timeout_s: Option<u64>,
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
    /// Hard per-value size ceiling in MB. A single text/JSON/blob cell larger
    /// than this aborts the run with `RIVET_SOURCE_VALUE_TOO_LARGE`. `0` disables the
    /// guard. Default: 256.
    pub max_value_mb: Option<usize>,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub profile: Option<OlderProfile>,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub max_batch_memory_mb: Option<usize>,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub on_batch_memory_exceeded: Unread,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub memory_threshold_mb: Unread,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub min_parallel: Unread,
    #[schemars(skip)]
    #[serde(skip_serializing)]
    pub retry_backoff_ms: Unread,
}

/// Layer `export` on top of `source`, field by field; `None` only when both inputs are `None`.
pub(crate) fn merge_tuning_config(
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

/// The memory one batch is sized by where the config names neither a budget nor a row count.
pub(crate) const DEFAULT_BUDGET_MB: usize = 32;

/// The time limits one export puts on the statements it sends (0 = none).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementLimits {
    pub statement_timeout_s: u64,
    pub lock_timeout_s: u64,
    /// The limit of a question about the rows, such as the `MIN` of a key.
    pub question_timeout_s: u64,
    /// The lock limit of the read that follows, which a session that has it keeps where `lock_timeout_s` is off.
    pub lock_timeout_kept_s: u64,
}

impl StatementLimits {
    /// Whether these limits stop no statement.
    pub fn are_off(self) -> bool {
        self.statement_timeout_s + self.lock_timeout_s + self.question_timeout_s == 0
    }

    /// These limits on a session whose lock limit is `held` seconds: a limit the next read needs again is not taken off for a question in between.
    pub fn on_a_session_with(self, held: u64) -> Self {
        let keeps = self.lock_timeout_s == 0 && held == self.lock_timeout_kept_s;
        Self {
            lock_timeout_s: if keeps { held } else { self.lock_timeout_s },
            ..self
        }
    }

    /// These limits with the one of a question on every statement.
    pub fn for_questions(self) -> Self {
        Self {
            statement_timeout_s: self.question_timeout_s,
            ..self
        }
    }
}

impl SourceTuning {
    /// The limits of the export's own read.
    pub fn limits(&self) -> StatementLimits {
        StatementLimits {
            statement_timeout_s: self.statement_timeout_s,
            lock_timeout_s: self.lock_timeout_s,
            question_timeout_s: self.question_timeout_s,
            lock_timeout_kept_s: 0,
        }
    }

    /// The limits of the statements that describe the export's query.
    pub fn probe_limits(&self) -> StatementLimits {
        if seeded!("probes-run-without-the-limits", true, false) {
            return StatementLimits::default();
        }
        self.limits()
    }

    /// The limits of a connection asked about the source before the read: only those the config writes.
    pub fn question_limits(&self) -> StatementLimits {
        let limits = self.probe_limits().for_questions();
        StatementLimits {
            lock_timeout_s: limits.lock_timeout_s.min(self.question_lock_timeout_s),
            lock_timeout_kept_s: limits.lock_timeout_s,
            ..limits
        }
    }

    /// The per-value byte ceiling: `max_value_mb` in bytes, where `Some(0)` / `None` mean "disabled".
    pub fn max_value_bytes(&self) -> Option<usize> {
        self.max_value_mb
            .filter(|&mb| mb > 0)
            .map(|mb| mb * 1024 * 1024)
    }

    /// The settings `config` resolves to, each one it leaves out at its default.
    pub fn from_config(config: Option<&TuningConfig>) -> Self {
        let unset = TuningConfig::default();
        let set = config.unwrap_or(&unset);
        let budget = match set.batch_size {
            Some(_) => None,
            None => Some(DEFAULT_BUDGET_MB),
        };
        Self {
            batch_size: set.batch_size.unwrap_or(10_000),
            batch_size_memory_mb: set.batch_size_memory_mb.or(budget),
            throttle_ms: set.throttle_ms.unwrap_or(0),
            statement_timeout_s: set.statement_timeout_s.unwrap_or(300),
            question_timeout_s: set.statement_timeout_s.unwrap_or(0),
            question_lock_timeout_s: set.lock_timeout_s.unwrap_or(0),
            max_retries: set.max_retries.unwrap_or(3),
            lock_timeout_s: set.lock_timeout_s.unwrap_or(30),
            adaptive: set.adaptive.unwrap_or(false),
            max_value_mb: set.max_value_mb.or(Some(256)),
        }
    }

    /// The budget one batch is sized by.
    pub fn batch_budget_mb(&self) -> usize {
        self.batch_size_memory_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB)
    }

    /// `rows` as the batch size where `config` names none.
    pub fn with_default_rows(mut self, config: Option<&TuningConfig>, rows: usize) -> Self {
        if config.is_none_or(|c| c.batch_size.is_none()) {
            self.batch_size = rows;
        }
        self
    }

    /// No limit on a statement where `config` names none.
    pub fn without_a_default_limit(mut self, config: Option<&TuningConfig>) -> Self {
        if config.is_none_or(|c| c.statement_timeout_s.is_none()) {
            self.statement_timeout_s = 0;
        }
        self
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
}

impl std::fmt::Display for SourceTuning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "batch_size={}, throttle={}ms, timeout={}s, retries={}, lock_timeout={}s",
            self.batch_size,
            self.throttle_ms,
            self.statement_timeout_s,
            self.max_retries,
            self.lock_timeout_s,
        )
    }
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
    use crate::tuning::memory::DEFAULT_BATCH_TARGET_MB;
    use crate::tuning::profile::{OlderProfile, SourceTuning, TuningConfig, merge_tuning_config};
    use arrow::datatypes::SchemaRef;

    /// A tuning that names one setting.
    fn only(set: impl FnOnce(&mut TuningConfig)) -> TuningConfig {
        let mut cfg = TuningConfig::default();
        set(&mut cfg);
        cfg
    }

    #[test]
    fn an_unset_tuning_takes_the_defaults() {
        let t = SourceTuning::from_config(None);
        assert_eq!((t.batch_size, t.batch_size_memory_mb), (10_000, Some(32)));
        assert_eq!(t.throttle_ms, 0);
        assert_eq!((t.statement_timeout_s, t.lock_timeout_s), (300, 30));
        assert_eq!(t.max_retries, 3);
        assert_eq!(t.max_value_mb, Some(256));
        assert!(!t.adaptive);
    }

    #[test]
    fn a_named_setting_wins_and_leaves_the_rest_at_their_defaults() {
        let t = SourceTuning::from_config(Some(&TuningConfig {
            batch_size: Some(3_000),
            throttle_ms: Some(250),
            ..Default::default()
        }));
        assert_eq!((t.batch_size, t.throttle_ms), (3_000, 250));
        assert_eq!((t.statement_timeout_s, t.max_retries), (300, 3));
    }

    #[test]
    fn display_names_every_setting_and_no_profile() {
        let s = SourceTuning::from_config(None).to_string();
        for part in [
            "batch_size=10000",
            "throttle=0ms",
            "timeout=300s",
            "retries=3",
            "lock_timeout=30s",
        ] {
            assert!(s.contains(part), "missing {part} in: {s}");
        }
        assert!(!s.contains("profile"), "{s}");
    }

    #[test]
    fn an_export_wins_over_its_source_setting_by_setting() {
        let source = TuningConfig {
            batch_size: Some(1_000),
            throttle_ms: Some(0),
            profile: Some(OlderProfile::Fast),
            ..Default::default()
        };
        let export = TuningConfig {
            throttle_ms: Some(9),
            profile: Some(OlderProfile::Safe),
            ..Default::default()
        };
        let m = merge_tuning_config(Some(&source), Some(&export)).expect("merged");
        assert_eq!((m.batch_size, m.throttle_ms), (Some(1_000), Some(9)));
        assert_eq!(m.profile, Some(OlderProfile::Safe));
        let m = merge_tuning_config(None, Some(&export)).expect("merged");
        assert_eq!(m.throttle_ms, Some(9));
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
        let t = SourceTuning::from_config(Some(&only(|c| c.throttle_ms = Some(50))));
        let batch = t.effective_batch_size(Some(&schema));
        assert_ne!(batch, t.batch_size);
        assert_eq!(t.pause_after(batch, Some(&schema)).as_millis(), 50);
        assert_eq!(t.pause_after(t.batch_size, None).as_millis(), 50);
    }

    #[test]
    fn the_default_rows_yield_to_a_named_batch_size_only() {
        let batch = |cfg: TuningConfig| {
            let t = SourceTuning::from_config(Some(&cfg)).with_default_rows(Some(&cfg), 50_000);
            (t.batch_size, t.batch_size_memory_mb)
        };
        assert_eq!(batch(TuningConfig::default()), (50_000, Some(32)));
        let budget = only(|c| c.batch_size_memory_mb = Some(16));
        assert_eq!(batch(budget), (50_000, Some(16)));
        assert_eq!(batch(only(|c| c.batch_size = Some(700))), (700, None));
        let unset = SourceTuning::from_config(None).with_default_rows(None, 50_000);
        assert_eq!(unset.batch_size, 50_000);
    }

    #[test]
    fn only_a_written_limit_holds_where_there_is_no_default_one() {
        let limit = |cfg: Option<&TuningConfig>| {
            let tuning = SourceTuning::from_config(cfg).without_a_default_limit(cfg);
            tuning.statement_timeout_s
        };
        assert_eq!(limit(None), 0);
        assert_eq!(limit(Some(&TuningConfig::default())), 0);
        let written = only(|c| c.statement_timeout_s = Some(7));
        assert_eq!(limit(Some(&written)), 7);
    }

    /// A question before the read stops only at a limit the config writes; the read keeps its default one.
    #[test]
    fn a_question_is_limited_only_where_the_config_writes_a_limit() {
        let limits = |cfg: Option<&TuningConfig>| {
            let limits = SourceTuning::from_config(cfg).probe_limits();
            let asked = limits.for_questions();
            assert_eq!(asked.lock_timeout_s, limits.lock_timeout_s);
            (limits.statement_timeout_s, asked.statement_timeout_s)
        };
        assert_eq!(limits(None), (300, 0));
        let written = only(|c| c.statement_timeout_s = Some(7));
        assert_eq!(limits(Some(&written)), (7, 7));
    }

    /// A connection asked before the read carries no default limit, of a lock either.
    #[test]
    fn a_connection_for_questions_carries_only_written_limits() {
        let limits = |cfg: Option<&TuningConfig>| {
            let limits = SourceTuning::from_config(cfg).question_limits();
            assert_eq!(limits.statement_timeout_s, limits.question_timeout_s);
            (limits.statement_timeout_s, limits.lock_timeout_s)
        };
        assert_eq!(limits(None), (0, 0));
        let written = only(|c| c.statement_timeout_s = Some(7));
        assert_eq!(limits(Some(&written)), (7, 0));
        let written = only(|c| c.lock_timeout_s = Some(3));
        assert_eq!(limits(Some(&written)), (0, 3));
    }

    /// A session under the default lock limit keeps it for a question before the read; any other limit gives way to what the config writes.
    #[test]
    fn a_question_leaves_the_lock_limit_the_next_read_needs() {
        let on = |cfg: Option<&TuningConfig>, held| {
            let limits = SourceTuning::from_config(cfg).question_limits();
            limits.on_a_session_with(held).lock_timeout_s
        };
        assert_eq!([on(None, 30), on(None, 1), on(None, 0)], [30, 0, 0]);
        let off = only(|c| c.lock_timeout_s = Some(0));
        assert_eq!(on(Some(&off), 30), 0);
        let written = only(|c| c.lock_timeout_s = Some(3));
        assert_eq!(on(Some(&written), 30), 3);
        let read = SourceTuning::from_config(None).limits();
        assert_eq!(read.on_a_session_with(1).lock_timeout_s, 30);
    }

    /// Limits are off only when no statement is stopped by one.
    #[test]
    fn one_limit_is_enough_to_be_on() {
        let off = |cfg: Option<&TuningConfig>| {
            let limits = SourceTuning::from_config(cfg).question_limits();
            limits.are_off()
        };
        assert!(off(None));
        for written in [
            only(|c| c.lock_timeout_s = Some(3)),
            only(|c| c.statement_timeout_s = Some(7)),
        ] {
            assert!(!off(Some(&written)));
        }
    }

    #[test]
    fn a_batch_without_a_budget_is_sized_to_the_default_target() {
        let mb = |budget| {
            SourceTuning {
                batch_size_memory_mb: budget,
                ..SourceTuning::from_config(None)
            }
            .batch_budget_mb()
        };
        assert_eq!(mb(Some(16)), 16);
        assert_eq!(mb(None), DEFAULT_BATCH_TARGET_MB);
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
    fn a_tuning_keeps_the_default_budget_unless_it_names_rows_or_another() {
        let budget = |cfg: TuningConfig| SourceTuning::from_config(Some(&cfg)).batch_size_memory_mb;
        assert_eq!(budget(only(|c| c.throttle_ms = Some(50))), Some(32));
        assert_eq!(budget(only(|c| c.batch_size = Some(5_000))), None);
        assert_eq!(
            budget(only(|c| c.batch_size_memory_mb = Some(16))),
            Some(16)
        );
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
