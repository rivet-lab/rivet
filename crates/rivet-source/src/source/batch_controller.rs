//! Shared adaptive-batch state machine for the per-engine export loops.

use crate::sql::dialect::{SqlEngine, cap_floors};
use crate::tuning::{ADAPTIVE_SAMPLE_INTERVAL, SourceTuning, next_adaptive_batch_size};

pub use crate::sql::dialect::PROBE_BATCH_SIZE;
pub use crate::tuning::memory::DEFAULT_BATCH_TARGET_MB;

const BYTES_PER_MB: usize = 1024 * 1024;

/// What the first batch measured: its Arrow bytes and its row count.
#[derive(Clone, Copy)]
pub struct FirstBatch {
    arrow_bytes: usize,
    rows: usize,
}

impl FirstBatch {
    /// The first batch as the sink is about to receive it.
    pub fn of(batch: &arrow::record_batch::RecordBatch) -> Self {
        Self {
            arrow_bytes: SourceTuning::batch_memory_bytes(batch),
            rows: batch.num_rows(),
        }
    }

    /// A first batch of known measurements, for the tests that grade the rule without building a batch.
    #[cfg(any(test, feature = "testkit"))]
    pub fn measured(arrow_bytes: usize, rows: usize) -> Self {
        Self { arrow_bytes, rows }
    }
}

/// A server-side memory ceiling the engine reports, read at its own estimate of a row's width.
pub struct ServerLimit {
    pub bytes: usize,
    pub width_percent: usize,
    pub min_row_bytes: usize,
}

/// The engine's inputs to the memory-cap rule: its floor, its row-width floor, its budget and its server ceiling.
pub struct CapRule {
    engine: SqlEngine,
    floor_rows: usize,
    min_arrow_row_bytes: usize,
    budget_mb: Option<usize>,
    server: Option<ServerLimit>,
}

/// What a rule measured on a first batch: the row width it divided by and the rows that fit.
struct Fit {
    arrow_row: usize,
    rows: usize,
}

impl CapRule {
    /// The rule of `engine`: its floors from the dialect module, the operator's budget (the default one where the engine has no server ceiling to hold it) and the server limit it reports.
    pub fn for_engine(
        engine: SqlEngine,
        budget_mb: Option<usize>,
        server: Option<ServerLimit>,
    ) -> Self {
        let floors = cap_floors(engine);
        Self {
            engine,
            floor_rows: floors.rows,
            min_arrow_row_bytes: floors.arrow_row_bytes,
            budget_mb: if floors.default_budget {
                Some(budget_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB))
            } else {
                budget_mb
            },
            server,
        }
    }

    /// Rows that fit every limit at the measured width, each limit floored at `floor_rows`; `None` when the batch has no measurable width.
    fn fit(&self, first: FirstBatch) -> Option<Fit> {
        let arrow_row = first
            .arrow_bytes
            .checked_div(first.rows)?
            .max(self.min_arrow_row_bytes);
        let budget = match self.budget_mb {
            Some(mb) => Some(rows_in(
                mb.saturating_mul(BYTES_PER_MB),
                arrow_row,
                self.floor_rows,
            )?),
            None => None,
        };
        let server = match &self.server {
            Some(s) => {
                let width = (arrow_row.saturating_mul(s.width_percent) / 100).max(s.min_row_bytes);
                Some(rows_in(s.bytes, width, self.floor_rows)?)
            }
            None => None,
        };
        let rows = match (budget, server) {
            (Some(b), Some(s)) => b.min(s),
            (Some(one), None) | (None, Some(one)) => one,
            (None, None) => return None,
        };
        Some(Fit { arrow_row, rows })
    }

    /// The operator's line for a cap that ran: the engine, what was measured, each limit that applied and the batch size it gave.
    fn describe(&self, first: FirstBatch, fit: &Fit, new: usize, configured: usize) -> String {
        let limits = [
            self.budget_mb.map(|mb| format!("budget {mb} MB")),
            self.server
                .as_ref()
                .map(|s| format!("server limit {} B", s.bytes)),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        format!(
            "memory cap: {}: first batch {} B over {} row(s) = {} B a row; {limits}; batch_size → {new} (configured={configured})",
            self.engine.source_type().label(),
            first.arrow_bytes,
            first.rows,
            fit.arrow_row,
        )
    }
}

/// Rows of `row_bytes` that fit `bytes`, never below `floor`.
fn rows_in(bytes: usize, row_bytes: usize, floor: usize) -> Option<usize> {
    Some(bytes.checked_div(row_bytes)?.max(floor))
}

/// Owns the batch-size state machine shared by all engine export loops.
pub struct AdaptiveBatchController {
    effective: usize,
    base: usize,
    configured: usize,
    adaptive: bool,
    throttle_ms: u64,
    batch_count: usize,
    last_pressure: Option<u64>,
    cap_applied: bool,
}

impl AdaptiveBatchController {
    /// `configured_batch_size` is the user's resolved `batch_size` — the size is never grown past it.
    pub fn new(tuning: &SourceTuning, configured_batch_size: usize) -> Self {
        let configured = configured_batch_size.max(1);
        let effective = configured.min(PROBE_BATCH_SIZE);
        Self {
            effective,
            base: effective,
            configured,
            adaptive: tuning.adaptive,
            throttle_ms: tuning.throttle_ms,
            batch_count: 0,
            last_pressure: None,
            cap_applied: false,
        }
    }

    /// Adopt the true configured ceiling once an engine that discovers its row width *mid-stream* can finally compute its memory-driven batch size.
    pub fn raise_configured_ceiling(&mut self, new_configured: usize) {
        if !self.cap_applied {
            self.configured = self.configured.max(new_configured.max(1));
        }
    }

    /// Seed the adaptive baseline with a pre-loop pressure sample so the first adaptive decision compares against a real prior reading (matches the pre-extraction PG/MySQL behaviour).
    pub fn seed_pressure(&mut self, initial: Option<u64>) {
        if self.adaptive {
            self.last_pressure = initial;
        }
    }

    /// Rows to request for the next batch.
    pub fn target(&self) -> usize {
        self.effective
    }

    /// One-shot cap from the first batch's measured row width: the smallest row count that every limit of `rule` allows.
    pub fn cap_from_first_batch(&mut self, first: FirstBatch, rule: &CapRule) -> Option<usize> {
        let fit = rule.fit(first)?;
        let new = self.apply_memory_cap(fit.rows);
        if let Some(rows) = new {
            log::info!(target: "rivet::source::batch_controller", "{}", rule.describe(first, &fit, rows, self.configured));
        }
        new
    }

    /// One-shot cap from a schema-derived row estimate, never below the batch size already requested.
    pub fn cap_to_estimate(&mut self, estimate: usize) -> Option<usize> {
        self.apply_memory_cap(estimate.max(self.effective))
    }

    fn apply_memory_cap(&mut self, memory_target: usize) -> Option<usize> {
        if self.cap_applied {
            return None;
        }
        self.cap_applied = true;
        let target = memory_target.max(1).min(self.configured);
        self.base = target;
        if target != self.effective {
            self.effective = target;
            Some(target)
        } else {
            None
        }
    }

    /// Call after emitting each batch.
    pub fn after_batch(&mut self, sample: impl FnOnce() -> Option<u64>) -> Option<(usize, bool)> {
        self.batch_count += 1;
        if !self.adaptive || !self.batch_count.is_multiple_of(ADAPTIVE_SAMPLE_INTERVAL) {
            return None;
        }
        let cur = sample()?;
        let under_pressure = self.last_pressure.is_some_and(|prev| cur > prev);
        self.last_pressure = Some(cur);
        let next = next_adaptive_batch_size(self.effective, self.base, under_pressure);
        if next != self.effective {
            self.effective = next;
            Some((next, under_pressure))
        } else {
            None
        }
    }

    /// Pace the source after emitting a batch of `rows_in_batch` rows.
    pub fn throttle(&self, rows_in_batch: usize) {
        let us = throttle_sleep_us(self.throttle_ms, rows_in_batch, self.configured);
        if us > 0 {
            std::thread::sleep(std::time::Duration::from_micros(us));
        }
    }
}

/// Row-proportional throttle, in **microseconds**.
#[expect(clippy::as_conversions)]
fn throttle_sleep_us(throttle_ms: u64, rows: usize, configured: usize) -> u64 {
    if throttle_ms == 0 || rows == 0 {
        return 0;
    }
    #[expect(clippy::as_conversions)]
    let configured = configured.max(1) as u128;
    ((throttle_ms as u128 * 1_000 * rows as u128) / configured) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tuning::SourceTuning;

    fn tuning(adaptive: bool, throttle_ms: u64) -> SourceTuning {
        let mut t = SourceTuning::from_config(None);
        t.adaptive = adaptive;
        t.throttle_ms = throttle_ms;
        t
    }

    #[test]
    fn starts_at_probe_size_capped_by_configured() {
        let c = AdaptiveBatchController::new(&tuning(false, 0), 50_000);
        assert_eq!(c.target(), PROBE_BATCH_SIZE);
        let c2 = AdaptiveBatchController::new(&tuning(false, 100), 100);
        assert_eq!(c2.target(), 100);
    }

    #[test]
    fn memory_cap_is_one_shot_and_clamped_to_configured() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 20_000);
        assert_eq!(c.apply_memory_cap(9_000), Some(9_000));
        assert_eq!(c.target(), 9_000);
        assert_eq!(c.apply_memory_cap(1_000), None);
        assert_eq!(c.target(), 9_000);
    }

    #[test]
    fn the_first_batch_cap_is_one_shot() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 20_000);
        let rule = budgeted(1, Some(16));
        assert_eq!(
            c.cap_from_first_batch(first(1_000_000, 1_000), &rule),
            Some(16_777)
        );
        assert_eq!(c.cap_from_first_batch(first(2_000_000, 1_000), &rule), None);
        assert_eq!(c.cap_to_estimate(5), None);
        assert_eq!(c.target(), 16_777);
    }

    #[test]
    fn memory_cap_never_exceeds_configured() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 5_000);
        assert_eq!(c.apply_memory_cap(1_000_000), Some(5_000));
        assert_eq!(c.target(), 5_000);
    }

    fn first(arrow_bytes: usize, rows: usize) -> FirstBatch {
        FirstBatch::measured(arrow_bytes, rows)
    }

    fn budgeted(floor_rows: usize, budget_mb: Option<usize>) -> CapRule {
        CapRule {
            engine: SqlEngine::Mysql,
            floor_rows,
            min_arrow_row_bytes: 64,
            budget_mb: Some(budget_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB)),
            server: None,
        }
    }

    fn cap(rule: &CapRule, arrow_bytes: usize, rows: usize) -> Option<usize> {
        AdaptiveBatchController::new(&tuning(false, 0), usize::MAX)
            .cap_from_first_batch(first(arrow_bytes, rows), rule)
    }

    #[test]
    fn a_budgeted_rule_fits_the_budget_at_the_measured_width() {
        let rule = budgeted(500, Some(16));
        assert_eq!(cap(&rule, 1_000_000, 1_000), Some(16_777));
        assert_eq!(
            cap(&budgeted(700, Some(16)), 1 << 30, 100),
            Some(700),
            "floored"
        );
        assert_eq!(cap(&rule, 100, 100), Some(262_144), "width floored at 64 B");
    }

    #[test]
    fn an_unset_budget_is_the_default_budget() {
        let rule = budgeted(1, None);
        assert_eq!(rule.budget_mb, Some(DEFAULT_BATCH_TARGET_MB));
        assert_eq!(cap(&rule, 64_000, 1_000), Some(1_048_576));
        assert_eq!(cap(&budgeted(1, Some(1)), 64_000, 1_000), Some(16_384));
    }

    fn engine_floor(engine: SqlEngine) -> usize {
        cap_floors(engine).rows
    }

    #[test]
    fn each_engine_rule_carries_its_own_floors() {
        for engine in SqlEngine::ALL {
            let rule = CapRule::for_engine(engine, Some(1), None);
            assert_eq!(rule.floor_rows, engine_floor(engine), "{engine:?}");
        }
        let oracle = CapRule::for_engine(SqlEngine::Oracle, None, None);
        let mysql = CapRule::for_engine(SqlEngine::Mysql, None, None);
        assert_eq!((oracle.floor_rows, mysql.floor_rows), (1, 500));
    }

    #[test]
    fn each_engine_floor_holds_on_a_row_wider_than_the_budget() {
        let wide = 1 << 30;
        for engine in SqlEngine::ALL {
            let floor = engine_floor(engine);
            let rule = CapRule::for_engine(engine, Some(1), None);
            let mut c = AdaptiveBatchController::new(&tuning(false, 0), usize::MAX);
            let got = c.cap_from_first_batch(first(wide, 1), &rule);
            let held = if floor == PROBE_BATCH_SIZE {
                None
            } else {
                Some(floor)
            };
            assert_eq!(got, held, "{engine:?}");
            assert_eq!(c.target(), floor, "{engine:?}");
        }
    }

    /// The `mod.rs` of the `label` engine module: in this crate, or in the engine crate beside it.
    fn engine_mod_rs(label: &str) -> std::path::PathBuf {
        let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let shared = here.join(format!("src/source/{label}/mod.rs"));
        if shared.is_file() {
            return shared;
        }
        std::fs::read_dir(here.join(".."))
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("rivet-source-"))
            .flat_map(|e| ["src", "src/source"].map(|top| e.path().join(top)))
            .map(|top| top.join(label).join("mod.rs"))
            .find(|p| p.is_file())
            .unwrap_or(shared)
    }

    #[test]
    fn each_engine_module_builds_its_rule_for_its_own_engine() {
        for engine in SqlEngine::ALL {
            let label = engine.source_type().label();
            let path = engine_mod_rs(label);
            let path = path.display();
            let text: String = std::fs::read_to_string(path.to_string())
                .unwrap()
                .split_whitespace()
                .collect();
            let call = format!("CapRule::for_engine(SqlEngine::{engine:?},");
            assert!(
                text.contains(&call),
                "{} must contain {call}",
                path.display()
            );
        }
    }

    #[test]
    fn only_postgres_keeps_an_unset_budget_unset_and_a_one_byte_width_floor() {
        for engine in SqlEngine::ALL {
            let rule = CapRule::for_engine(engine, None, None);
            if engine == SqlEngine::Postgres {
                assert_eq!(rule.budget_mb, None, "{engine:?}");
                assert_eq!(rule.min_arrow_row_bytes, 1, "{engine:?}");
            } else {
                assert_eq!(rule.budget_mb, Some(DEFAULT_BATCH_TARGET_MB), "{engine:?}");
                assert_eq!(rule.min_arrow_row_bytes, 64, "{engine:?}");
            }
        }
    }

    #[test]
    fn a_budget_in_bytes_past_the_word_saturates_instead_of_wrapping() {
        let rule = budgeted(PROBE_BATCH_SIZE, Some(1 << 44));
        assert_eq!(cap(&rule, 1_000, 10), Some(usize::MAX / 100));
    }

    #[test]
    fn the_operator_line_names_the_engine_the_width_and_each_limit_that_applied() {
        let server = ServerLimit {
            bytes: 2_936_012,
            width_percent: 120,
            min_row_bytes: 64,
        };
        let pg = CapRule::for_engine(SqlEngine::Postgres, None, Some(server));
        let fit = pg.fit(first(1_000_000, 1_000)).unwrap();
        assert_eq!(
            pg.describe(first(1_000_000, 1_000), &fit, 2_446, 10_000),
            "memory cap: postgres: first batch 1000000 B over 1000 row(s) = 1000 B a row; server limit 2936012 B; batch_size → 2446 (configured=10000)"
        );
        let my = CapRule::for_engine(SqlEngine::Mysql, Some(16), None);
        let fit = my.fit(first(1_000_000, 1_000)).unwrap();
        assert_eq!(
            my.describe(first(1_000_000, 1_000), &fit, 16_777, 20_000),
            "memory cap: mysql: first batch 1000000 B over 1000 row(s) = 1000 B a row; budget 16 MB; batch_size → 16777 (configured=20000)"
        );
    }

    #[test]
    fn a_server_limit_and_the_budget_take_the_smaller_row_count() {
        let rule = |mb| {
            CapRule::for_engine(
                SqlEngine::Postgres,
                mb,
                Some(ServerLimit {
                    bytes: 2_936_012,
                    width_percent: 120,
                    min_row_bytes: 64,
                }),
            )
        };
        assert_eq!(cap(&rule(None), 1_000_000, 1_000), Some(2_446));
        assert_eq!(cap(&rule(Some(2)), 1_000_000, 1_000), Some(2_097));
        assert_eq!(cap(&rule(Some(64)), 1_000_000, 1_000), Some(2_446));
        assert_eq!(
            cap(&rule(None), 10, 10),
            Some(45_875),
            "server width floored at 64 B"
        );
        assert_eq!(
            cap(&rule(Some(1)), 1_000_000_000, 10),
            Some(100),
            "each leg floored"
        );
    }

    #[test]
    fn an_empty_first_batch_measures_nothing_and_keeps_the_cap_open() {
        let rule = budgeted(1, Some(16));
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 20_000);
        assert_eq!(c.cap_from_first_batch(first(0, 0), &rule), None);
        assert_eq!(
            c.cap_from_first_batch(first(1_000_000, 1_000), &rule),
            Some(16_777)
        );
        assert_eq!(
            c.cap_from_first_batch(first(1_000_000, 1_000), &budgeted(1, Some(1))),
            None
        );
        assert_eq!(c.target(), 16_777);
    }

    #[test]
    fn a_rule_without_a_width_floor_refuses_a_zero_width_batch() {
        let rule = CapRule {
            engine: SqlEngine::Mysql,
            floor_rows: 1,
            min_arrow_row_bytes: 0,
            budget_mb: Some(1),
            server: None,
        };
        assert_eq!(cap(&rule, 0, 10), None);
    }

    #[test]
    fn a_rule_with_no_limit_caps_nothing() {
        let rule = CapRule {
            engine: SqlEngine::Mysql,
            floor_rows: 1,
            min_arrow_row_bytes: 1,
            budget_mb: None,
            server: None,
        };
        assert_eq!(cap(&rule, 1_000, 10), None);
    }

    #[test]
    fn an_estimate_cap_never_goes_below_the_requested_batch() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 50_000);
        assert_eq!(c.cap_to_estimate(10), None, "the probe size stays");
        assert_eq!(c.target(), PROBE_BATCH_SIZE);
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 50_000);
        assert_eq!(c.cap_to_estimate(9_000), Some(9_000));
        assert_eq!(c.cap_to_estimate(100), None, "one shot");
    }

    #[test]
    fn raise_ceiling_lets_cap_grow_past_static_batch_size() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 10_000);
        c.raise_configured_ceiling(500_000);
        assert_eq!(c.apply_memory_cap(480_000), Some(480_000));
        assert_eq!(c.target(), 480_000);
    }

    #[test]
    fn raise_ceiling_only_raises_never_lowers() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 10_000);
        c.raise_configured_ceiling(5_000);
        assert_eq!(c.apply_memory_cap(1_000_000), Some(10_000));
        assert_eq!(c.target(), 10_000);
    }

    #[test]
    fn raise_ceiling_after_cap_is_a_no_op() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 10_000);
        c.apply_memory_cap(8_000);
        c.raise_configured_ceiling(500_000);
        assert_eq!(c.apply_memory_cap(400_000), None);
        assert_eq!(c.target(), 8_000);
    }

    #[test]
    fn adaptive_only_fires_every_interval() {
        let mut c = AdaptiveBatchController::new(&tuning(true, 0), 50_000);
        c.apply_memory_cap(10_000);
        c.seed_pressure(Some(0));
        for _ in 0..(ADAPTIVE_SAMPLE_INTERVAL - 1) {
            assert_eq!(c.after_batch(|| Some(100)), None);
        }
        let r = c.after_batch(|| Some(100));
        assert!(
            matches!(r, Some((_, true))),
            "expected a shrink under pressure, got {r:?}"
        );
        assert!(c.target() < 10_000);
    }

    #[test]
    fn throttle_full_batch_pauses_the_whole_budget() {
        assert_eq!(throttle_sleep_us(50, 10_000, 10_000), 50_000);
        assert_eq!(throttle_sleep_us(500, 10_000, 10_000), 500_000);
    }

    #[test]
    fn throttle_scales_with_rows_pulled() {
        assert_eq!(throttle_sleep_us(50, 5_000, 10_000), 25_000);
        assert_eq!(throttle_sleep_us(50, 420, 10_000), 2_100);
        assert_eq!(throttle_sleep_us(50, 100, 10_000), 500);
    }

    #[test]
    fn throttle_total_is_independent_of_batch_count() {
        let one = throttle_sleep_us(50, 10_000, 10_000);
        let ten: u64 = (0..10).map(|_| throttle_sleep_us(50, 1_000, 10_000)).sum();
        assert_eq!(one, ten, "10×1k must equal 1×10k");
        let mut total = 0u64;
        let mut left = 10_000usize;
        while left > 0 {
            let n = left.min(420);
            total += throttle_sleep_us(50, n, 10_000);
            left -= n;
        }
        assert_eq!(
            total, 50_000,
            "10k rows in 420-row FETCHes = same 50 ms budget"
        );
    }

    #[test]
    fn throttle_zero_or_empty_never_sleeps() {
        assert_eq!(throttle_sleep_us(0, 10_000, 10_000), 0);
        assert_eq!(throttle_sleep_us(50, 0, 10_000), 0);
    }

    #[test]
    fn adaptive_noop_when_disabled() {
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 50_000);
        c.apply_memory_cap(10_000);
        for _ in 0..(ADAPTIVE_SAMPLE_INTERVAL * 2) {
            assert_eq!(c.after_batch(|| Some(999_999)), None);
        }
        assert_eq!(c.target(), 10_000);
    }
}
