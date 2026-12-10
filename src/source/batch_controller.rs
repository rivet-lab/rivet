//! Shared adaptive-batch state machine for the per-engine export loops.

use crate::tuning::{ADAPTIVE_SAMPLE_INTERVAL, SourceTuning, next_adaptive_batch_size};

/// Initial probe size: small enough to measure per-row Arrow bytes before a memory cap exists, without a wide-row first batch blowing the budget.
pub(crate) const PROBE_BATCH_SIZE: usize = 500;

pub(crate) use crate::tuning::memory::DEFAULT_BATCH_TARGET_MB;

/// Lower bound on the measured Arrow row width for the engines that read rows into a buffer first.
pub(crate) const MIN_ARROW_ROW_BYTES: usize = 64;

const BYTES_PER_MB: usize = 1024 * 1024;

/// What the first batch measured: its Arrow bytes and its row count.
#[derive(Clone, Copy)]
pub(crate) struct FirstBatch {
    pub(crate) arrow_bytes: usize,
    pub(crate) rows: usize,
}

impl FirstBatch {
    /// A first batch of `rows` rows whose Arrow bytes an engine measured itself.
    pub(crate) fn new(arrow_bytes: usize, rows: usize) -> Self {
        Self { arrow_bytes, rows }
    }

    /// The first batch as the sink is about to receive it.
    pub(crate) fn of(batch: &arrow::record_batch::RecordBatch) -> Self {
        Self {
            arrow_bytes: SourceTuning::batch_memory_bytes(batch),
            rows: batch.num_rows(),
        }
    }
}

/// A server-side memory ceiling the engine reports, read at its own estimate of a row's width.
pub(crate) struct ServerLimit {
    pub(crate) bytes: usize,
    pub(crate) width_percent: usize,
    pub(crate) min_row_bytes: usize,
}

/// The engine's inputs to the memory-cap rule: its floor, its row-width floor, its budget and its server ceiling.
pub(crate) struct CapRule {
    pub(crate) floor_rows: usize,
    pub(crate) min_arrow_row_bytes: usize,
    pub(crate) budget_mb: Option<usize>,
    pub(crate) server: Option<ServerLimit>,
}

impl CapRule {
    /// The rule of an engine with no server ceiling: the budget (the default one when unset) at the measured width.
    pub(crate) fn budgeted(floor_rows: usize, budget_mb: Option<usize>) -> Self {
        Self {
            floor_rows,
            min_arrow_row_bytes: MIN_ARROW_ROW_BYTES,
            budget_mb: Some(budget_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB)),
            server: None,
        }
    }

    /// Rows that fit every limit at the measured width, each limit floored at `floor_rows`; `None` when the batch has no measurable width.
    fn rows_for(&self, first: FirstBatch) -> Option<usize> {
        let arrow_row = first
            .arrow_bytes
            .checked_div(first.rows)?
            .max(self.min_arrow_row_bytes);
        let budget = match self.budget_mb {
            Some(mb) => Some(fit(
                mb.saturating_mul(BYTES_PER_MB),
                arrow_row,
                self.floor_rows,
            )?),
            None => None,
        };
        let server = match &self.server {
            Some(s) => {
                let width = (arrow_row.saturating_mul(s.width_percent) / 100).max(s.min_row_bytes);
                Some(fit(s.bytes, width, self.floor_rows)?)
            }
            None => None,
        };
        match (budget, server) {
            (Some(b), Some(s)) => Some(b.min(s)),
            (Some(one), None) | (None, Some(one)) => Some(one),
            (None, None) => None,
        }
    }
}

/// Rows of `row_bytes` that fit `bytes`, never below `floor`.
fn fit(bytes: usize, row_bytes: usize, floor: usize) -> Option<usize> {
    Some(bytes.checked_div(row_bytes)?.max(floor))
}

/// Owns the batch-size state machine shared by all engine export loops.
pub(crate) struct AdaptiveBatchController {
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
    pub(crate) fn new(tuning: &SourceTuning, configured_batch_size: usize) -> Self {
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
    pub(crate) fn raise_configured_ceiling(&mut self, new_configured: usize) {
        if !self.cap_applied {
            self.configured = self.configured.max(new_configured.max(1));
        }
    }

    /// Seed the adaptive baseline with a pre-loop pressure sample so the first adaptive decision compares against a real prior reading (matches the pre-extraction PG/MySQL behaviour).
    pub(crate) fn seed_pressure(&mut self, initial: Option<u64>) {
        if self.adaptive {
            self.last_pressure = initial;
        }
    }

    /// Rows to request for the next batch.
    pub(crate) fn target(&self) -> usize {
        self.effective
    }

    /// One-shot cap from the first batch's measured row width: the smallest row count that every limit of `rule` allows.
    pub(crate) fn cap_from_first_batch(
        &mut self,
        first: FirstBatch,
        rule: &CapRule,
    ) -> Option<usize> {
        let target = rule.rows_for(first)?;
        let new = self.apply_memory_cap(target);
        if let Some(rows) = new {
            log::info!(
                "memory cap: arrow row width from {} B over {} row(s), budget {:?} MB, server limit {:?} B → batch_size → {} (configured={})",
                first.arrow_bytes,
                first.rows,
                rule.budget_mb,
                rule.server.as_ref().map(|s| s.bytes),
                rows,
                self.configured
            );
        }
        new
    }

    /// One-shot cap from a schema-derived row estimate, never below the batch size already requested.
    pub(crate) fn cap_to_estimate(&mut self, estimate: usize) -> Option<usize> {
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
    pub(crate) fn after_batch(
        &mut self,
        sample: impl FnOnce() -> Option<u64>,
    ) -> Option<(usize, bool)> {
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
    pub(crate) fn throttle(&self, rows_in_batch: usize) {
        let us = throttle_sleep_us(self.throttle_ms, rows_in_batch, self.configured);
        if us > 0 {
            std::thread::sleep(std::time::Duration::from_micros(us));
        }
    }
}

/// Row-proportional throttle, in **microseconds**.
fn throttle_sleep_us(throttle_ms: u64, rows: usize, configured: usize) -> u64 {
    if throttle_ms == 0 || rows == 0 {
        return 0;
    }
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
        let rule = CapRule::budgeted(1, Some(16));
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
        FirstBatch::new(arrow_bytes, rows)
    }

    fn cap(rule: &CapRule, arrow_bytes: usize, rows: usize) -> Option<usize> {
        AdaptiveBatchController::new(&tuning(false, 0), usize::MAX)
            .cap_from_first_batch(first(arrow_bytes, rows), rule)
    }

    #[test]
    fn a_budgeted_rule_fits_the_budget_at_the_measured_width() {
        let rule = CapRule::budgeted(500, Some(16));
        assert_eq!(cap(&rule, 1_000_000, 1_000), Some(16_777));
        assert_eq!(
            cap(&CapRule::budgeted(700, Some(16)), 1 << 30, 100),
            Some(700),
            "floored"
        );
        assert_eq!(cap(&rule, 100, 100), Some(262_144), "width floored at 64 B");
    }

    #[test]
    fn an_unset_budget_is_the_default_budget() {
        let rule = CapRule::budgeted(1, None);
        assert_eq!(rule.budget_mb, Some(DEFAULT_BATCH_TARGET_MB));
        assert_eq!(cap(&rule, 64_000, 1_000), Some(1_048_576));
        assert_eq!(
            cap(&CapRule::budgeted(1, Some(1)), 64_000, 1_000),
            Some(16_384)
        );
    }

    #[test]
    fn each_engine_floor_holds_on_a_row_wider_than_the_budget() {
        let wide = 1 << 30;
        assert_eq!(cap(&CapRule::budgeted(1, Some(1)), wide, 1), Some(1));
        assert_eq!(
            cap(&CapRule::budgeted(PROBE_BATCH_SIZE, Some(1)), wide, 1),
            None,
            "the probe size is the floor"
        );
        assert_eq!(
            cap(&CapRule::budgeted(PROBE_BATCH_SIZE + 1, Some(1)), wide, 1),
            Some(501)
        );
    }

    #[test]
    fn a_server_limit_and_the_budget_take_the_smaller_row_count() {
        let rule = |mb| CapRule {
            floor_rows: 100,
            min_arrow_row_bytes: 1,
            budget_mb: mb,
            server: Some(ServerLimit {
                bytes: 2_936_012,
                width_percent: 120,
                min_row_bytes: 64,
            }),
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
        let rule = CapRule::budgeted(1, Some(16));
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 20_000);
        assert_eq!(c.cap_from_first_batch(first(0, 0), &rule), None);
        assert_eq!(
            c.cap_from_first_batch(first(1_000_000, 1_000), &rule),
            Some(16_777)
        );
        assert_eq!(
            c.cap_from_first_batch(first(1_000_000, 1_000), &CapRule::budgeted(1, Some(1))),
            None
        );
        assert_eq!(c.target(), 16_777);
    }

    #[test]
    fn a_rule_without_a_width_floor_refuses_a_zero_width_batch() {
        let rule = CapRule {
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
