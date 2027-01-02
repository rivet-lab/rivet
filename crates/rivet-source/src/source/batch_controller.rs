//! Shared adaptive-batch state machine for the per-engine export loops.

use crate::scalar::to_u64;
use crate::sql::dialect::{SqlEngine, cap_floors};
use crate::tuning::{ADAPTIVE_SAMPLE_INTERVAL, SourceTuning, next_adaptive_batch_size};

pub(crate) use crate::sql::dialect::PROBE_BATCH_SIZE;
pub(crate) use crate::tuning::memory::DEFAULT_BATCH_TARGET_MB;

const BYTES_PER_MB: usize = 1024 * 1024;

/// What a batch, or a portion of several, measured: its Arrow bytes and its row count.
#[derive(Clone, Copy, Default)]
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

    /// This one and `next` measured together.
    pub fn and(self, next: Self) -> Self {
        Self {
            arrow_bytes: self.arrow_bytes + next.arrow_bytes,
            rows: self.rows + next.rows,
        }
    }

    /// A first batch of known measurements, for the tests that grade the rule without building a batch.
    #[cfg(any(test, feature = "testkit"))]
    pub fn measured(arrow_bytes: usize, rows: usize) -> Self {
        Self { arrow_bytes, rows }
    }
}

/// The engine's inputs to the memory-cap rule: its floor, its row-width floor and its budget.
pub struct CapRule {
    engine: SqlEngine,
    floor_rows: usize,
    min_arrow_row_bytes: usize,
    budget_mb: usize,
}

/// What a rule measured on a first batch: the row width it divided by and the rows that fit.
struct Fit {
    arrow_row: usize,
    rows: usize,
}

impl CapRule {
    /// The rule of `engine`: its floors from the dialect module, and the operator's budget, or the default one.
    pub fn for_engine(engine: SqlEngine, budget_mb: Option<usize>) -> Self {
        let floors = cap_floors(engine);
        Self {
            engine,
            floor_rows: floors.rows,
            min_arrow_row_bytes: floors.arrow_row_bytes,
            budget_mb: budget_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB),
        }
    }

    /// Rows that fit the budget at the measured width, floored at `floor_rows`; `None` when the batch has no measurable width.
    fn fit(&self, first: FirstBatch) -> Option<Fit> {
        let arrow_row = first
            .arrow_bytes
            .checked_div(first.rows)?
            .max(self.min_arrow_row_bytes);
        let rows = rows_in(self.budget_mb * BYTES_PER_MB, arrow_row, self.floor_rows)?;
        Some(Fit { arrow_row, rows })
    }

    /// The operator's line for a cap that ran: the engine, what was measured, the budget and the batch size it gave.
    fn describe(&self, first: FirstBatch, fit: &Fit, new: usize, configured: usize) -> String {
        format!(
            "memory cap: {}: first batch {} B over {} row(s) = {} B a row; budget {} MB; batch_size → {new} (configured={configured})",
            self.engine.source_type().label(),
            first.arrow_bytes,
            first.rows,
            fit.arrow_row,
            self.budget_mb,
        )
    }
}

/// Rows of `row_bytes` that fit `bytes`, never below `floor`.
fn rows_in(bytes: usize, row_bytes: usize, floor: usize) -> Option<usize> {
    Some(bytes.checked_div(row_bytes)?.max(floor))
}

/// The most bytes of source rows one batch is built from, however many rows the server was asked for.
const MAX_HELD_BYTES: usize = BYTES_PER_MB;

/// Whether `bytes` of source rows are enough for one batch.
fn fill_a_batch(bytes: usize) -> bool {
    !seeded!("wide-rows-after-narrow-ones-held-whole", true, false)
        && bytes
            >= seeded!(
                "batch-held-up-to-the-whole-budget",
                DEFAULT_BATCH_TARGET_MB * BYTES_PER_MB,
                MAX_HELD_BYTES
            )
}

/// The rows received and not turned into a batch yet, and their bytes.
pub struct Held<R> {
    rows: Vec<R>,
    bytes: usize,
}

impl<R> Default for Held<R> {
    /// No rows yet.
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
        }
    }
}

impl<R> Held<R> {
    /// Takes in `row` of `bytes` and says whether the rows held are a batch: they fill the bytes, or are `most` rows.
    pub fn takes(&mut self, row: R, bytes: usize, most: usize) -> bool {
        self.bytes += bytes;
        self.rows.push(row);
        self.rows.len() >= most || fill_a_batch(self.bytes)
    }

    /// The rows held.
    pub fn rows(&self) -> &[R] {
        &self.rows
    }

    /// Lets the rows held go and keeps their room for the next ones.
    pub fn clear(&mut self) {
        self.bytes = 0;
        self.rows.clear();
    }
}

/// Owns the batch-size state machine shared by all engine export loops.
pub struct AdaptiveBatchController {
    effective: usize,
    base: usize,
    configured: usize,
    adaptive: bool,
    throttle_ms: u64,
    batch_count: usize,
    portion_rows: usize,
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
            portion_rows: 0,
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

    /// The rows of the next batch from the width of the last ones, asked again after every batch, or `None` when they stay; under pressure they never grow by it.
    pub fn refit(&mut self, last: FirstBatch, rule: &CapRule) -> Option<usize> {
        let fit = rule.fit(last)?;
        let target = fit.rows.min(self.configured).max(1);
        let paced = self.effective < self.base;
        self.base = target;
        let rows = if paced {
            self.effective.min(target)
        } else {
            target
        };
        let changed = std::mem::replace(&mut self.effective, rows) != rows;
        changed.then(|| {
            log::info!(target: "rivet::source::batch_controller", "{}", rule.describe(last, &fit, rows, self.configured));
            rows
        })
    }

    fn apply_memory_cap(&mut self, memory_target: usize) -> Option<usize> {
        if self.cap_applied {
            return None;
        }
        self.cap_applied = true;
        let target = memory_target.max(1).min(self.configured);
        self.base = target;
        if target == self.effective {
            None
        } else {
            self.effective = target;
            Some(target)
        }
    }

    /// Counts `rows` of a stream that has no portions of its own and says whether they complete one of `target` rows.
    pub fn completes_portion(&mut self, rows: usize) -> bool {
        self.portion_rows += rows;
        let complete = self.portion_rows >= self.effective;
        if complete {
            self.portion_rows = 0;
        }
        complete
    }

    /// Call after each portion.
    pub fn after_batch(&mut self, sample: impl FnOnce() -> Option<u64>) -> Option<(usize, bool)> {
        self.batch_count += 1;
        if !self.adaptive || !self.batch_count.is_multiple_of(ADAPTIVE_SAMPLE_INTERVAL) {
            return None;
        }
        let cur = sample()?;
        let under_pressure = self.last_pressure.is_some_and(|prev| cur > prev);
        self.last_pressure = Some(cur);
        let next = next_adaptive_batch_size(self.effective, self.base, under_pressure);
        if next == self.effective {
            None
        } else {
            self.effective = next;
            Some((next, under_pressure))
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
fn throttle_sleep_us(throttle_ms: u64, rows: usize, configured: usize) -> u64 {
    if throttle_ms == 0 || rows == 0 {
        return 0;
    }
    let configured = u128::from(to_u64(configured.max(1)));
    u64::try_from(u128::from(throttle_ms) * 1_000 * u128::from(to_u64(rows)) / configured)
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use crate::source::batch_controller::{
        AdaptiveBatchController, BYTES_PER_MB, CapRule, FirstBatch, Held, MAX_HELD_BYTES,
        throttle_sleep_us,
    };
    use crate::sql::dialect::{PROBE_BATCH_SIZE, SqlEngine, cap_floors};
    use crate::tuning::memory::DEFAULT_BATCH_TARGET_MB;
    use crate::tuning::{ADAPTIVE_SAMPLE_INTERVAL, SourceTuning};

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
            budget_mb: budget_mb.unwrap_or(DEFAULT_BATCH_TARGET_MB),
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
        assert_eq!(rule.budget_mb, DEFAULT_BATCH_TARGET_MB);
        assert_eq!(cap(&rule, 64_000, 1_000), Some(1_048_576));
        assert_eq!(cap(&budgeted(1, Some(1)), 64_000, 1_000), Some(16_384));
    }

    fn engine_floor(engine: SqlEngine) -> usize {
        cap_floors(engine).rows
    }

    #[test]
    fn each_engine_rule_carries_its_own_floors() {
        for engine in SqlEngine::ALL {
            let rule = CapRule::for_engine(engine, Some(1));
            assert_eq!(rule.floor_rows, engine_floor(engine), "{engine:?}");
        }
        let oracle = CapRule::for_engine(SqlEngine::Oracle, None);
        let mysql = CapRule::for_engine(SqlEngine::Mysql, None);
        assert_eq!((oracle.floor_rows, mysql.floor_rows), (1, 500));
    }

    #[test]
    fn each_engine_floor_holds_on_a_row_wider_than_the_budget() {
        let wide = 1 << 30;
        for engine in SqlEngine::ALL {
            let floor = engine_floor(engine);
            let rule = CapRule::for_engine(engine, Some(1));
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

    #[test]
    fn every_engine_has_the_default_budget_and_the_width_floor() {
        for engine in SqlEngine::ALL {
            let rule = CapRule::for_engine(engine, None);
            assert_eq!(rule.budget_mb, DEFAULT_BATCH_TARGET_MB, "{engine:?}");
            assert_eq!(rule.min_arrow_row_bytes, 64, "{engine:?}");
        }
    }

    #[test]
    fn the_largest_budget_a_config_takes_is_read_whole() {
        let rule = budgeted(PROBE_BATCH_SIZE, Some((1 << 43) - 1));
        assert_eq!(cap(&rule, 1_000, 10), Some(((1 << 63) - (1 << 20)) / 100));
    }

    #[test]
    fn the_operator_line_names_the_engine_the_width_and_the_budget() {
        let my = CapRule::for_engine(SqlEngine::Mysql, Some(16));
        let fit = my.fit(first(1_000_000, 1_000)).unwrap();
        assert_eq!(
            my.describe(first(1_000_000, 1_000), &fit, 16_777, 20_000),
            "memory cap: mysql: first batch 1000000 B over 1000 row(s) = 1000 B a row; budget 16 MB; batch_size → 16777 (configured=20000)"
        );
    }

    #[test]
    fn a_refit_follows_the_width_of_the_last_batch_both_ways() {
        let two = first(1_000, 2).and(first(500, 3));
        assert_eq!((two.arrow_bytes, two.rows), (1_500, 5));
        let rule = budgeted(1, Some(1));
        let mut c = AdaptiveBatchController::new(&tuning(false, 0), 5_000);
        assert_eq!(c.refit(first(100_000, 1_000), &rule), Some(5_000));
        assert_eq!(c.refit(first(0, 0), &rule), None, "nothing was read");
        assert_eq!(c.target(), 5_000, "never past the configured rows");
        assert_eq!(c.refit(first(1_000_000, 1_000), &rule), Some(1_048));
        assert_eq!(c.refit(first(500_000, 1_000), &rule), Some(2_097));
        assert_eq!(c.refit(first(500_000, 1_000), &rule), None, "as it was");
        assert_eq!(c.target(), 2_097);
    }

    #[test]
    fn a_refit_does_not_undo_a_shrink_under_pressure() {
        let rule = budgeted(1, Some(1));
        let mut c = AdaptiveBatchController::new(&tuning(true, 0), 5_000);
        c.refit(first(500_000, 1_000), &rule);
        c.effective = 1_500;
        assert_eq!(c.refit(first(400_000, 1_000), &rule), None);
        assert_eq!((c.target(), c.base), (1_500, 2_621));
        assert_eq!(c.refit(first(1_000_000, 1_000), &rule), Some(1_048));
        assert_eq!(c.base, 1_048);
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
            budget_mb: 1,
        };
        assert_eq!(cap(&rule, 0, 10), None);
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

    /// How many rows a batch holds when rows of `bytes` each arrive and at most `most` are taken.
    fn rows_of_a_batch(bytes: usize, most: usize) -> usize {
        let mut held = Held::default();
        (1..=20_000).find(|_| held.takes((), bytes, most)).unwrap()
    }

    #[test]
    fn a_batch_is_one_megabyte_of_rows_or_the_rows_asked_for() {
        assert_eq!(rows_of_a_batch(1_024, 10_000), 1_024);
        assert_eq!(rows_of_a_batch(1_025, 10_000), 1_024);
        assert_eq!(rows_of_a_batch(10, 10_000), 10_000);
        assert_eq!(rows_of_a_batch(5 * BYTES_PER_MB, 10_000), 1);
    }

    #[test]
    fn the_gate_reads_the_bytes_a_batch_holds() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/batch_memory.json"))
                .unwrap();
        assert_eq!(fixture["max_held_bytes"], MAX_HELD_BYTES);
    }

    #[test]
    fn a_wide_row_after_narrow_ones_ends_the_batch_and_the_next_one_starts_empty() {
        let mut held = Held::default();
        assert!(!held.takes('a', 1, 10));
        assert!(held.takes('b', MAX_HELD_BYTES, 10));
        assert_eq!(held.rows(), ['a', 'b']);
        held.clear();
        assert!(held.rows().is_empty());
        assert!(!held.takes('c', MAX_HELD_BYTES - 1, 10));
        assert_eq!(held.rows(), ['c']);
    }

    #[test]
    fn a_stream_completes_a_portion_every_target_rows() {
        let mut c = AdaptiveBatchController::new(&tuning(true, 0), 100);
        let complete: Vec<bool> = [60, 39, 1, 99, 250, 100]
            .into_iter()
            .map(|rows| c.completes_portion(rows))
            .collect();
        assert_eq!(complete, [false, false, true, false, true, true]);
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
