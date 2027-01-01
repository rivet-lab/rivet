//! Numeric config knobs that count things: their range, what zero means, and the conversions the planner and the runtime read them through.

use crate::config::ConfigRule;
use crate::config::rule::RaisedBy;
use crate::error::{Result, codes};
use crate::scalar::{count_u64, to_i64, to_u64};

/// The default of every row-count knob: `chunk_size`, `cdc.rollover` and `rivet cdc --rollover`.
pub const DEFAULT_COUNT: usize = 100_000;

/// A count knob: its name, what raises its zero refusal, the text of that refusal and what raises its past-`i64` refusal.
#[derive(Clone, Copy)]
pub struct Knob {
    name: &'static str,
    zero: RaisedBy,
    zero_text: &'static str,
    past: RaisedBy,
}

/// The past-`i64` refusal of a knob no rule names.
const PAST: RaisedBy = RaisedBy::Code(codes::CONFIG_VALUE_OUT_OF_RANGE);

impl Knob {
    pub const CHUNK_SIZE: Knob = Knob {
        name: "chunk_size",
        zero: RaisedBy::Code(codes::CONFIG_MODE_SETTING_INVALID),
        zero_text: "{scope}: chunked mode requires {name} >= 1 (got 0)",
        past: RaisedBy::Rule(ConfigRule::ChunkSizePastI64),
    };
    pub const CHUNK_COUNT: Knob = Knob {
        name: "chunk_count",
        zero: RaisedBy::Code(codes::CONFIG_CHUNK_COUNT_INVALID),
        zero_text: "{scope}: {name} must be >= 1",
        past: PAST,
    };
    pub const ROLLOVER: Knob = Knob {
        name: "cdc.rollover",
        zero: RaisedBy::Rule(ConfigRule::CdcRolloverZero),
        zero_text: "{scope}: {name} must be >= 1 (got 0). A zero rollover rolls a part on every committed transaction; omit the {field} for the default ({default}).",
        past: PAST,
    };
    pub(crate) const PAGE_SIZE: Knob = Knob {
        name: "page_size",
        zero: RaisedBy::Rule(ConfigRule::SourcePageSizeZero),
        zero_text: "{scope}: {name} must be >= 1 (got 0). A zero page reads nothing; omit the {field} to read with a single cursor.",
        past: PAST,
    };

    pub(crate) const BATCH_SIZE: Knob = Knob {
        name: "tuning.batch_size",
        zero: RaisedBy::Code(codes::CONFIG_VALUE_OUT_OF_RANGE),
        zero_text: "{scope}: {name} must be >= 1 (got 0). A zero batch reads nothing; omit the {field} for the default or use batch_size_memory_mb.",
        past: PAST,
    };

    /// How many files of one read are uploaded at once.
    pub(crate) const UPLOADS: Knob = Knob {
        name: "upload_parallelism",
        zero: RaisedBy::Code(codes::CONFIG_VALUE_OUT_OF_RANGE),
        zero_text: "{scope}: {name} must be >= 1 (got 0). Omit the {field} to upload one file at a time.",
        past: PAST,
    };

    /// The largest value a count knob takes: a window or a page past it is not countable in a signed 64-bit key.
    pub const MAX: u64 = i64::MAX.unsigned_abs();

    fn check(&self, scope: &str, name: &str, field: &str, value: usize) -> Result<()> {
        if seeded!("config-knob-range-unchecked", false, true) && value == 0 {
            let text = self
                .zero_text
                .replace("{scope}", scope)
                .replace("{name}", name)
                .replace("{field}", field)
                .replace("{default}", &DEFAULT_COUNT.to_string());
            return Err(self.zero.refuse(text));
        }
        if seeded!("config-knob-range-unchecked", false, true) && to_u64(value) > Self::MAX {
            return Err(self.past.refuse(format!(
                "{scope}: {name} {value} is past {}, the largest count a signed 64-bit key holds. Set a value from 1 to {}.",
                Self::MAX,
                Self::MAX
            )));
        }
        Ok(())
    }

    /// Refuse a knob of an export that is zero or past `i64::MAX`.
    pub fn validate_export(&self, export: &str, value: usize) -> Result<()> {
        self.check(&format!("export '{export}'"), self.name, "field", value)
    }

    /// Refuse a Mongo source knob that is zero or past `i64::MAX`.
    pub fn validate_source(&self, value: usize) -> Result<()> {
        self.check("source.mongo", self.name, "field", value)
    }

    /// Refuse a command-line count that is zero or past `i64::MAX`, and return it.
    pub fn cli_count(&self, flag: &str, value: usize) -> Result<usize> {
        self.check("rivet cdc", flag, "flag", value)?;
        Ok(value)
    }

    /// Refuse a megabyte setting whose bytes a signed 64-bit number cannot hold.
    pub(crate) fn megabytes(
        scope: &str,
        name: &str,
        value: Option<impl TryInto<u64>>,
    ) -> Result<()> {
        Self::ceiling(scope, name, value, Self::MAX / (1024 * 1024))
    }

    /// Refuse a second setting whose milliseconds a signed 64-bit number cannot hold.
    fn seconds(scope: &str, name: &str, value: Option<u64>) -> Result<()> {
        Self::ceiling(scope, name, value, Self::MAX / 1000)
    }

    /// Refuse a tuning setting whose bytes or milliseconds overflow.
    pub(super) fn tuning(scope: &str, tuning: &crate::tuning::TuningConfig) -> Result<()> {
        for (name, mb) in [
            ("tuning.batch_size_memory_mb", tuning.batch_size_memory_mb),
            ("tuning.max_batch_memory_mb", tuning.max_batch_memory_mb),
            ("tuning.max_value_mb", tuning.max_value_mb),
        ] {
            Self::megabytes(scope, name, mb)?;
        }
        for (name, seconds) in [
            ("tuning.statement_timeout_s", tuning.statement_timeout_s),
            ("tuning.lock_timeout_s", tuning.lock_timeout_s),
        ] {
            Self::seconds(scope, name, seconds)?;
        }
        Ok(())
    }

    /// The most workers one export runs, each a source connection and a thread.
    const MAX_WORKERS: u64 = 64;

    /// Refuse a `parallel` past [`Knob::MAX_WORKERS`].
    pub(crate) fn workers(scope: &str, value: usize) -> Result<()> {
        let why = "the most workers one export runs, each with its own source connection";
        Self::at_most(scope, "parallel", Some(value), Self::MAX_WORKERS, why)
    }

    /// Refuse an `upload_parallelism` of zero or past the widest pool of uploads.
    pub(crate) fn uploads(export: &str, value: Option<usize>) -> Result<()> {
        if let Some(n) = value {
            Self::UPLOADS.validate_export(export, n)?;
        }
        let why = "the most files one read uploads at once";
        let scope = format!("export '{export}'");
        let max = crate::scalar::to_u64(crate::workers::MAX_POOL);
        Self::at_most(&scope, Self::UPLOADS.name, value, max, why)
    }

    /// Refuse a set `value` past `max`, where the arithmetic over it ends.
    fn ceiling(scope: &str, name: &str, value: Option<impl TryInto<u64>>, max: u64) -> Result<()> {
        let why = "the largest value rivet can compute with";
        Self::at_most(scope, name, value, max, why)
    }

    /// Refuse a set `value` past `max`, saying what `max` is.
    fn at_most(
        scope: &str,
        name: &str,
        value: Option<impl TryInto<u64>>,
        max: u64,
        why: &str,
    ) -> Result<()> {
        let Some(value) = value.map(|v| v.try_into().unwrap_or(u64::MAX)) else {
            return Ok(());
        };
        if seeded!("config-size-ceiling-unchecked", false, value > max) {
            return Err(PAST.refuse(format!(
                "{scope}: {name} {value} is past {max}, {why}. Set a value up to {max}."
            )));
        }
        Ok(())
    }

    /// Refuse a null-ratio threshold that is not a number from 0 to 1.
    pub fn ratio(scope: &str, column: &str, value: f64) -> Result<f64> {
        if seeded!("config-knob-range-unchecked", false, true)
            && (value.is_nan() || !(0.0..=1.0).contains(&value))
        {
            return Err(ConfigRule::QualityNullRatioOutsideUnitInterval.refuse(format!(
                "{scope}: quality.null_ratio_max for column '{column}' is {value}, outside 0 to 1. A ratio is the share of rows that may be NULL; set a number from 0 to 1."
            )));
        }
        Ok(value)
    }

    /// Refuse the first (by column name) null-ratio threshold that is not a number from 0 to 1.
    pub(crate) fn ratios(
        scope: &str,
        thresholds: &std::collections::BTreeMap<String, f64>,
    ) -> Result<()> {
        let mut sorted: Vec<_> = thresholds.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (column, value) in sorted {
            Self::ratio(scope, column, *value)?;
        }
        Ok(())
    }

    /// The number of keys `min..=max` holds, 1 for an empty range, in a width no `i64` span can overflow.
    pub fn key_span(min: i64, max: i64) -> u128 {
        seeded!(
            "key-span-read-in-i64",
            u128::from((max - min).max(0).unsigned_abs()) + 1,
            (i128::from(max) - i128::from(min)).max(0).unsigned_abs() + 1
        )
    }

    /// The keys in `first..=last` as the `i64` an estimate is kept in: 0 for an empty range, `i64::MAX` at most.
    pub fn inclusive_count(first: i64, last: i64) -> i64 {
        if last < first {
            return 0;
        }
        to_i64(Self::key_span(first, last).min(u128::from(Self::MAX)))
    }

    /// The keys one window holds: `chunk_count` windows over `span` keys, else `chunk_size` keys.
    pub fn window_size(chunk_size: usize, chunk_count: Option<usize>, span: u128) -> u128 {
        match chunk_count {
            Some(count) => span.div_ceil(u128::from(to_u64(count.max(1)))),
            None => u128::from(to_u64(chunk_size)),
        }
    }

    /// The distance `min` to `max`, from 1 up to `i64::MAX`, for a sparsity estimate.
    pub fn range_span(min: i64, max: i64) -> i64 {
        to_i64((i128::from(max) - i128::from(min)).max(1))
    }

    /// How many windows of `chunk_size` keys cover `range_span`, 0 for a zero size.
    pub fn logical_windows(range_span: i64, chunk_size: usize) -> i64 {
        if chunk_size == 0 {
            return 0;
        }
        to_i64(
            u128::from(count_u64(range_span))
                .div_ceil(u128::from(to_u64(chunk_size)))
                .min(u128::from(Self::MAX)),
        )
    }

    /// A count in a width where its product with any 64-bit number fits.
    pub fn wide(value: usize) -> i128 {
        i128::from(to_u64(value))
    }
}

#[cfg(test)]
mod tests {
    use crate::config::quantity::{DEFAULT_COUNT, Knob};
    use crate::error::{Result, error_code};

    fn code_of(r: Result<()>) -> &'static str {
        error_code(&r.expect_err("refused")).expect("coded")
    }

    #[test]
    fn zero_and_past_i64_are_refused_by_the_knobs_own_code() {
        let past = usize::try_from(i64::MAX).unwrap() + 1;
        for (knob, zero) in [
            (Knob::CHUNK_SIZE, "RIVET_CONFIG_MODE_SETTING_INVALID"),
            (Knob::CHUNK_COUNT, "RIVET_CONFIG_CHUNK_COUNT_INVALID"),
            (Knob::ROLLOVER, "RIVET_CONFIG_CDC_ROLLOVER_INVALID"),
            (Knob::PAGE_SIZE, "RIVET_CONFIG_VALUE_OUT_OF_RANGE"),
        ] {
            assert_eq!(code_of(knob.validate_export("e", 0)), zero);
            for over in [past, usize::MAX] {
                assert_eq!(
                    code_of(knob.validate_export("e", over)),
                    "RIVET_CONFIG_VALUE_OUT_OF_RANGE"
                );
            }
            for ok in [1, 3, DEFAULT_COUNT, usize::try_from(i64::MAX).unwrap()] {
                assert!(knob.validate_export("e", ok).is_ok(), "{ok}");
            }
        }
    }

    #[test]
    fn the_refusal_names_the_knob_the_value_and_the_remedy() {
        let zero = Knob::ROLLOVER.validate_export("orders", 0).unwrap_err();
        assert_eq!(
            zero.to_string(),
            "export 'orders': cdc.rollover must be >= 1 (got 0). A zero rollover rolls a part on every committed transaction; omit the field for the default (100000)."
        );
        let past = Knob::CHUNK_SIZE
            .validate_export("orders", usize::MAX)
            .unwrap_err();
        assert_eq!(
            past.to_string(),
            format!(
                "export 'orders': chunk_size {} is past 9223372036854775807, the largest count a signed 64-bit key holds. Set a value from 1 to 9223372036854775807.",
                usize::MAX
            )
        );
        let flag = Knob::ROLLOVER.cli_count("--rollover", 0).unwrap_err();
        assert_eq!(
            flag.to_string(),
            "rivet cdc: --rollover must be >= 1 (got 0). A zero rollover rolls a part on every committed transaction; omit the flag for the default (100000)."
        );
        assert_eq!(
            Knob::CHUNK_SIZE
                .validate_export("orders", 0)
                .unwrap_err()
                .to_string(),
            "export 'orders': chunked mode requires chunk_size >= 1 (got 0)"
        );
        assert_eq!(
            Knob::CHUNK_COUNT
                .validate_export("orders", 0)
                .unwrap_err()
                .to_string(),
            "export 'orders': chunk_count must be >= 1"
        );
    }

    #[test]
    fn uploads_at_once_are_held_to_the_widest_pool() {
        let max = crate::workers::MAX_POOL;
        for fine in [None, Some(1), Some(max)] {
            Knob::uploads("orders", fine).unwrap();
        }
        for (bad, said) in [(0, "must be >= 1"), (max + 1, "the most files one read")] {
            let e = Knob::uploads("orders", Some(bad)).unwrap_err().to_string();
            assert!(
                e.contains("'orders'") && e.contains("upload_parallelism") && e.contains(said),
                "{e}"
            );
        }
    }

    #[test]
    fn a_source_knob_names_the_source_block() {
        let e = Knob::PAGE_SIZE.validate_source(0).unwrap_err();
        assert_eq!(
            e.to_string(),
            "source.mongo: page_size must be >= 1 (got 0). A zero page reads nothing; omit the field to read with a single cursor."
        );
    }

    #[test]
    fn a_ratio_is_a_number_from_zero_to_one() {
        for ok in [0.0, 0.5, 1.0] {
            assert_eq!(Knob::ratio("export 'e'", "c", ok).unwrap(), ok);
        }
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.5, 5.0, -0.1] {
            let e = Knob::ratio("export 'e'", "c", bad).unwrap_err();
            assert_eq!(
                error_code(&e).unwrap(),
                "RIVET_CONFIG_VALUE_OUT_OF_RANGE",
                "{bad}"
            );
            assert!(e.to_string().contains("outside 0 to 1"), "{e}");
        }
    }

    #[test]
    fn a_full_i64_range_has_a_span_and_a_window_no_i64_holds() {
        let span = Knob::key_span(i64::MIN, i64::MAX);
        assert_eq!(span, 1u128 << 64);
        assert_eq!(Knob::window_size(7, Some(1), span), 1u128 << 64);
        assert_eq!(Knob::window_size(7, Some(2), span), 1u128 << 63);
        assert_eq!(Knob::window_size(7, None, span), 7);
        assert_eq!(Knob::key_span(10, 5), 1);
        assert_eq!(Knob::key_span(1, 100), 100);
        assert_eq!(Knob::window_size(7, Some(7), 100), 15);
    }

    #[test]
    fn the_sparsity_figures_saturate_instead_of_overflowing() {
        assert_eq!(Knob::range_span(i64::MIN, i64::MAX), i64::MAX);
        assert_eq!(Knob::range_span(5, 5), 1);
        assert_eq!(Knob::range_span(0, 1000), 1000);
        assert_eq!(Knob::logical_windows(1000, 100), 10);
        assert_eq!(Knob::logical_windows(1001, 100), 11);
        assert_eq!(Knob::logical_windows(i64::MAX, 1), i64::MAX);
        assert_eq!(Knob::logical_windows(1000, 0), 0);
        assert_eq!(Knob::logical_windows(1000, usize::MAX), 1);
        assert_eq!(Knob::wide(usize::MAX), i128::from(u64::MAX));
        assert_eq!(Knob::wide(42), 42);
        assert_eq!(Knob::inclusive_count(i64::MIN, i64::MAX), i64::MAX);
        assert_eq!(Knob::inclusive_count(1, 30), 30);
        assert_eq!(Knob::inclusive_count(10, 5), 0);
    }
}
