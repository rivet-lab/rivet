//! First-run density probe (#148): sample the chunk key instead of believing the catalog's row estimate.

use crate::scalar::{to_f64, to_u64, whole_i64};
/// How a snapshot's row figure was obtained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EstimateMethod {
    /// Below the triage line — the catalog figure is accepted as-is (no strategy boundary is near.
    CatalogTriaged,
    /// The engine's catalog figure is near-exact by construction (MSSQL `sys.partitions`).
    CatalogExact,
    /// The stratified index probe ran; the snapshot's rows are sampled.
    Probed,
    /// Small table with no usable integer key — an honest `COUNT(*)`.
    Counted,
    /// Large table with no usable key/index: the catalog figure is kept but the snapshot says so.
    Unverified,
}

impl EstimateMethod {
    pub fn label(self) -> &'static str {
        match self {
            EstimateMethod::CatalogTriaged => "catalog-triaged",
            EstimateMethod::CatalogExact => "catalog-exact",
            EstimateMethod::Probed => "probed",
            EstimateMethod::Counted => "counted",
            EstimateMethod::Unverified => "unverified",
        }
    }
}

/// One probe's outcome, carried on `TableInfo` and recorded in the snapshot.
#[derive(Debug, Clone)]
pub struct DensityProbe {
    /// The estimate init's decisions now stand on.
    pub rows: i64,
    /// Rows per key-unit across the sampled windows (1.0 = perfectly dense autoincrement.
    pub density: f64,
    pub method: EstimateMethod,
    /// The catalog's original figure, kept for the audit trail.
    pub catalog_rows: i64,
    pub k: usize,
    pub w: i64,
}

impl DensityProbe {
    /// The catalog's figure `rows`, obtained by `method` with no window sampled.
    fn catalog(rows: i64, method: EstimateMethod) -> Self {
        Self {
            rows,
            density: 0.0,
            method,
            catalog_rows: rows,
            k: 0,
            w: 0,
        }
    }

    /// The catalog's figure `rows` when the server did not say more.
    pub fn unverified(rows: i64) -> Self {
        Self::catalog(rows, EstimateMethod::Unverified)
    }
}

/// The counts a probe reads of one table, each `None` when the server gave no number.
pub trait Counts {
    /// The rows of the whole table.
    fn all(&mut self) -> Option<i64>;
    /// The smallest and the largest value of the integer key `key`.
    fn key_range(&mut self, key: &str) -> Option<(i64, i64)>;
    /// The rows whose `key` lies from `from` to `to`, both included.
    fn between(&mut self, key: &str, from: i64, to: i64) -> Option<i64>;
}

/// What an engine does with a small row claim of its catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SmallClaim {
    /// Accepted when the span of the key agrees with it.
    TrustedWhenTheSpanAgrees,
    /// Sampled like any other.
    Probed,
}

/// The server gave no number for a count the probe asked.
#[derive(Debug, PartialEq, Eq)]
pub struct NoAnswer;

/// Tables without a usable key are counted below this claim, and left unverified from it on.
const COUNTED_BELOW: i64 = 1_000_000;

/// The row estimate of a table its catalog says has `catalog` rows, sampled over the integer `key` where it has one; `None` when the key spans nothing.
pub fn estimate(
    catalog: i64,
    key: Option<&str>,
    small: SmallClaim,
    counts: &mut dyn Counts,
) -> Result<Option<DensityProbe>, NoAnswer> {
    let Some(key) = key else {
        return Ok(Some(count_or_claim(catalog, counts)));
    };
    let (min, max) = counts.key_range(key).ok_or(NoAnswer)?;
    if small == SmallClaim::TrustedWhenTheSpanAgrees
        && catalog_claim_trusted(catalog, key_span(min, max))
    {
        let triaged = DensityProbe::catalog(catalog, EstimateMethod::CatalogTriaged);
        return Ok(Some(triaged));
    }
    let offsets = stratified_offsets(min, max, PROBE_K, PROBE_W);
    if offsets.is_empty() {
        return Ok(None);
    }
    let windows: Option<Vec<i64>> = offsets
        .iter()
        .map(|off| counts.between(key, *off, window_end(*off, PROBE_W)))
        .collect();
    let windows = windows.ok_or(NoAnswer)?;
    let sampled = DensityProbe {
        k: offsets.len(),
        w: PROBE_W,
        ..DensityProbe::unverified(catalog)
    };
    if !probe_trustworthy(windows.iter().sum(), offsets.len()) {
        return Ok(Some(sampled));
    }
    let (rows, density) = estimate_from_windows(min, max, &windows, PROBE_W);
    Ok(Some(DensityProbe {
        rows,
        density,
        method: EstimateMethod::Probed,
        ..sampled
    }))
}

/// The estimate of a table without a usable key: its own count when the claim is small, else the claim.
fn count_or_claim(catalog: i64, counts: &mut dyn Counts) -> DensityProbe {
    let counted = (catalog < COUNTED_BELOW).then(|| counts.all()).flatten();
    match counted {
        Some(rows) => DensityProbe {
            catalog_rows: catalog,
            ..DensityProbe::catalog(rows, EstimateMethod::Counted)
        },
        None => DensityProbe::unverified(catalog),
    }
}

/// Tables claimed below this are candidates for tier-0 trust.
const TRIAGE_ROWS: i64 = 50_000;

/// Tier-0's honesty gate, pure for the mutation gate.
fn span_agrees_with_claim(catalog_rows: i64, span: i128) -> bool {
    span <= (i128::from(catalog_rows) * 4).max(1_000)
}

/// The number of keys `min..=max` spans.
fn key_span(min: i64, max: i64) -> i128 {
    i128::from(max) - i128::from(min) + 1
}

/// The last key of the window of `w` keys that starts at `off`, no further than a key can go.
fn window_end(off: i64, w: i64) -> i64 {
    i64::try_from(i128::from(off) + i128::from(w) - 1).unwrap_or(i64::MAX)
}

/// Tier 0: is the catalog's small row claim trusted without probing?
fn catalog_claim_trusted(catalog_rows: i64, span: i128) -> bool {
    catalog_rows < TRIAGE_ROWS && span_agrees_with_claim(catalog_rows, span)
}

/// Default probe shape: ~1–2 s per table on a real index at any size.
const PROBE_K: usize = 50;
const PROBE_W: i64 = 10_000;

/// The K stratified window starts over `[min, max]`, each window `w` wide.
fn stratified_offsets(min: i64, max: i64, k: usize, w: i64) -> Vec<i64> {
    let span = key_span(min, max);
    if span <= 0 || k == 0 || w <= 0 {
        return Vec::new();
    }
    if span <= i128::from(w) * i128::from(to_u64(k)) {
        let last = i128::from(max);
        return (i128::from(min)..=last)
            .step_by(usize::try_from(w).unwrap_or(usize::MAX))
            .filter_map(|at| i64::try_from(at).ok())
            .collect();
    }
    let gaps = (i128::from(to_u64(k)) - 1).max(1);
    let room = span - i128::from(w);
    (0..=gaps)
        .take(k)
        .map(|i| i128::from(min) + (2 * room * i + gaps) / (2 * gaps))
        .filter_map(|at| i64::try_from(at).ok())
        .collect()
}

/// #148 sparse-key guard (roast 2026-08-09): the stratified grid can only estimate a key it actually SAMPLES.
fn probe_trustworthy(sampled_rows: i64, k: usize) -> bool {
    k > 0 && sampled_rows >= crate::scalar::to_i64(k)
}

/// `rows ≈ span × Σcount/(sampled key-units)`; density = mean rows per key-unit.
fn estimate_from_windows(min: i64, max: i64, counts: &[i64], w: i64) -> (i64, f64) {
    let span = key_span(min, max);
    if counts.is_empty() || w <= 0 || span <= 0 {
        return (0, 0.0);
    }
    let sampled_units = (i128::from(to_u64(counts.len())) * i128::from(w)).min(span);
    let total: i64 = counts.iter().sum();
    let density = to_f64(total) / to_f64(sampled_units);
    (whole_i64((to_f64(span) * density).round()), density)
}

#[cfg(test)]
mod tests {
    use crate::source::init::density::{
        COUNTED_BELOW, Counts, DensityProbe, EstimateMethod, NoAnswer, PROBE_K, PROBE_W,
        SmallClaim, TRIAGE_ROWS, catalog_claim_trusted, estimate, estimate_from_windows, key_span,
        probe_trustworthy, span_agrees_with_claim, stratified_offsets, window_end,
    };

    #[test]
    fn only_a_small_claim_with_an_agreeing_span_is_trusted() {
        assert!(catalog_claim_trusted(1_000, 1_000));
        assert!(
            !catalog_claim_trusted(TRIAGE_ROWS, TRIAGE_ROWS.into()),
            "not small"
        );
        assert!(!catalog_claim_trusted(1_000, 51_000), "frozen statistics");
    }

    /// The grid covers the WHOLE span: first window at min, last window's end reaches max.
    #[test]
    fn stratified_offsets_cover_the_whole_span() {
        let (min, max, k, w) = (1_000i64, 1_000_000i64, 50usize, 10_000i64);
        let offs = stratified_offsets(min, max, k, w);
        assert_eq!(offs.len(), k);
        assert_eq!(offs[0], min, "first window starts at MIN");
        assert_eq!(
            offs[k - 1] + w - 1,
            max,
            "last window must END at MAX (fresh-id end sampled)"
        );
        for pair in offs.windows(2) {
            assert!(pair[0] < pair[1], "offsets strictly increase");
        }
    }

    /// Keys from the first to the last one a 64-bit integer holds: the span, the windows and the estimate keep the whole width.
    #[test]
    fn a_key_over_the_whole_integer_range_is_sampled_to_its_end() {
        let (min, max, w) = (i64::MIN, i64::MAX, 10_000i64);
        assert_eq!(key_span(min, max), 1i128 << 64);
        assert!(!catalog_claim_trusted(1_000, key_span(min, max)));
        let offs = stratified_offsets(min, max, 50, w);
        assert_eq!(offs.len(), 50);
        assert_eq!(offs[0], min);
        assert!(offs.is_sorted());
        assert!(offs[25] > -1_000_000_000_000_000_000);
        assert_eq!(window_end(offs[49], w), max);
        assert_eq!(window_end(max, w), max);
        assert_eq!(window_end(10, 5), 14);
        assert_eq!(stratified_offsets(max - 3, max, 50, 2), [max - 3, max - 1]);
        assert_eq!(estimate_from_windows(min, max, &[0; 50], w), (0, 0.0));
    }

    /// A span smaller than K×W degrades to contiguous FULL coverage, never a widened W (the COUNT cost bound stays k×w rows).
    #[test]
    fn stratified_offsets_clamp_on_a_tiny_span() {
        let offs = stratified_offsets(10, 109, 50, 25);
        assert_eq!(offs, vec![10, 35, 60, 85], "contiguous cover, no widening");
        assert_eq!(stratified_offsets(5, 5, 3, 10).len(), 1);
        assert!(stratified_offsets(9, 5, 3, 10).is_empty(), "inverted span");
    }

    /// The estimator: dense key → density ~1.0, rows ≈ span.
    #[test]
    fn estimate_from_windows_dense_versioned_and_gappy() {
        let w = 1_000i64;
        let (rows, d) = estimate_from_windows(1, 1_000_000, &[w; 50], w);
        assert!((d - 1.0).abs() < 1e-9);
        assert_eq!(rows, 1_000_000);
        let (rows, d) = estimate_from_windows(1, 1_000_000, &[3 * w; 50], w);
        assert!((d - 3.0).abs() < 1e-9);
        assert_eq!(rows, 3_000_000);
        let mut counts = vec![0i64; 45];
        counts.extend(vec![w; 5]);
        let (rows, d) = estimate_from_windows(1, 1_000_000, &counts, w);
        assert!((d - 0.1).abs() < 1e-9, "empty windows are data: {d}");
        assert_eq!(rows, 100_000);
    }

    /// The span gate (RED against rows-only triage.
    #[test]
    fn span_gate_catches_a_small_claim_over_a_wide_span() {
        assert!(span_agrees_with_claim(1_000, 1_000), "dense small table");
        assert!(
            span_agrees_with_claim(1_000, 3_999),
            "modest gaps tolerated"
        );
        assert!(
            !span_agrees_with_claim(1_000, 51_000),
            "the frozen-stats fixture shape MUST probe"
        );
        assert!(
            span_agrees_with_claim(100, 900),
            "the 1 000 floor for tiny tables"
        );
        assert!(!span_agrees_with_claim(100, 1_500));
    }

    /// #148: a sparse key whose windows mostly miss must NOT replace the catalog.
    #[test]
    fn probe_trustworthy_rejects_a_sparse_sample() {
        assert!(probe_trustworthy(500, 50), "dense: ~10 rows/window");
        assert!(probe_trustworthy(50, 50), "exactly the floor (1/window)");
        assert!(
            !probe_trustworthy(3, 50),
            "sparse: 3 rows across 50 windows"
        );
        assert!(!probe_trustworthy(0, 50), "all windows missed");
        assert!(!probe_trustworthy(100, 0), "no windows");
    }

    #[test]
    fn estimate_degenerate_inputs_are_zero_not_panic() {
        assert_eq!(estimate_from_windows(1, 100, &[], 10), (0, 0.0));
        assert_eq!(estimate_from_windows(1, 100, &[5], 0), (0, 0.0));
        assert_eq!(estimate_from_windows(100, 1, &[5], 10), (0, 0.0));
    }

    /// A table of `rows` with the keys `min..=max`, one row a key; it counts the questions and gives no number from question `silent_from` on.
    struct Table {
        rows: i64,
        keys: (i64, i64),
        asked: usize,
        silent_from: usize,
    }

    impl Table {
        /// `answer`, while the server still answers.
        fn say(&mut self, answer: i64) -> Option<i64> {
            self.asked += 1;
            (self.asked <= self.silent_from).then_some(answer)
        }
    }

    impl Counts for Table {
        fn all(&mut self) -> Option<i64> {
            self.say(self.rows)
        }

        fn key_range(&mut self, key: &str) -> Option<(i64, i64)> {
            assert_eq!(key, "id");
            self.say(0).map(|_| self.keys)
        }

        fn between(&mut self, key: &str, from: i64, to: i64) -> Option<i64> {
            assert_eq!((key, to - from), ("id", PROBE_W - 1));
            let held = to.min(self.keys.1) - from + 1;
            self.say(if self.rows > 0 { held } else { 0 })
        }
    }

    /// The table of the tests: `rows` rows over the keys 1 to `max`.
    fn table(rows: i64, max: i64) -> Table {
        Table {
            rows,
            keys: (1, max),
            asked: 0,
            silent_from: usize::MAX,
        }
    }

    /// What `estimate` says as (rows, method, catalog rows, windows, window width).
    fn shape(p: DensityProbe) -> (i64, EstimateMethod, i64, usize, i64) {
        (p.rows, p.method, p.catalog_rows, p.k, p.w)
    }

    /// Without a key a small claim is replaced by the count, and a large or an unanswered one is kept as unverified.
    #[test]
    fn a_table_without_a_key_is_counted_only_when_small() {
        use EstimateMethod::{Counted, Unverified};
        let ask = |catalog: i64, t: &mut Table| {
            let probe = estimate(catalog, None, SmallClaim::Probed, t);
            shape(probe.unwrap().unwrap())
        };
        let got = ask(COUNTED_BELOW - 1, &mut table(7, 1));
        assert_eq!(got, (7, Counted, COUNTED_BELOW - 1, 0, 0));
        let mut large = table(7, 1);
        let got = ask(COUNTED_BELOW, &mut large);
        assert_eq!(got, (COUNTED_BELOW, Unverified, COUNTED_BELOW, 0, 0));
        assert_eq!(large.asked, 0, "a large table is not counted");
        let mut silent = Table {
            silent_from: 0,
            ..table(7, 1)
        };
        assert_eq!(ask(5, &mut silent), (5, Unverified, 5, 0, 0));
    }

    /// A small claim the key's span agrees with ends the probe on an engine that trusts it, and is sampled on the other.
    #[test]
    fn a_small_claim_is_trusted_by_the_engine_that_says_so() {
        use EstimateMethod::{CatalogTriaged, Probed};
        let ask = |small| {
            let mut t = table(1_000, 1_001);
            let probe = estimate(1_000, Some("id"), small, &mut t).unwrap().unwrap();
            (shape(probe), t.asked)
        };
        let trusted = (1_000, CatalogTriaged, 1_000, 0, 0);
        assert_eq!(ask(SmallClaim::TrustedWhenTheSpanAgrees), (trusted, 1));
        let probed = (1_001, Probed, 1_000, 1, PROBE_W);
        assert_eq!(ask(SmallClaim::Probed), (probed, 2));
    }

    /// Windows that hold rows replace the claim, empty ones leave it unverified, and an inverted range says nothing.
    #[test]
    fn a_sampled_key_replaces_the_claim_when_its_windows_hold_rows() {
        use EstimateMethod::{Probed, Unverified};
        let ask = |mut t: Table| {
            let probe = estimate(9, Some("id"), SmallClaim::Probed, &mut t);
            probe.unwrap().map(shape)
        };
        let dense = ask(table(1, 2_000_000)).unwrap();
        assert_eq!(dense, (2_000_000, Probed, 9, PROBE_K, PROBE_W));
        let empty = ask(table(0, 2_000_000)).unwrap();
        assert_eq!(empty, (9, Unverified, 9, PROBE_K, PROBE_W));
        assert_eq!(ask(table(1, 0)), None);
        let full = estimate(9, Some("id"), SmallClaim::Probed, &mut table(1, 20_000));
        assert_eq!(full.unwrap().unwrap().density.to_bits(), 1.0f64.to_bits());
    }

    /// A server that gives no key range, or stops answering among the windows, gives no estimate.
    #[test]
    fn a_silent_server_gives_no_estimate() {
        for silent_from in [0, 1, 20] {
            let mut t = Table {
                silent_from,
                ..table(1, 2_000_000)
            };
            let probe = estimate(9, Some("id"), SmallClaim::Probed, &mut t);
            assert_eq!(probe.err(), Some(NoAnswer), "{silent_from}");
        }
    }
}
