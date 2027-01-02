//! How densely rows stand along a key, and the cuts moved until the ranges hold equal rows.

use crate::error::Result;
use crate::pipeline::key_space::Axis;
use crate::pipeline::keyset::sampler::{sampler_scalar, seek_key, window_bounds};
use crate::plan::ResolvedRunPlan;
use crate::scalar::{to_f64, whole_i128};
use crate::source::Source;
use crate::sql::{KeyBound, KeySeeks, KeySide};

/// Rows one density probe skips, so one probe examines at most this many index entries.
pub(super) const PROBE_ROWS: i64 = 200;

/// Density probes taken across the key-space ranges to decide whether they are skewed.
pub(super) const PROBE_POINTS: usize = 32;

/// A sampled density ratio above this means the key-space ranges are skewed.
pub(super) const DENSITY_RATIO: f64 = 8.0;

/// A recut is balanced when its heaviest range holds at most this multiple of the mean.
const BALANCE_FACTOR: f64 = 2.0;

/// Most recut rounds one parallel run spends before it keeps the cuts it has.
pub(super) const RECUT_ROUNDS: usize = 8;

/// One integer key range (start, end] and its probed density in rows per key.
#[derive(Clone, Copy)]
struct Span {
    start: i128,
    end: i128,
    density: f64,
}

/// How many keys lie past `start` up to `end`, at least one; the widest key space has one more than the axis counts.
fn keys_between(start: i128, end: i128) -> i128 {
    end.checked_sub(start).unwrap_or(i128::MAX).max(1)
}

impl Span {
    /// Estimated rows in the range: its density times its key width.
    fn rows(&self) -> f64 {
        self.density * to_f64(keys_between(self.start, self.end))
    }
}

/// The span cut where its density changes: the right half is probed, and the halves are split again while it differs from the left by more than [`DENSITY_RATIO`], so a dense stretch before an empty one is not spread across it.
fn refine_span(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    span: Span,
    out: &mut Vec<Span>,
) -> Result<()> {
    let mid = span.start + keys_between(span.start, span.end) / 2;
    if mid <= span.start || span.rows() < to_f64(PROBE_ROWS) {
        out.push(span);
        return Ok(());
    }
    let right = probe_density(src, plan, key, fence, mid, span.end)?;
    let (hi, lo) = (right.max(span.density), right.min(span.density));
    if hi / lo <= seeded!("keyset-refine-span-never-splits", f64::MAX, DENSITY_RATIO) {
        out.push(span);
        return Ok(());
    }
    let left = Span { end: mid, ..span };
    let right = Span {
        start: mid,
        density: right,
        ..span
    };
    refine_span(src, plan, key, fence, left, out)?;
    refine_span(src, plan, key, fence, right, out)
}

/// The estimated rows above which one of `parts` ranges is heavy: [`BALANCE_FACTOR`] times their mean.
fn heavy_rows(spans: &[Span], parts: usize) -> f64 {
    spans.iter().map(Span::rows).sum::<f64>() / to_f64(parts) * BALANCE_FACTOR
}

/// How the density check left the parallel key-space cuts.
pub(super) enum Recut {
    Even,
    Held { ratio: f64 },
    Rounds(usize),
    Unbalanced { rounds: usize, ratio: f64 },
}

/// The key at row `offset` of the window past `start` up to `end`, by one index seek.
fn probe_at(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    window: (i128, i128),
    offset: i64,
) -> Result<Option<String>> {
    let bounds = window_bounds(key.1, fence, window);
    sampler_scalar(src, plan, &key.0.skipping(&bounds, offset))
}

/// The rows of the window past `start` up to `end`, counted over at most [`PROBE_ROWS`] index entries.
fn window_rows(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    window: (i128, i128),
) -> Result<i64> {
    let sql = key
        .0
        .counted_to(&window_bounds(key.1, fence, window), PROBE_ROWS);
    Ok(sampler_scalar(src, plan, &sql)?
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0))
}

/// Rows per key just above `start` up to `end`, from the key one seek lands on after skipping [`PROBE_ROWS`] rows, or from the exact count of the fewer rows the window holds.
fn probe_density(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    start: i128,
    end: i128,
) -> Result<f64> {
    let landed = probe_at(src, plan, key, fence, (start, end), PROBE_ROWS)?;
    Ok(match landed.and_then(|v| key.1.ord(&v)) {
        Some(at) => to_f64(PROBE_ROWS) / to_f64(keys_between(start, at)),
        None => {
            to_f64(window_rows(src, plan, key, fence, (start, end))?)
                / to_f64(keys_between(start, end))
        }
    })
}

/// The integer key ranges (start, end] that the cuts make, the first starting just below `lo`, densities unset.
fn spans_from(lo: i128, hi: i128, cuts: &[i128]) -> Vec<Span> {
    std::iter::once(lo - 1)
        .chain(cuts.iter().copied())
        .zip(cuts.iter().copied().chain(std::iter::once(hi)))
        .map(|(start, end)| Span {
            start,
            end,
            density: 0.0,
        })
        .collect()
}

/// The integer cuts that split the spans' estimated rows into `parts` equal shares, interpolated inside each span.
fn equal_row_cuts(spans: &[Span], parts: usize) -> Vec<i128> {
    let share = spans.iter().map(Span::rows).sum::<f64>() / to_f64(parts);
    let mut cuts: Vec<i128> = Vec::with_capacity(parts);
    let mut next = share;
    for _ in 1..parts {
        let mut seen = 0.0;
        for s in spans {
            if next <= seen + s.rows() {
                let into = whole_i128(((next - seen) / s.density).round());
                if let Some(at) = into.and_then(|keys| s.start.checked_add(keys))
                    && at > s.start
                    && at < s.end
                    && cuts.last().is_none_or(|c| *c < at)
                {
                    cuts.push(at);
                }
                break;
            }
            seen += s.rows();
        }
        next += share;
    }
    cuts
}

/// The first existing key above `start` at or past `mid`, by one index seek.
fn snap_key(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    (k, axis): (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    start: i128,
    mid: i128,
) -> Result<Option<i128>> {
    let bounds = [
        fence,
        &[
            axis.after(start),
            KeyBound::new(KeySide::From, axis.show(mid)),
        ],
    ]
    .concat();
    Ok(seek_key(src, plan, k, &bounds, false)?.and_then(|v| axis.ord(&v)))
}

/// The last existing key above `start` and below `mid`, by one index seek.
fn prior_key(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    (k, axis): (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    start: i128,
    mid: i128,
) -> Result<Option<i128>> {
    let bounds = [fence, &[axis.after(start), axis.below(mid)]].concat();
    Ok(seek_key(src, plan, k, &bounds, true)?.and_then(|v| axis.ord(&v)))
}

/// Each cut snapped to the existing key nearest it, forward or back across an empty stretch, past the previous one and skipping a cut the previous one already passed, stopping at the first that has none below `hi`; with the cuts that moved back to the edge of a dense stretch.
fn snap_cuts(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    first: i128,
    hi: i128,
    cuts: &[i128],
) -> Result<(Vec<i128>, Vec<i128>)> {
    let mut out = Vec::with_capacity(cuts.len());
    let mut edges = Vec::new();
    let mut prev = first;
    for &c in cuts {
        if seeded!("keyset-snap-stacks-passed-cuts", false, c <= prev) {
            continue;
        }
        let Some(mut b) = snap_key(src, plan, key, fence, prev, c)? else {
            break;
        };
        let mut edge = false;
        if b > c
            && let Some(p) = prior_key(src, plan, key, fence, prev, c)?
            && c - p < b - c
        {
            (b, edge) = (p, true);
        }
        if b > prev && b < hi {
            out.push(b);
            if edge {
                edges.push(b);
            }
            prev = b;
        } else {
            break;
        }
    }
    Ok((out, edges))
}

/// Recut the integer key-space cuts into equal-row ranges when the sampled densities are skewed; the cuts stand otherwise.
pub(super) fn balance_by_density(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&KeySeeks<'_>, Axis),
    fence: &[KeyBound],
    (lo, hi): (i128, i128),
    bounds: Vec<String>,
) -> Result<(Vec<String>, Recut)> {
    let mut cuts: Vec<i128> = bounds.iter().filter_map(|b| key.1.ord(b)).collect();
    if cuts.len() != bounds.len() || cuts.is_empty() {
        return Ok((bounds, Recut::Even));
    }
    let m = cuts.len() + 1;
    let render = |cuts: &[i128]| -> Vec<String> { cuts.iter().map(|c| key.1.show(*c)).collect() };
    let mut spans = spans_from(lo, hi, &cuts);
    let points = m.min(PROBE_POINTS);
    let mut sampled = Vec::with_capacity(points);
    for j in 0..points {
        let at = j * m / points;
        let s = spans.get(at).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!("keyset: no key span {at} among the {m} cut"),
            )
        })?;
        sampled.push(probe_density(src, plan, key, fence, s.start, s.end)?);
    }
    let (min, max) = sampled
        .iter()
        .fold((f64::MAX, 0f64), |(a, b), d| (a.min(*d), b.max(*d)));
    if max == 0.0 || max / min <= DENSITY_RATIO {
        return Ok((bounds, Recut::Even));
    }
    let mut known = (points == m).then_some(sampled);
    let mut rounds = 0;
    let mut best: Option<(f64, Vec<i128>, usize)> = None;
    let mut worse = 0;
    loop {
        match known.take() {
            Some(densities) => spans
                .iter_mut()
                .zip(densities)
                .for_each(|(s, d)| s.density = d),
            None => {
                spans = spans_from(lo, hi, &cuts);
                for s in &mut spans {
                    s.density = probe_density(src, plan, key, fence, s.start, s.end)?;
                }
            }
        }
        let heavy = heavy_rows(&spans, m);
        let mut refined = Vec::with_capacity(spans.len());
        for s in spans.drain(..) {
            if s.rows() > heavy {
                refine_span(src, plan, key, fence, s, &mut refined)?;
            } else {
                refined.push(s);
            }
        }
        spans = refined;
        let mean = spans.iter().map(Span::rows).sum::<f64>() / to_f64(m);
        let ratio = spans.iter().map(Span::rows).fold(0f64, f64::max) / mean;
        if ratio <= BALANCE_FACTOR {
            let recut = if rounds == 0 {
                Recut::Held { ratio }
            } else {
                Recut::Rounds(rounds)
            };
            return Ok((render(&cuts), recut));
        }
        if best.as_ref().is_none_or(|(r, ..)| ratio < *r) {
            best = Some((ratio, cuts.clone(), rounds));
            worse = 0;
        } else {
            worse += 1;
        }
        if worse == seeded!("keyset-recut-quits-early", 2, 3) || rounds == RECUT_ROUNDS {
            let (ratio, cuts, rounds) = best.unwrap_or((ratio, cuts, rounds));
            return Ok((render(&cuts), Recut::Unbalanced { rounds, ratio }));
        }
        let (next, _) = snap_cuts(
            src,
            plan,
            key,
            fence,
            lo - 1,
            hi,
            &equal_row_cuts(&spans, m),
        )?;
        if next == cuts {
            return Ok((render(&cuts), Recut::Unbalanced { rounds, ratio }));
        }
        cuts = next;
        rounds += 1;
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::key_space::Axis;
    use crate::pipeline::keyset::density::{
        Span, equal_row_cuts, heavy_rows, keys_between, probe_density, refine_span, spans_from,
    };
    use crate::pipeline::keyset::sampler::key_seeks;
    use crate::pipeline::keyset::test_support::{Indexed, keys};

    /// The density probe reads rows per key from the key one seek lands on after skipping the probe rows, or from the exact count of the fewer rows the span holds.
    #[test]
    fn a_density_probe_reads_rows_per_key_from_the_landing_key() {
        let plan = crate::plan::test_support::test_plan();
        let k = key_seeks(&plan, "k").unwrap();
        let probe = |all: Vec<String>, start: i128, end: i128| {
            let mut src = Indexed::postgres(all, true);
            probe_density(&mut src, &plan, (&k, Axis::Int), &[], start, end).unwrap()
        };
        assert_eq!(probe(keys(1..=1000), 0, 1000), 200.0 / 201.0);
        assert_eq!(
            probe(keys((1..=1000).map(|i| i * 10)), 0, 10_000),
            200.0 / 2_010.0
        );
        assert_eq!(probe(keys(1..=50), 0, 1000), 50.0 / 1000.0);
        assert_eq!(probe(keys(1..=1000), 500, 1000), 200.0 / 201.0);
    }

    /// The whole key space of a uuid, from below its first value to its last, is measured and split.
    #[test]
    fn the_widest_key_space_is_measured() {
        let plan = crate::plan::test_support::test_plan();
        let k = key_seeks(&plan, "k").unwrap();
        let mut src = Indexed::postgres(keys(1..=300), true);
        let span = Span {
            density: 1e-30,
            ..spans_from(0, i128::MAX, &[])[0]
        };
        assert_eq!(keys_between(span.start, span.end), i128::MAX);
        assert!(span.rows() < 1e9, "{}", span.rows());
        let mut out = Vec::new();
        refine_span(&mut src, &plan, (&k, Axis::Int), &[], span, &mut out).unwrap();
        let probed = probe_density(&mut src, &plan, (&k, Axis::Int), &[], -1, i128::MAX);
        assert!(probed.unwrap() > 0.0 && !out.is_empty());
    }

    /// A span of as many estimated rows as one probe skips is probed and split; one row fewer is kept whole.
    #[test]
    fn a_span_of_one_probes_rows_is_split_where_its_density_changes() {
        let plan = crate::plan::test_support::test_plan();
        let k = key_seeks(&plan, "k").unwrap();
        let refined = |end: i128| {
            let mut src = Indexed::postgres(keys(1..=200), true);
            let span = Span {
                start: 0,
                end,
                density: 0.5,
            };
            let mut out = Vec::new();
            refine_span(&mut src, &plan, (&k, Axis::Int), &[], span, &mut out).unwrap();
            out.iter().map(|s| (s.start, s.end)).collect::<Vec<_>>()
        };
        assert_eq!(refined(400), [(0, 200), (200, 400)]);
        assert_eq!(refined(398), [(0, 398)]);
    }

    /// A range is heavy above twice the mean of the estimated rows.
    #[test]
    fn a_heavy_range_holds_more_than_twice_the_mean() {
        let span = |start, end| Span {
            start,
            end,
            density: 1.0,
        };
        assert_eq!(heavy_rows(&[span(0, 30), span(30, 80)], 4), 40.0);
    }

    /// Spans without an estimated row give no cut and never loop.
    #[test]
    fn spans_without_estimated_rows_give_no_equal_row_cuts() {
        let empty = |start, end| Span {
            start,
            end,
            density: 0.0,
        };
        assert!(equal_row_cuts(&[empty(0, 1000), empty(1000, 2000)], 4).is_empty());
        assert!(equal_row_cuts(&[], 4).is_empty());
    }

    /// Equal-row cuts split a dense span and a sparse span into shares of their estimated rows.
    #[test]
    fn equal_row_cuts_split_estimated_rows_evenly() {
        let spans = [
            Span {
                start: 0,
                end: 1000,
                density: 1.0,
            },
            Span {
                start: 1000,
                end: 2000,
                density: 0.01,
            },
        ];
        assert_eq!(equal_row_cuts(&spans, 2), vec![505]);
        let later = [
            Span {
                start: 0,
                end: 100,
                density: 1.0,
            },
            Span {
                start: 100,
                end: 1100,
                density: 0.1,
            },
        ];
        assert_eq!(equal_row_cuts(&later, 4), vec![50, 600]);
        let narrow = [Span {
            start: 0,
            end: 3,
            density: 1.0,
        }];
        assert_eq!(equal_row_cuts(&narrow, 8), vec![1, 2]);
    }
}
