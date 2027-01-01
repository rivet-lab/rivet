//! **Layer: Execution** — keyset (seek) pagination runner (OPT-4).
//!
//! The source-safe shape for tables without a single-integer PK. Pages the
//! table by one index-backed, NOT NULL, unique key:
//!
//! ```sql
//! SELECT * FROM (<base>) AS _rivet [WHERE <key> > <last>] ORDER BY <key> LIMIT <n>
//! ```
//!
//! Each page is a bounded, index-driven range scan (never a filesort — the key
//! is index-backed by construction, see [`crate::plan::build`]) and becomes one
//! output part file. This bounds both peak RSS (`<= chunk_size` rows in flight)
//! and longest-query time (one `LIMIT` seek), unlike a `mode: full` snapshot
//! which holds a single unbounded `SELECT` open with no MySQL server cursor.
//!
//! Reuses the incremental machinery: the driver builds the page via
//! [`crate::source::query::build_keyset_query`] with the same injection-safe
//! value handling as incremental, and [`ExportSink`] tracks the per-page max
//! key in `last_cursor_value` (its `cursor_extract_column` resolves to the
//! keyset key), which the loop reads to advance to the next page.

use crate::config::IncrementalCursorMode;
use crate::error::Result;
use crate::pipeline::chunked::{self, attempt};
use crate::pipeline::commit;
use crate::pipeline::fan_in;
use crate::pipeline::frame;
use crate::pipeline::summary;
use crate::pipeline::unit_driver::{PageSpec, commit_page_debris, read_page, seal_page};
use crate::pipeline::{RunSummary, key_space::Axis};
use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, KeysetPlan, ResolvedRunPlan};
use crate::scalar::{count_usize, to_f64, to_i64, whole_i128};
use crate::source::Source;
use crate::sql::{first_rows, row_at};
use crate::state::StateStore;

/// Rehydrate a keyset resume's prior committed pages WITH a destination probe.
fn rehydrate_keyset_pages_probed(
    st: &crate::state::StateStore,
    run_id: &str,
    plan: &ResolvedRunPlan,
    summary: &mut crate::pipeline::RunSummary,
) -> anyhow::Result<()> {
    let probe: Option<chunked::Listed> =
        match crate::destination::create_destination(&plan.destination) {
            Ok(dest) if dest.capabilities().commit_protocol.leaves_objects_at_rest() => {
                match dest.list_prefix("") {
                    Ok(listing) => Some(
                        listing
                            .iter()
                            .map(|m| {
                                let base = m.key.rsplit('/').next().unwrap_or(&m.key);
                                (base.to_string(), m.size_bytes)
                            })
                            .collect::<chunked::Listed>(),
                    ),
                    Err(e) => {
                        log::warn!(
                            "keyset resume: cannot list the destination to verify prior \
                             pages ({e:#}) — declaring from the state DB unverified"
                        );
                        None
                    }
                }
            }
            _ => None,
        };
    let (_, missing) =
        chunked::rehydrate_manifest_parts_probed(st, run_id, summary, probe.as_ref())?;
    if !missing.is_empty() {
        let names: Vec<&str> = missing.iter().map(|(_, n)| n.as_str()).collect();
        return Err(committed_pages_gone(&plan.export_name, &names));
    }
    Ok(())
}

/// The cursor plan a keyset page seeks by: the key column alone.
pub(super) fn key_plan_of(kp: &KeysetPlan) -> IncrementalCursorPlan {
    IncrementalCursorPlan {
        primary_column: kp.key_column.clone(),
        fallback_column: None,
        mode: IncrementalCursorMode::SingleColumn,
        settle: None,
    }
}

/// The `KeysetPlan` of a `ResolvedRunPlan`.
pub(super) fn keyset_plan(plan: &ResolvedRunPlan) -> Result<&KeysetPlan> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match &plan.strategy {
        ExtractionStrategy::Keyset(kp) => Ok(kp),
        _ => crate::rivet_bail!(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "export '{}': the keyset runner was given a {} plan",
            plan.export_name,
            plan.strategy.mode_label()
        ),
    }
}

/// The run's `cursor_high` (forensics v18): the max key of the HIGHEST-index range that produced data.
fn highest_range_max(range_maxes: Vec<Option<String>>) -> Option<String> {
    range_maxes.into_iter().rev().flatten().next()
}

/// Keep `key` as the highest key range `at` delivered.
fn record_range_max(
    maxes: &std::sync::Mutex<Vec<Option<String>>>,
    at: usize,
    key: Option<String>,
) -> Result<()> {
    let mut maxes = maxes.lock().unwrap_or_else(|e| e.into_inner());
    let planned = maxes.len();
    let slot = maxes.get_mut(at).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("keyset: range {at} finished, but {planned} were planned"),
        )
    })?;
    *slot = key;
    Ok(())
}

/// The per-range high-water keys a run starts from.
fn seeded_range_max(total: usize, committed: Vec<(usize, Option<String>)>) -> Vec<Option<String>> {
    let mut max = vec![None; total];
    for (idx, key) in committed {
        if let Some(slot) = max.get_mut(idx) {
            *slot = seeded!(
                "resumed-run-cursor-below-its-maximum",
                key.filter(|_| false),
                key
            );
        }
    }
    max
}

/// One sampler read, cancelled by the run's `tuning.statement_timeout_s` (0 = no limit).
fn sampler_scalar(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    sql: &str,
) -> Result<Option<String>> {
    seeded!(
        "keyset-sampler-unbounded",
        src.query_scalar(sql),
        src.query_scalar_within(sql, plan.tuning.statement_timeout_s)
    )
}

/// The 0-indexed ROW offset of the i-th of `parts` percentile boundaries over `total` rows (i in 1..parts).
fn percentile_offset(total: i64, i: usize, parts: usize) -> i64 {
    total * to_i64(i) / to_i64(parts)
}

/// N−1 ROW-percentile boundaries of the keyset key: the key values at row offsets `total*i/N`, by one count and N−1 offset reads.
fn percentile_boundaries(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    parts: usize,
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Result<Vec<String>> {
    let st = plan.sql_engine()?;
    let base = &plan.base_query;
    let k = crate::sql::quote_ident(st, key);
    let mut preds: Vec<String> = Vec::new();
    let of = crate::source::query::KeyOf { base, expr: &k };
    if let Some(lo) = floor {
        preds.push(format!(
            "{k} > {}",
            crate::source::query::inline_literal(st, lo, of)
        ));
    }
    if let Some(hi) = ceil {
        preds.push(format!(
            "{k} <= {}",
            crate::source::query::inline_literal(st, hi, of)
        ));
    }
    let where_clause = if preds.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", preds.join(" AND "))
    };
    let total: i64 = sampler_scalar(
        src,
        plan,
        &format!(
            "SELECT COUNT(*) FROM ({base}) {} {where_clause}",
            crate::sql::derived(st, "_rivet_pk_cnt")
        ),
    )?
    .as_deref()
    .and_then(|s| s.trim().parse::<i64>().ok())
    .unwrap_or(0);
    if total <= 1 {
        return Ok(vec![]);
    }
    let mut bounds: Vec<String> = Vec::with_capacity(parts);
    for i in 1..parts {
        let off = percentile_offset(total, i, parts);
        let nth = row_at(st, off);
        let sql = format!(
            "SELECT {k} FROM ({base}) {} {where_clause} ORDER BY {k} {nth}",
            crate::sql::derived(st, "_rivet_pk")
        );
        if let Some(v) = sampler_scalar(src, plan, &sql)?
            && bounds.last().map(String::as_str) != Some(v.as_str())
        {
            bounds.push(v);
        }
    }
    Ok(bounds)
}

/// Below this many rows by the catalog's estimate a key with no axis (a string, a SQL Server uniqueidentifier) samples exact row percentiles; above it, or with no estimate, it seeks.
const ROW_PERCENTILE_ROWS: i64 = 10_000_000;

/// Key-space ranges per worker for an integer key, so a dense stretch of keys is spread over more than one range.
const RANGES_PER_WORKER: usize = 16;

/// The most key-space ranges one parallel keyset run cuts.
const MAX_RANGES: usize = 256;

/// Rows one density probe skips, so one probe examines at most this many index entries.
const PROBE_ROWS: i64 = 200;

/// Density probes taken across the key-space ranges to decide whether they are skewed.
const PROBE_POINTS: usize = 32;

/// A sampled density ratio above this means the key-space ranges are skewed.
const DENSITY_RATIO: f64 = 8.0;

/// A recut is balanced when its heaviest range holds at most this multiple of the mean.
const BALANCE_FACTOR: f64 = 2.0;

/// Most recut rounds one parallel run spends before it keeps the cuts it has.
const RECUT_ROUNDS: usize = 8;

/// One integer key range (start, end] and its probed density in rows per key.
#[derive(Clone, Copy)]
struct Span {
    start: i128,
    end: i128,
    density: f64,
}

impl Span {
    /// Estimated rows in the range: its density times its key width.
    fn rows(&self) -> f64 {
        self.density * to_f64((self.end - self.start).max(1))
    }
}

/// The span cut where its density changes: the right half is probed, and the halves are split again while it differs from the left by more than [`DENSITY_RATIO`], so a dense stretch before an empty one is not spread across it.
fn refine_span(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
    span: Span,
    out: &mut Vec<Span>,
) -> Result<()> {
    let mid = span.start + (span.end - span.start) / 2;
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
enum Recut {
    Even,
    Held { ratio: f64 },
    Rounds(usize),
    Unbalanced { rounds: usize, ratio: f64 },
}

/// The catalog's scan-free row estimate of a `table:` export's table; `None` for a query, an unanalyzed table or a failed read.
fn catalog_rows(src: &mut dyn Source, plan: &ResolvedRunPlan) -> Option<i64> {
    let st = plan.sql_engine().ok()?;
    let table = crate::sql::strip_simple_projection_from(&plan.base_query)?;
    let sql = crate::sql::dialect::sampler_estimate_sql(st, table)?;
    sampler_scalar(src, plan, &sql)
        .ok()
        .flatten()?
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
}

/// Up to N−1 range boundaries of the keyset key: `seek_parts` key-space cuts snapped to existing keys by index seeks, an integer or uuid key recut by density; a key with no axis under [`ROW_PERCENTILE_ROWS`] catalog rows samples `parts` row percentiles.
pub(crate) fn sample_key_boundaries(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    parts: usize,
    seek_parts: usize,
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Result<Vec<String>> {
    let bounds = read_key_boundaries(src, plan, key, parts, seek_parts, floor, ceil)?;
    if bounds
        .iter()
        .any(|b| crate::pipeline::key_space::before_year_one(b))
    {
        log::warn!(
            "export '{}': parallel keyset cannot cut a key range at a date before year 1, which no engine reads back from the text of a boundary; the keys stay in one range: data is complete, with fewer workers.",
            plan.export_name
        );
        return Ok(Vec::new());
    }
    Ok(bounds)
}

/// Say how the ranges of a parallel read were cut.
fn say_recut(export_name: &str, recut: &Recut, ranges: usize) {
    match recut {
        Recut::Even => {
            log::info!(
                "export '{}': parallel keyset path: seek (key-space cuts, densities within {DENSITY_RATIO}x)",
                export_name
            );
        }
        Recut::Held { ratio } => {
            log::info!(
                "export '{}': parallel keyset path: seek (key-space cuts; probed densities differ over {DENSITY_RATIO}x, estimated heaviest range {ratio:.1}x the mean)",
                export_name
            );
        }
        Recut::Rounds(rounds) => {
            log::info!(
                "export '{}': parallel keyset path: seek+recut ({rounds} round(s), {} range(s))",
                export_name,
                ranges
            );
        }
        Recut::Unbalanced { rounds, ratio } => {
            log::warn!(
                "export '{}': parallel keyset path: seek+recut ({rounds} round(s), not balanced: estimated heaviest range {ratio:.1}x the mean); data is complete, with uneven workers.",
                export_name
            );
        }
    }
}

/// The boundaries the sampler read, before the year-1 guard.
fn read_key_boundaries(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    parts: usize,
    seek_parts: usize,
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Result<Vec<String>> {
    let st = plan.sql_engine()?;
    let base = &plan.base_query;
    let k = crate::sql::quote_ident(st, key);
    let of = crate::source::query::KeyOf { base, expr: &k };
    let lit = |v: &str| crate::source::query::inline_literal(st, v, of);
    let fence: Vec<String> = [
        floor.map(|v| format!("{k} > {}", lit(v))),
        ceil.map(|v| format!("{k} <= {}", lit(v))),
    ]
    .into_iter()
    .flatten()
    .collect();
    seeded!(
        "keyset-sampler-scans-the-table",
        sampler_scalar(
            src,
            plan,
            &format!(
                "SELECT COUNT(*) FROM ({base}) {}",
                crate::sql::derived(st, "_rivet_pk_cnt")
            )
        )
        .map(drop)?,
        ()
    );
    let mut bounds: Vec<String> = Vec::with_capacity(parts);
    let outcome = seek_bounds(src, plan, &k, &fence, seek_parts, &mut bounds);
    let ends = match outcome {
        Ok(SeekOutcome::Ends(ends)) => ends,
        Ok(SeekOutcome::Percentile) => {
            log::info!(
                "export '{}': parallel keyset path: percentile (key has no axis, catalog estimate under {ROW_PERCENTILE_ROWS} rows)",
                plan.export_name
            );
            return percentile_boundaries(src, plan, key, parts, floor, ceil);
        }
        Err(e) => {
            log::warn!(
                "export '{}': parallel keyset cannot seek the key to a split point ({e:#}); \
                 the keys above {} stay in one range: data is complete, with fewer workers.",
                plan.export_name,
                bounds
                    .last()
                    .map_or("its first value".to_string(), |b| format!("{b:?}"))
            );
            return Ok(bounds);
        }
    };
    let Some((axis, lo, hi)) = ends.and_then(|(a, b)| {
        let axis = Axis::of(&a, st)?;
        if seeded!(
            "keyset-uuid-not-recut",
            matches!(axis, Axis::Uuid { .. }),
            false
        ) {
            return None;
        }
        Some((axis, axis.ord(&a)?, axis.ord(&b)?))
    }) else {
        log::info!(
            "export '{}': parallel keyset path: seek (no integer key range to balance)",
            plan.export_name
        );
        return Ok(bounds);
    };
    let seek_cut = bounds.clone();
    match balance_by_density(src, plan, (&k, axis), &fence, (lo, hi), bounds) {
        Ok((bounds, recut)) => {
            say_recut(&plan.export_name, &recut, bounds.len() + 1);
            Ok(bounds)
        }
        Err(e) => {
            log::warn!(
                "export '{}': parallel keyset path: seek (density probe failed: {e:#}); the key-space cuts stand.",
                plan.export_name
            );
            Ok(seek_cut)
        }
    }
}

/// The ordered key select over the window past `start` up to `end`, before its row clause.
fn window_select(
    plan: &ResolvedRunPlan,
    (k, axis): (&str, Axis),
    fence: &[String],
    (start, end): (i128, i128),
) -> Result<String> {
    let st = plan.sql_engine()?;
    let of = crate::source::query::KeyOf {
        base: &plan.base_query,
        expr: k,
    };
    let (past, past_at) = axis.after(start);
    let (upto, upto_at) = axis.upto(end);
    let mut preds = fence.to_vec();
    preds.push(format!(
        "{k} {past} {}",
        crate::source::query::inline_literal(st, &past_at, of)
    ));
    preds.push(format!(
        "{k} {upto} {}",
        crate::source::query::inline_literal(st, &upto_at, of)
    ));
    preds.push(format!("{k} IS NOT NULL"));
    Ok(format!(
        "SELECT {k} FROM ({}) {} WHERE {} ORDER BY {k}",
        plan.base_query,
        crate::sql::derived(st, "_rivet_pk"),
        preds.join(" AND ")
    ))
}

/// The key at row `offset` of the window past `start` up to `end`, by one index seek.
fn probe_at(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
    window: (i128, i128),
    offset: i64,
) -> Result<Option<String>> {
    let st = plan.sql_engine()?;
    sampler_scalar(
        src,
        plan,
        &format!(
            "{} {}",
            window_select(plan, key, fence, window)?,
            row_at(st, offset)
        ),
    )
}

/// The rows of the window past `start` up to `end`, counted over at most [`PROBE_ROWS`] index entries.
fn window_rows(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
    window: (i128, i128),
) -> Result<i64> {
    let st = plan.sql_engine()?;
    let sql = format!(
        "SELECT COUNT(*) FROM ({} {}) {}",
        window_select(plan, key, fence, window)?,
        first_rows(st, PROBE_ROWS),
        crate::sql::derived(st, "_rivet_n")
    );
    Ok(sampler_scalar(src, plan, &sql)?
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0))
}

/// Rows per key just above `start` up to `end`, from the key one seek lands on after skipping [`PROBE_ROWS`] rows, or from the exact count of the fewer rows the window holds.
fn probe_density(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
    start: i128,
    end: i128,
) -> Result<f64> {
    let landed = probe_at(src, plan, key, fence, (start, end), PROBE_ROWS)?;
    Ok(match landed.and_then(|v| key.1.ord(&v)) {
        Some(at) => to_f64(PROBE_ROWS) / to_f64((at - start).max(1)),
        None => {
            to_f64(window_rows(src, plan, key, fence, (start, end))?) / to_f64((end - start).max(1))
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
    (k, axis): (&str, Axis),
    fence: &[String],
    start: i128,
    mid: i128,
) -> Result<Option<i128>> {
    let st = plan.sql_engine()?;
    let of = crate::source::query::KeyOf {
        base: &plan.base_query,
        expr: k,
    };
    let (past, past_at) = axis.after(start);
    let mut preds = fence.to_vec();
    preds.push(format!(
        "{k} {past} {}",
        crate::source::query::inline_literal(st, &past_at, of)
    ));
    preds.push(format!(
        "{k} >= {}",
        crate::source::query::inline_literal(st, &axis.show(mid), of)
    ));
    Ok(seek_key(src, plan, k, &preds, false)?.and_then(|v| axis.ord(&v)))
}

/// The last existing key above `start` and below `mid`, by one index seek.
fn prior_key(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    (k, axis): (&str, Axis),
    fence: &[String],
    start: i128,
    mid: i128,
) -> Result<Option<i128>> {
    let st = plan.sql_engine()?;
    let of = crate::source::query::KeyOf {
        base: &plan.base_query,
        expr: k,
    };
    let (past, past_at) = axis.after(start);
    let (below, below_at) = axis.below(mid);
    let mut preds = fence.to_vec();
    preds.push(format!(
        "{k} {past} {}",
        crate::source::query::inline_literal(st, &past_at, of)
    ));
    preds.push(format!(
        "{k} {below} {}",
        crate::source::query::inline_literal(st, &below_at, of)
    ));
    Ok(seek_key(src, plan, k, &preds, true)?.and_then(|v| axis.ord(&v)))
}

/// Each cut snapped to the existing key nearest it, forward or back across an empty stretch, past the previous one and skipping a cut the previous one already passed, stopping at the first that has none below `hi`; with the cuts that moved back to the edge of a dense stretch.
fn snap_cuts(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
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
fn balance_by_density(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: (&str, Axis),
    fence: &[String],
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

/// The key a sampler seeks, its fence, and whether the key is an integer or a uuid.
struct KeySpan<'a> {
    k: &'a str,
    fence: &'a [String],
    on_axis: bool,
}

/// Push onto `bounds` the split points of `lo..hi`, each snapped to the next existing key below `hi`.
fn cut_span(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    span: &KeySpan<'_>,
    (lo, hi): (&str, &str),
    parts: usize,
    bounds: &mut Vec<String>,
) -> Result<()> {
    let st = plan.sql_engine()?;
    let (k, base) = (span.k, &plan.base_query);
    let of = crate::source::query::KeyOf { base, expr: k };
    let mut after = lo.to_string();
    for cut in crate::pipeline::key_space::split_as_sorted(st, (lo, hi), parts) {
        if !span.on_axis && crate::pipeline::key_space::passed(st, &cut, &after) {
            continue;
        }
        let mut preds = span.fence.to_vec();
        for (op, key) in [(">=", &cut), (">", &after)] {
            let key = crate::source::query::inline_literal(st, key, of);
            preds.push(format!("{k} {op} {key}"));
        }
        match seek_key(src, plan, k, &preds, false)? {
            Some(b) if b != hi => {
                bounds.push(b.clone());
                after = b;
            }
            _ => break,
        }
    }
    Ok(())
}

/// Most times the ranges between far-apart groups of keys are cut again between their own ends.
const CLUSTER_ROUNDS: usize = 4;

/// Cut each range of `bounds` again between the first and the last key it holds while the cuts fell into the empty space between groups of keys and left fewer than half of `parts` ranges.
fn cut_clusters(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    span: &KeySpan<'_>,
    (lo, hi): (&str, &str),
    parts: usize,
    bounds: &mut Vec<String>,
) -> Result<()> {
    let st = plan.sql_engine()?;
    let (k, base) = (span.k, &plan.base_query);
    let of = crate::source::query::KeyOf { base, expr: k };
    for _ in 0..seeded!("keyset-clusters-stay-whole", 0, CLUSTER_ROUNDS) {
        let share = parts / (bounds.len() + 1);
        if share < 2 {
            break;
        }
        let mut finer: Vec<String> = Vec::with_capacity(parts);
        let mut from = lo.to_string();
        for end in bounds.iter() {
            let mut fence = span.fence.to_vec();
            let below = crate::source::query::inline_literal(st, end, of);
            fence.push(format!("{k} < {below}"));
            if let Some(last) = seek_key(src, plan, k, &fence, true)? {
                let within = KeySpan {
                    fence: &fence,
                    ..*span
                };
                cut_span(src, plan, &within, (&from, &last), share, &mut finer)?;
            }
            finer.push(end.clone());
            from.clone_from(end);
        }
        cut_span(src, plan, span, (&from, hi), share, &mut finer)?;
        if finer.len() == bounds.len() {
            break;
        }
        *bounds = finer;
    }
    Ok(())
}

/// Push onto `bounds` the key-space split points of the fenced MIN..MAX, each snapped to the next existing key, and return the fenced MIN and MAX; an error leaves the bounds found so far.
fn seek_bounds(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    k: &str,
    fence: &[String],
    parts: usize,
    bounds: &mut Vec<String>,
) -> Result<SeekOutcome> {
    let st = plan.sql_engine()?;
    let (Some(lo), Some(hi)) = (
        seek_key(src, plan, k, fence, false)?,
        seek_key(src, plan, k, fence, true)?,
    ) else {
        return Ok(SeekOutcome::Ends(None));
    };
    let on_axis = Axis::of(&lo, st).is_some() && Axis::of(&hi, st).is_some();
    if !on_axis && catalog_rows(src, plan).is_some_and(|n| n < ROW_PERCENTILE_ROWS) {
        return Ok(SeekOutcome::Percentile);
    }
    let span = KeySpan { k, fence, on_axis };
    cut_span(src, plan, &span, (&lo, &hi), parts, bounds)?;
    if !on_axis {
        cut_clusters(src, plan, &span, (&lo, &hi), parts, bounds)?;
    }
    Ok(SeekOutcome::Ends(Some((lo, hi))))
}

/// What the endpoint seeks found: the lowest and highest key (none on an empty table), or a key with no axis small enough for row percentiles.
enum SeekOutcome {
    Ends(Option<(String, String)>),
    Percentile,
}

/// The first non-NULL key of the base query under `preds` in key order (the last with `desc`), by one index seek.
fn seek_key(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    k: &str,
    preds: &[String],
    desc: bool,
) -> Result<Option<String>> {
    let st = plan.sql_engine()?;
    let preds = [preds, &[format!("{k} IS NOT NULL")]].concat();
    sampler_scalar(
        src,
        plan,
        &format!(
            "SELECT {k} FROM ({}) {} WHERE {} ORDER BY {k}{} {}",
            plan.base_query,
            crate::sql::derived(st, "_rivet_pk"),
            preds.join(" AND "),
            if desc { " DESC" } else { "" },
            first_rows(st, 1)
        ),
    )
}

/// The bare relation of `plan` an engine's own key sampler reads.
fn sampled_relation(plan: &ResolvedRunPlan) -> Result<&str> {
    crate::sql::strip_select_star_from(&plan.base_query).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            format!(
                "export '{}': parallel `_id`-range reads need a `table:` shortcut (a bare collection), \
                 not a hand-written `query:`.",
                plan.export_name
            ),
        )
    })
}

/// The key a fresh parallel run that continues past `anchor` stops at: the newest one past it, by one index seek.
fn ceiling_past(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    anchor: Option<&str>,
) -> Result<Option<String>> {
    if let Some(sampler) = src.key_sampler() {
        return sampler.key_ceiling(sampled_relation(plan)?, anchor);
    }
    let st = plan.sql_engine()?;
    let key_q = crate::sql::quote_ident(st, key);
    let of = crate::source::query::KeyOf {
        base: &plan.base_query,
        expr: &key_q,
    };
    let past_anchor: Vec<String> = anchor
        .map(|a| {
            format!(
                "{key_q} > {}",
                crate::source::query::inline_literal(st, a, of)
            )
        })
        .into_iter()
        .collect();
    seek_key(src, plan, &key_q, &past_anchor, true)
}

/// The refusal a fresh parallel `keyset_incremental` run of `plan` meets when it reads the key it stops at; a run that resumes stored ranges does not read it.
pub(super) fn refuse_an_unreadable_ceiling(
    src: &mut dyn Source,
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
) -> Result<()> {
    let ExtractionStrategy::Keyset(kp) = &plan.strategy else {
        return Ok(());
    };
    let parallel = matches!(
        crate::pipeline::unit_driver::runner_of(plan),
        crate::pipeline::BatchRunner::KeysetParallel
    );
    if !kp.incremental || !parallel || seeded!("check-skips-the-keyset-ceiling", true, false) {
        return Ok(());
    }
    let (resumes, anchor) = state.map_or(Ok((false, None)), |s| {
        s.progress()
            .rehearse_a_claim(plan.progress_key(), |progress| {
                let resumes = kp.checkpoint && progress.resume_run_id()?.is_some();
                Ok((resumes, progress.cursor()?.last_cursor_value))
            })
    })?;
    if resumes {
        return Ok(());
    }
    ceiling_past(src, plan, &kp.key_column, anchor.as_deref()).map(|_| ())
}

/// How many key ranges `parallel` workers share on an engine SQL seeks sample.
fn ranges_for(parallel: usize) -> usize {
    (parallel * RANGES_PER_WORKER).clamp(parallel, MAX_RANGES.max(parallel))
}

/// Sample the N key ranges for a FRESH parallel keyset run.
#[allow(clippy::type_complexity)]
fn sample_parallel_ranges(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    parallel: usize,
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Result<Vec<(usize, Option<String>, Option<String>, bool)>> {
    let bounds = match src.key_sampler() {
        Some(sampler) => sampler.key_bounds(sampled_relation(plan)?, parallel, floor, ceil)?,
        None => {
            let ranges = ranges_for(parallel);
            sample_key_boundaries(src, plan, key, parallel, ranges, floor, ceil)?
        }
    };
    Ok(partition_ranges(&bounds, floor, ceil))
}

/// Pure partitioning half of [`sample_parallel_ranges`] (#161).
#[allow(clippy::type_complexity)]
fn partition_ranges(
    bounds: &[String],
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Vec<(usize, Option<String>, Option<String>, bool)> {
    let mut ranges = Vec::with_capacity(bounds.len() + 1);
    let mut prev: Option<String> = floor.map(str::to_string);
    for (i, b) in bounds.iter().enumerate() {
        ranges.push((i, prev.clone(), Some(b.clone()), false));
        prev = Some(b.clone());
    }
    let last = ranges.len();
    ranges.push((last, prev, ceil.map(str::to_string), false));
    ranges
}

/// A connection to read a range on: an idle one that still answers over the export's query, or a fresh one that reads the relation under `incarnation`.
fn range_source(
    idle: &chunked::IdleSources,
    plan: &ResolvedRunPlan,
    incarnation: Option<&str>,
) -> Result<Box<dyn Source>> {
    if let Some(mut open) = idle.idle() {
        if open.key_sampler().is_some() {
            return Ok(open);
        }
        let no_rows = format!(
            "SELECT COUNT(*) FROM ({}) {} WHERE 1 = 0",
            plan.base_query,
            crate::sql::derived(plan.sql_engine()?, "_rivet_live")
        );
        if open.query_scalar(&no_rows).is_ok() {
            return Ok(open);
        }
    }
    fresh_range_source(idle.engines, plan, incarnation)
}

/// A new connection to read a range on, which reads the relation under `incarnation`.
fn fresh_range_source(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
    incarnation: Option<&str>,
) -> Result<Box<dyn Source>> {
    let mut fresh = engines.create_source(&plan.source)?;
    if let Some(incarnation) = seeded!("mongo-parallel-worker-pins-its-own-uuid", None, incarnation)
    {
        fresh.pin_incarnation(sampled_relation(plan)?, incarnation);
    }
    Ok(fresh)
}

/// Sampled ranges as the worker seeks them: a composite key's lead-column bounds become one-value key tuples.
#[allow(clippy::type_complexity)]
fn lead_bounds(
    ranges: Vec<(usize, Option<String>, Option<String>, bool)>,
    key_rest: &[String],
) -> Vec<(usize, Option<String>, Option<String>, bool)> {
    if key_rest.is_empty() {
        return ranges;
    }
    let tuple = |v: Option<String>| v.map(|v| serde_json::json!([v]).to_string());
    ranges
        .into_iter()
        .map(|(i, lo, hi, done)| (i, tuple(lo), tuple(hi), done))
        .collect()
}

/// What a resumed full pass reads past a last, open-ended range the crashed run committed.
#[derive(Debug, PartialEq, Eq)]
enum UnreadTail {
    /// The keys above the highest key that range delivered.
    Past(String),
    /// The range again: it recorded no highest key (it was empty, or a rivet that did not record one committed it).
    Again,
}

/// The tail a resumed run still owes: `None` unless its last range is open-ended and committed.
fn unread_tail(ranges: &[crate::state::KeysetRangeRow]) -> Option<UnreadTail> {
    let last = ranges.last().filter(|r| {
        seeded!(
            "resumed-parallel-keyset-stops-at-its-last-range",
            !r.done,
            r.done
        ) && r.hi.is_none()
    })?;
    Some(match &last.max_key {
        Some(key) => UnreadTail::Past(key.clone()),
        None => UnreadTail::Again,
    })
}

/// The range a parallel-keyset part belongs to, read from the `_pk_w<range>_<page>` its name ends with.
fn range_of_part(file_name: &str) -> Option<i64> {
    let stem = file_name.rsplit_once('.').map_or(file_name, |(s, _)| s);
    let stem = match stem.rsplit_once("_p") {
        Some((head, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => head,
        _ => stem,
    };
    let (head, page) = stem.rsplit_once('_')?;
    let (_, range) = head.rsplit_once("_pk_w")?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    (digits(page) && digits(range))
        .then(|| range.parse().ok())
        .flatten()
}

/// The ranges of `run_id` that logged a part.
fn ranges_with_parts(st: &StateStore, run_id: &str) -> Result<std::collections::BTreeSet<i64>> {
    Ok(st
        .parts()
        .list_files_for_run(run_id)?
        .iter()
        .filter_map(|f| range_of_part(&f.file_name))
        .collect())
}

/// Read again every range marked done that logged no part: it was empty, or the mark is not its commit's.
fn reopen_ranges_without_parts(
    st: &StateStore,
    export_name: &str,
    run_id: &str,
    ranges: &mut [crate::state::KeysetRangeRow],
) -> Result<()> {
    let with_parts = ranges_with_parts(st, run_id)?;
    for range in ranges {
        let unlogged = range.done && !with_parts.contains(&range.range_index);
        if seeded!("resumed-keyset-trusts-its-done-marks", false, unlogged) {
            st.keyset_ranges()
                .reopen_keyset_range(export_name, run_id, range.range_index)?;
            range.done = false;
        }
    }
    Ok(())
}

/// Plan what a resumed full pass still owes past its committed last range, so rows that arrived above it since the crash are read.
fn plan_unread_tail(
    st: &StateStore,
    export_name: &str,
    scope: &str,
    run_id: &str,
    key: &str,
    ranges: &mut Vec<crate::state::KeysetRangeRow>,
) -> Result<()> {
    let Some(tail) = unread_tail(ranges) else {
        return Ok(());
    };
    match tail {
        UnreadTail::Past(top) => {
            let range_index = to_i64(ranges.len());
            st.keyset_ranges().append_keyset_range(
                export_name,
                scope,
                run_id,
                key,
                range_index,
                &top,
            )?;
            ranges.push(crate::state::KeysetRangeRow {
                range_index,
                lo: Some(top),
                hi: None,
                done: false,
                max_key: None,
            });
        }
        UnreadTail::Again => {
            let range = ranges.last_mut().ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_RUN_INVARIANT,
                    format!("keyset: run {run_id} owes a tail and has no key range"),
                )
            })?;
            let index = range.range_index;
            let parts: Vec<String> = st
                .parts()
                .list_files_for_run(run_id)?
                .into_iter()
                .map(|f| f.file_name)
                .filter(|name| range_of_part(name) == Some(index))
                .collect();
            st.parts().forget_parts(run_id, &parts)?;
            st.keyset_ranges()
                .reopen_keyset_range(export_name, run_id, index)?;
            range.done = false;
        }
    }
    log::info!(
        "export '{export_name}': the last key range of interrupted run {run_id} was committed \
         open-ended — reading the keys the source holds past it now"
    );
    Ok(())
}

/// The stored ranges a resumed run works from: those marked done without a part and the unread tail are pending.
fn ranges_to_resume(
    st: &StateStore,
    export_name: &str,
    scope: &str,
    run_id: &str,
    key: &str,
) -> Result<Vec<crate::state::KeysetRangeRow>> {
    let mut stored = st
        .keyset_ranges()
        .load_keyset_ranges(export_name, run_id, key)?;
    reopen_ranges_without_parts(st, export_name, run_id, &mut stored)?;
    plan_unread_tail(st, export_name, scope, run_id, key, &mut stored)?;
    Ok(stored)
}

/// Parallel keyset (feat/parallel-keyset).
fn seek_tag(seek: Option<&str>) -> String {
    match seek {
        None => "start".to_string(),
        Some(v) => {
            let mut h: u64 = 0xcbf29ce484222325;
            for b in v.as_bytes() {
                h ^= u64::from(*b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            format!("{h:016x}")
        }
    }
}

/// Commit one finished range's parts and cursor to the checkpoint state, then project the running aggregate.
fn commit_range_checkpoint(
    sref: &crate::state::StateRef,
    run_id: &str,
    plan: &ResolvedRunPlan,
    ridx: usize,
    max_key: Option<&str>,
    parts: &[crate::state::KeysetRangePart],
) -> Result<()> {
    let state_err = |e: anyhow::Error| {
        crate::error::recoded(
            &e,
            crate::error::codes::STATE_NOT_WRITABLE,
            format!("checkpoint commit: {e:#}"),
        )
    };
    let st = crate::state::StateStore::open_at_ref(sref).map_err(state_err)?;
    let range_index = i64::try_from(ridx).map_err(|e| {
        state_err(anyhow::Error::surfaced(
            &crate::error::codes::INTERNAL_RUN_INVARIANT,
            e,
        ))
    })?;
    st.keyset_ranges()
        .commit_keyset_range(
            run_id,
            &plan.export_name,
            (range_index, max_key),
            parts,
            plan.format.label(),
            Some(plan.compression.label()),
        )
        .map_err(state_err)?;
    if let Err(e) = st.metrics().project_running_aggregate(
        run_id,
        &plan.export_name,
        plan.strategy.mode_label(),
        plan.format.label(),
    ) {
        log::warn!(
            "export '{}': running-aggregate projection failed for range {ridx} \
             (checkpoint is durable; metrics row will catch up at finalize): {e:#}",
            plan.export_name
        );
    }
    Ok(())
}

/// The exclusive low and inclusive high key of a range, `None` for an open end.
type KeyBounds = (Option<String>, Option<String>);

/// A stored range: its index, its low and high key and whether it is done.
type StoredRange = (usize, Option<String>, Option<String>, bool);

/// The key range an incremental parallel run reads: past `anchor` up to the highest key now, or `None` when no row is past it.
fn rows_past(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    anchor: Option<String>,
) -> Result<Option<KeyBounds>> {
    let cur_max = ceiling_past(src, plan, &kp.key_column, anchor.as_deref())?;
    if cur_max.is_none() {
        log::info!(
            "export '{}': parallel keyset incremental — no new rows past the anchor, nothing to export",
            plan.export_name
        );
        return Ok(None);
    }
    Ok(Some((anchor, cur_max)))
}

/// The stored ranges of the run to resume, and the highest key each has committed.
fn stored_ranges(
    stored: Vec<crate::state::KeysetRangeRow>,
) -> (Vec<StoredRange>, Vec<(usize, Option<String>)>) {
    let index = |r: &crate::state::KeysetRangeRow| count_usize(r.range_index);
    let committed = stored.iter().map(|r| (index(r), r.max_key.clone()));
    let committed = committed.collect();
    let ranges = stored.into_iter().map(|r| (index(&r), r.lo, r.hi, r.done));
    (ranges.collect(), committed)
}

/// How every worker of a parallel run reads a page and names its parts.
struct Pages<'a> {
    plan: &'a ResolvedRunPlan,
    key_plan: &'a IncrementalCursorPlan,
    key: &'a str,
    size: usize,
    dest: &'a dyn crate::destination::Destination,
    ext: &'a str,
    run_tag: &'a str,
}

/// One thread that reads one key range page by page.
struct RangeWorker<'a> {
    pages: Pages<'a>,
    /// Where a finished range is recorded, and the run it belongs to.
    checkpoint: Option<(&'a crate::state::StateRef, &'a str)>,
    fan: &'a fan_in::FanIn,
    first_key: &'a std::sync::Mutex<Option<String>>,
    max_keys: &'a std::sync::Mutex<Vec<Option<String>>>,
    idle: &'a chunked::IdleSources,
    tally: &'a attempt::RetryTally,
    /// What the run reads its relation as, for every connection a worker opens.
    incarnation: Option<&'a str>,
    permits: &'a crate::resource::Semaphore,
    slots: &'a crate::resource::Semaphore,
}

impl RangeWorker<'_> {
    /// Read range `ridx` between its bounds, then record it as done.
    fn read(&self, ridx: usize, (lo, hi): KeyBounds) -> Result<()> {
        let nth = to_i64(ridx);
        let Pages {
            plan, key, size, ..
        } = self.pages;
        let _slot = crate::pipeline::governor::TaskPermit::acquire(self.slots);
        let mut held: Option<Box<dyn Source>> = None;
        let mut cursor = lo;
        let mut pages = 0usize;
        let mut max_key: Option<String> = None;
        let mut range_parts: Vec<crate::state::KeysetRangePart> = Vec::new();
        let mut checksums: Vec<commit::UnitChecksums> = Vec::new();
        loop {
            let _permit = crate::pipeline::governor::TaskPermit::acquire(self.permits);
            crate::test_hook::maybe_error_at_index("keyset_parallel_worker", nth)?;
            if pages > 0 {
                crate::test_hook::maybe_error_at_index("keyset_parallel_worker_midrange", nth)?;
            }
            let bounds = (cursor.as_deref(), hi.as_deref());
            let page = self.page(&mut held, (ridx, nth, pages), bounds, &mut range_parts)?;
            let Some(page) = page else { break };
            self.fan.observe(page.observed);
            max_key = page.next_cursor.clone().or(max_key);
            if ridx == 0 {
                let mut first = self.first_key.lock().unwrap_or_else(|e| e.into_inner());
                if first.is_none() {
                    first.clone_from(&page.first_cursor);
                }
            }
            checksums.push(page.checksums);
            let next = next_seek(
                cursor.as_deref(),
                page.rows,
                size,
                page.next_cursor,
                key,
                pages,
                &format!("export '{}'", plan.export_name),
            )?;
            pages += 1;
            match next {
                Some(n) => cursor = Some(n),
                None => break,
            }
        }
        if let Some(src) = held.filter(|_| seeded!("keyset-connection-per-range", false, true)) {
            self.idle.give(src);
        }
        if let Some((state_ref, run_id)) = self.checkpoint {
            let max_key = max_key.as_deref();
            commit_range_checkpoint(state_ref, run_id, plan, ridx, max_key, &range_parts)?;
        }
        crate::test_hook::maybe_exit_at_index("keyset_parallel_range_committed", nth);
        record_range_max(self.max_keys, ridx, max_key)?;
        for c in checksums {
            self.fan.contribute(commit::UnitId::Range(nth), c);
        }
        Ok(())
    }

    /// A connection for `attempt` at a page: one in use or idle on the first, a fresh one on a retry.
    fn open(&self, attempt: u32) -> Result<Box<dyn Source>> {
        let plan = self.pages.plan;
        if attempt::reuses_idle_connection(attempt) {
            range_source(self.idle, plan, self.incarnation)
        } else {
            fresh_range_source(self.idle.engines, plan, self.incarnation)
        }
    }

    /// Read one page of the range with its retries, over the connection `held` keeps between pages, and hand its parts on, also those of a page whose write failed.
    fn page(
        &self,
        held: &mut Option<Box<dyn Source>>,
        (ridx, nth, page): (usize, i64, usize),
        (cursor, upper): (Option<&str>, Option<&str>),
        range_parts: &mut Vec<crate::state::KeysetRangePart>,
    ) -> Result<Option<crate::pipeline::unit_driver::KeysetPage>> {
        let p = &self.pages;
        let base = format!(
            "{}_{}_pk_w{ridx}_{page}.{}",
            p.plan.export_name, p.run_tag, p.ext
        );
        let spec = PageSpec {
            key_plan: p.key_plan,
            size: p.size,
            cursor,
            upper,
        };
        let mut in_use = held.take();
        let read = attempt::run_with_retries(
            p.plan,
            &format!("range {ridx}, page {page}"),
            self.tally,
            |a| in_use.take().map_or_else(|| self.open(a), Ok),
            |src| read_page(&mut **src, p.plan, spec),
            |src| *held = Some(src),
        );
        let (parts, read) = seal_page(read, p.plan, p.dest, &base);
        for part in parts {
            range_parts.push(part.range_part());
            self.fan.part(commit::UnitId::Range(nth), part);
        }
        read.map_err(|e| {
            crate::error::recoded(
                &e,
                crate::error::codes::RUN_UNITS_FAILED,
                format!("page {page}: {e:#}"),
            )
        })
    }
}

/// The ranges of a parallel run as planned or stored: the bounds of each, and what is already read.
struct Planned {
    ranges: Vec<(usize, Option<String>, Option<String>, bool)>,
    /// The highest key each range has committed.
    committed: Vec<(usize, Option<String>)>,
    resumed: bool,
}

/// The ranges this run reads: those of the interrupted run, or fresh ones; `None` when an incremental run finds no new row.
fn planned_ranges(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<Option<Planned>> {
    let (scope, key) = (plan.source.state_key(), kp.cursor_identity());
    let resume_run_id: Option<String> = if kp.checkpoint {
        progress.resume_run_id().ok().flatten()
    } else {
        None
    };
    let cursor = progress.cursor()?.last_cursor_value;
    let resume_run_id = resume_anchor(
        state,
        (&plan.export_name, &scope),
        resume_run_id,
        true,
        &key,
        (kp.incremental, cursor.as_deref()),
        &|st, run_id| crate::pipeline::dead_parts::remove_abandoned_parts(st, plan, run_id),
    )?;

    let window = if kp.incremental && resume_run_id.is_none() {
        match rows_past(src, plan, kp, cursor)? {
            Some(window) => window,
            None => return Ok(None),
        }
    } else {
        (None, None)
    };

    let stored = kp.checkpoint.then_some(state).flatten();
    let (ranges, committed_max) = match (&resume_run_id, state) {
        (Some(rid), Some(st)) => {
            summary.run_id.clone_from(rid);
            summary.resumed = true;
            stored_ranges(ranges_to_resume(st, &plan.export_name, &scope, rid, &key)?)
        }
        _ => {
            let (floor, ceil) = (window.0.as_deref(), window.1.as_deref());
            let fresh = sample_parallel_ranges(src, plan, &kp.key_column, kp.parallel, floor, ceil)
                .map(|ranges| lead_bounds(ranges, &kp.key_rest))?;
            if let Some(st) = stored {
                let (name, bounds) = (&plan.export_name, lo_hi_pairs(&fresh));
                st.keyset_ranges().persist_keyset_ranges(
                    name,
                    &scope,
                    &summary.run_id,
                    &key,
                    &bounds,
                )?;
                st.cursors()
                    .set_resume_run_id(progress.key(), &summary.run_id)?;
            }
            (fresh, Vec::new())
        }
    };
    Ok(Some(Planned {
        ranges,
        committed: committed_max,
        resumed: resume_run_id.is_some(),
    }))
}

/// The ranges a parallel run still reads, what each range had committed before, and the relation's incarnation.
struct RangeWork<'a> {
    pending: Vec<(usize, Option<String>, Option<String>)>,
    max_keys: Vec<Option<String>>,
    incarnation: Option<&'a str>,
}

/// Read the ranges of `work` on `kp.parallel` workers into `summary`.
fn read_ranges(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    work: RangeWork<'_>,
) -> Result<()> {
    use std::sync::Mutex;

    let RangeWork {
        pending,
        max_keys,
        incarnation,
    } = work;

    let (dest, ext) = frame::RunnerFrame::open_shared(plan)?;
    let run_tag = seeded!(
        "part-named-by-the-clock",
        chrono::Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string(),
        summary::run_scoped_tag(&summary.run_id, &plan.export_name)
    );
    let run_id = summary.run_id.clone();
    let (key, key_plan) = (kp.cursor_identity(), key_plan_of(kp));
    let parallel = kp.parallel;
    let stored = kp.checkpoint.then_some(state).flatten();

    let fan = fan_in::FanIn::default();
    let range_max: Mutex<Vec<Option<String>>> = Mutex::new(max_keys);
    let range_first: Mutex<Option<String>> = Mutex::new(None);

    let semaphore = crate::resource::Semaphore::new(parallel.max(1));
    let slots = crate::resource::Semaphore::new(parallel.max(1));
    let governor = crate::pipeline::governor::GovernorHarness::arm(engines, plan, parallel);

    let idle = chunked::IdleSources::new(engines);
    let tally = attempt::RetryTally::default();
    std::thread::scope(|scope| {
        governor.spawn_into(
            scope,
            &semaphore,
            fan.finished(),
            pending.len(),
            &plan.export_name,
        );

        for (ridx, lo, hi) in pending {
            let worker = RangeWorker {
                pages: Pages {
                    plan,
                    key_plan: &key_plan,
                    key: &key,
                    size: kp.chunk_size,
                    dest: &**dest,
                    ext: &ext,
                    run_tag: &run_tag,
                },
                checkpoint: stored.map(|st| (st.state_ref(), run_id.as_str())),
                fan: &fan,
                first_key: &range_first,
                max_keys: &range_max,
                idle: &idle,
                tally: &tally,
                incarnation,
                permits: &semaphore,
                slots: &slots,
            };
            let label = format!("range {ridx}");
            fan.spawn(scope, label, move || worker.read(ridx, (lo, hi)));
        }
    });

    tally.fold_into(summary);
    let file_log_state = if kp.checkpoint { None } else { state };
    fan.finish(
        plan,
        summary,
        file_log_state,
        Some(governor),
        |idx, _| commit::PartKind::Page {
            page_index: to_i64(idx),
            cursor_high: None,
        },
        |errs| {
            crate::error::coded(
                crate::error::codes::RUN_UNITS_FAILED,
                format!(
                    "export '{}': parallel keyset failed on {} range(s): {}",
                    plan.export_name,
                    errs.len(),
                    errs.join("; ")
                ),
            )
        },
    )?;

    summary.cursor_high =
        highest_range_max(range_max.into_inner().unwrap_or_else(|e| e.into_inner()));
    summary.cursor_low = range_first.into_inner().unwrap_or_else(|e| e.into_inner());

    if let Some(st) = stored {
        rehydrate_keyset_pages_probed(st, &run_id, plan, summary)?;
    }
    Ok(())
}

/// Read a table in key ranges on several workers.
pub(crate) fn run_keyset_parallel(
    engines: crate::source::engine_interface::Engines,
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let kp = keyset_plan(plan)?;
    let Some(planned) = planned_ranges(src, plan, kp, summary, state, progress)? else {
        return Ok(());
    };
    let Planned {
        ranges,
        committed,
        resumed,
    } = planned;
    let anchor_ceiling: Option<String> = ranges.last().and_then(|(_, _, hi, _)| hi.clone());
    let anchor_floor: Option<String> = ranges.first().and_then(|(_, lo, _, _)| lo.clone());
    summary.from_first_key = Some(reads_from_first_key(
        kp.incremental,
        anchor_floor.as_deref(),
    ));
    let total_ranges = ranges.len();
    let pending: Vec<(usize, Option<String>, Option<String>)> = ranges
        .into_iter()
        .filter(|(_, _, _, done)| !done)
        .map(|(idx, lo, hi, _)| (idx, lo, hi))
        .collect();

    if fan_out_collapsed(kp.parallel, total_ranges) {
        log::warn!(
            "export '{}': parallel keyset requested {} workers but sampled 0 boundaries — \
             running as a SINGLE worker. The key may hold one value, be skewed, or be a type the \
             boundary probe cannot read; data is complete but the parallel speed-up is absent.",
            plan.export_name,
            kp.parallel
        );
    }

    log::info!(
        "export '{}': parallel keyset — {} range(s), {} to run{}, page size {}",
        plan.export_name,
        total_ranges,
        pending.len(),
        if resumed { " (resume)" } else { "" },
        kp.chunk_size
    );

    let max_keys = seeded_range_max(total_ranges, committed);
    let incarnation = match src.key_sampler() {
        Some(sampler) => sampler.read_incarnation(sampled_relation(plan)?),
        None => None,
    };
    let work = RangeWork {
        pending,
        max_keys,
        incarnation: incarnation.as_deref(),
    };
    read_ranges(engines, plan, kp, summary, state, work)?;

    log::info!(
        "export '{}': parallel keyset complete — {} range(s), {} parts, {} rows",
        plan.export_name,
        total_ranges,
        summary.manifest_parts.len(),
        summary.total_rows
    );

    if kp.incremental
        && let Some(hi) = &anchor_ceiling
    {
        summary.cursor_high = Some(hi.clone());
        summary.cursor_low.clone_from(&anchor_floor);
    }
    Ok(())
}

/// Whether a keyset run that starts after `after` reads the table from its first key.
pub(super) fn reads_from_first_key(incremental: bool, after: Option<&str>) -> bool {
    !incremental || after.is_none()
}

/// Did the sampler collapse a requested parallel fan-out to a single range?
fn fan_out_collapsed(parallel: usize, total_ranges: usize) -> bool {
    parallel > 1 && total_ranges == 1
}

/// The seek bound after a page: `None` on a short (last) page, else its max key.
fn committed_pages_gone(export: &str, names: &[&str]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::DEST_COMMITTED_PART_GONE,
        format!(
            "keyset resume: {} committed page part(s) are GONE from the destination \
             ({}): a cleanup of the bucket deleted them, or a `rivet load` with \
             `cleanup_source: true` that this state does not record because it was put back \
             from an older copy. Refusing to \
             finalize a Success manifest naming deleted files (their rows would be \
             silently absent). Reset this export's keyset state (`rivet state \
             reset -c <config> --export {export}`) so the whole range is re-read, \
             or point the export at a fresh prefix.",
            names.len(),
            names.join(", "),
        ),
    )
}

pub(crate) fn next_seek(
    prev: Option<&str>,
    rows: usize,
    page_size: usize,
    next: Option<String>,
    key: &str,
    page: usize,
    who: &str,
) -> Result<Option<String>> {
    if rows < page_size {
        return Ok(None);
    }
    let Some(next) = next else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_PROBE_UNREADABLE,
            "{who}: keyset could not read the '{key}' value from the last row of page {page} \
             (NULL or unsupported type) — cannot advance safely (last readable key: {}). \
             The key must be NOT NULL and one of: integer, float, string, timestamp, date, uuid.",
            prev.unwrap_or("<none>"),
        );
    };
    if prev == Some(next.as_str()) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_KEYSET_KEY_COARSE,
            "keyset page {page} ended on the same '{key}' value it started after ({next}): the key's \
             rendering is coarser than its values (e.g. a TIMESTAMP(7..9) read at microseconds), so the \
             seek cannot advance. Page on a unique key rivet reads exactly."
        );
    }
    Ok(Some(next))
}

/// Whether a crash anchor was written by this runner shape: only a parallel run persists ranges for it.
fn anchor_is_own(parallel_runner: bool, anchor_has_ranges: bool) -> bool {
    parallel_runner == anchor_has_ranges
}

/// Refuse to read in parallel over the interrupted run `rid` of a sequential `keyset_incremental` export, whose cursor moved past pages no manifest names.
fn refuse_a_sequential_anchor(st: &StateStore, export_name: &str, rid: &str) -> Result<()> {
    if st
        .keyset_ranges()
        .has_keyset_ranges(export_name, rid, None)?
    {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED,
        "export '{export_name}': interrupted run {rid} read one page after another and continues past \
             the last key (`keyset_incremental`, or `source.mongo.resume`), and its cursor already \
             moved past pages no manifest names — a parallel run would seek past them and lose them. \
             Re-run once with `parallel: 1` to finish run {rid}, then raise `parallel:`."
    )
}

/// The refusal a run of `plan` meets over the interrupted keyset run its progress is anchored on, with nothing cleared.
pub(super) fn refuse_unresumable_anchor(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let kp = keyset_plan(plan)?;
    let parallel = matches!(
        crate::pipeline::unit_driver::runner_of(plan),
        crate::pipeline::BatchRunner::KeysetParallel
    );
    if !kp.checkpoint || !kp.incremental || !parallel {
        return Ok(());
    }
    match progress.resume_run_id()? {
        Some(rid) => refuse_a_sequential_anchor(state, &plan.export_name, &rid),
        None => Ok(()),
    }
}

/// Whether the stored ranges of a crashed run cover its key span once and agree with the parts they logged (`with_parts`): numbered from 0, each starting where the one before it ends, open at both ends on a full pass, from `floor` on an incremental one.
fn ranges_cover_the_span(
    ranges: &[crate::state::KeysetRangeRow],
    with_parts: &std::collections::BTreeSet<i64>,
    incremental: bool,
    floor: Option<&str>,
) -> bool {
    let (Some(first), Some(last)) = (ranges.first(), ranges.last()) else {
        return false;
    };
    let numbered = (0i64..)
        .zip(ranges)
        .all(|(index, range)| range.range_index == index);
    let joined = ranges.iter().zip(ranges.iter().skip(1)).all(|(a, b)| {
        let end = if a.done && a.hi.is_none() {
            &a.max_key
        } else {
            &a.hi
        };
        end.is_some() && *end == b.lo
    });
    let ends = if incremental {
        last.hi.is_some() && first.lo.as_deref() == floor
    } else {
        last.hi.is_none() && first.lo.is_none()
    };
    let committed = ranges.iter().all(|r| {
        let logged = with_parts.contains(&r.range_index);
        if r.done {
            logged || r.max_key.is_none()
        } else {
            !logged
        }
    });
    numbered && joined && ends && committed
}

/// The crash anchor to resume, or `None` when another runner shape wrote it or its stored ranges no longer cover the key span: the parts of that run go by `remove_parts`, because this run reads their rows again, then the anchor is cleared.
fn resume_anchor(
    state: Option<&StateStore>,
    (export_name, scope): (&str, &str),
    rid: Option<String>,
    parallel_runner: bool,
    key: &str,
    (incremental, floor): (bool, Option<&str>),
    remove_parts: &dyn Fn(&StateStore, &str) -> Result<()>,
) -> Result<Option<String>> {
    let (Some(rid), Some(st)) = (rid.clone(), state) else {
        return Ok(rid);
    };
    let on_key = parallel_runner.then_some(key);
    let anchor_has_ranges = st
        .keyset_ranges()
        .has_keyset_ranges(export_name, &rid, on_key)?;
    let own = anchor_is_own(parallel_runner, anchor_has_ranges);
    let whole = !parallel_runner || {
        let ranges = st
            .keyset_ranges()
            .load_keyset_ranges(export_name, &rid, key)?;
        let cursor_moved =
            incremental && floor.is_some() && ranges.last().and_then(|r| r.hi.as_deref()) == floor;
        cursor_moved
            || seeded!(
                "resumed-keyset-trusts-its-stored-ranges",
                true,
                ranges_cover_the_span(&ranges, &ranges_with_parts(st, &rid)?, incremental, floor)
            )
    };
    if own && whole {
        return Ok(Some(rid));
    }
    if parallel_runner && incremental {
        refuse_a_sequential_anchor(st, export_name, &rid)?;
    }
    let why = if own {
        "has stored key ranges that do not cover the whole table (the state was edited or damaged)"
    } else if parallel_runner {
        "left no parallel ranges on this key (a sequential run, or one keyed differently)"
    } else {
        "was a parallel keyset run, which a sequential one cannot continue"
    };
    log::warn!(
        "export '{export_name}': interrupted run {rid} {why} — starting a fresh pass, which \
         removes the parts that run left"
    );
    remove_parts(st, &rid)?;
    st.cursors().clear_resume_run_id(export_name, scope)?;
    Ok(None)
}

/// Does a sequential keyset run seek from the persisted cursor (crash recovery, or `keyset_incremental`) rather than from the start of the key space?
fn seeks_from_persisted_cursor(
    checkpoint: bool,
    recovering_crash: bool,
    incremental: bool,
) -> bool {
    checkpoint && (recovering_crash || incremental)
}

/// Is the resume anchor released as soon as the data is complete?
fn releases_anchor_at_data_complete(checkpoint: bool, incremental: bool) -> bool {
    checkpoint && !incremental
}

/// Does each committed page move the stored cursor?
fn advances_cursor_per_page(checkpoint: bool, incremental: bool) -> bool {
    checkpoint && !incremental
}

/// The `(lo, hi)` pairs of a sampled range list, for `persist_keyset_ranges`.
fn lo_hi_pairs(
    ranges: &[(usize, Option<String>, Option<String>, bool)],
) -> Vec<(Option<String>, Option<String>)> {
    ranges
        .iter()
        .map(|(_, lo, hi, _)| (lo.clone(), hi.clone()))
        .collect()
}

/// The interrupted sequential run to go on with, when the export keeps checkpoints.
fn sequential_anchor(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<Option<String>> {
    if !kp.checkpoint || state.is_none() {
        return Ok(None);
    }
    resume_anchor(
        state,
        (&plan.export_name, &plan.source.state_key()),
        progress.resume_run_id()?,
        false,
        &kp.key_column,
        (kp.incremental, None),
        &|st, run_id| crate::pipeline::dead_parts::remove_abandoned_parts(st, plan, run_id),
    )
}

/// Go on with the interrupted run `rid`, or anchor a fresh one; the last key the interrupted run committed.
fn take_up(
    st: &StateStore,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    progress: &crate::state::ProgressClaim<'_>,
    rid: Option<String>,
) -> Result<Option<String>> {
    let Some(rid) = rid else {
        if !kp.incremental {
            st.cursors()
                .clear_cursor_value(&plan.export_name, &plan.source.state_key())?;
        }
        st.cursors()
            .set_resume_run_id(progress.key(), &summary.run_id)?;
        return Ok(None);
    };
    summary.run_id.clone_from(&rid);
    let forgotten = st.parts().forget_unfinished_page_parts(&rid)?;
    log::debug!("keyset resume: {forgotten} part(s) of an unfinished page re-read");
    rehydrate_keyset_pages_probed(st, &rid, plan, summary)?;
    let high = st.parts().last_committed_cursor_high(&rid)?;
    if high.is_some() {
        summary.cursor_low.clone_from(&high);
    }
    Ok(high)
}

/// Where to read after `page`; a key that cannot be sought past leaves the last one in the summary.
fn seek_after(
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    last: Option<&str>,
    page: &crate::pipeline::unit_driver::KeysetPage,
    pages: usize,
) -> Result<Option<String>> {
    next_seek(
        last,
        page.rows,
        kp.chunk_size,
        page.next_cursor.clone(),
        &kp.key_column,
        pages,
        &format!("export '{}'", plan.export_name),
    )
    .inspect_err(|_| {
        if page.next_cursor.is_none() {
            summary.offending_value = last.map(str::to_string);
            summary.cursor_high = last.map(str::to_string);
        }
    })
}

/// Forget the resume anchor of a run that has read every page, where that is the moment to.
fn release_anchor(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
) -> Result<()> {
    let Some(st) = state else { return Ok(()) };
    if releases_anchor_at_data_complete(kp.checkpoint, kp.incremental) {
        st.cursors()
            .clear_resume_run_id(&plan.export_name, &plan.source.state_key())?;
    }
    Ok(())
}

/// The key a sequential read starts after: the stored cursor, or where a crashed run stopped.
fn first_seek(
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<Option<String>> {
    let resume_run_id = sequential_anchor(state, plan, kp, progress)?;
    let recovering_crash = resume_run_id.is_some();
    summary.resumed = recovering_crash;

    let mut last = if seeks_from_persisted_cursor(kp.checkpoint, recovering_crash, kp.incremental) {
        progress.cursor()?.last_cursor_value
    } else {
        None
    };
    summary.keyset_starts_after(kp.incremental, last.clone());

    if kp.checkpoint
        && let Some(st) = state
        && let Some(high) = take_up(st, plan, kp, summary, progress, resume_run_id)?
    {
        last = Some(high);
    }
    Ok(last)
}

/// Read a table one key page after another.
pub(crate) fn run_keyset(
    mut reader: crate::pipeline::single::Reader<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let kp = keyset_plan(plan)?;
    let key_plan = key_plan_of(kp);

    log::info!(
        "export '{}': keyset (seek) pagination on '{}', page size {}",
        plan.export_name,
        kp.key_column,
        kp.chunk_size
    );

    let mut last = first_seek(plan, kp, summary, state, progress)?;

    crate::test_hook::maybe_panic_at("keyset_after_open_before_first_page");

    let mut pages: usize = 0;

    let frame = frame::RunnerFrame::open(plan)?;
    let (dest, ext) = (frame.dest, frame.ext);
    let run_tag = summary::run_scoped_tag(&summary.run_id, &plan.export_name);

    loop {
        let base = format!(
            "{}_{}_keyset_{}.{}",
            plan.export_name,
            run_tag,
            seek_tag(last.as_deref()),
            ext
        );
        let spec = PageSpec {
            key_plan: &key_plan,
            size: kp.chunk_size,
            cursor: last.as_deref(),
            upper: None,
        };
        let read = reader.read_unit(plan, &format!("page {pages}"), summary, |src| {
            read_page(src, plan, spec)
        });
        let (parts, page) = seal_page(read, plan, dest.as_ref(), &base);
        let index = to_i64(pages);
        let page = match page {
            Ok(page) => page,
            Err(e) => return commit_page_debris(plan, summary, state, index, parts, e),
        };
        let Some(mut page) = page else {
            summary.cursor_high.clone_from(&last);
            break;
        };

        if summary.cursor_low.is_none() {
            summary.cursor_low = page.first_cursor.clone();
        }

        let to_store = page.next_cursor.clone();
        page.commit(plan, summary, state, (index, parts), |_| {
            if advances_cursor_per_page(kp.checkpoint, kp.incremental)
                && let (Some(st), Some(v)) = (state, to_store.as_ref())
            {
                st.cursors().update_with_column(progress.key(), v)?;
            }
            Ok(())
        })?;
        crate::test_hook::maybe_panic_at(&format!("after_keyset_page:{pages}"));
        log::info!(
            "export '{}': keyset page {} — {} rows",
            plan.export_name,
            pages,
            page.rows
        );

        let next = seek_after(plan, kp, summary, last.as_deref(), &page, pages)?;
        pages += 1;
        match next.filter(|_| seeded!("keyset-export-stops-after-first-page", pages < 1, true)) {
            Some(v) => last = Some(v),
            None => {
                summary.cursor_high = page.next_cursor.or(last);
                break;
            }
        }
    }

    release_anchor(state, plan, kp)?;

    crate::test_hook::maybe_panic_at("keyset_after_data_complete");

    log::info!(
        "export '{}': keyset complete — {} page(s), {} rows",
        plan.export_name,
        pages,
        summary.total_rows
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    /// A range reads on an idle connection that still answers; one the server closed meanwhile is dropped and a new one is dialled.
    #[test]
    fn a_range_takes_an_idle_connection_only_while_it_answers() {
        use crate::source::catalog::scripted::ScriptedSource;
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.source.url = Some("postgresql://nobody@/x?host=/nowhere".into());
        let idle = crate::pipeline::chunked::IdleSources::new(crate::pipeline::TEST_ENGINES);
        idle.give(Box::new(
            ScriptedSource::default().scalar_with(|_| Ok(Some("0".into()))),
        ));
        assert!(keyset::range_source(&idle, &plan, None).is_ok(), "no dial");
        idle.give(Box::new(ScriptedSource::default().scalar_with(|_| {
            Err(crate::error::coded(
                crate::error::codes::SOURCE_QUERY_FAILED,
                "closed",
            ))
        })));
        assert!(
            keyset::range_source(&idle, &plan, None).is_err(),
            "a new dial"
        );
        assert!(idle.idle().is_none(), "the closed one is not kept");
        idle.give(Box::new(of_its_own_keys()));
        assert!(
            keyset::range_source(&idle, &plan, None).is_ok(),
            "a source with its own sampler is asked no SQL"
        );
    }

    /// A key sampler that answers with what it was asked.
    struct Echo;

    impl crate::source::KeySampler for Echo {
        fn key_ceiling(&mut self, relation: &str, anchor: Option<&str>) -> Result<Option<String>> {
            Ok(Some(format!("{relation} past {anchor:?}")))
        }

        fn key_bounds(
            &mut self,
            relation: &str,
            parts: usize,
            floor: Option<&str>,
            ceil: Option<&str>,
        ) -> Result<Vec<String>> {
            Ok(vec![format!(
                "{relation} in {parts}, {floor:?} to {ceil:?}"
            )])
        }

        fn read_incarnation(&self, _relation: &str) -> Option<String> {
            None
        }
    }

    /// A source that samples its own keys and refuses every SQL question.
    fn of_its_own_keys() -> crate::source::catalog::scripted::ScriptedSource {
        let mut source =
            crate::source::catalog::scripted::ScriptedSource::default().scalar_with(|sql| {
                Err(crate::error::coded(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    sql.to_string(),
                ))
            });
        source.sampler = Some(Box::new(Echo));
        source
    }

    /// Every worker has sixteen ranges until the cap, and never less than one.
    #[test]
    fn the_ranges_grow_with_the_workers_up_to_the_cap() {
        let ranges = [1, 2, 16, 64, 300].map(keyset::ranges_for);
        assert_eq!(ranges, [16, 32, 256, 256, 300]);
    }

    /// The ceiling and the ranges of a source with its own sampler come from it, over the bare relation; a hand-written query is refused.
    #[test]
    fn a_source_with_its_own_sampler_answers_the_ceiling_and_the_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.base_query = "SELECT * FROM orders".into();
        let mut src = of_its_own_keys();
        assert_eq!(
            keyset::ceiling_past(&mut src, &plan, "_id", Some("a")).unwrap(),
            Some("orders past Some(\"a\")".to_string())
        );
        let cut = "orders in 3, Some(\"a\") to Some(\"z\")".to_string();
        let ranges =
            keyset::sample_parallel_ranges(&mut src, &plan, "_id", 3, Some("a"), Some("z"));
        assert_eq!(
            ranges.unwrap(),
            [
                (0, Some("a".to_string()), Some(cut.clone()), false),
                (1, Some(cut), Some("z".to_string()), false)
            ]
        );
        plan.base_query = "SELECT * FROM orders WHERE x = 1".into();
        let refused = keyset::ceiling_past(&mut src, &plan, "_id", None).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
    }

    /// A keyset page the destination holds at another size than the state logged is refused on resume, never declared.
    #[test]
    fn a_keyset_page_of_another_size_is_refused_on_resume() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = tempfile::tempdir().unwrap();
        let st =
            crate::state::StateStore::open_at_path(&state_dir.path().join("state.db")).unwrap();
        let (run_id, name) = ("r_pages", "orders_page_00001.parquet");
        st.parts()
            .record_file(crate::state::FilePart {
                run_id,
                export_name: "orders",
                file_name: name,
                rows: 3,
                bytes: 5,
                format: "parquet",
                compression: None,
                cursor_high: Some("3"),
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let plan = crate::pipeline::chunked::m8_plan(dir.path());
        let summary = || {
            crate::pipeline::summary::RunSummary::stub_for_testing(run_id, String::from("orders"))
        };
        std::fs::write(dir.path().join(name), b"12345").unwrap();
        let mut whole = summary();
        rehydrate_keyset_pages_probed(&st, run_id, &plan, &mut whole).unwrap();
        assert_eq!(
            whole.manifest_parts.len(),
            1,
            "the page at its logged size is declared"
        );
        std::fs::write(dir.path().join(name), b"1234567").unwrap();
        let err = rehydrate_keyset_pages_probed(&st, run_id, &plan, &mut summary()).unwrap_err();
        assert!(format!("{err:#}").contains(name), "{err:#}");
    }

    /// A finished range's checkpoint commit marks the range done at its high key and logs its parts, durably in the state.
    #[test]
    fn a_range_checkpoint_commit_marks_the_range_done_and_logs_its_parts() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = tempfile::tempdir().unwrap();
        let st =
            crate::state::StateStore::open_at_path(&state_dir.path().join("state.db")).unwrap();
        let plan = crate::pipeline::chunked::m8_plan(dir.path());
        st.keyset_ranges()
            .persist_keyset_ranges(&plan.export_name, "src", "r1", "id", &[(None, None)])
            .unwrap();
        let part = crate::state::KeysetRangePart {
            file_name: "p0.parquet".into(),
            rows: 3,
            bytes: 7,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        commit_range_checkpoint(st.state_ref(), "r1", &plan, 0, Some("9"), &[part]).unwrap();
        let ranges = st
            .keyset_ranges()
            .load_keyset_ranges(&plan.export_name, "r1", "id")
            .unwrap();
        assert!(ranges[0].done, "the committed range is done");
        assert_eq!(ranges[0].max_key.as_deref(), Some("9"));
        let logged = st.parts().list_files_for_run("r1").unwrap();
        assert_eq!(logged.len(), 1, "the range's part is logged");
        assert_eq!(logged[0].file_name, "p0.parquet");
        assert_eq!(logged[0].row_count, 3);
    }

    /// The keyset accessors read the plan's keyset strategy: its key column and page size.
    #[test]
    fn the_keyset_accessors_read_the_plans_keyset_strategy() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "id".into(),
            chunk_size: 3,
            checkpoint: false,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        assert_eq!(keyset_plan(&plan).unwrap().chunk_size, 3);
        assert_eq!(
            key_plan_of(keyset_plan(&plan).unwrap()).primary_column,
            "id"
        );
    }

    fn anchor_key() -> crate::state::ProgressKey {
        crate::state::ProgressKey {
            export_name: "e".into(),
            source: "p".into(),
            superseded_source: None,
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: Some("id".into()),
            landing: Default::default(),
            mode: "keyset",
            continues_high_water: false,
            resumable: true,
            shape: Default::default(),
        }
    }

    /// [`resume_anchor`] of run `rid`, whose parts are removed while its anchor still names it.
    fn anchor_for(
        st: &StateStore,
        rid: &str,
        parallel: bool,
        incremental: bool,
    ) -> Result<Option<String>> {
        let removed = std::cell::RefCell::new(Vec::new());
        let remove = |st: &StateStore, run: &str| {
            assert_eq!(
                st.cursors().get_resume_run_id("e", "p").unwrap().as_deref(),
                Some(run)
            );
            removed.borrow_mut().push(run.to_string());
            Ok(())
        };
        let kept = resume_anchor(
            Some(st),
            ("e", "p"),
            Some(rid.into()),
            parallel,
            "id",
            (incremental, None),
            &remove,
        )?;
        let dropped = Vec::from_iter(kept.is_none().then(|| rid.to_string()));
        assert_eq!(
            removed.into_inner(),
            dropped,
            "only a dropped run loses its parts"
        );
        Ok(kept)
    }

    #[test]
    fn a_parallel_incremental_run_refuses_a_sequential_anchor_whose_cursor_ran_ahead() {
        let st = StateStore::open_in_memory().unwrap();
        st.cursors()
            .set_resume_run_id(&anchor_key(), "seq")
            .unwrap();
        let err = anchor_for(&st, "seq", true, true).unwrap_err();
        assert!(
            err.to_string()
                .contains("Re-run once with `parallel: 1` to finish run seq"),
            "{err}"
        );
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            Some("seq".into()),
            "the anchor keeps the crashed run's pages reachable"
        );
    }

    /// Three joined ranges `(-inf, 5] (5, 9] (9, +inf)`, the first committed with a part.
    fn three_ranges() -> Vec<crate::state::KeysetRangeRow> {
        let bounds = [(None, Some("5")), (Some("5"), Some("9")), (Some("9"), None)];
        (0i64..)
            .zip(bounds)
            .map(|(range_index, (lo, hi))| crate::state::KeysetRangeRow {
                range_index,
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
                done: range_index == 0,
                max_key: (range_index == 0).then(|| "4".to_string()),
            })
            .collect()
    }

    #[test]
    fn stored_ranges_that_do_not_cover_the_span_once_are_not_resumed() {
        type Edit = fn(&mut Vec<crate::state::KeysetRangeRow>);
        let covers = |edit: Edit, logged: &[i64], incremental, floor| {
            let mut ranges = three_ranges();
            edit(&mut ranges);
            let logged = logged.iter().copied().collect();
            ranges_cover_the_span(&ranges, &logged, incremental, floor)
        };
        let whole: [(&str, Edit, &[i64]); 3] = [
            ("as the crash left them", |_| {}, &[0]),
            ("an empty committed range", |r| r[1].done = true, &[0]),
            (
                "a tail planned past the committed last range",
                |r| {
                    r[2].done = true;
                    r[2].max_key = Some("12".into());
                    r.push(crate::state::KeysetRangeRow {
                        range_index: 3,
                        lo: Some("12".into()),
                        hi: None,
                        done: false,
                        max_key: None,
                    });
                },
                &[0, 2],
            ),
        ];
        for (what, edit, logged) in whole {
            assert!(covers(edit, logged, false, None), "{what}");
        }
        let damaged: [(&str, Edit, &[i64]); 9] = [
            ("no range", |r| r.clear(), &[]),
            ("the first gone", |r| drop(r.remove(0)), &[]),
            ("the middle gone", |r| drop(r.remove(1)), &[0]),
            ("the last gone", |r| drop(r.pop()), &[0]),
            ("a hole", |r| r[1].lo = Some("7".into()), &[0]),
            ("an open middle", |r| r[1].hi = None, &[0]),
            ("a bounded start", |r| r[0].lo = Some("1".into()), &[0]),
            (
                "a committed range pending again",
                |r| r[0].done = false,
                &[0],
            ),
            ("a committed range without its part", |_| {}, &[]),
        ];
        for (what, edit, logged) in damaged {
            assert!(!covers(edit, logged, false, None), "{what}");
        }
        let from_one: Edit = |r| {
            r[0].lo = Some("1".into());
            r[2].hi = Some("20".into());
        };
        assert!(covers(from_one, &[0], true, Some("1")));
        assert!(
            !covers(from_one, &[0], true, Some("0")),
            "not from the cursor"
        );
        assert!(!covers(|_| {}, &[0], true, None), "no upper end");
    }

    #[test]
    fn a_damaged_range_set_starts_a_fresh_pass_and_a_moved_cursor_does_not() {
        let st = StateStore::open_in_memory().unwrap();
        let open = |rid: &str, hi: Option<&str>| {
            let ranges = [
                (Some("1".to_string()), Some("5".to_string())),
                (Some("7".to_string()), hi.map(str::to_string)),
            ];
            st.cursors().set_resume_run_id(&anchor_key(), rid).unwrap();
            st.keyset_ranges()
                .persist_keyset_ranges("e", "p", rid, "id", &ranges)
                .unwrap();
        };
        let resume = |rid: &str, floor| {
            resume_anchor(
                Some(&st),
                ("e", "p"),
                Some(rid.into()),
                true,
                "id",
                (true, floor),
                &|_, _| Ok(()),
            )
            .unwrap()
        };
        open("holed", Some("9"));
        assert_eq!(resume("holed", Some("1")), None);
        assert_eq!(st.cursors().get_resume_run_id("e", "p").unwrap(), None);
        open("finished", Some("9"));
        assert_eq!(resume("finished", Some("9")), Some("finished".into()));
    }

    #[test]
    fn a_range_marked_done_without_a_part_is_read_again() {
        let st = StateStore::open_in_memory().unwrap();
        let key = |k: &str| Some(k.to_string());
        let pairs = [(None, key("5")), (key("5"), key("9")), (key("9"), None)];
        st.keyset_ranges()
            .persist_keyset_ranges("e", "p", "run", "id", &pairs)
            .unwrap();
        let part = |index: i64| crate::state::KeysetRangePart {
            file_name: format!("e_x_pk_w{index}_0.parquet"),
            rows: 3,
            bytes: 30,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        st.keyset_ranges()
            .commit_keyset_range("run", "e", (0, Some("4")), &[part(0)], "parquet", None)
            .unwrap();
        st.keyset_ranges()
            .commit_keyset_range("run", "e", (1, Some("8")), &[], "parquet", None)
            .unwrap();
        let ranges = ranges_to_resume(&st, "e", "p", "run", "id").unwrap();
        let done =
            |rows: &[crate::state::KeysetRangeRow]| rows.iter().map(|r| r.done).collect::<Vec<_>>();
        assert_eq!(done(&ranges), [true, false, false]);
        assert_eq!(
            done(
                &st.keyset_ranges()
                    .load_keyset_ranges("e", "run", "id")
                    .unwrap()
            ),
            [true, false, false]
        );
    }

    #[test]
    fn resume_anchor_keeps_its_own_shape_and_clears_the_other() {
        let st = StateStore::open_in_memory().unwrap();
        let ranges = [(None, Some("5".to_string())), (Some("5".to_string()), None)];
        let anchored = |rid: &str, ranged_on: Option<&str>| {
            st.cursors().set_resume_run_id(&anchor_key(), rid).unwrap();
            if let Some(key) = ranged_on {
                st.keyset_ranges()
                    .persist_keyset_ranges("e", "p", rid, key, &ranges)
                    .unwrap();
            }
        };
        anchored("par", Some("id"));
        assert_eq!(
            anchor_for(&st, "par", true, false).unwrap(),
            Some("par".into())
        );
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            Some("par".into()),
            "kept"
        );
        assert_eq!(anchor_for(&st, "par", false, false).unwrap(), None);
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            None,
            "a sequential run clears a parallel anchor"
        );

        anchored("seq", None);
        assert_eq!(
            anchor_for(&st, "seq", false, false).unwrap(),
            Some("seq".into())
        );
        assert_eq!(anchor_for(&st, "seq", true, false).unwrap(), None);
        assert_eq!(
            st.cursors().get_resume_run_id("e", "p").unwrap(),
            None,
            "a parallel run clears a sequential anchor"
        );

        anchored("other", Some("ts"));
        assert_eq!(
            anchor_for(&st, "other", true, false).unwrap(),
            None,
            "ranges on another key do not make a parallel anchor on this one"
        );
        assert_eq!(
            resume_anchor(
                None,
                ("e", "p"),
                Some("x".into()),
                true,
                "id",
                (false, None),
                &|_, _| Ok(())
            )
            .unwrap(),
            Some("x".into())
        );
    }

    #[test]
    fn an_anchor_belongs_to_the_runner_shape_that_wrote_it() {
        assert!(anchor_is_own(true, true), "parallel resumes its own ranges");
        assert!(
            anchor_is_own(false, false),
            "sequential resumes its own pages"
        );
        assert!(
            !anchor_is_own(true, false),
            "parallel never adopts a sequential anchor"
        );
        assert!(
            !anchor_is_own(false, true),
            "sequential never continues a parallel anchor"
        );
    }

    use super::*;
    use crate::config::SourceType;
    use crate::pipeline::keyset;
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::sql::dialect::SqlEngine;

    /// `next_seek` over a full page with the given bounds.
    fn seek(prev: Option<&str>, next: Option<&str>) -> Result<Option<String>> {
        next_seek(prev, 3, 3, next.map(str::to_string), "ID", 1, "export 'x'")
    }

    #[test]
    fn a_page_that_ends_on_its_start_bound_is_refused() {
        let ts = "2024-01-01T00:00:00.123456";
        assert!(next_seek(Some(ts), 3, 3, Some(ts.into()), "T9", 3, "export 'x'").is_err());
        assert_eq!(seek(Some("7"), Some("14")).unwrap().as_deref(), Some("14"));
        assert_eq!(seek(None, Some("7")).unwrap().as_deref(), Some("7"));
    }

    #[test]
    fn a_short_page_is_the_last_even_without_a_key() {
        assert_eq!(
            next_seek(Some("7"), 2, 3, None, "ID", 1, "export 'x'").unwrap(),
            None
        );
        assert_eq!(
            next_seek(Some("7"), 2, 3, Some("7".into()), "ID", 1, "x").unwrap(),
            None
        );
    }

    #[test]
    fn an_unreadable_key_error_is_classified_and_names_the_last_readable_key() {
        let msg = seek(Some("7"), None).unwrap_err().to_string();
        assert_eq!(
            crate::pipeline::job::error_class::classify_error_message(&msg),
            Some("keyset_unreadable_key"),
            "{msg}"
        );
        assert!(msg.contains("last readable key: 7"), "{msg}");
        assert!(msg.starts_with("export 'x': "), "{msg}");
    }

    const FNV_ID_000300: &str = "c4c7be0f3cc9638a";

    #[test]
    fn seek_tag_is_deterministic_and_distinguishes_seeks() {
        assert_eq!(seek_tag(None), "start");
        assert_eq!(seek_tag(Some("id-000300")), seek_tag(Some("id-000300")));
        assert_ne!(seek_tag(Some("id-000300")), seek_tag(Some("id-000600")));
        assert_ne!(seek_tag(Some("id-000300")), seek_tag(None));
        assert_eq!(seek_tag(Some("id-000300")), FNV_ID_000300);
        let t = seek_tag(Some("anything"));
        assert_eq!(t.len(), 16);
        assert!(
            t.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    /// P-22: a resumed run's cursor is the highest key of the whole run, the ranges committed before the crash included.
    #[test]
    fn a_resumed_run_counts_the_keys_its_committed_ranges_recorded() {
        let s = |x: &str| Some(x.to_string());
        let seeded = seeded_range_max(4, vec![(0, None), (1, None), (3, s("400")), (9, s("x"))]);
        assert_eq!(seeded, vec![None, None, None, s("400")]);
        let mut after_the_rerun = seeded;
        after_the_rerun[1] = s("225");
        assert_eq!(highest_range_max(after_the_rerun), s("400"));
        assert_eq!(seeded_range_max(2, Vec::new()), vec![None, None]);
    }

    /// A stored range `(lo, hi]` of a parallel keyset run.
    fn stored_range(
        index: i64,
        lo: Option<&str>,
        hi: Option<&str>,
        done: bool,
        max_key: Option<&str>,
    ) -> crate::state::KeysetRangeRow {
        crate::state::KeysetRangeRow {
            range_index: index,
            lo: lo.map(Into::into),
            hi: hi.map(Into::into),
            done,
            max_key: max_key.map(Into::into),
        }
    }

    #[test]
    fn only_a_committed_open_ended_last_range_leaves_a_tail_to_read() {
        use crate::pipeline::keyset::UnreadTail::{Again, Past};
        let first = stored_range(0, None, Some("100"), true, Some("100"));
        let tail = |last| keyset::unread_tail(&[first.clone(), last]);
        assert_eq!(
            tail(stored_range(1, Some("100"), None, true, Some("200"))),
            Some(Past("200".into()))
        );
        assert_eq!(
            tail(stored_range(1, Some("100"), None, true, None)),
            Some(Again)
        );
        assert_eq!(tail(stored_range(1, Some("100"), None, false, None)), None);
        assert_eq!(
            tail(stored_range(1, Some("100"), Some("200"), true, Some("200"))),
            None,
            "an incremental run stops at the ceiling it pinned"
        );
        assert_eq!(keyset::unread_tail(&[]), None);
        let open_first = stored_range(0, None, None, true, Some("9"));
        let bounded_last = stored_range(1, Some("9"), Some("20"), false, None);
        assert_eq!(keyset::unread_tail(&[open_first, bounded_last]), None);
    }

    #[test]
    fn a_parallel_keyset_part_names_its_range() {
        let part = |range: usize, page: usize| {
            format!(
                "orders_pk_w1_{}_pk_w{range}_{page}.parquet",
                crate::pipeline::summary::run_scoped_tag("r-1", "orders")
            )
        };
        assert_eq!(keyset::range_of_part(&part(0, 3)), Some(0));
        assert_eq!(keyset::range_of_part(&part(12, 0)), Some(12));
        let rotated = crate::pipeline::commit::part_indexed_name(&part(7, 2), 1, 3);
        assert_eq!(keyset::range_of_part(&rotated), Some(7));
        assert_eq!(keyset::range_of_part("orders_pk_w3_0"), Some(3));
        for not_one in [
            "orders_20260101T000000_chunk3_0123456789abcdef.parquet",
            "orders_r-1_pk_wx_0.parquet",
            "orders_r-1_pk_w3_x.parquet",
            "orders_r-1_pk_w_0.parquet",
            "orders.parquet",
        ] {
            assert_eq!(keyset::range_of_part(not_one), None, "{not_one}");
        }
    }

    /// A resumed full pass reads past its committed last range.
    #[test]
    fn a_resumed_full_pass_plans_what_its_committed_last_range_left_unread() {
        use crate::state::KeysetRangePart;
        let pairs = [
            (None, Some("100".to_string())),
            (Some("100".to_string()), None),
        ];
        let part = |name: &str| KeysetRangePart {
            file_name: name.into(),
            rows: 5,
            bytes: 50,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        let opened = |top: Option<&str>| {
            let st = StateStore::open_in_memory().unwrap();
            st.keyset_ranges()
                .persist_keyset_ranges("e", "p", "run", "id", &pairs)
                .unwrap();
            let low = [part("e_run_pk_w0_0.parquet")];
            st.keyset_ranges()
                .commit_keyset_range("run", "e", (0, Some("100")), &low, "parquet", None)
                .unwrap();
            let high = [part("e_run_pk_w1_0.parquet"), part("e_run_pk_w1_1.parquet")];
            st.keyset_ranges()
                .commit_keyset_range("run", "e", (1, top), &high, "parquet", None)
                .unwrap();
            st
        };
        let plan = |st: &StateStore| {
            let mut ranges = st
                .keyset_ranges()
                .load_keyset_ranges("e", "run", "id")
                .unwrap();
            keyset::plan_unread_tail(st, "e", "p", "run", "id", &mut ranges).unwrap();
            let stored = st
                .keyset_ranges()
                .load_keyset_ranges("e", "run", "id")
                .unwrap();
            let shape = |r: &crate::state::KeysetRangeRow| (r.range_index, r.lo.clone(), r.done);
            assert_eq!(
                ranges.iter().map(shape).collect::<Vec<_>>(),
                stored.iter().map(shape).collect::<Vec<_>>(),
                "the run reads what the state holds"
            );
            let logged = st.parts().list_files_for_run("run").unwrap();
            let logged: Vec<String> = logged.into_iter().map(|f| f.file_name).collect();
            (stored.iter().map(shape).collect::<Vec<_>>(), logged)
        };
        let own = |v: &str| Some(v.to_string());
        let all = [
            "e_run_pk_w0_0.parquet",
            "e_run_pk_w1_0.parquet",
            "e_run_pk_w1_1.parquet",
        ];

        let recorded = opened(Some("180"));
        let (ranges, logged) = plan(&recorded);
        assert_eq!(
            ranges,
            [
                (0, None, true),
                (1, own("100"), true),
                (2, own("180"), false)
            ]
        );
        assert_eq!(logged, all);

        let unrecorded = opened(None);
        let (ranges, logged) = plan(&unrecorded);
        assert_eq!(ranges, [(0, None, true), (1, own("100"), false)]);
        assert_eq!(
            logged,
            all[..1],
            "the range read again declares no part twice"
        );
        let (again, _) = plan(&unrecorded);
        assert_eq!(again, ranges, "a range left to read is no tail");
    }

    /// A finished range keeps its highest key; a range outside the plan is refused with a code.
    #[test]
    fn a_range_max_is_kept_at_its_range_and_refused_outside_the_plan() {
        let maxes = std::sync::Mutex::new(vec![None, None]);
        record_range_max(&maxes, 1, Some("k9".to_string())).unwrap();
        let err = record_range_max(&maxes, 2, None).unwrap_err();
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::INTERNAL_RUN_INVARIANT)
        );
        assert_eq!(
            maxes.into_inner().unwrap(),
            vec![None, Some("k9".to_string())]
        );
    }

    #[test]
    fn highest_range_max_takes_the_top_populated_range() {
        let s = |x: &str| Some(x.to_string());
        assert_eq!(highest_range_max(vec![s("k1"), s("k2"), s("k3")]), s("k3"));
        assert_eq!(highest_range_max(vec![s("k1"), s("k2"), None]), s("k2"));
        assert_eq!(highest_range_max(vec![s("lo"), None, s("hi")]), s("hi"));
        assert_eq!(highest_range_max(vec![None, None]), None);
        assert_eq!(highest_range_max(vec![]), None);
    }

    /// Only an incremental run that starts after a stored key leaves the first keys out.
    #[test]
    fn a_keyset_run_past_a_stored_key_is_not_whole() {
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        for (incremental, after, whole) in [
            (false, None, true),
            (false, Some("7"), true),
            (true, None, true),
            (true, Some("7"), false),
        ] {
            summary.keyset_starts_after(incremental, after.map(String::from));
            assert_eq!(
                summary.from_first_key,
                Some(whole),
                "{incremental} {after:?}"
            );
            assert_eq!(summary.cursor_low.as_deref(), after);
        }
    }

    #[test]
    fn fan_out_collapses_only_when_parallel_was_asked_for() {
        assert!(fan_out_collapsed(4, 1));
        assert!(!fan_out_collapsed(1, 1), "sequential was asked for");
        assert!(!fan_out_collapsed(4, 2));
    }

    #[test]
    fn keyset_seeks_from_the_cursor_only_for_recovery_or_incremental() {
        assert!(
            seeks_from_persisted_cursor(true, true, false),
            "crash recovery"
        );
        assert!(
            seeks_from_persisted_cursor(true, false, true),
            "keyset_incremental"
        );
        assert!(
            !seeks_from_persisted_cursor(true, false, false),
            "clean re-run: full pass"
        );
        assert!(
            !seeks_from_persisted_cursor(false, true, true),
            "no checkpoint, no cursor"
        );
    }

    #[test]
    fn only_a_crash_recovery_run_releases_its_anchor_at_data_complete() {
        assert!(releases_anchor_at_data_complete(true, false));
        assert!(
            !releases_anchor_at_data_complete(true, true),
            "incremental keeps it to finalize"
        );
        assert!(
            !releases_anchor_at_data_complete(false, false),
            "no checkpoint, no anchor"
        );
    }

    #[test]
    fn only_a_crash_recovery_run_moves_the_stored_cursor_page_by_page() {
        assert!(advances_cursor_per_page(true, false));
        assert!(
            !advances_cursor_per_page(true, true),
            "an incremental cursor moves once, after the manifest"
        );
        assert!(
            !advances_cursor_per_page(false, false),
            "no checkpoint, no cursor"
        );
    }

    #[test]
    fn lo_hi_pairs_projects_the_bounds() {
        let ranges = vec![
            (0usize, None, Some("k0500".to_string()), false),
            (
                1,
                Some("k0500".to_string()),
                Some("k1000".to_string()),
                false,
            ),
            (2, Some("k1000".to_string()), None, false),
        ];
        assert_eq!(
            lo_hi_pairs(&ranges),
            vec![
                (None, Some("k0500".to_string())),
                (Some("k0500".to_string()), Some("k1000".to_string())),
                (Some("k1000".to_string()), None),
            ]
        );
    }

    /// #161: the gap-free / overlap-free coverage property of the pure partitioning fold, asserted rather than trusted.
    #[test]
    fn partition_ranges_cover_the_key_space_without_gaps_or_overlap() {
        use proptest::prelude::*;
        proptest!(|(
            mut bounds in proptest::collection::vec("[0-9a-f]{1,8}", 0..12),
            floor in proptest::option::of("[0-9a-f]{1,8}"),
            ceil in proptest::option::of("[0-9a-f]{1,8}"),
        )| {
            bounds.sort();
            bounds.dedup();
            let ranges = partition_ranges(&bounds, floor.as_deref(), ceil.as_deref());
            prop_assert_eq!(ranges.len(), bounds.len() + 1);
            for (i, r) in ranges.iter().enumerate() {
                prop_assert_eq!(r.0, i, "dense range indices");
                prop_assert!(!r.3, "ranges start not-done");
            }
            prop_assert_eq!(ranges[0].1.as_deref(), floor.as_deref());
            for w in ranges.windows(2) {
                prop_assert_eq!(w[1].1.as_deref(), w[0].2.as_deref(), "no gap, no overlap");
            }
            prop_assert_eq!(ranges[ranges.len() - 1].2.as_deref(), ceil.as_deref());
        });
    }

    /// An indexed key column that answers only first-row seeks, refusing a count or an offset skip.
    struct Indexed {
        keys: Vec<String>,
        numeric: bool,
        st: SqlEngine,
        refuse: Option<&'static str>,
    }
    impl Indexed {
        /// `keys` in the order the fake index keeps them.
        fn sorted(mut keys: Vec<String>, numeric: bool) -> Vec<String> {
            keys.sort_by(|a, b| Indexed::order(numeric, a, b));
            keys
        }
        /// A PostgreSQL source holding `keys` (sorted here), compared as numbers or as text.
        fn postgres(keys: Vec<String>, numeric: bool) -> ScriptedSource {
            Self::on(SqlEngine::Postgres, keys, numeric)
        }
        /// An `st` source holding `keys` (sorted here), compared as numbers or as text.
        fn on(st: SqlEngine, keys: Vec<String>, numeric: bool) -> ScriptedSource {
            Self::build(st, keys, numeric, None)
        }
        /// A PostgreSQL source that refuses every statement containing `refuse`.
        fn refusing(keys: Vec<String>, numeric: bool, refuse: &'static str) -> ScriptedSource {
            Self::build(SqlEngine::Postgres, keys, numeric, Some(refuse))
        }
        fn build(
            st: SqlEngine,
            mut keys: Vec<String>,
            numeric: bool,
            refuse: Option<&'static str>,
        ) -> ScriptedSource {
            let order = |a: &String, b: &String| Indexed::order(numeric, a, b);
            keys.sort_by(order);
            let index = Indexed {
                keys,
                numeric,
                st,
                refuse,
            };
            ScriptedSource::default().scalar_with(move |sql| index.answer(sql))
        }
        /// The key order the fake index keeps.
        fn order(numeric: bool, a: &str, b: &str) -> std::cmp::Ordering {
            if numeric {
                a.parse::<i128>().unwrap().cmp(&b.parse::<i128>().unwrap())
            } else {
                a.cmp(b)
            }
        }
        /// One quoted literal at the head of `w` in this dialect, and the text after it.
        fn literal<'w>(&self, w: &'w str) -> (String, &'w str) {
            let pg = self.st == SqlEngine::Postgres;
            let backslash = pg || self.st == SqlEngine::Mysql;
            let body = w.strip_prefix(if pg { "E'" } else { "'" }).unwrap();
            let mut v = String::new();
            let mut chars = body.char_indices().peekable();
            while let Some((i, c)) = chars.next() {
                match c {
                    '\\' if backslash => v.push(chars.next().unwrap().1),
                    '\'' if !backslash && chars.peek().is_some_and(|(_, n)| *n == '\'') => {
                        chars.next();
                        v.push('\'');
                    }
                    '\'' => return (v, &body[i + 1..]),
                    c => v.push(c),
                }
            }
            panic!("unterminated literal: {w}")
        }
        /// The keys, ascending, that the `SELECT k … ORDER BY k [DESC]` statement `head` selects.
        fn hits(&self, head: &str) -> Vec<&String> {
            assert!(
                !head.contains("COUNT") && !head.contains("OFFSET"),
                "a scan: {head}"
            );
            let order = format!(" ORDER BY {}", crate::sql::quote_ident(self.st, "k"));
            let head = head.strip_suffix(" DESC").unwrap_or(head);
            let head = head.strip_suffix(&order).unwrap();
            let preds = head
                .split_once(" WHERE ")
                .map_or(vec![], |(_, w)| self.predicates(w));
            self.keys
                .iter()
                .filter(|k| {
                    preds.iter().all(|(op, v)| {
                        let o = Indexed::order(self.numeric, k, v);
                        match op.as_str() {
                            ">" => o.is_gt(),
                            ">=" => o.is_ge(),
                            "<" => o.is_lt(),
                            "<=" => o.is_le(),
                            other => panic!("unexpected operator {other}"),
                        }
                    })
                })
                .collect()
        }
        /// The `(operator, value)` predicates of a WHERE clause made of `k <op> '<v>'` and `k IS NOT NULL` joined by AND.
        fn predicates(&self, mut w: &str) -> Vec<(String, String)> {
            let k = format!("{} ", crate::sql::quote_ident(self.st, "k"));
            let mut out = Vec::new();
            while !w.is_empty() {
                w = w
                    .strip_prefix(" AND ")
                    .unwrap_or(w)
                    .strip_prefix(&k)
                    .unwrap();
                if let Some(rest) = w.strip_prefix("IS NOT NULL") {
                    w = rest;
                    continue;
                }
                let (op, rest) = w.split_once(' ').unwrap();
                let (v, rest) = self.literal(rest);
                out.push((op.to_string(), v));
                w = rest;
            }
            out
        }
        /// The statement's answer from the fake index.
        fn answer(&self, sql: &str) -> Result<Option<String>> {
            if self.refuse.is_some_and(|r| sql.contains(r)) {
                test_bail!("invalid input value for the key's type");
            }
            if let Some(inner) = sql.strip_prefix("SELECT COUNT(*) FROM (") {
                let inner = inner.rsplit_once(") ").unwrap().0;
                let head = inner
                    .strip_suffix(&format!(" {}", first_rows(self.st, PROBE_ROWS)))
                    .unwrap_or_else(|| panic!("not a bounded count: {sql}"));
                let n = self
                    .hits(head)
                    .len()
                    .min(usize::try_from(PROBE_ROWS).unwrap());
                return Ok(Some(n.to_string()));
            }
            let (head, skip) = match sql.rsplit_once(" OFFSET ") {
                Some((h, rest)) => {
                    let n = rest
                        .split(' ')
                        .next()
                        .and_then(|d| d.parse::<usize>().ok())
                        .unwrap_or_else(|| panic!("{sql}"));
                    (h.strip_suffix(" LIMIT 1").unwrap_or(h), n)
                }
                None => (
                    sql.strip_suffix(&format!(" {}", first_rows(self.st, 1)))
                        .unwrap_or_else(|| panic!("not a first-row seek: {sql}")),
                    0,
                ),
            };
            assert!(
                skip <= usize::try_from(PROBE_ROWS).unwrap(),
                "a deep probe: {sql}"
            );
            let found = if head.ends_with(" DESC") {
                self.hits(head).into_iter().rev().nth(skip)
            } else {
                self.hits(head).into_iter().nth(skip)
            };
            Ok(found.cloned())
        }
    }

    #[test]
    fn percentile_offset_partitions_evenly() {
        assert_eq!(percentile_offset(1000, 1, 4), 250);
        assert_eq!(percentile_offset(1000, 2, 4), 500);
        assert_eq!(percentile_offset(1000, 3, 4), 750);
        assert_eq!(percentile_offset(999, 1, 3), 333);
        assert_eq!(percentile_offset(999, 2, 3), 666);
    }

    /// A PostgreSQL [`cataloged_on`].
    fn cataloged(estimate: &'static str) -> ScriptedSource {
        cataloged_on(SqlEngine::Postgres, estimate)
    }

    /// An `st` table of 1000 rows whose catalog estimate is `estimate`: counts and offset reads answered by row number, MIN and MAX of a text key `a`..`z`.
    fn cataloged_on(st: SqlEngine, estimate: &'static str) -> ScriptedSource {
        ScriptedSource::default().scalar_with(move |sql| {
            let engines_own = crate::sql::row_estimate_sql(st, "public.t");
            if sql.contains("information_schema") || engines_own.as_deref() == Some(sql) {
                return Ok(Some(estimate.to_string()));
            }
            if sql.contains("COUNT(*)") {
                return Ok(Some("1000".into()));
            }
            if sql.ends_with(&first_rows(st, 1)) {
                return Ok(Some(if sql.contains("DESC") { "z" } else { "a" }.into()));
            }
            Ok(sql.split_once(" OFFSET ").map(|(_, off)| {
                let off = off.split(' ').next().unwrap();
                (off.parse::<i64>().unwrap() + 1).to_string()
            }))
        })
    }

    /// A key with no axis on a table the catalog puts under the row-percentile limit keeps the exact percentile sampler; a larger, unanalyzed or query export never counts.
    #[test]
    fn the_catalog_estimate_picks_row_percentiles_or_seeks() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.base_query = "SELECT * FROM public.t".into();
        let mut small = cataloged("9999999");
        let got = sample_key_boundaries(&mut small, &plan, "k", 4, 64, None, None).unwrap();
        assert_eq!(got, keys([251, 501, 751]));
        assert_eq!(
            small.seen_sql.len(),
            7,
            "MIN, MAX, estimate, COUNT, three offsets: {:?}",
            small.seen_sql
        );
        assert!(
            small.seen_sql[3].contains("COUNT(*)"),
            "{:?}",
            small.seen_sql
        );
        for estimate in ["10000000", "0"] {
            let mut large = cataloged(estimate);
            sample_key_boundaries(&mut large, &plan, "k", 4, 64, None, None).unwrap();
            assert!(
                large.seen_sql.iter().any(|q| q.contains("reltuples")),
                "{:?}",
                large.seen_sql
            );
            assert!(
                large
                    .seen_sql
                    .iter()
                    .all(|q| !q.contains("COUNT") && !q.contains("OFFSET ")),
                "{:?}",
                large.seen_sql
            );
        }
        plan.base_query = "SELECT * FROM public.t WHERE k > 0".into();
        let mut query = cataloged("5");
        sample_key_boundaries(&mut query, &plan, "k", 4, 64, None, None).unwrap();
        assert!(
            query
                .seen_sql
                .iter()
                .all(|q| !q.contains("reltuples") && !q.contains("COUNT")),
            "a query has no catalog estimate and takes the seek path: {:?}",
            query.seen_sql
        );
    }

    /// An integer key and a text key are both cut into `seek_parts` key-space ranges, and a cut the last boundary passed is not sought.
    #[test]
    fn a_key_is_cut_into_more_ranges_than_workers() {
        let plan = crate::plan::test_support::test_plan();
        let mut ints = Indexed::postgres(keys(1..=1000), true);
        let got = sample_key_boundaries(&mut ints, &plan, "k", 4, 16, None, None).unwrap();
        assert_eq!(got.len(), 15, "{got:?}");
        assert_eq!(
            ints.seen_sql.len(),
            49,
            "MIN, MAX, one seek per cut, one probe and one bounded count per range"
        );
        let mut text = Indexed::postgres(keys(["a", "c", "e", "g", "i", "k", "m", "o"]), false);
        let got = sample_key_boundaries(&mut text, &plan, "k", 4, 16, None, None).unwrap();
        assert_eq!(got, keys(["c", "e", "g", "i", "k", "m"]));
    }

    /// Text keys in far-apart groups are cut inside each group, between the first and the last key it holds, in ascending order.
    #[test]
    fn groups_of_text_keys_are_cut_between_their_own_ends() {
        let plan = crate::plan::test_support::test_plan();
        let group = |g: &'static str| (0..100).map(move |i| format!("{g}-{i:03}"));
        let rows: Vec<String> = ["ap", "eu", "us"].into_iter().flat_map(group).collect();
        let mut src = Indexed::postgres(rows.clone(), false);
        let got = sample_key_boundaries(&mut src, &plan, "k", 4, 16, None, None).unwrap();
        assert!(got.is_sorted(), "{got:?}");
        assert!((8..16).contains(&got.len()), "{got:?}");
        let mut last = 0;
        for b in &got {
            let at = rows.iter().position(|r| r == b).unwrap();
            assert!(at - last <= 40, "{got:?}");
            last = at;
        }
        assert!(src.seen_sql.len() < 40, "{}", src.seen_sql.len());
        let two = ["a", "z"].into_iter().flat_map(group).collect();
        let mut src = Indexed::postgres(two, false);
        let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
        assert_eq!(got.len(), 3, "half of the ranges is cut again: {got:?}");
        assert!(
            src.seen_sql
                .iter()
                .any(|q| q.contains(">=") && q.contains("< E'z-000'")),
            "a cut inside a group stays below the next group: {:?}",
            src.seen_sql
        );
    }

    /// Every dialect's percentile, seek and recut paths read through the run's statement timeout, and a timeout of 0 leaves the boundaries as they were.
    #[test]
    fn every_sampler_read_runs_under_the_statement_timeout() {
        let mut plan = crate::plan::test_support::test_plan();
        let skewed = || keys((1..=9_000i64).chain((1..=1_000i64).map(|i| 9_000 + i * 191)));
        for st in SqlEngine::ALL {
            plan.source.source_type = st.source_type();
            let mut table = plan.clone();
            table.base_query = "SELECT * FROM public.t".into();
            for seconds in [0u64, 10] {
                plan.tuning.statement_timeout_s = seconds;
                table.tuning.statement_timeout_s = seconds;
                for (name, estimate, seek_parts) in
                    [("percentile", "9999999", 64), ("seek", "0", 4)]
                {
                    let mut src = cataloged_on(st, estimate);
                    sample_key_boundaries(&mut src, &table, "k", 4, seek_parts, None, None)
                        .unwrap();
                    assert!(
                        src.seen_timeouts.len() >= 3,
                        "{st:?} {name}: {:?}",
                        src.seen_timeouts
                    );
                    let quarter = row_at(st, 250);
                    assert_eq!(
                        src.seen_sql.iter().any(|q| q.contains(&quarter)),
                        name == "percentile",
                        "{st:?} takes the {name} path: {:?}",
                        src.seen_sql
                    );
                    assert!(
                        src.seen_timeouts.iter().all(|s| *s == Some(seconds)),
                        "{st:?} {name} at {seconds}s: {:?}",
                        src.seen_timeouts
                    );
                }
                let mut src = Indexed::on(st, skewed(), true);
                let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
                assert_eq!(got.len(), 3, "{st:?}: {got:?}");
                assert!(
                    src.seen_timeouts.len() > 9,
                    "{st:?}: the recut probes and snaps: {:?}",
                    src.seen_timeouts
                );
                assert!(
                    src.seen_timeouts.iter().all(|s| *s == Some(seconds)),
                    "{st:?} recut at {seconds}s: {:?}",
                    src.seen_timeouts
                );
            }
            plan.tuning.statement_timeout_s = 0;
            let mut zero = Indexed::on(st, skewed(), true);
            let want = sample_key_boundaries(&mut zero, &plan, "k", 4, 4, None, None).unwrap();
            plan.tuning.statement_timeout_s = 10;
            let mut ten = Indexed::on(st, skewed(), true);
            let got = sample_key_boundaries(&mut ten, &plan, "k", 4, 4, None, None).unwrap();
            assert_eq!(got, want, "{st:?}");
        }
    }

    /// A seek or a density probe that times out keeps the cuts found so far; the data stays complete, with fewer ranges.
    #[test]
    fn a_seek_that_times_out_degrades_to_the_cuts_found_so_far() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.tuning.statement_timeout_s = 10;
        let table = || Indexed::postgres(keys(1..=1000), true);
        let whole = sample_key_boundaries(&mut table(), &plan, "k", 4, 4, None, None).unwrap();
        assert_eq!(whole, keys([250, 500, 750]));
        for (expire_at, want) in [
            (0, Vec::<String>::new()),
            (1, Vec::<String>::new()),
            (3, keys([250])),
            (4, keys([250, 500])),
            (5, whole.clone()),
        ] {
            let mut src = table().expiring(Some(expire_at));
            let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
            assert_eq!(
                got, want,
                "read {expire_at} timed out: {:?}",
                src.seen_timeouts
            );
        }
    }

    /// A row-percentile count or offset read that times out fails the run with the coded statement-timeout error.
    #[test]
    fn a_percentile_read_that_times_out_fails_with_the_statement_timeout_code() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.base_query = "SELECT * FROM public.t".into();
        plan.tuning.statement_timeout_s = 10;
        for expire_at in [3, 4, 6] {
            let mut src = cataloged("9999999").expiring(Some(expire_at));
            let err = sample_key_boundaries(&mut src, &plan, "k", 4, 64, None, None).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_STATEMENT_TIMEOUT", 1);
            assert!(
                format!("{err:#}").contains("tuning.statement_timeout_s"),
                "{err:#}"
            );
        }
    }

    /// Owned key strings.
    fn keys(xs: impl IntoIterator<Item = impl ToString>) -> Vec<String> {
        xs.into_iter().map(|x| x.to_string()).collect()
    }

    /// Sampling reads the fenced MIN and MAX and one seek per cut, never a count or an offset skip, and nothing past an empty or one-key fence.
    #[test]
    fn sampled_boundaries_are_seeks_to_even_cuts_inside_the_fence() {
        let plan = crate::plan::test_support::test_plan();
        let mut src = Indexed::postgres(keys(1..=1000), true);
        let got =
            sample_key_boundaries(&mut src, &plan, "k", 4, 4, Some("100"), Some("900")).unwrap();
        assert_eq!(got, keys([300, 500, 700]));
        assert_eq!(
            src.seen_sql.len(),
            13,
            "MIN, MAX, one seek per cut, one probe and one bounded count per range"
        );
        for sql in &src.seen_sql {
            assert!(sql.contains("\"k\" > E'100' AND \"k\" <= E'900'"), "{sql}");
        }
        let mut sparse = Indexed::postgres(keys([1, 2, 3, 1_000_000]), true);
        let got = sample_key_boundaries(&mut sparse, &plan, "k", 4, 4, None, None).unwrap();
        assert!(got.is_empty(), "every cut snaps to the MAX: {got:?}");
        assert_eq!(
            sparse.seen_sql.len(),
            3,
            "a cut that reaches the MAX ends the sampling"
        );
        let mut one = Indexed::postgres(keys([7, 7, 7]), true);
        assert!(
            sample_key_boundaries(&mut one, &plan, "k", 4, 4, None, None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            one.seen_sql.len(),
            2,
            "a single key value is read twice, never sampled"
        );
        let mut none = Indexed::postgres(vec![], true);
        assert!(
            sample_key_boundaries(&mut none, &plan, "k", 4, 4, None, None)
                .unwrap()
                .is_empty()
        );
        assert!(!none.seen_sql[0].contains("> E"), "{}", none.seen_sql[0]);
    }

    /// A seek the server refuses (a split point it cannot cast, an end value it cannot read) ends the sampling with the bounds found so far, not the run.
    #[test]
    fn a_seek_the_server_refuses_costs_ranges_not_the_run() {
        let plan = crate::plan::test_support::test_plan();
        for (refuse, want, reads) in [
            ("E'750'", keys([250, 500]), 5),
            (">=", vec![], 3),
            (" DESC", vec![], 2),
        ] {
            let mut src = Indexed::refusing(keys(1..=1000), true, refuse);
            let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
            assert_eq!(got, want, "refusing {refuse}");
            assert_eq!(
                src.seen_sql.len(),
                reads,
                "refusing {refuse}: {:?}",
                src.seen_sql
            );
        }
    }

    /// The most statements the sampler issues for up to [`PROBE_POINTS`] ranges when no span holds [`PROBE_ROWS`] rows: two end seeks, a seek per cut, a probe pair per span, then per recut round a probe pair per span and a snap pair per cut.
    fn sampler_statement_bound(parts: usize) -> usize {
        assert!(
            parts <= PROBE_POINTS,
            "{parts} ranges exceed the {PROBE_POINTS} the first probe pass covers"
        );
        2 + (parts - 1) + 2 * parts + RECUT_ROUNDS * (2 * parts + 2 * (parts - 1))
    }

    /// The sampled ranges over the keys and the fence hold every fenced row once, in at most [`sampler_statement_bound`] statements.
    fn sampled_ranges_hold_fenced_rows(
        ts: Vec<String>,
        is: Vec<i64>,
        numeric: bool,
        parts: usize,
        fence: Option<(usize, usize)>,
    ) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
        use proptest::prelude::*;
        let plan = crate::plan::test_support::test_plan();
        let all = Indexed::sorted(if numeric { keys(is) } else { ts }, numeric);
        let mut src = Indexed::postgres(all.clone(), numeric);
        let (floor, ceil) = fence
            .filter(|_| !all.is_empty())
            .map(|(a, b)| {
                (
                    all.get(a % all.len()).cloned(),
                    all.get(b % all.len()).cloned(),
                )
            })
            .unwrap_or((None, None));
        let bounds = sample_key_boundaries(
            &mut src,
            &plan,
            "k",
            parts,
            parts,
            floor.as_deref(),
            ceil.as_deref(),
        )
        .unwrap();
        prop_assert!(
            src.seen_sql.len() <= sampler_statement_bound(parts),
            "{} statements for {parts} parts",
            src.seen_sql.len()
        );
        let ranges = partition_ranges(&bounds, floor.as_deref(), ceil.as_deref());
        prop_assert!(ranges.len() <= parts);
        let inside = |k: &str, lo: &Option<String>, hi: &Option<String>| {
            lo.as_deref()
                .is_none_or(|l| Indexed::order(numeric, k, l).is_gt())
                && hi
                    .as_deref()
                    .is_none_or(|h| Indexed::order(numeric, k, h).is_le())
        };
        for k in &all {
            let held = ranges
                .iter()
                .filter(|(_, lo, hi, _)| inside(k, lo, hi))
                .count();
            let fenced = inside(k, &floor, &ceil);
            prop_assert_eq!(held, usize::from(fenced), "key {:?} in {:?}", k, ranges);
        }
        Ok(())
    }

    /// Whatever the keys and the fence, the sampled ranges hold every fenced row exactly once, each key value in one range, in a bounded number of statements.
    #[test]
    fn sampled_ranges_hold_every_fenced_row_once_for_any_keys() {
        use proptest::prelude::*;
        let text = proptest::collection::vec("\\PC{0,6}", 0..60);
        let ints = proptest::collection::vec(-1_000_000i64..1_000_000, 0..60);
        proptest!(|(ts in text, is in ints, numeric: bool, parts in 2usize..9, fence in proptest::option::of((0usize..60, 0usize..60)))| {
            sampled_ranges_hold_fenced_rows(ts, is, numeric, parts, fence)?;
        });
    }

    /// The shrunk counterexample of the property: eight parts over sixteen keys with duplicates, fenced to keys 0 and 15.
    #[test]
    fn a_duplicate_heavy_key_set_samples_within_the_statement_bound() {
        let is = vec![
            -422949, -917785, -917786, -349698, -160335, -409826, -530337, -530337, -408326,
            -917786, -509681, -160334, -385290, -382374, -508041, -160338,
        ];
        sampled_ranges_hold_fenced_rows(vec![], is, true, 8, Some((0, 15))).unwrap();
    }

    /// A key with 90% of its rows in 5% of its span keeps every row once, in ranges recut to near-equal row counts.
    #[test]
    fn a_skewed_key_keeps_every_row_once_in_balanced_ranges() {
        let plan = crate::plan::test_support::test_plan();
        let dense = 1..=9_000i64;
        let sparse = (1..=1_000i64).map(|i| 9_000 + i * 191);
        let all = Indexed::sorted(keys(dense.chain(sparse)), true);
        let mut src = Indexed::postgres(all.clone(), true);
        let bounds = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
        let ranges = partition_ranges(&bounds, None, None);
        let held = |lo: &Option<String>, hi: &Option<String>| {
            all.iter()
                .filter(|k| {
                    lo.as_deref()
                        .is_none_or(|l| Indexed::order(true, k, l).is_gt())
                        && hi
                            .as_deref()
                            .is_none_or(|h| Indexed::order(true, k, h).is_le())
                })
                .count()
        };
        let spread: Vec<usize> = ranges.iter().map(|(_, lo, hi, _)| held(lo, hi)).collect();
        assert_eq!(spread.iter().sum::<usize>(), all.len(), "{spread:?}");
        assert_eq!(spread, vec![3_375, 3_374, 2_257, 994], "{bounds:?}");
    }

    /// A uuid key with 90% of its rows in 5% of its span keeps every row once, in ranges recut to near-equal row counts.
    #[test]
    fn a_skewed_uuid_key_keeps_every_row_once_in_balanced_ranges() {
        let plan = crate::plan::test_support::test_plan();
        let uuid = |units: i64| {
            uuid::Uuid::from_u128(u128::try_from(units).unwrap() << 96)
                .hyphenated()
                .to_string()
        };
        let dense = 1..=9_000i64;
        let sparse = (1..=1_000i64).map(|i| 9_000 + i * 191);
        let all = Indexed::sorted(dense.chain(sparse).map(uuid).collect(), false);
        let mut src = Indexed::postgres(all.clone(), false);
        let bounds = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
        let ranges = partition_ranges(&bounds, None, None);
        let held = |lo: &Option<String>, hi: &Option<String>| {
            all.iter()
                .filter(|k| {
                    lo.as_deref().is_none_or(|l| k.as_str() > l)
                        && hi.as_deref().is_none_or(|h| k.as_str() <= h)
                })
                .count()
        };
        let spread: Vec<usize> = ranges.iter().map(|(_, lo, hi, _)| held(lo, hi)).collect();
        assert_eq!(spread.iter().sum::<usize>(), all.len(), "{spread:?}");
        let mean = crate::test_num::f64_of(all.len()) / crate::test_num::f64_of(spread.len());
        let heaviest = crate::test_num::f64_of(*spread.iter().max().unwrap());
        assert!(heaviest <= 2.0 * mean, "{spread:?}");
    }

    /// Uuid keys with a dense block, a wide empty gap and a sparse tail keep every row once in ranges no heavier than twice the mean, whatever the workers and the low bit of the keys.
    #[test]
    fn a_uuid_key_with_a_gap_after_its_dense_block_is_recut_into_balanced_ranges() {
        let plan = crate::plan::test_support::test_plan();
        for low in [0u128, 1] {
            let uuid = |units: i64| {
                uuid::Uuid::from_u128((u128::try_from(units).unwrap() << 96) | low)
                    .hyphenated()
                    .to_string()
            };
            let dense = 1..=6_300i64;
            let sparse = (1..=700i64).map(|i| 1_000_000 + i * 5_368);
            for (parts, seek_parts) in [(2, 32), (4, 64)] {
                let all = Indexed::sorted(
                    dense.clone().chain(sparse.clone()).map(uuid).collect(),
                    false,
                );
                let mut src = Indexed::postgres(all.clone(), false);
                let bounds =
                    sample_key_boundaries(&mut src, &plan, "k", parts, seek_parts, None, None)
                        .unwrap();
                let ranges = partition_ranges(&bounds, None, None);
                let spread: Vec<usize> = ranges
                    .iter()
                    .map(|(_, lo, hi, _)| {
                        all.iter()
                            .filter(|k| {
                                lo.as_deref().is_none_or(|l| k.as_str() > l)
                                    && hi.as_deref().is_none_or(|h| k.as_str() <= h)
                            })
                            .count()
                    })
                    .collect();
                assert_eq!(spread.iter().sum::<usize>(), all.len(), "{spread:?}");
                assert!(
                    spread.len() >= parts,
                    "{parts} workers, low bit {low}: {spread:?}"
                );
                let share = crate::test_num::f64_of(all.len()) / crate::test_num::f64_of(parts);
                let thin = spread.iter().filter(|&&n| n < 3).count();
                assert!(thin <= 1, "{parts} workers, low bit {low}: {spread:?}");
                let heaviest = crate::test_num::f64_of(*spread.iter().max().unwrap());
                assert!(
                    heaviest <= share,
                    "{parts} workers, low bit {low}: {spread:?}"
                );
            }
        }
    }

    /// UUIDv7 keys written in narrow bursts far apart in time keep every row once in ranges no heavier than twice the mean.
    #[test]
    fn uuid_v7_bursts_are_recut_into_balanced_ranges() {
        let plan = crate::plan::test_support::test_plan();
        let uuid = |ms: u128, seq: u128| {
            let n = (ms << 80) | (0x7u128 << 76) | (seq << 64) | 0x8000_0000_0000_0000u128;
            uuid::Uuid::from_u128(n).hyphenated().to_string()
        };
        let bursts = [1_000u128, 90_000, 91_000, 7_000_000, 7_000_500];
        let all: Vec<String> = bursts
            .iter()
            .flat_map(|&ms| (0..1_200u128).map(move |i| (ms + i / 40, i % 40)))
            .map(|(ms, seq)| uuid(ms, seq))
            .collect();
        for (parts, seek_parts) in [(2, 32), (4, 64)] {
            let mut src = Indexed::postgres(all.clone(), false);
            let bounds =
                sample_key_boundaries(&mut src, &plan, "k", parts, seek_parts, None, None).unwrap();
            let spread: Vec<usize> = partition_ranges(&bounds, None, None)
                .iter()
                .map(|(_, lo, hi, _)| {
                    all.iter()
                        .filter(|k| {
                            lo.as_deref().is_none_or(|l| k.as_str() > l)
                                && hi.as_deref().is_none_or(|h| k.as_str() <= h)
                        })
                        .count()
                })
                .collect();
            assert_eq!(spread.iter().sum::<usize>(), all.len(), "{spread:?}");
            let mean = crate::test_num::f64_of(all.len()) / crate::test_num::f64_of(spread.len());
            let heaviest = crate::test_num::f64_of(*spread.iter().max().unwrap());
            assert!(
                spread.len() >= parts && heaviest <= 2.0 * mean,
                "{parts} workers: {spread:?}"
            );
        }
    }

    /// A uuid key on SQL Server, which sorts uuids in its own byte order, is never probed or recut.
    #[test]
    fn a_sql_server_uuid_key_is_not_recut() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.source.source_type = SourceType::Mssql;
        let uuid = |units: i64| {
            uuid::Uuid::from_u128(u128::try_from(units).unwrap() << 8)
                .hyphenated()
                .to_string()
        };
        let keys: Vec<String> = (1..=9_000i64)
            .chain((1..=1_000).map(|i| 9_000 + i * 191))
            .map(uuid)
            .collect();
        let mut src = Indexed::on(SqlEngine::Mssql, keys, false);
        sample_key_boundaries(&mut src, &plan, "k", 4, 64, None, None).unwrap();
        assert!(
            src.seen_sql.iter().all(|q| !q.contains("OFFSET 200 ROWS")),
            "{:?}",
            src.seen_sql
        );
    }

    /// A seeded sparse integer key, 95% dense and the rest spread wide, keeps every row once in ranges no heavier than twice the mean.
    #[test]
    fn a_seeded_sparse_key_is_recut_into_balanced_ranges() {
        let plan = crate::plan::test_support::test_plan();
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut keys: Vec<i64> = (1..=9_500).collect();
        let mut at = 9_500i64;
        for _ in 0..500 {
            at += 1 + i64::try_from(next() % 10_000).unwrap();
            keys.push(at);
        }
        let all = Indexed::sorted(keys.iter().map(|k| k.to_string()).collect(), true);
        let mut src = Indexed::postgres(all.clone(), true);
        let bounds = sample_key_boundaries(&mut src, &plan, "k", 4, 16, None, None).unwrap();
        let ranges = partition_ranges(&bounds, None, None);
        let held = |lo: &Option<String>, hi: &Option<String>| {
            all.iter()
                .filter(|k| {
                    lo.as_deref()
                        .is_none_or(|l| Indexed::order(true, k, l).is_gt())
                        && hi
                            .as_deref()
                            .is_none_or(|h| Indexed::order(true, k, h).is_le())
                })
                .count()
        };
        let spread: Vec<usize> = ranges.iter().map(|(_, lo, hi, _)| held(lo, hi)).collect();
        assert_eq!(spread.iter().sum::<usize>(), all.len(), "{spread:?}");
        let mean = crate::test_num::f64_of(all.len()) / crate::test_num::f64_of(spread.len());
        let heaviest = crate::test_num::f64_of(*spread.iter().max().unwrap());
        assert!(heaviest <= 2.0 * mean, "{spread:?}");
    }

    /// The density probe reads rows per key from the key one seek lands on after skipping the probe rows, or from the exact count of the fewer rows the span holds.
    #[test]
    fn a_density_probe_reads_rows_per_key_from_the_landing_key() {
        let plan = crate::plan::test_support::test_plan();
        let k = crate::sql::quote_ident(SqlEngine::Postgres, "k");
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

    /// A span of as many estimated rows as one probe skips is probed and split; one row fewer is kept whole.
    #[test]
    fn a_span_of_one_probes_rows_is_split_where_its_density_changes() {
        let plan = crate::plan::test_support::test_plan();
        let k = crate::sql::quote_ident(SqlEngine::Postgres, "k");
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

    /// Every SQL dialect samples by first-row seeks alone and lands on the same boundaries, for number and text keys.
    #[test]
    fn every_dialect_samples_by_seeks_to_the_same_boundaries() {
        let mut plan = crate::plan::test_support::test_plan();
        let text = || keys(["a'0", "a'5", "b\\1", "c", "d", "e'x", "f", "g", "h"]);
        for st in SqlEngine::ALL {
            plan.source.source_type = st.source_type();
            for (keys, numeric, want) in [
                (keys(1..=1000), true, keys([250, 500, 750])),
                (text(), false, keys(["c", "e'x", "f"])),
            ] {
                let mut src = Indexed::on(st, keys, numeric);
                let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
                assert_eq!(got, want, "{st:?}: {:?}", src.seen_sql);
                assert_eq!(src.seen_sql.len(), if numeric { 9 } else { 5 }, "{st:?}");
            }
        }
    }

    /// Evenly spread keys split into even ranges, whatever the table size.
    #[test]
    fn evenly_spread_keys_split_into_even_ranges() {
        let plan = crate::plan::test_support::test_plan();
        for n in [1_000i64, 100_000] {
            let mut src = Indexed::postgres(keys((0..n).map(|i| i * 7)), true);
            let got = sample_key_boundaries(&mut src, &plan, "k", 4, 4, None, None).unwrap();
            let rows: Vec<i64> = got.iter().map(|b| b.parse::<i64>().unwrap() / 7).collect();
            assert_eq!(rows, vec![n / 4, n / 2, 3 * n / 4], "{got:?}");
            assert_eq!(src.seen_sql.len(), 9);
        }
    }

    /// A parallel `keyset_incremental` run is refused ahead when its newest key cannot be read; one that resumes stored ranges, a sequential one and a full one do not ask.
    #[test]
    fn an_unreadable_ceiling_is_refused_only_for_the_run_that_reads_it() {
        let verdict = |incremental: bool, parallel: usize, state: Option<&StateStore>| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "id".into(),
                chunk_size: 3,
                checkpoint: true,
                incremental,
                parallel,
                key_rest: Vec::new(),
            });
            let mut src = ScriptedSource::default().scalar_with(|_| {
                Err(crate::error::coded(
                    crate::error::codes::SOURCE_PROBE_UNREADABLE,
                    "float4",
                ))
            });
            refuse_an_unreadable_ceiling(&mut src, state, &plan).map(|()| plan.progress_key())
        };
        let state = StateStore::open_in_memory().unwrap();
        for state in [None, Some(&state)] {
            let err = verdict(true, 2, state).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
        }
        verdict(true, 1, None).unwrap();
        let key = verdict(false, 2, None).unwrap();
        state.cursors().set_resume_run_id(&key, "r1").unwrap();
        verdict(true, 2, Some(&state)).unwrap();
    }

    /// A composite key's sampled lead bounds become one-value tuples; a single key's stay bare values.
    #[test]
    fn a_composite_keys_ranges_are_bounded_by_lead_tuples() {
        let sampled = || {
            vec![
                (0, None, Some("b".to_string()), false),
                (1, Some("b".to_string()), None, false),
            ]
        };
        assert_eq!(
            lead_bounds(sampled(), &["kind".into()]),
            vec![
                (0, None, Some(r#"["b"]"#.to_string()), false),
                (1, Some(r#"["b"]"#.to_string()), None, false),
            ]
        );
        assert_eq!(lead_bounds(sampled(), &[]), sampled());
    }

    /// `next_seek` and the resume's gone-parts refusal carry their codes.
    #[test]
    fn a_coarse_key_an_unreadable_key_and_gone_pages_are_refused_by_code() {
        let ts = "2024-01-01 00:00:00.000001";
        let err = next_seek(
            Some(ts),
            10,
            10,
            Some(ts.to_string()),
            "ts",
            3,
            "export 'o'",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_KEYSET_KEY_COARSE", 5);
        let err = next_seek(None, 10, 10, None, "ts", 3, "export 'o'").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
        let err = committed_pages_gone("orders", &["orders_pk_w0_1.parquet"]);
        crate::error::assert_coded(&err, "RIVET_DEST_COMMITTED_PART_GONE", 5);
        assert!(format!("{err}").contains("--export orders`"), "{err}");
    }
}
