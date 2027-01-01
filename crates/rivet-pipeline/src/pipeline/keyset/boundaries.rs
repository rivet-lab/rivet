//! Where the key space is cut into ranges for parallel workers.

use crate::error::Result;
use crate::pipeline::key_space::Axis;
use crate::pipeline::keyset::density::{DENSITY_RATIO, Recut, balance_by_density};
use crate::pipeline::keyset::sampler::{SeekOutcome, sampler_scalar, seek_key};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::scalar::to_i64;
use crate::source::Source;
use crate::sql::row_at;
use crate::state::StateStore;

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
            target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset cannot cut a key range at a date before year 1, which no engine reads back from the text of a boundary; the keys stay in one range: data is complete, with fewer workers.",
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
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek (key-space cuts, densities within {DENSITY_RATIO}x)",
                export_name
            );
        }
        Recut::Held { ratio } => {
            log::info!(
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek (key-space cuts; probed densities differ over {DENSITY_RATIO}x, estimated heaviest range {ratio:.1}x the mean)",
                export_name
            );
        }
        Recut::Rounds(rounds) => {
            log::info!(
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek+recut ({rounds} round(s), {} range(s))",
                export_name,
                ranges
            );
        }
        Recut::Unbalanced { rounds, ratio } => {
            log::warn!(
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek+recut ({rounds} round(s), not balanced: estimated heaviest range {ratio:.1}x the mean); data is complete, with uneven workers.",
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
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: percentile (key has no axis, catalog estimate under {ROW_PERCENTILE_ROWS} rows)",
                plan.export_name
            );
            return percentile_boundaries(src, plan, key, parts, floor, ceil);
        }
        Err(e) => {
            log::warn!(
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset cannot seek the key to a split point ({e:#}); \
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
            target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek (no integer key range to balance)",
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
                target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset path: seek (density probe failed: {e:#}); the key-space cuts stand.",
                plan.export_name
            );
            Ok(seek_cut)
        }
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

/// The bare relation of `plan` an engine's own key sampler reads.
pub(super) fn sampled_relation(plan: &ResolvedRunPlan) -> Result<&str> {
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
pub(super) fn ceiling_past(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    anchor: Option<&str>,
) -> Result<Option<String>> {
    if let Some(sampler) = src.key_sampler() {
        let limit_s = plan.tuning.statement_timeout_s;
        return sampler.key_ceiling(sampled_relation(plan)?, anchor, limit_s);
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
pub(crate) fn refuse_an_unreadable_ceiling(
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
pub(super) fn ranges_for(parallel: usize) -> usize {
    (parallel * RANGES_PER_WORKER).clamp(parallel, MAX_RANGES.max(parallel))
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::pipeline::keyset;
    use crate::pipeline::keyset::boundaries::{
        percentile_offset, refuse_an_unreadable_ceiling, sample_key_boundaries,
    };
    use crate::pipeline::keyset::density::{PROBE_POINTS, RECUT_ROUNDS};
    use crate::pipeline::keyset::ranges::partition_ranges;
    use crate::pipeline::keyset::test_support::{Indexed, keys};
    use crate::plan::{ExtractionStrategy, KeysetPlan};
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::sql::dialect::SqlEngine;
    use crate::sql::{first_rows, row_at};
    use crate::state::StateStore;

    /// Every worker has sixteen ranges until the cap, and never less than one.
    #[test]
    fn the_ranges_grow_with_the_workers_up_to_the_cap() {
        let ranges = [1, 2, 16, 64, 300].map(keyset::boundaries::ranges_for);
        assert_eq!(ranges, [16, 32, 256, 256, 300]);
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
}
