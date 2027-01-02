//! The single reads a key sampler sends: a scalar under the statement timeout, and a seek past a key.

use crate::error::Result;
use crate::pipeline::key_space::Axis;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::sql::{KeyBound, KeySeeks, Statement};

/// One sampler read, cancelled by the run's `tuning.statement_timeout_s` (0 = no limit).
pub(super) fn sampler_scalar(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    sql: &Statement,
) -> Result<Option<String>> {
    seeded!(
        "keyset-sampler-unbounded",
        src.query_scalar_within(sql, 0),
        src.query_scalar_within(sql, plan.tuning.statement_timeout_s)
    )
}

/// The reads of the key `column` over the rows of the export.
pub(super) fn key_seeks<'a>(plan: &'a ResolvedRunPlan, column: &str) -> Result<KeySeeks<'a>> {
    Ok(KeySeeks::of(plan.sql_engine()?, &plan.base_query, column))
}

/// `fence` and the window past `start` up to `end`.
pub(super) fn window_bounds(
    axis: Axis,
    fence: &[KeyBound],
    (start, end): (i128, i128),
) -> Vec<KeyBound> {
    [fence, &[axis.after(start), axis.upto(end)]].concat()
}

/// What the endpoint seeks found: the lowest and highest key (none on an empty table), or a key with no axis small enough for row percentiles.
pub(super) enum SeekOutcome {
    Ends(Option<(String, String)>),
    Percentile,
}

/// The first non-NULL key of the base query inside `bounds` in key order (the last with `desc`), by one index seek.
pub(super) fn seek_key(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &KeySeeks<'_>,
    bounds: &[KeyBound],
    desc: bool,
) -> Result<Option<String>> {
    let seek = if desc {
        key.last(bounds)
    } else {
        key.first(bounds)
    };
    sampler_scalar(src, plan, &seek)
}
