//! The single reads a key sampler sends: a scalar under the statement timeout, and a seek past a key.

use crate::error::Result;
use crate::pipeline::key_space::Axis;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::sql::first_rows;

/// One sampler read, cancelled by the run's `tuning.statement_timeout_s` (0 = no limit).
pub(super) fn sampler_scalar(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    sql: &str,
) -> Result<Option<String>> {
    seeded!(
        "keyset-sampler-unbounded",
        src.query_scalar_within(sql, 0),
        src.query_scalar_within(sql, plan.tuning.statement_timeout_s)
    )
}

/// The ordered key select over the window past `start` up to `end`, before its row clause.
pub(super) fn window_select(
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

/// What the endpoint seeks found: the lowest and highest key (none on an empty table), or a key with no axis small enough for row percentiles.
pub(super) enum SeekOutcome {
    Ends(Option<(String, String)>),
    Percentile,
}

/// The first non-NULL key of the base query under `preds` in key order (the last with `desc`), by one index seek.
pub(super) fn seek_key(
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
