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

pub(crate) mod anchor;
pub(crate) mod boundaries;
pub(crate) mod density;
pub(crate) mod pages;
pub(crate) mod parallel;
pub(crate) mod ranges;
pub(crate) mod sampler;

use crate::error::Result;
use crate::pipeline::keyset::anchor::{
    release_anchor, seeks_from_persisted_cursor, sequential_anchor, take_up,
};
use crate::pipeline::keyset::pages::{key_plan_of, keyset_plan, next_seek, seek_tag};
use crate::pipeline::unit_driver::{PageSpec, commit_page_debris, read_page, seal_page};
use crate::pipeline::{RunSummary, frame, summary};
use crate::plan::{KeysetPlan, ResolvedRunPlan};
use crate::scalar::to_i64;
use crate::state::StateStore;

/// Does each committed page move the stored cursor?
fn advances_cursor_per_page(checkpoint: bool, incremental: bool) -> bool {
    checkpoint && !incremental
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
mod test_support;

#[cfg(test)]
mod tests {
    use crate::pipeline::RunSummary;
    use crate::pipeline::keyset::advances_cursor_per_page;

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
}
