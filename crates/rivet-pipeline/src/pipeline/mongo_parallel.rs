//! **Layer: Execution** — parallel `_id`-range reader for MongoDB (OPT-4++).

use crate::error::Result;
use crate::pipeline::fan_in;
use crate::pipeline::frame;
use crate::pipeline::keyset;
use crate::pipeline::summary;
use crate::pipeline::unit_driver;
use crate::pipeline::{RunSummary, commit};
use crate::plan::{IncrementalCursorPlan, KeysetPlan, ResolvedRunPlan};
use crate::source::engine_interface::{Engines, KeyRange};
use crate::state::StateStore;

pub(crate) fn run_mongo_parallel(
    engines: Engines,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: &StateStore,
) -> Result<()> {
    let kp = keyset::keyset_plan(plan);
    let parallel = kp.parallel.max(1);
    let url = plan.source.resolve_url()?;
    let collection = crate::sql::strip_select_star_from(&plan.base_query).ok_or_else(|| {
        crate::error::coded(crate::error::codes::CONFIG_MODE_SETTING_INVALID, format!(
            "export '{}': parallel `_id`-range reads need a `table:` shortcut (a bare collection), \
             not a hand-written `query:`.",
            plan.export_name
        ))
    })?;

    let ranges = (engines.of)(plan.source.source_type).split_key_ranges(
        url.expose(),
        &plan.source,
        collection,
        plan.collection_incarnation.as_deref(),
        parallel,
    )?;
    log::info!(
        "export '{}': parallel `_id`-range read — {} range(s), page size {}",
        plan.export_name,
        ranges.len(),
        kp.chunk_size
    );

    let stamp = seeded!(
        "part-named-by-the-clock",
        chrono::Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string(),
        summary::run_scoped_stamp(&summary.run_id, &plan.export_name)
    );

    let key_plan = keyset::key_plan_of(kp);

    let (shared_dest, shared_ext) = frame::RunnerFrame::open_shared(plan)?;
    let fan = fan_in::FanIn::default();
    let range_count = ranges.len();
    std::thread::scope(|s| {
        for (w, range) in ranges.into_iter().enumerate() {
            let (url, key_plan, stamp, ext, fan_r) = (&url, &key_plan, &stamp, &shared_ext, &fan);
            let dest = std::sync::Arc::clone(&shared_dest);
            fan.spawn(s, format!("worker {w}"), move || {
                range_worker_pages(
                    url.expose(),
                    plan,
                    key_plan,
                    kp,
                    stamp,
                    w,
                    range,
                    dest,
                    ext,
                    fan_r,
                )
            });
        }
    });
    #[expect(clippy::wildcard_enum_match_arm)]
    let drained = fan.finish(
        plan,
        summary,
        Some(state),
        None,
        |_, unit| match unit {
            commit::UnitId::Chunk(chunk_index) => commit::PartKind::Chunk { chunk_index },
            other => unreachable!("mongo parts are recorded under a chunk unit, not {other:?}"),
        },
        |errs| {
            crate::error::coded(
                crate::error::codes::RUN_UNITS_FAILED,
                format!(
                    "export '{}': parallel mongo failed on {} range(s): {}",
                    plan.export_name,
                    errs.len(),
                    errs.join("; ")
                ),
            )
        },
    );
    drained?;

    log::info!(
        "export '{}': parallel complete — {} range(s), {} rows",
        plan.export_name,
        range_count,
        summary.total_rows
    );

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn range_worker_pages(
    url: &str,
    plan: &ResolvedRunPlan,
    key_plan: &IncrementalCursorPlan,
    kp: &KeysetPlan,
    stamp: &str,
    worker: usize,
    range: Box<dyn KeyRange>,
    dest: std::sync::Arc<Box<dyn crate::destination::Destination>>,
    ext: &str,
    fan: &fan_in::FanIn,
) -> Result<()> {
    #[expect(clippy::as_conversions)]
    let unit = commit::UnitId::Chunk(worker as i64);
    let mut src = range.open(url)?;

    let mut last: Option<String> = None;
    let mut page = 0usize;

    loop {
        #[expect(clippy::as_conversions)]
        if let Err(e) =
            crate::test_hook::maybe_error_at_index("mongo_parallel_worker", worker as i64)
        {
            return Err(crate::error::recoded(
                &e,
                crate::error::codes::CLI_TEST_FAULT_INJECTED,
                format!("range {worker}: {e}"),
            ));
        }
        let base = format!(
            "{}_{}_w{}_keyset{}.{}",
            plan.export_name, stamp, worker, page, ext
        );
        let (parts, p) = unit_driver::drive_page(
            &mut *src,
            plan,
            unit_driver::PageSpec {
                key_plan,
                size: kp.chunk_size,
                cursor: last.as_deref(),
                upper: None,
            },
            &**dest,
            &base,
        );
        for part in parts {
            fan.part(unit, part);
        }
        let Some(p) = p? else {
            break;
        };
        fan.observe(p.observed);
        fan.contribute(unit, p.checksums);
        let next = keyset::next_seek(
            last.as_deref(),
            p.rows,
            kp.chunk_size,
            p.next_cursor,
            &kp.key_column,
            page,
            &format!("export '{}': parallel worker {worker}", plan.export_name),
        )?;
        page += 1;
        match next {
            Some(v) => last = Some(v),
            None => break,
        }
    }
    Ok(())
}
