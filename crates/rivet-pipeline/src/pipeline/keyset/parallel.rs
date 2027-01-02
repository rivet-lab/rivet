//! The parallel keyset runner: ranges read by workers, each on its own connection.

use crate::access::{Another, RunSessions};
use crate::error::Result;
use crate::pipeline::chunked::attempt;
use crate::pipeline::keyset::anchor::{reads_from_first_key, resume_anchor, without_a_misread_run};
use crate::pipeline::keyset::boundaries::{ranges_for, sample_key_boundaries, sampled_relation};
use crate::pipeline::keyset::pages::{
    key_plan_of, keyset_plan, next_seek, rehydrate_keyset_pages_probed,
};
use crate::pipeline::keyset::ranges::{
    KeyBounds, StoredRange, highest_range_max, lead_bounds, lo_hi_pairs, partition_ranges,
    ranges_to_resume, record_range_max, rows_past, seeded_range_max, stored_ranges,
};
use crate::pipeline::unit_driver::{PageSpec, read_page, seal_page};
use crate::pipeline::{RunSummary, chunked, commit, fan_in, frame, summary};
use crate::plan::{IncrementalCursorPlan, KeysetPlan, ResolvedRunPlan};
use crate::scalar::to_i64;
use crate::source::Source;
use crate::state::StateStore;

/// Sample the N key ranges for a FRESH parallel keyset run.
fn sample_parallel_ranges(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    key: &str,
    parallel: usize,
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Result<Vec<StoredRange>> {
    let bounds = match src.key_sampler() {
        Some(sampler) => sampler.key_bounds(
            sampled_relation(plan)?,
            parallel,
            floor,
            ceil,
            plan.tuning.statement_timeout_s,
        )?,
        None => {
            let ranges = ranges_for(parallel);
            sample_key_boundaries(src, plan, key, parallel, ranges, floor, ceil)?
        }
    };
    Ok(partition_ranges(&bounds, floor, ceil))
}

/// A connection to read a range on: an idle one that still answers over the export's query, or a fresh one that reads the relation under `incarnation`.
fn range_source(
    idle: &chunked::IdleSources<'_>,
    plan: &ResolvedRunPlan,
    incarnation: Option<&str>,
) -> Result<Box<dyn Source>> {
    if let Some(mut open) = idle.idle() {
        if open.key_sampler().is_some() {
            return Ok(open);
        }
        let no_rows = crate::sql::answering_sql(plan.sql_engine()?, &plan.base_query);
        if open.query_scalar(&no_rows).is_ok() {
            return Ok(open);
        }
    }
    fresh_range_source(idle.sessions, plan, incarnation, Another::Worker)
}

/// A new connection to read a range on, which reads the relation under `incarnation`.
fn fresh_range_source(
    sessions: &RunSessions,
    plan: &ResolvedRunPlan,
    incarnation: Option<&str>,
    why: Another,
) -> Result<Box<dyn Source>> {
    let mut fresh = plan.connect_another(sessions, why)?;
    if let Some(incarnation) = seeded!("mongo-parallel-worker-pins-its-own-uuid", None, incarnation)
    {
        fresh.pin_incarnation(sampled_relation(plan)?, incarnation);
    }
    Ok(fresh)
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
            target: "rivet_pipeline::pipeline::keyset", "export '{}': running-aggregate projection failed for range {ridx} \
             (checkpoint is durable; metrics row will catch up at finalize): {e:#}",
            plan.export_name
        );
    }
    Ok(())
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
    idle: &'a chunked::IdleSources<'a>,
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
            fresh_range_source(self.idle.sessions, plan, self.incarnation, Another::Retry)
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
        let unit = commit::UnitId::Range(nth);
        for part in parts {
            range_parts.push(part.range_part());
            match read {
                Ok(_) => self.fan.part(unit, part),
                Err(_) => self.fan.debris(unit, part),
            }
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
    ranges: Vec<StoredRange>,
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
    let resume_run_id = without_a_misread_run(state, plan, kp, resume_run_id)?;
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
    sessions: &RunSessions,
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
    let governor = crate::pipeline::governor::GovernorHarness::arm(sessions, plan, parallel);

    let idle = chunked::IdleSources::new(sessions);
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
            let unit = commit::UnitId::Range(to_i64(ridx));
            fan.spawn(scope, unit, move || worker.read(ridx, (lo, hi)));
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
    sessions: &RunSessions,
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
            target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset requested {} workers but sampled 0 boundaries — \
             running as a SINGLE worker. The key may hold one value, be skewed, or be a type the \
             boundary probe cannot read; data is complete but the parallel speed-up is absent.",
            plan.export_name,
            kp.parallel
        );
    }

    log::info!(
        target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset — {} range(s), {} to run{}, page size {}",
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
    read_ranges(sessions, plan, kp, summary, state, work)?;

    log::info!(
        target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset complete — {} range(s), {} parts, {} rows",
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

/// Did the sampler collapse a requested parallel fan-out to a single range?
fn fan_out_collapsed(parallel: usize, total_ranges: usize) -> bool {
    parallel > 1 && total_ranges == 1
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::pipeline::keyset;
    use crate::pipeline::keyset::parallel::{commit_range_checkpoint, fan_out_collapsed};

    /// A range reads on an idle connection that still answers; one the server closed meanwhile is dropped and a new one is dialled.
    #[test]
    fn a_range_takes_an_idle_connection_only_while_it_answers() {
        use crate::source::catalog::scripted::ScriptedSource;
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.source.url = Some("postgresql://nobody@/x?host=/nowhere".into());
        let idle = crate::pipeline::chunked::IdleSources::new(crate::pipeline::test_sessions());
        idle.give(Box::new(
            ScriptedSource::default().scalar_with(|_| Ok(Some("0".into()))),
        ));
        assert!(
            keyset::parallel::range_source(&idle, &plan, None).is_ok(),
            "no dial"
        );
        idle.give(Box::new(ScriptedSource::default().scalar_with(|_| {
            Err(crate::error::coded(
                crate::error::codes::SOURCE_QUERY_FAILED,
                "closed",
            ))
        })));
        assert!(
            keyset::parallel::range_source(&idle, &plan, None).is_err(),
            "a new dial"
        );
        assert!(idle.idle().is_none(), "the closed one is not kept");
        idle.give(Box::new(of_its_own_keys()));
        assert!(
            keyset::parallel::range_source(&idle, &plan, None).is_ok(),
            "a source with its own sampler is asked no SQL"
        );
    }

    /// A range opens a connection of its own, and leaves the one another export handed back to the exports that wait.
    #[test]
    fn a_range_leaves_the_kept_connection_of_another_export_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.source.url = Some("postgresql://nobody@/x?host=/nowhere".into());
        let sessions = crate::pipeline::test_sessions();
        let _expected = sessions.expecting(1);
        sessions.keep(Box::new(
            crate::source::catalog::scripted::ScriptedSource::default(),
        ));
        let idle = crate::pipeline::chunked::IdleSources::new(sessions);
        assert!(keyset::parallel::range_source(&idle, &plan, None).is_err());
        assert!(sessions.open(&plan.source).is_ok(), "it is still kept");
    }

    /// A key sampler that answers with what it was asked.
    struct Echo;

    impl crate::source::KeySampler for Echo {
        fn key_ceiling(
            &mut self,
            relation: &str,
            anchor: Option<&str>,
            limit_s: u64,
        ) -> Result<Option<String>> {
            Ok(Some(format!("{relation} past {anchor:?} in {limit_s} s")))
        }

        fn key_bounds(
            &mut self,
            relation: &str,
            parts: usize,
            floor: Option<&str>,
            ceil: Option<&str>,
            limit_s: u64,
        ) -> Result<Vec<String>> {
            Ok(vec![format!(
                "{relation} in {parts}, {floor:?} to {ceil:?} in {limit_s} s"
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

    /// The ceiling and the ranges of a source with its own sampler come from it, over the bare relation; a hand-written query is refused.
    #[test]
    fn a_source_with_its_own_sampler_answers_the_ceiling_and_the_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM orders");
        let mut src = of_its_own_keys();
        assert_eq!(
            keyset::boundaries::ceiling_past(&mut src, &plan, "_id", Some("a")).unwrap(),
            Some("orders past Some(\"a\") in 300 s".to_string())
        );
        let cut = "orders in 3, Some(\"a\") to Some(\"z\") in 300 s".to_string();
        let ranges = keyset::parallel::sample_parallel_ranges(
            &mut src,
            &plan,
            "_id",
            3,
            Some("a"),
            Some("z"),
        );
        assert_eq!(
            ranges.unwrap(),
            [
                (0, Some("a".to_string()), Some(cut.clone()), false),
                (1, Some(cut), Some("z".to_string()), false)
            ]
        );
        plan.base_query = crate::sql::Statement::in_test("SELECT * FROM orders WHERE x = 1");
        let refused = keyset::boundaries::ceiling_past(&mut src, &plan, "_id", None).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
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

    #[test]
    fn fan_out_collapses_only_when_parallel_was_asked_for() {
        assert!(fan_out_collapsed(4, 1));
        assert!(!fan_out_collapsed(1, 1), "sequential was asked for");
        assert!(!fan_out_collapsed(4, 2));
    }
}
