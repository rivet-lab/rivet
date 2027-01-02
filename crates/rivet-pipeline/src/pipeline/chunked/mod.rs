//! **Layer: Execution** (with bounded persistence writes)

pub(in crate::pipeline) mod attempt;
mod detect;
mod exec;
pub(crate) mod math;
mod parallel_checkpoint;
mod part_keys;
mod resume_m8;
#[cfg(test)]
pub(crate) use resume_m8::tests::m8_plan;
mod sequential_checkpoint;

use crate::access::Another;
use crate::access::RunSessions;
use detect::detect_and_generate_chunks;
pub(in crate::pipeline) use exec::run_chunked_parallel;
pub(crate) use exec::run_chunked_sequential;
pub(crate) use math::chunk_plan_fingerprint;
pub use math::generate_chunks;
pub(in crate::pipeline) use parallel_checkpoint::run_chunked_parallel_checkpoint;
pub(crate) use resume_m8::Listed;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use resume_m8::M8Stats;
pub(crate) use resume_m8::apply_m8_resume_decisions;
use resume_m8::prune_superseded_attempts;
pub(crate) use resume_m8::rehydrate_manifest_parts_probed;
pub(crate) use sequential_checkpoint::run_chunked_sequential_checkpoint;

/// Fire the `chunk_write` transient test hook once before a chunk's parts are written.
pub(super) fn arm_chunk_write_fault() -> Result<()> {
    crate::test_hook::maybe_transient_once("chunk_write")
}

/// Determines how chunk ranges are obtained at execution time.
#[derive(Clone)]
pub(crate) enum ChunkSource {
    /// Query the source for min/max and compute boundaries at execution time.
    Detect,
    /// Replay pre-computed boundaries from a `PlanArtifact`.
    Precomputed(Vec<(i64, i64)>),
}

use crate::error::Result;
use crate::pipeline::RunSummary;
use crate::pipeline::schema_drift;
use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};
use crate::state::StateStore;

/// The windows a run of `plan` reads now, or the refusal it meets: a NULL, fractional, undated or sparse chunk key.
pub(crate) fn chunk_windows(
    src: &mut dyn crate::source::Source,
    plan: &ResolvedRunPlan,
    cp: &ChunkedPlan,
) -> Result<Vec<(i64, i64)>> {
    detect_and_generate_chunks(
        src,
        &plan.base_query,
        &cp.column,
        cp.chunk_size,
        cp.chunk_count,
        &plan.export_name,
        cp.by_days,
        plan.sql_engine()?,
    )
}

/// The shared `Detect`-path preamble for all four chunked runners.
pub(super) fn prepare_chunk_plan(
    src: &mut dyn crate::source::Source,
    plan: &ResolvedRunPlan,
    state: Option<&StateStore>,
    summary: &mut RunSummary,
) -> Result<Vec<(i64, i64)>> {
    let ranges = chunk_windows(src, plan, chunked_plan(plan)?)?;
    if let Some(st) = state {
        schema_drift::check_from_type_mappings(src, st, plan, summary)?;
    }
    Ok(ranges)
}

/// Run the pre-chunk drift gate WITHOUT computing ranges.
pub(super) fn check_drift_only(
    src: &mut dyn crate::source::Source,
    plan: &ResolvedRunPlan,
    state: Option<&StateStore>,
    summary: &mut RunSummary,
) -> Result<()> {
    let Some(st) = state else { return Ok(()) };
    schema_drift::check_from_type_mappings(src, st, plan, summary)
}

/// The ranges a resumed run plans again: the source's key span as it is now under `Detect`, none for a sealed plan.
pub(super) fn resumed_chunk_plan(
    src: &mut dyn crate::source::Source,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    chunk_source: &ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    match chunk_source {
        ChunkSource::Detect => prepare_chunk_plan(src, plan, Some(state), summary),
        ChunkSource::Precomputed(_) => {
            check_drift_only(src, plan, Some(state), summary)?;
            Ok(vec![])
        }
    }
}

/// The ranges a parallel run reads, a resumed run's included. The questions behind them have the retries of a chunk, over a new connection.
fn planned_ranges(
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    chunk_source: &ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    if seeded!("range-query-of-a-parallel-run-asked-once", true, false) {
        return ranges_over(meta, plan, state, summary, chunk_source);
    }
    let meta = std::cell::RefCell::new(meta);
    let tally = attempt::RetryTally::default();
    let ranges = attempt::run_with_retries(
        plan,
        "range query",
        &tally,
        |attempt| match attempt {
            0 => Ok(()),
            _ => meta.borrow_mut().reopen().map(|_| ()),
        },
        |()| ranges_over(&mut meta.borrow_mut(), plan, state, summary, chunk_source),
        |()| {},
    );
    tally.fold_into(summary);
    ranges
}

/// Ask once, over the run's metadata connection, for what [`planned_ranges`] returns.
fn ranges_over(
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    chunk_source: &ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    if plan.resume {
        return resumed_chunk_plan(meta.require()?, plan, state, summary, chunk_source);
    }
    match chunk_source {
        ChunkSource::Detect => prepare_chunk_plan(meta.require()?, plan, Some(state), summary),
        ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            if precomputed_ranges_need_the_drift_gate(ranges) {
                check_drift_only(meta.require()?, plan, Some(state), summary)?;
            }
            Ok(ranges.clone())
        }
    }
}

/// What the stored tasks of a resumed run need to cover `ranges`, the source's key span now.
fn replan(
    tasks: &[crate::state::ChunkTaskInfo],
    ranges: &[(i64, i64)],
) -> Result<(bool, Vec<(i64, i64)>)> {
    if !tasks.iter().any(|t| t.file_name.is_some()) {
        return Ok((!ranges.is_empty(), ranges.to_vec()));
    }
    let windows = stored_windows(tasks).map_err(|why| {
        crate::error::coded(
            crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
            format!("stored chunk windows {why}"),
        )
    })?;
    Ok((false, math::ranges_uncovered(ranges, &windows)))
}

/// The stored windows of a chunk run, ordered by their first key.
pub(crate) fn stored_windows(
    tasks: &[crate::state::ChunkTaskInfo],
) -> std::result::Result<Vec<(i64, i64)>, String> {
    let mut windows = Vec::with_capacity(tasks.len());
    for t in tasks {
        let (Ok(start), Ok(end)) = (t.start_key.parse::<i64>(), t.end_key.parse::<i64>()) else {
            return Err(format!(
                "hold a bound that is not an integer (chunk {}: {:?}..{:?})",
                t.chunk_index, t.start_key, t.end_key
            ));
        };
        if end < start {
            return Err(format!(
                "hold a window that ends before it starts (chunk {}: {start}..={end})",
                t.chunk_index
            ));
        }
        windows.push((start, end));
    }
    windows.sort_unstable();
    let shared = windows.windows(2).find_map(|pair| match pair {
        [a, b] if b.0 <= a.1 && seeded!("resume-accepts-overlapping-windows", false, true) => {
            Some((b.0, a.1.min(b.1)))
        }
        _ => None,
    });
    match shared {
        Some((from, to)) => Err(format!("put keys {from}..={to} in two windows")),
        None => Ok(windows),
    }
}

/// Bring the stored plan of the resumed run `run_id` up to `ranges`, the source's key span now.
fn replan_resumed_run(
    state: &StateStore,
    export: &str,
    run_id: &str,
    ranges: &[(i64, i64)],
) -> Result<()> {
    let (replace, planned) = replan(
        &state.chunk_tasks().list_chunk_tasks_for_run(run_id)?,
        ranges,
    )?;
    if seeded!(
        "resumed-chunk-run-keeps-its-stale-plan",
        !planned.is_empty(),
        planned.is_empty()
    ) {
        return Ok(());
    }
    state
        .chunk_tasks()
        .replan_chunk_tasks(run_id, replace, &planned)?;
    if replace {
        log::info!(
            "export '{export}': run '{run_id}' committed no part before it stopped — planned \
             again over the key span the source holds now ({} chunk task(s))",
            planned.len()
        );
    } else {
        log::warn!(
            "export '{export}': the source holds keys no window of run '{run_id}' covers — \
             {} chunk task(s) added for them; the windows that run committed are not read \
             again",
            planned.len()
        );
    }
    Ok(())
}

/// Whether precomputed ranges read rows, so the drift gate must run: no ranges, no read, no connection.
pub(super) fn precomputed_ranges_need_the_drift_gate(ranges: &[(i64, i64)]) -> bool {
    !ranges.is_empty()
}

/// Idle source connections shared by one parallel chunked run, and the engine assembly that opens a fresh one.
pub(super) struct IdleSources<'a> {
    idle: std::sync::Mutex<Vec<Box<dyn crate::source::Source>>>,
    pub(super) sessions: &'a RunSessions,
}

impl<'a> IdleSources<'a> {
    /// No idle connection yet; fresh ones open through `sessions`.
    pub(super) fn new(sessions: &'a RunSessions) -> Self {
        Self {
            idle: std::sync::Mutex::default(),
            sessions,
        }
    }

    /// An idle connection, or a fresh one when none is idle.
    pub(super) fn take(
        &self,
        cfg: &crate::config::SourceConfig,
    ) -> Result<Box<dyn crate::source::Source>> {
        match self.idle() {
            Some(src) => Ok(src),
            None => self.sessions.another(cfg, Another::Worker),
        }
    }

    /// An idle connection, if there is one.
    pub(super) fn idle(&self) -> Option<Box<dyn crate::source::Source>> {
        self.idle.lock().unwrap_or_else(|p| p.into_inner()).pop()
    }

    /// Return a connection after a chunk that SUCCEEDED; a failed chunk's connection is dropped instead.
    pub(super) fn give(&self, src: Box<dyn crate::source::Source>) {
        self.idle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(src);
    }
}

/// Extract the `ChunkedPlan` from a `ResolvedRunPlan`.
pub(super) fn chunked_plan(plan: &ResolvedRunPlan) -> Result<&ChunkedPlan> {
    match &plan.strategy {
        ExtractionStrategy::Chunked(cp) => Ok(cp),
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::Keyset(_)
        | ExtractionStrategy::TimeWindow { .. } => crate::rivet_bail!(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "export '{}': the chunked runner was given a {} plan",
            plan.export_name,
            plan.strategy.mode_label()
        ),
    }
}

/// What a checkpointed run does about a chunk run a DEAD process left in progress.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CrashedChunkRun {
    /// Nothing to recover (or `--resume` already asked for it).
    Nothing,
    /// Resume the crashed plan, as `--resume` would.
    Resume,
    /// `--resume --force` with no chunk run to continue: run as a plain run does.
    ExportAgain,
}

/// Decide the recovery for a crashed chunk run once this process holds the export's run lease.
pub(crate) fn crashed_chunk_run_action(
    explicit_resume: bool,
    crashed_run: bool,
    force: bool,
) -> CrashedChunkRun {
    match (explicit_resume, crashed_run) {
        (false, true) => CrashedChunkRun::Resume,
        (true, false)
            if force && seeded!("forced-resume-refused-as-nothing-to-continue", false, true) =>
        {
            CrashedChunkRun::ExportAgain
        }
        _ => CrashedChunkRun::Nothing,
    }
}

/// The refusal a run gives when a LIVE process holds the export's run lease.
pub(crate) fn live_run_refusal(export: &str, run_id: Option<&str>, resumable: bool) -> String {
    let (kind, then) = match resumable {
        true => ("chunk checkpoint run", "the next run resumes it"),
        false => ("run", "the next run starts over"),
    };
    let run = match run_id {
        Some(id) => format!("{kind} '{id}'"),
        None => format!("a {kind}"),
    };
    format!(
        "export '{export}': {run} still in progress in another live rivet process (it holds \
         the export's run lease); wait for it to finish — if it is stopped instead, {then}"
    )
}

/// The key of an export's run lease on one source.
pub fn run_lease_key(export: &str, source: &str) -> String {
    if seeded!("run-lease-by-name-only", true, false) {
        return format!("chunk-run:{export}");
    }
    format!(
        "chunk-run:{export}@{:016x}",
        xxhash_rust::xxh3::xxh3_64(source.as_bytes())
    )
}

/// `export`'s run lease on `source`, or `None` while a live process holds it.
pub(crate) fn try_run_lease<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
) -> Result<Option<crate::state::LoadLease<'s>>> {
    try_run_lease_saying(state, export, source, crate::state::NOTHING_DONE)
}

/// [`try_run_lease`] whose wait that ran out says `outcome` of what the command did before it.
fn try_run_lease_saying<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
    outcome: &str,
) -> Result<Option<crate::state::LoadLease<'s>>> {
    state
        .leases()
        .take_lease_waiting_saying(&run_lease_key(export, source), outcome, &|| {
            let run = live_run_label(state, export, source).unwrap_or_else(|_| "a run".to_string());
            format!("the run lease of export '{export}' ({run})")
        })
}

/// How a refusal names the live run of `export` on `source`: by its run-status id, whose last field is the pid.
pub(crate) fn live_run_label(state: &StateStore, export: &str, source: &str) -> Result<String> {
    Ok(match state.runs().newest_running_run(export, source)? {
        Some(run_id) => format!("run '{run_id}'"),
        None => "a run".to_string(),
    })
}

/// Take `export`'s run lease on `source` to rewrite its stored progress (`what`).
pub(crate) fn claim_export_progress<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
    what: &str,
) -> Result<crate::state::LoadLease<'s>> {
    claim_export_progress_saying(state, export, source, what, None)
}

/// [`claim_export_progress`] for a command that already changed state.
pub(crate) fn claim_export_progress_saying<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
    what: &str,
    done: Option<&str>,
) -> Result<crate::state::LoadLease<'s>> {
    let outcome = seeded!(
        "state-reset-half-done-says-nothing-was-done",
        crate::state::NOTHING_DONE,
        done.unwrap_or(crate::state::NOTHING_DONE)
    );
    if let Some(lease) = try_run_lease_saying(state, export, source, outcome)? {
        return Ok(lease);
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_RUN_IN_PROGRESS,
        "export '{export}': cannot {what}: {} is in progress in a live rivet process, which \
         holds the export's run lease. Wait for it to finish, or stop that process (its pid \
         ends the run id), then repeat this command.{}",
        live_run_label(state, export, source)?,
        done.map(|d| seeded!(
            "state-reset-half-done-says-nothing-was-done",
            String::new(),
            format!("\n  {d}")
        ))
        .unwrap_or_default()
    )
}

/// Hold the export's run lease for the whole run, whatever its mode.
pub(crate) fn claim_run<'s>(
    state: &'s StateStore,
    plan: &ResolvedRunPlan,
) -> Result<crate::state::LoadLease<'s>> {
    let export = &plan.export_name;
    let source = plan.source.state_key();
    if seeded!(
        "run-lease-held-only-by-checkpointed-runs",
        !plan.strategy.is_resumable(),
        false
    ) {
        let own = format!("{}:{}", run_lease_key(export, &source), std::process::id());
        if let Some(lease) = state.leases().try_load_lease(&own)? {
            return Ok(lease);
        }
    }
    if let Some(lease) = try_run_lease(state, export, &source)? {
        return Ok(lease);
    }
    let refusal = live_run_refusal(
        export,
        state.runs().newest_running_run(export, &source)?.as_deref(),
        plan.strategy.is_resumable(),
    );
    Err(seeded!(
        "live-run-refusal-without-a-code",
        crate::seeded::uncoded(refusal),
        crate::error::coded(crate::error::codes::STATE_RUN_IN_PROGRESS, refusal)
    ))
}

/// Under the run lease, recover a chunk run whose process died.
pub(crate) fn recover_checkpoint_run(
    plan: &ResolvedRunPlan,
    progress: &crate::state::ProgressClaim<'_>,
    force: bool,
) -> Result<Option<ResolvedRunPlan>> {
    let export = &plan.export_name;
    let ExtractionStrategy::Chunked(_) = &plan.strategy else {
        return Ok(None);
    };
    if !plan.strategy.is_resumable() {
        return Ok(None);
    }
    let crashed = progress.chunk_run()?;
    match (
        crashed_chunk_run_action(plan.resume, crashed.is_some(), force),
        crashed,
    ) {
        (CrashedChunkRun::Resume, Some((rid, _))) => {
            log::warn!(
                "export '{export}': chunk checkpoint run '{rid}' was left in progress by a \
                 process that is no longer running — resuming it"
            );
            let mut resumed = plan.clone();
            resumed.resume = true;
            Ok(Some(resumed))
        }
        (CrashedChunkRun::ExportAgain, _) => {
            log::info!(
                "export '{export}': --resume --force and no chunk run in progress: nothing to \
                 continue, running as a plain run"
            );
            let mut fresh = plan.clone();
            fresh.resume = false;
            Ok(Some(fresh))
        }
        _ => Ok(None),
    }
}

/// Render the `--config <path>` argument used in user-facing recovery hints, or a `<CONFIG>` placeholder when the config path is not available (e.g.
pub(super) fn chunk_run_unfinished(
    export: &str,
    rid: &str,
    config_path: &str,
    raced: bool,
) -> anyhow::Error {
    let raced = if raced {
        " (a concurrent run won the race)"
    } else {
        ""
    };
    let hint = config_hint(config_path);
    crate::error::coded(
        crate::error::codes::STATE_CHUNK_RUN_UNFINISHED,
        format!(
            "export '{export}': chunk checkpoint run '{rid}' still in progress{raced}; use `rivet run {hint} --export {export} --resume` or `rivet state reset-chunks {hint} --export {export}`"
        ),
    )
}

pub(super) fn config_hint(config_path: &str) -> String {
    if config_path.is_empty() {
        "--config <CONFIG>".to_string()
    } else {
        format!("--config {}", config_path)
    }
}

/// `RIVET_RUN_UNITS_FAILED` over every failed unit's `chunk N.
pub(super) fn chunk_failures(export: &str, runner: &str, lines: &[String]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::RUN_UNITS_FAILED,
        format!("export '{export}': {runner} errors:\n{}", lines.join("\n")),
    )
}

/// Unit failures by label, as a runner collects them.
type UnitFailures = Vec<(String, anyhow::Error)>;

/// Settle chunk run `run_id`: its pending count, its tasks, and `failures` without those a re-claim in the run made good.
pub(super) fn settle_after_reclaims(
    state: &StateStore,
    run_id: &str,
    planned: usize,
    failures: UnitFailures,
) -> Result<(i64, Vec<crate::state::ChunkTaskInfo>, UnitFailures)> {
    let (pending, tasks) = state.chunk_runs().settle_chunk_run(run_id, planned)?;
    let failures = without_completed_chunks(failures, &tasks);
    Ok((pending, tasks, failures))
}

/// `failures` without those of a chunk the settled `tasks` show completed: a failed attempt a re-claim in the same run made good.
pub(super) fn without_completed_chunks(
    failures: Vec<(String, anyhow::Error)>,
    tasks: &[crate::state::ChunkTaskInfo],
) -> Vec<(String, anyhow::Error)> {
    let completed: std::collections::HashSet<String> = tasks
        .iter()
        .filter(|t| t.status == "completed")
        .map(|t| format!("chunk {}", t.chunk_index))
        .collect();
    failures
        .into_iter()
        .filter(|(label, _)| {
            !seeded!(
                "reclaimed-chunk-failure-fails-the-run",
                false,
                completed.contains(label)
            )
        })
        .collect()
}

/// The end of a checkpointed run once no chunk is claimable.
pub(super) fn incomplete_run_check(
    export: &str,
    runner: &str,
    pending: i64,
    tasks: &[crate::state::ChunkTaskInfo],
    config_hint: &str,
    met: Result<()>,
) -> Result<()> {
    if pending == 0 {
        return met;
    }
    let stored: Vec<String> = tasks
        .iter()
        .filter(|t| t.status == "failed")
        .map(|t| {
            format!(
                "chunk {}: {}",
                t.chunk_index,
                t.last_error.as_deref().unwrap_or("(no error recorded)")
            )
        })
        .collect();
    let err = seeded!(
        "checkpointed-chunk-loses-its-class",
        {
            drop(met);
            chunk_failures(export, runner, &stored)
        },
        met.err()
            .unwrap_or_else(|| chunk_failures(export, runner, &stored))
    );
    Err(err.context(format!(
        "{pending} chunk task(s) of export '{export}' not completed; fix the cause, then \
         `rivet run {config_hint} --export {export} --resume`, or inspect \
         `rivet state chunks {config_hint} --export {export}`"
    )))
}

/// The fingerprint of the chunk plan `plan` runs under.
pub(crate) fn chunk_plan_hash(plan: &ResolvedRunPlan, cp: &ChunkedPlan) -> String {
    chunk_plan_fingerprint(
        &plan.base_query,
        &cp.column,
        cp.chunk_size,
        cp.chunk_count,
        cp.by_days,
    )
}

/// Refuse to `action` stored chunk run `run_id` planned under `stored_hash` when `plan` is not that plan or writes other bytes than that run did.
pub(crate) fn refuse_changed_chunk_plan(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
    cp: &ChunkedPlan,
    stored_hash: &str,
    action: &str,
    config_path: &str,
) -> Result<()> {
    if stored_hash != chunk_plan_hash(plan, cp) {
        crate::rivet_bail!(
            crate::error::codes::STATE_CHUNK_PLAN_CHANGED,
            "export '{}': chunk plan fingerprint mismatch (query, chunk_column, chunk_size, chunk_count or chunk_by_days changed); cannot {action} it. \
             To finish it: restore the query and the chunk settings the interrupted run had and run once to finish it. \
             To abandon it: `rivet state reset-chunks -c {config_path} -e {}` abandons it and the next run starts over",
            plan.export_name,
            plan.export_name
        );
    }
    state
        .progress()
        .refuse_changed_run_shape(&plan.progress_key(), run_id)
}

/// Refuse to resume the interrupted chunk run `(id, plan hash)` when `plan` is not the plan it ran or its stored windows are not ones rivet writes.
pub(super) fn refuse_unresumable_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    cp: &ChunkedPlan,
    (rid, stored_hash): (&str, &str),
    config_path: &str,
) -> Result<()> {
    refuse_changed_chunk_plan(state, plan, rid, cp, stored_hash, "resume", config_path)?;
    let Err(why) = stored_windows(&state.chunk_tasks().list_chunk_tasks_for_run(rid)?) else {
        return Ok(());
    };
    crate::rivet_bail!(
        crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
        "export '{}': the chunk windows stored for interrupted run '{rid}' {why}. \
         rivet never writes such windows, so the checkpoint was changed outside \
         rivet, and resuming it would read keys twice or not at all. `rivet state \
         reset-chunks -c {config_path} -e {}` abandons the run; the next run plans the \
         export again and reads every key",
        plan.export_name,
        plan.export_name
    )
}

pub(super) fn ensure_chunk_checkpoint_plan(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    cp: &ChunkedPlan,
    summary: &mut RunSummary,
    chunks: &[(i64, i64)],
    config_path: &str,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<String> {
    let plan_hash = chunk_plan_hash(plan, cp);
    let max_att = cp.max_attempts;

    let is_leg = crate::manifest::snapshot_family(&plan.export_name) != plan.export_name;
    let crashed = progress.chunk_run()?;
    let resume = plan.resume || (is_leg && crashed.is_some());

    if resume {
        match crashed {
            Some((rid, stored_hash)) => {
                refuse_unresumable_run(state, plan, cp, (&rid, &stored_hash), config_path)?;
                replan_resumed_run(state, &plan.export_name, &rid, chunks)?;
                summary.run_id.clone_from(&rid);
                state.cursors().set_resume_run_id(progress.key(), &rid)?;
                let n = state.chunk_tasks().reset_stale_running_chunk_tasks(&rid)?;
                if n > 0 {
                    log::warn!(
                        "export '{}': reset {} stale 'running' chunk task(s) after resume",
                        plan.export_name,
                        n
                    );
                }
                let f = state
                    .chunk_tasks()
                    .reset_failed_chunk_tasks_for_resume(&rid)?;
                if f > 0 {
                    log::warn!(
                        "export '{}': re-queued {} failed chunk task(s) for retry after resume",
                        plan.export_name,
                        f
                    );
                }
                return Ok(rid);
            }
            None => {
                crate::rivet_bail!(
                    crate::error::codes::CLI_OPTION_UNSUPPORTED,
                    "export '{}': --resume but no in-progress chunk checkpoint — nothing to \
                     continue; run without --resume (a crashed run is resumed by a plain run)",
                    plan.export_name
                );
            }
        }
    }

    if let Some((rid, _)) = crashed {
        return Err(chunk_run_unfinished(
            &plan.export_name,
            &rid,
            config_path,
            false,
        ));
    }

    if let Err(e) = state.chunk_runs().open_chunk_run(
        progress.key(),
        &summary.run_id,
        &plan_hash,
        max_att,
        chunks,
    ) {
        if let Ok(Some((rid, _))) = progress.chunk_run() {
            return Err(chunk_run_unfinished(
                &plan.export_name,
                &rid,
                config_path,
                true,
            ));
        }
        return Err(e);
    }
    log::info!(
        "export '{}': chunk checkpoint: {} tasks saved (run_id={})",
        plan.export_name,
        chunks.len(),
        summary.run_id
    );
    Ok(summary.run_id.clone())
}

/// Epic G: record the highest completed `chunk_index` for this run as the new committed boundary.
pub(crate) fn record_chunked_commit(
    state: &StateStore,
    export_name: &str,
    source: &str,
    run_id: &str,
) {
    let tasks = match state.chunk_tasks().list_chunk_tasks_for_run(run_id) {
        Ok(t) => t,
        Err(e) => {
            log::warn!(
                "export '{}': committed boundary: could not read chunk tasks: {:#}",
                export_name,
                e
            );
            return;
        }
    };
    let highest = tasks
        .iter()
        .filter(|t| t.status == "completed")
        .map(|t| t.chunk_index)
        .max();
    if let Some(idx) = highest
        && let Err(e) =
            state
                .progression()
                .record_committed_chunked(export_name, source, idx, run_id)
    {
        log::warn!(
            "export '{}': committed boundary update failed: {:#}",
            export_name,
            e
        );
    }
}

#[cfg(test)]
mod tests {
    //! Unit coverage for the checkpoint state machine in this module.

    #[test]
    fn only_precomputed_ranges_that_read_rows_need_the_drift_gate() {
        assert!(!chunked::precomputed_ranges_need_the_drift_gate(&[]));
        assert!(chunked::precomputed_ranges_need_the_drift_gate(&[(1, 10)]));
    }

    /// A connection lost at the range question of a parallel run costs a retry over a new one.
    #[test]
    fn a_range_question_cut_once_is_asked_again() {
        let reset = || crate::test_stub::socket_failed(std::io::ErrorKind::ConnectionReset, "cut");
        let src = crate::source::catalog::scripted::ScriptedSource::default()
            .scalar_with(move |_| Err(reset()));
        let mut plan = make_plan("orders");
        plan.tuning.max_retries = 1;
        let mut summary = make_summary(&plan, "r1");
        let state = StateStore::open_in_memory().unwrap();
        let mut meta = crate::pipeline::job::meta_conn::MetaConn::holding(&plan.source, src);
        let ranges =
            chunked::planned_ranges(&mut meta, &plan, &state, &mut summary, &ChunkSource::Detect);
        assert!(
            ranges.is_err(),
            "the test engine opens no second connection"
        );
        assert_eq!(summary.retries, 1);
    }

    /// The armed fault is raised for one chunk write and then never again.
    #[test]
    fn an_armed_chunk_write_fault_is_raised_once() {
        crate::host_env::set("RIVET_TEST_TRANSIENT_ONCE", "chunk_write");
        let raised = (0..3)
            .filter(|_| chunked::arm_chunk_write_fault().is_err())
            .count();
        crate::host_env::remove("RIVET_TEST_TRANSIENT_ONCE");
        assert_eq!(raised, 1);
    }

    #[test]
    fn a_dead_owners_plan_resumes_unless_resume_was_asked_or_nothing_crashed() {
        use crate::pipeline::chunked::{CrashedChunkRun::*, crashed_chunk_run_action};
        for force in [false, true] {
            assert_eq!(crashed_chunk_run_action(false, true, force), Resume);
            assert_eq!(crashed_chunk_run_action(true, true, force), Nothing);
            assert_eq!(crashed_chunk_run_action(false, false, force), Nothing);
        }
        assert_eq!(crashed_chunk_run_action(true, false, false), Nothing);
        assert_eq!(crashed_chunk_run_action(true, false, true), ExportAgain);
    }

    /// `--resume --force` with no chunk run in progress runs as a plain run.
    #[test]
    fn a_forced_resume_with_nothing_to_continue_exports_again() {
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = make_plan("orders");
        plan.resume = true;
        let claim = |force| {
            recover_checkpoint_run(
                &plan,
                &state.progress().claim(plan.progress_key()).unwrap(),
                force,
            )
            .unwrap()
        };
        assert!(claim(false).is_none());
        let fresh = claim(true).expect("the forced resume becomes a fresh run");
        assert!(!fresh.resume);
    }

    #[test]
    fn a_live_owner_is_refused_without_a_remedy_that_touches_it() {
        assert_eq!(
            chunked::live_run_refusal("t", Some("r1"), true),
            "export 't': chunk checkpoint run 'r1' still in progress in another live rivet \
             process (it holds the export's run lease); wait for it to finish — if it is \
             stopped instead, the next run resumes it"
        );
        assert_eq!(
            chunked::live_run_refusal("t", None, false),
            "export 't': a run still in progress in another live rivet process (it holds the \
             export's run lease); wait for it to finish — if it is stopped instead, the next \
             run starts over"
        );
    }

    /// Every run takes its export's lease, whatever its mode.
    #[test]
    fn a_run_of_any_mode_holds_its_exports_lease_until_it_ends() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("state.db");
        let (first, second) = (
            StateStore::open_at_path(&db).unwrap(),
            StateStore::open_at_path(&db).unwrap(),
        );
        let checkpointed = make_plan("orders");
        let mut full = make_plan("orders");
        full.strategy = ExtractionStrategy::Snapshot;
        assert!(checkpointed.strategy.is_resumable() && !full.strategy.is_resumable());
        for (live, late) in [
            (&full, &full),
            (&full, &checkpointed),
            (&checkpointed, &full),
        ] {
            let held = claim_run(&first, live).expect("the first run takes the lease");
            let err = claim_run(&second, late).err().expect("refused beside it");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_RUN_IN_PROGRESS")
            );
            assert!(
                err.to_string()
                    .contains("still in progress in another live rivet process"),
                "{err:#}"
            );
            let other = make_plan("customers");
            drop(claim_run(&second, &other).expect("another export is free"));
            drop(held);
            drop(claim_run(&second, late).expect("free once the first run ended"));
        }
    }

    use crate::pipeline::RunSummary;
    use crate::pipeline::chunked::math::chunk_plan_fingerprint;
    use crate::pipeline::chunked::{
        ChunkSource, IdleSources, chunk_run_unfinished, chunked_plan, claim_export_progress,
        claim_run, config_hint, ensure_chunk_checkpoint_plan, record_chunked_commit,
        recover_checkpoint_run, replan, resumed_chunk_plan, stored_windows,
    };
    use crate::state::StateStore;

    use crate::pipeline::chunked;
    use crate::plan::test_support::test_plan;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};

    fn make_plan(export_name: &str) -> ResolvedRunPlan {
        ResolvedRunPlan {
            export_name: export_name.into(),
            base_query: crate::sql::Statement::in_test("SELECT id FROM orders"),
            strategy: ExtractionStrategy::Chunked(ChunkedPlan {
                column: "id".into(),
                chunk_size: 100,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: true,
                max_attempts: 3,
            }),
            ..test_plan()
        }
    }

    fn make_summary(plan: &ResolvedRunPlan, run_id: &str) -> RunSummary {
        let mut s = RunSummary::stub_for_testing(run_id, plan.export_name.clone());
        s.batch_size = 10_000;
        s.mode = "chunked".into();
        s.compression = "none".into();
        s
    }

    #[test]
    fn config_hint_uses_explicit_path_when_set() {
        assert_eq!(config_hint("rivet.yaml"), "--config rivet.yaml");
    }

    #[test]
    fn config_hint_uses_placeholder_when_empty() {
        assert_eq!(config_hint(""), "--config <CONFIG>");
    }

    /// Fresh run (no resume, no prior checkpoint).
    #[test]
    fn ensure_chunk_checkpoint_fresh_run_creates_state() {
        let state = StateStore::open_in_memory().unwrap();
        let plan = make_plan("orders");
        let cp = match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => cp.clone(),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => unreachable!(),
        };
        let mut summary = make_summary(&plan, "run-fresh");
        let chunks = vec![(1, 100), (101, 200), (201, 300)];

        let rid = ensure_chunk_checkpoint_plan(
            &state,
            &plan,
            &cp,
            &mut summary,
            &chunks,
            "rivet.yaml",
            &state.progress().claim(plan.progress_key()).unwrap(),
        )
        .expect("fresh run must succeed");
        assert_eq!(rid, "run-fresh");

        let total = state.chunk_tasks().count_chunk_tasks_total(&rid).unwrap();
        assert_eq!(total, 3, "all 3 chunk tasks must be persisted");
    }

    /// `--resume` with no in-progress run → actionable error.
    #[test]
    fn ensure_chunk_checkpoint_resume_without_prior_run_bails() {
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = make_plan("orders");
        plan.resume = true;
        let cp = match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => cp.clone(),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => unreachable!(),
        };
        let mut summary = make_summary(&plan, "run-x");

        let err = ensure_chunk_checkpoint_plan(
            &state,
            &plan,
            &cp,
            &mut summary,
            &[],
            "rivet.yaml",
            &state.progress().claim(plan.progress_key()).unwrap(),
        )
        .expect_err("resume without prior run must error");
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("--resume but no in-progress chunk checkpoint"),
            "got: {msg}"
        );
        assert!(
            msg.contains("run without --resume") && !msg.contains("reset-chunks"),
            "a reset cannot create a checkpoint to resume: {msg}"
        );
    }

    /// `--resume` with a prior run that has a *different* plan fingerprint (e.g.
    #[test]
    fn ensure_chunk_checkpoint_resume_with_hash_mismatch_bails() {
        let state = StateStore::open_in_memory().unwrap();
        let plan = make_plan("orders");
        state
            .chunk_runs()
            .create_chunk_run("run-old", "orders", "DIFFERENT_HASH", 3)
            .unwrap();

        let mut plan_resume = plan.clone();
        plan_resume.resume = true;
        let cp = match &plan_resume.strategy {
            ExtractionStrategy::Chunked(cp) => cp.clone(),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => unreachable!(),
        };
        let mut summary = make_summary(&plan_resume, "run-new");

        let err = ensure_chunk_checkpoint_plan(
            &state,
            &plan_resume,
            &cp,
            &mut summary,
            &[],
            "rivet.yaml",
            &state.progress().claim(plan_resume.progress_key()).unwrap(),
        )
        .expect_err("hash mismatch must error");
        let msg = format!("{:#}", err);
        assert!(msg.contains("fingerprint mismatch"), "got: {msg}");
        assert!(msg.contains("cannot resume"), "got: {msg}");
    }

    /// `--resume` with a prior run whose fingerprint matches: must adopt the existing run_id, *not* create a new one.
    #[test]
    fn ensure_chunk_checkpoint_resume_matching_hash_adopts_old_run_id() {
        let state = StateStore::open_in_memory().unwrap();
        let plan = make_plan("orders");
        let cp = match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => cp.clone(),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => unreachable!(),
        };
        let expected_hash = chunk_plan_fingerprint(
            &plan.base_query,
            &cp.column,
            cp.chunk_size,
            cp.chunk_count,
            cp.by_days,
        );
        state
            .chunk_runs()
            .create_chunk_run("run-prior", "orders", &expected_hash, 3)
            .unwrap();

        let mut plan_resume = plan.clone();
        plan_resume.resume = true;
        let mut summary = make_summary(&plan_resume, "run-this-attempt");

        let rid = ensure_chunk_checkpoint_plan(
            &state,
            &plan_resume,
            &cp,
            &mut summary,
            &[],
            "rivet.yaml",
            &state.progress().claim(plan_resume.progress_key()).unwrap(),
        )
        .expect("matching resume must succeed");
        assert_eq!(
            rid, "run-prior",
            "must adopt the prior run_id, not create new"
        );
        assert_eq!(
            summary.run_id, "run-prior",
            "summary.run_id must also be rewritten so downstream writes target the existing run"
        );
    }

    /// A stored task over `lo..=hi`; `file` is the part that completed it.
    fn stored_task(
        index: i64,
        lo: &str,
        hi: &str,
        file: Option<&str>,
    ) -> crate::state::ChunkTaskInfo {
        crate::state::ChunkTaskInfo {
            chunk_index: index,
            start_key: lo.into(),
            end_key: hi.into(),
            status: if file.is_some() {
                "completed"
            } else {
                "pending"
            }
            .into(),
            attempts: 0,
            last_error: None,
            rows_written: None,
            file_name: file.map(Into::into),
        }
    }

    #[test]
    fn a_resumed_plan_gains_the_keys_outside_its_span_and_is_planned_again_while_it_holds_no_part()
    {
        let now = [(1, 10), (11, 20), (21, 23)];
        let empty_table = [stored_task(0, "0", "0", None)];
        assert_eq!(replan(&empty_table, &now).unwrap(), (true, now.to_vec()));
        assert_eq!(replan(&[], &now).unwrap(), (true, now.to_vec()));
        assert_eq!(
            replan(&empty_table, &[]).unwrap(),
            (false, vec![]),
            "a sealed plan"
        );
        let committed = [
            stored_task(0, "5", "10", Some("p0")),
            stored_task(1, "11", "20", None),
        ];
        assert_eq!(
            replan(&committed, &now).unwrap(),
            (false, vec![(1, 4), (21, 23)])
        );
        assert_eq!(replan(&committed, &[(5, 20)]).unwrap(), (false, vec![]));
        assert_eq!(replan(&committed, &[]).unwrap(), (false, vec![]));
        let said = replan(&[stored_task(0, "a", "9", Some("p0"))], &now).unwrap_err();
        assert!(
            said.to_string()
                .contains("hold a bound that is not an integer (chunk 0: \"a\"..\"9\")"),
            "{said}"
        );
    }

    /// Keys a stored window was cut away from are planned again, whether the hole is between two windows or the source moved away from the stored span.
    #[test]
    fn a_window_of_one_key_is_stored_and_an_inverted_one_is_refused() {
        let one = [
            stored_task(0, "5", "5", Some("p0")),
            stored_task(1, "6", "9", None),
        ];
        assert_eq!(stored_windows(&one).unwrap(), vec![(5, 5), (6, 9)]);
        assert!(stored_windows(&[stored_task(0, "6", "5", None)]).is_err());
    }

    #[test]
    fn a_hole_in_the_stored_windows_is_planned_again_and_shared_keys_are_refused() {
        let now = [(1, 10), (11, 20), (21, 30)];
        let cut_short = [
            stored_task(0, "1", "10", Some("p0")),
            stored_task(1, "11", "13", None),
            stored_task(2, "21", "30", None),
        ];
        assert_eq!(replan(&cut_short, &now).unwrap(), (false, vec![(14, 20)]));
        let moved_away = [stored_task(0, "1", "10", Some("p0"))];
        assert_eq!(
            replan(&moved_away, &[(200, 250)]).unwrap(),
            (false, vec![(200, 250)]),
            "a gap between the stored span and the keys the source holds now is not damage"
        );
        assert_eq!(
            stored_windows(&cut_short),
            Ok(vec![(1, 10), (11, 13), (21, 30)])
        );
        for (tasks, why) in [
            (
                vec![
                    stored_task(0, "1", "10", Some("p0")),
                    stored_task(1, "8", "20", None),
                ],
                "put keys 8..=10 in two windows",
            ),
            (
                vec![
                    stored_task(0, "1", "30", Some("p0")),
                    stored_task(1, "11", "20", None),
                ],
                "put keys 11..=20 in two windows",
            ),
            (
                vec![stored_task(0, "9", "3", Some("p0"))],
                "hold a window that ends before it starts (chunk 0: 9..=3)",
            ),
        ] {
            assert_eq!(stored_windows(&tasks), Err(why.to_string()));
            assert!(replan(&tasks, &now).unwrap_err().to_string().contains(why));
        }
    }

    /// A source whose key spans 1..=230, with no NULL key and no column to drift.
    fn keys_to_230() -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().scalar_with(|sql| {
            let sql = sql.to_lowercase();
            let bound = [("min(", "1"), ("max(", "230")];
            let asked = bound.iter().find(|(f, _)| sql.contains(f));
            Ok(asked
                .filter(|_| !sql.contains("is null"))
                .map(|(_, v)| v.to_string()))
        })
    }

    #[test]
    fn a_resume_detects_the_key_span_again_and_a_sealed_plan_plans_nothing() {
        let state = StateStore::open_in_memory().unwrap();
        let plan = make_plan("orders");
        let mut summary = make_summary(&plan, "run-1");
        let mut planned = |source: &ChunkSource| {
            resumed_chunk_plan(&mut keys_to_230(), &plan, &state, &mut summary, source).unwrap()
        };
        assert_eq!(
            planned(&ChunkSource::Detect),
            vec![(1, 100), (101, 200), (201, 230)]
        );
        assert_eq!(planned(&ChunkSource::Precomputed(vec![(1, 100)])), vec![]);
    }

    /// A resume hands the keys the source holds past the stored plan to new tasks, and a sealed plan keeps its tasks.
    #[test]
    fn a_resume_extends_the_stored_plan_to_the_ranges_detected_now() {
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = make_plan("orders");
        let cp = chunked_plan(&plan).unwrap().clone();
        let mut summary = make_summary(&plan, "run-1");
        let claim = state.progress().claim(plan.progress_key()).unwrap();
        let mut ensure = |plan: &ResolvedRunPlan, chunks: &[(i64, i64)]| {
            ensure_chunk_checkpoint_plan(&state, plan, &cp, &mut summary, chunks, "c.yaml", &claim)
                .unwrap()
        };
        let rid = ensure(&plan, &[(1, 10), (11, 20)]);
        state
            .chunk_tasks()
            .complete_chunk_task(&rid, 0, 10, Some("p0.parquet"))
            .unwrap();
        plan.resume = true;
        let spans = |state: &StateStore| -> Vec<(String, String, String)> {
            let tasks = state.chunk_tasks().list_chunk_tasks_for_run(&rid).unwrap();
            tasks
                .into_iter()
                .map(|t| (t.start_key, t.end_key, t.status))
                .collect()
        };
        let task =
            |lo: &str, hi: &str, status: &str| (lo.to_string(), hi.to_string(), status.to_string());
        let stored = [task("1", "10", "completed"), task("11", "20", "pending")];
        assert_eq!(ensure(&plan, &[]), rid);
        assert_eq!(spans(&state), stored, "a sealed plan");
        assert_eq!(ensure(&plan, &[(1, 10), (11, 20), (21, 23)]), rid);
        let grown = [
            stored[0].clone(),
            stored[1].clone(),
            task("21", "23", "pending"),
        ];
        assert_eq!(spans(&state), grown);
        assert_eq!(ensure(&plan, &[(1, 10), (11, 20), (21, 23)]), rid);
        assert_eq!(spans(&state), grown, "the same span adds nothing");
    }

    /// Existing in-progress run *without* `--resume` → bail with a message that tells the operator exactly which recovery command to run.
    #[test]
    fn ensure_chunk_checkpoint_existing_run_without_resume_bails() {
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .create_chunk_run("run-stuck", "orders", "ANY_HASH", 3)
            .unwrap();

        let plan = make_plan("orders");
        let cp = match &plan.strategy {
            ExtractionStrategy::Chunked(cp) => cp.clone(),
            ExtractionStrategy::Snapshot
            | ExtractionStrategy::Incremental(_)
            | ExtractionStrategy::Keyset(_)
            | ExtractionStrategy::TimeWindow { .. } => unreachable!(),
        };
        let mut summary = make_summary(&plan, "run-new");

        let err = ensure_chunk_checkpoint_plan(
            &state,
            &plan,
            &cp,
            &mut summary,
            &[],
            "rivet.yaml",
            &state.progress().claim(plan.progress_key()).unwrap(),
        )
        .expect_err("existing run without resume must error");
        let msg = format!("{:#}", err);
        assert!(msg.contains("still in progress"), "got: {msg}");
        assert!(msg.contains("--resume"), "must hint at --resume");
        assert!(msg.contains("reset-chunks"), "must hint at reset-chunks");
    }

    /// A resume says how many chunk tasks it put back in the queue, and says nothing when it put back none.
    #[test]
    fn a_resume_reports_the_chunk_tasks_it_requeued_and_is_silent_when_it_requeued_none() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        const RANGES: [(i64, i64); 4] = [(1, 10), (11, 20), (21, 30), (31, 40)];
        let resumed = |export: &str, crashed_mid_chunk: bool| {
            let state = StateStore::open_in_memory().unwrap();
            let mut plan = make_plan(export);
            let cp = chunked_plan(&plan).unwrap().clone();
            let mut summary = make_summary(&plan, "run-1");
            let claim = state.progress().claim(plan.progress_key()).unwrap();
            let mut ensure = |plan: &ResolvedRunPlan| {
                ensure_chunk_checkpoint_plan(
                    &state,
                    plan,
                    &cp,
                    &mut summary,
                    &RANGES,
                    "c.yaml",
                    &claim,
                )
                .unwrap()
            };
            let rid = ensure(&plan);
            let claim_next = || {
                state
                    .chunk_tasks()
                    .claim_next_chunk_task(&rid)
                    .unwrap()
                    .unwrap()
                    .0
            };
            state
                .chunk_tasks()
                .complete_chunk_task(&rid, claim_next(), 10, Some("p0.parquet"))
                .unwrap();
            if crashed_mid_chunk {
                state
                    .chunk_tasks()
                    .fail_chunk_task(&rid, claim_next(), "boom", false)
                    .unwrap();
                claim_next();
                claim_next();
            }
            plan.resume = true;
            assert_eq!(ensure(&plan), rid);
            let statuses: Vec<String> = state
                .chunk_tasks()
                .list_chunk_tasks_for_run(&rid)
                .unwrap()
                .into_iter()
                .map(|t| t.status)
                .collect();
            assert_eq!(
                statuses,
                ["completed", "pending", "pending", "pending"],
                "{export}"
            );
            let mut said = captured_warnings_mentioning(&format!("export '{export}'"));
            said.retain(|line| line.contains("chunk task(s)"));
            said
        };

        assert_eq!(
            resumed("requeue_none", false),
            Vec::<String>::new(),
            "nothing was requeued, so there is nothing to report"
        );
        assert_eq!(
            resumed("requeue_some", true),
            [
                "export 'requeue_some': reset 2 stale 'running' chunk task(s) after resume",
                "export 'requeue_some': re-queued 1 failed chunk task(s) for retry after resume",
            ]
        );
    }

    /// A plain run that finds a chunk run left in progress (its process gone) runs as its resume.
    #[test]
    fn a_plain_run_over_a_chunk_run_left_in_progress_becomes_its_resume() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        let plan = make_plan("orders");
        let cp = chunked_plan(&plan).unwrap().clone();
        let mut summary = make_summary(&plan, "run-1");
        let progress = state.progress().claim(plan.progress_key()).unwrap();
        ensure_chunk_checkpoint_plan(
            &state,
            &plan,
            &cp,
            &mut summary,
            &[(1, 100), (101, 200)],
            "rivet.yaml",
            &progress,
        )
        .expect("the chunk run is opened");
        assert!(!plan.resume);
        let resumed = recover_checkpoint_run(&plan, &progress, false)
            .unwrap()
            .expect("the plain run takes the crashed run over");
        assert!(resumed.resume);
        assert_eq!(resumed.export_name, plan.export_name);

        let mut already = plan.clone();
        already.resume = true;
        assert!(
            recover_checkpoint_run(&already, &progress, false)
                .unwrap()
                .is_none()
        );
        let mut full = plan.clone();
        full.strategy = ExtractionStrategy::Snapshot;
        assert!(
            recover_checkpoint_run(&full, &progress, false)
                .unwrap()
                .is_none()
        );
    }

    /// A chunk run whose task list failed to land must not be left for a plain run to resume as a zero-chunk success.
    #[test]
    fn a_failed_task_insert_leaves_no_chunk_run_to_resume_as_an_empty_success() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        let plan = make_plan("orders");
        let cp = chunked_plan(&plan).unwrap().clone();
        let mut summary = make_summary(&plan, "run-1");
        state.exec_for_test(
            "CREATE TRIGGER fail_task BEFORE INSERT ON chunk_task \
             BEGIN SELECT RAISE(ABORT, 'injected task insert failure'); END;",
        );
        ensure_chunk_checkpoint_plan(
            &state,
            &plan,
            &cp,
            &mut summary,
            &[(1, 100), (101, 200)],
            "rivet.yaml",
            &state.progress().claim(plan.progress_key()).unwrap(),
        )
        .expect_err("the task insert fails");
        state.exec_for_test("DROP TRIGGER fail_task;");

        let resumed = recover_checkpoint_run(
            &plan,
            &state.progress().claim(plan.progress_key()).unwrap(),
            false,
        )
        .unwrap();
        assert!(
            resumed.is_none(),
            "a plain run must start fresh, not resume a chunk run that has no tasks"
        );
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("orders")
                .unwrap()
                .is_none()
        );
    }

    /// A command that rewrites an export's progress is refused while a checkpointed run of that export holds its lease (naming the run and the way out), another export is unaffected, and the same command is admitted once the run lets go.
    #[test]
    fn a_progress_rewrite_is_refused_while_a_run_holds_the_exports_lease() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("state.db");
        let (run, cmd) = (
            StateStore::open_at_path(&db).unwrap(),
            StateStore::open_at_path(&db).unwrap(),
        );
        let plan = make_plan("orders");
        let lease = claim_run(&run, &plan).expect("a run takes the run lease");
        let source = plan.source.state_key();

        let unnamed = claim_export_progress(&cmd, "orders", &source, "reset its state")
            .err()
            .expect("refused while the run is alive");
        assert!(
            unnamed.to_string().contains(": a run is in progress"),
            "{unnamed:#}"
        );
        run.runs()
            .begin_run(
                "orders_20260101T000000.000_4242",
                "orders",
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        run.runs()
            .record_run_source("orders_20260101T000000.000_4242", &source)
            .unwrap();
        let err = claim_export_progress(&cmd, "orders", &source, "reset its state")
            .err()
            .expect("refused while the run is alive");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_RUN_IN_PROGRESS")
        );
        assert_eq!(
            err.to_string(),
            "export 'orders': cannot reset its state: run 'orders_20260101T000000.000_4242' is \
             in progress in a live rivet process, which holds the export's run lease. Wait for \
             it to finish, or stop that process (its pid ends the run id), then repeat this \
             command."
        );
        assert!(
            claim_export_progress(&cmd, "invoices", &source, "reset its state").is_ok(),
            "the lease is per export"
        );
        assert!(
            claim_export_progress(
                &cmd,
                "orders",
                "postgres://another.host/db",
                "reset its state"
            )
            .is_ok(),
            "the lease is per source"
        );

        drop(lease);
        assert!(
            claim_export_progress(&cmd, "orders", &source, "reset its state").is_ok(),
            "admitted once the run has let go"
        );
    }

    /// Picks the highest `chunk_index` among completed tasks and persists it as the committed boundary.
    #[test]
    fn record_chunked_commit_picks_highest_completed_chunk() {
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .create_chunk_run("run-a", "orders", "h", 3)
            .unwrap();
        state
            .chunk_tasks()
            .insert_chunk_tasks("run-a", &[(1, 10), (11, 20), (21, 30)])
            .unwrap();
        state
            .chunk_tasks()
            .complete_chunk_task("run-a", 0, 10, Some("c0.parquet"))
            .unwrap();
        state
            .chunk_tasks()
            .complete_chunk_task("run-a", 2, 30, Some("c2.parquet"))
            .unwrap();

        record_chunked_commit(&state, "orders", "a", "run-a");

        let p = state.progression().get_progression("orders", "a").unwrap();
        let boundary = p.committed.expect("must have committed boundary");
        assert_eq!(boundary.strategy, "chunked");
        assert_eq!(
            boundary.chunk_index,
            Some(2),
            "committed boundary must be the highest completed chunk index"
        );
    }

    /// No completed tasks at all: function must be a silent no-op (must NOT crash, must NOT write a bogus -1 sentinel).
    #[test]
    fn record_chunked_commit_with_no_completed_tasks_is_noop() {
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .create_chunk_run("run-b", "orders", "h", 3)
            .unwrap();
        state
            .chunk_tasks()
            .insert_chunk_tasks("run-b", &[(1, 10), (11, 20)])
            .unwrap();

        record_chunked_commit(&state, "orders", "a", "run-b");

        let p = state.progression().get_progression("orders", "a").unwrap();
        assert!(
            p.committed.is_none(),
            "no completed tasks → no committed boundary"
        );
    }

    /// A connection given back is the one the next chunk takes, so no new one is dialled.
    #[test]
    fn a_connection_given_back_is_taken_again_without_a_new_dial() {
        let mut cfg = make_plan("orders").source;
        cfg.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
        let idle = IdleSources::new(crate::pipeline::test_sessions());
        assert!(idle.take(&cfg).is_err(), "nothing idle: the take must dial");
        idle.give(Box::new(keys_to_230()));
        let mut reused = idle.take(&cfg).expect("the idle connection, not a dial");
        assert_eq!(
            reused
                .query_scalar(&crate::sql::Statement::in_test(
                    "SELECT max(id) FROM orders"
                ))
                .unwrap(),
            Some("230".to_string())
        );
        assert!(
            idle.take(&cfg).is_err(),
            "a taken connection is no longer idle"
        );
    }

    #[test]
    fn an_unfinished_chunk_run_is_refused_by_code_raced_or_not() {
        let err = chunk_run_unfinished("orders", "r1", "", false);
        crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_RUN_UNFINISHED", 5);
        let plain = format!("{err}");
        assert!(
            plain.contains("--config <CONFIG> --export orders --resume"),
            "{plain}"
        );
        assert!(!plain.contains("won the race"));
        let raced = format!("{}", chunk_run_unfinished("orders", "r1", "c.yaml", true));
        assert!(raced.contains("(a concurrent run won the race)"), "{raced}");
    }
}

#[cfg(test)]
mod incomplete_run_tests {
    use crate::error::{assert_coded, coded, codes};
    use crate::pipeline::chunked;
    use crate::pipeline::chunked::{chunk_failures, incomplete_run_check};
    use crate::state::ChunkTaskInfo;

    const REMEDY: &str = "2 chunk task(s) of export 'orders' not completed; fix the cause, then \
         `rivet run --config c.yaml --export orders --resume`, or inspect \
         `rivet state chunks --config c.yaml --export orders`";

    fn task(idx: i64, status: &str, err: Option<&str>) -> ChunkTaskInfo {
        ChunkTaskInfo {
            chunk_index: idx,
            start_key: String::new(),
            end_key: String::new(),
            status: status.into(),
            attempts: 4,
            last_error: err.map(Into::into),
            rows_written: None,
            file_name: None,
        }
    }

    /// Settling after a re-claim counts the chunk still pending, lists every task, and keeps only the failures no completion made good.
    #[test]
    fn settling_after_a_reclaim_drops_only_the_failure_it_made_good() {
        let s = crate::state::StateStore::open_in_memory().unwrap();
        s.chunk_runs()
            .create_chunk_run("run_1", "orders", "h", 3)
            .unwrap();
        s.chunk_tasks()
            .insert_chunk_tasks("run_1", &[(0, 9), (10, 19)])
            .unwrap();
        s.chunk_tasks().claim_next_chunk_task("run_1").unwrap();
        s.chunk_tasks()
            .fail_chunk_task("run_1", 0, "connection closed", true)
            .unwrap();
        s.chunk_tasks().claim_next_chunk_task("run_1").unwrap();
        s.chunk_tasks()
            .complete_chunk_task("run_1", 0, 10, Some("f.parquet"))
            .unwrap();
        let failures = vec![
            ("chunk 0".to_string(), test_anyhow!("connection closed")),
            ("chunk 1".to_string(), test_anyhow!("never reached")),
        ];
        let (pending, tasks, kept) =
            chunked::settle_after_reclaims(&s, "run_1", 2, failures).unwrap();
        assert_eq!((pending, tasks.len()), (1, 2));
        let kept: Vec<String> = kept.into_iter().map(|(label, _)| label).collect();
        assert_eq!(kept, ["chunk 1"]);
    }

    /// A failure of a chunk the settled tasks show completed is dropped; one of a chunk still failed, and a state failure of a completed chunk, stay.
    #[test]
    fn only_the_failure_of_a_chunk_completed_later_is_dropped() {
        let failures = vec![
            ("chunk 0".to_string(), test_anyhow!("connection closed")),
            ("chunk 0 state".to_string(), test_anyhow!("state down")),
            ("chunk 1".to_string(), test_anyhow!("still failed")),
            ("chunk 10".to_string(), test_anyhow!("never claimed again")),
        ];
        let tasks = [
            task(0, "completed", None),
            task(1, "failed", Some("still failed")),
            task(10, "failed", None),
        ];
        let kept: Vec<String> = chunked::without_completed_chunks(failures, &tasks)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert_eq!(kept, ["chunk 0 state", "chunk 1", "chunk 10"]);
    }

    /// What the sequential runner hands in: its chunk failures raised through the FanIn seam.
    fn met(failures: Vec<(&str, anyhow::Error)>) -> crate::error::Result<()> {
        Err(crate::pipeline::fan_in::unit_failures(
            failures
                .into_iter()
                .map(|(l, e)| (l.to_string(), e))
                .collect(),
            |lines| chunk_failures("orders", "chunk checkpoint", lines),
        ))
    }

    /// A refusal met by one chunk beside an untyped failure in another.
    #[test]
    fn a_coded_chunk_failure_decides_the_runs_exit_under_the_resume_remedy() {
        let err = incomplete_run_check(
            "orders",
            "chunk checkpoint",
            2,
            &[],
            "--config c.yaml",
            met(vec![
                ("chunk 1", test_anyhow!("connection refused")),
                (
                    "chunk 3",
                    coded(
                        codes::SOURCE_VALUE_UNREPRESENTABLE,
                        "pg: timestamp infinity has no reading",
                    ),
                ),
            ]),
        )
        .unwrap_err();
        assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{REMEDY}: export 'orders': chunk checkpoint errors:\n\
                 chunk 1: connection refused\n\
                 chunk 3: pg: timestamp infinity has no reading"
            )
        );
    }

    /// Chunk failures that carry no code end as the incomplete run always did.
    #[test]
    fn untyped_chunk_failures_end_as_an_incomplete_run() {
        let err = incomplete_run_check(
            "orders",
            "chunk checkpoint",
            2,
            &[],
            "--config c.yaml",
            met(vec![
                ("chunk 1", test_anyhow!("boom")),
                ("chunk 3", test_anyhow!("bang")),
            ]),
        )
        .unwrap_err();
        assert_coded(&err, "RIVET_RUN_UNITS_FAILED", 1);
        assert!(format!("{err:#}").starts_with(REMEDY), "{err:#}");
    }

    /// A run that met no failure of its own but left chunks not completed names each stored cause.
    #[test]
    fn stored_causes_name_each_failed_chunk_when_this_run_met_none() {
        let tasks = [
            task(0, "completed", None),
            task(3, "failed", Some("permission denied for table orders")),
            task(5, "failed", None),
        ];
        let err = incomplete_run_check(
            "orders",
            "parallel checkpoint worker",
            2,
            &tasks,
            "--config c.yaml",
            Ok(()),
        )
        .unwrap_err();
        assert_coded(&err, "RIVET_RUN_UNITS_FAILED", 1);
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{REMEDY}: export 'orders': parallel checkpoint worker errors:\n\
                 chunk 3: permission denied for table orders\n\
                 chunk 5: (no error recorded)"
            )
        );
    }

    /// Every chunk completed: the run ends as its drain did, remedy-free.
    #[test]
    fn a_complete_run_ends_as_its_drain_did() {
        assert!(
            incomplete_run_check("orders", "chunk checkpoint", 0, &[], "-c c.yaml", Ok(())).is_ok()
        );
        let err = incomplete_run_check(
            "orders",
            "parallel checkpoint worker",
            0,
            &[],
            "-c c.yaml",
            Err(test_anyhow!("state open: database is locked")),
        )
        .unwrap_err();
        assert_eq!(format!("{err:#}"), "state open: database is locked");
    }
}
