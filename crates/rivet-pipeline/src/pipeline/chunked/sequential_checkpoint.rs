//! Single-threaded chunk-checkpoint runner.

use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::chunked;
use crate::pipeline::chunked::attempt;
use crate::pipeline::chunked::{
    ChunkSource, chunked_plan, config_hint, ensure_chunk_checkpoint_plan,
};
use crate::pipeline::run_store;
use crate::pipeline::single::Reader;
use crate::pipeline::unit_driver::{ChunkDest, ChunkSpec, Fingerprint, commit_debris, drive_chunk};
use crate::pipeline::{RunSummary, progress::ChunkProgress};
use crate::plan::ResolvedRunPlan;
use crate::state::StateStore;

/// The label of this runner's failures.
const RUNNER: &str = "chunk checkpoint";

/// The chunks this run reads: a resumed run's own, the plan's, or those detected now.
fn chunks_of(
    src: &mut dyn crate::source::Source,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    if plan.resume {
        chunked::resumed_chunk_plan(src, plan, state, summary, &chunk_source)
    } else {
        match chunk_source {
            ChunkSource::Detect => chunked::prepare_chunk_plan(src, plan, Some(state), summary),
            ChunkSource::Precomputed(ranges) => {
                summary.chunks_precomputed = true;
                chunked::check_drift_only(src, plan, Some(state), summary)?;
                Ok(ranges)
            }
        }
    }
}

/// A bound of a claimed chunk, stored under `key`.
fn bound(chunk_index: i64, key: &str, stored: &str) -> Result<i64> {
    stored.parse().map_err(|_not_a_number| {
        crate::error::coded(
            crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
            format!("chunk {chunk_index}: invalid {key} {stored:?}"),
        )
    })
}

/// Record a chunk that failed with `e` and commit the parts it left; what is left of the failure after that.
fn give_up(
    state: &StateStore,
    run_id: &str,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_index: i64,
    debris: Vec<crate::pipeline::commit::PartRecord>,
    e: anyhow::Error,
) -> Result<Result<()>> {
    let msg = crate::redact::redact_error(&e);
    let retryable = crate::pipeline::retry::is_transient(&e);
    log::error!(
        "export '{}': chunk {} failed: {}",
        plan.export_name,
        chunk_index,
        msg
    );
    summary.journal.record(RunEvent::ChunkFailed {
        chunk_index,
        error: msg.clone(),
        attempt: 1,
    });
    let failed = commit_debris(plan, summary, Some(state), chunk_index, debris, e);
    state
        .chunk_tasks()
        .fail_chunk_task(run_id, chunk_index, &msg, retryable)?;
    Ok(failed)
}

/// What the chunks of one sequential read share.
struct SequentialReads {
    idle: chunked::IdleSources,
    tally: attempt::RetryTally,
    pb: crate::pipeline::progress::ChunkProgressHandle,
    streamed_rows: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl SequentialReads {
    /// Read one chunk with its retries; what a failed attempt left goes to `debris`.
    fn read(
        &self,
        plan: &ResolvedRunPlan,
        cp: &crate::plan::ChunkedPlan,
        spec: ChunkSpec,
        summary: &mut RunSummary,
        debris: &mut Vec<crate::pipeline::commit::PartRecord>,
    ) -> Result<crate::pipeline::unit_driver::Landed> {
        crate::test_hook::maybe_error_at_index("chunk_export", spec.index)?;
        let landed = attempt::run_with_retries(
            plan,
            &format!("chunk {}", spec.index),
            &self.tally,
            |a| attempt::open_for_attempt(&self.idle, &plan.source, a),
            |src| {
                drive_chunk(
                    &mut **src,
                    plan,
                    cp,
                    spec,
                    ChunkDest::Fresh,
                    (&self.pb, &self.streamed_rows),
                    Fingerprint::Summary(summary),
                )?
                .settle(debris)
            },
            |src| self.idle.give(src),
        );
        self.tally.fold_into(summary);
        landed
    }
}

/// Every task of a run that has read its last chunk; a failed or a pending one is the error.
fn settled_tasks(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
    planned: usize,
    failures: Vec<(String, anyhow::Error)>,
    config_path: &str,
) -> Result<Vec<crate::state::ChunkTaskInfo>> {
    let (pending, tasks, failures) =
        chunked::settle_after_reclaims(state, run_id, planned, failures)?;
    let met = crate::pipeline::fan_in::unit_result(failures, |lines| {
        chunked::chunk_failures(&plan.export_name, RUNNER, lines)
    });
    chunked::incomplete_run_check(
        &plan.export_name,
        RUNNER,
        pending,
        &tasks,
        &config_hint(config_path),
        met,
    )?;
    Ok(tasks)
}

/// Read the chunks of a checkpointed run one after another and publish what they landed.
pub(crate) fn run_chunked_sequential_checkpoint(
    Reader { assembly, src, .. }: Reader<'_>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    config_path: &str,
    chunk_source: ChunkSource,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let cp = chunked_plan(plan)?;

    drop(crate::pipeline::frame::RunnerFrame::open(plan)?);

    let chunks = chunks_of(&mut **src, state, plan, summary, chunk_source)?;
    let run_id =
        ensure_chunk_checkpoint_plan(state, plan, cp, summary, &chunks, config_path, progress)?;

    if plan.resume {
        let stats =
            chunked::apply_m8_resume_decisions(assembly.warehouses, state, &run_id, plan, summary)?;
        crate::pipeline::finalize::record_where_it_goes_on(state, plan, &run_id)?;
        summary.resumed = stats.adopted_prior_work();
        crate::test_hook::maybe_transient_once("after_resume_adopt")?;
    }

    let planned = state.chunk_tasks().count_chunk_tasks_total(&run_id)?;
    let pb = ChunkProgress::new(&plan.export_name, planned);
    let reads = SequentialReads {
        idle: chunked::IdleSources::new(assembly.engines),
        tally: attempt::RetryTally::default(),
        pb: pb.handle(),
        streamed_rows: std::sync::atomic::AtomicI64::new(0).into(),
    };
    let mut failures: Vec<(String, anyhow::Error)> = Vec::new();
    while let Some((chunk_index, sk, ek)) = state.chunk_tasks().claim_next_chunk_task(&run_id)? {
        let start = bound(chunk_index, "start_key", &sk)?;
        let end = bound(chunk_index, "end_key", &ek)?;

        log::info!(
            "export '{}': checkpoint chunk {} ({}..{})",
            plan.export_name,
            chunk_index,
            start,
            end
        );

        summary.journal.record(RunEvent::ChunkStarted {
            chunk_index,
            start_key: sk.clone(),
            end_key: ek.clone(),
        });

        let mut debris = Vec::new();
        let chunk_result = reads.read(
            plan,
            cp,
            ChunkSpec::new(&run_id, (chunk_index, start, end), None),
            summary,
            &mut debris,
        );
        match chunk_result {
            Ok(landed) => {
                let rows = landed.rows();
                pb.inc(summary.total_rows + rows);
                let fname = landed.parts().first().map(|p| p.file_name.clone());
                landed.commit(plan, summary, Some(state), chunk_index, |_| {
                    crate::test_hook::maybe_panic_at_chunk("after_chunk_file", chunk_index);
                    state.chunk_tasks().complete_chunk_task(
                        &run_id,
                        chunk_index,
                        rows,
                        fname.as_deref(),
                    )?;
                    crate::test_hook::maybe_panic_at_chunk("after_chunk_complete", chunk_index);
                    Ok(())
                })?;
            }
            Err(e) => {
                let failed = give_up(state, &run_id, plan, summary, chunk_index, debris, e)?;
                if let Err(e) = failed {
                    failures.push((format!("chunk {chunk_index}"), e));
                }
            }
        }
    }

    let tasks = settled_tasks(state, plan, &run_id, planned, failures, config_path)?;

    chunked::prune_superseded_attempts(summary, &tasks);
    pb.finish(summary.total_rows);
    state.chunk_runs().finalize_chunk_run_completed(&run_id)?;
    run_store::RunStore::finalize(state, plan, summary)
        .with_progression(run_store::Progression::Chunked)
        .commit()?;
    log::info!(
        "export '{}': chunk checkpoint run completed (run_id={})",
        plan.export_name,
        run_id
    );
    Ok(())
}
