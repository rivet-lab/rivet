//! Single-threaded chunk-checkpoint runner.

use std::time::Duration;

use super::super::unit_driver::{ChunkDest, ChunkSpec, Fingerprint, commit_debris, drive_chunk};
use super::super::{RunSummary, progress::ChunkProgress};
use super::{ChunkSource, chunked_plan, config_hint, ensure_chunk_checkpoint_plan};
use crate::error::Result;
use crate::journal::RunEvent;
use crate::plan::ResolvedRunPlan;
use crate::resource;
use crate::source::Source;
use crate::state::StateStore;

/// The label of this runner's failures.
const RUNNER: &str = "chunk checkpoint";

pub(crate) fn run_chunked_sequential_checkpoint(
    src: &mut dyn Source,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    config_path: &str,
    chunk_source: ChunkSource,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    let cp = chunked_plan(plan);

    {
        let _ = crate::pipeline::frame::RunnerFrame::open(plan)?;
    }

    let chunks = if plan.resume {
        super::resumed_chunk_plan(src, plan, state, summary, &chunk_source)?
    } else {
        match chunk_source {
            ChunkSource::Detect => super::prepare_chunk_plan(src, plan, Some(state), summary)?,
            ChunkSource::Precomputed(ranges) => {
                summary.chunks_precomputed = true;
                super::check_drift_only(src, plan, Some(state), summary)?;
                ranges
            }
        }
    };

    let run_id =
        ensure_chunk_checkpoint_plan(state, plan, cp, summary, &chunks, config_path, progress)?;

    if plan.resume {
        let stats = super::apply_m8_resume_decisions(state, &run_id, plan, summary)?;
        summary.resumed = stats.adopted_prior_work();
        crate::test_hook::maybe_transient_once("after_resume_adopt")?;
    }

    let planned = state.count_chunk_tasks_total(&run_id)?;
    let pb = ChunkProgress::new(&plan.export_name, planned);
    let pb_handle = pb.handle();
    let streamed_rows = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));

    if !plan.resume && !resource::check_memory(plan.tuning.memory_threshold_mb) {
        log::warn!("memory threshold exceeded before chunk export; pausing 5s");
        std::thread::sleep(Duration::from_secs(5));
    }

    let idle = super::IdleSources::default();
    let tally = super::attempt::RetryTally::default();
    let mut failures: Vec<(String, anyhow::Error)> = Vec::new();
    while let Some((chunk_index, sk, ek)) = state.claim_next_chunk_task(&run_id)? {
        if !resource::check_memory(plan.tuning.memory_threshold_mb) {
            log::warn!(
                "memory threshold exceeded, pausing 5s before chunk {}",
                chunk_index
            );
            std::thread::sleep(Duration::from_secs(5));
        }

        let start: i64 = sk.parse().map_err(|_| {
            crate::error::coded(
                crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
                format!("chunk {}: invalid start_key {:?}", chunk_index, sk),
            )
        })?;
        let end: i64 = ek.parse().map_err(|_| {
            crate::error::coded(
                crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
                format!("chunk {}: invalid end_key {:?}", chunk_index, ek),
            )
        })?;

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
        let chunk_result = match crate::test_hook::maybe_error_at_index("chunk_export", chunk_index)
        {
            Err(e) => Err(e),
            Ok(()) => {
                let r = super::attempt::run_with_retries(
                    plan,
                    chunk_index,
                    &tally,
                    |a| super::attempt::open_for_attempt(&idle, &plan.source, a),
                    |src| {
                        drive_chunk(
                            &mut **src,
                            plan,
                            cp,
                            ChunkSpec {
                                index: chunk_index,
                                start,
                                end,
                                write_fault: false,
                            },
                            ChunkDest::Fresh,
                            (&pb_handle, &streamed_rows),
                            Fingerprint::Summary(summary),
                        )?
                        .settle(&mut debris)
                    },
                    |src| idle.give(src),
                );
                tally.fold_into(summary);
                r
            }
        };
        match chunk_result {
            Ok(landed) => {
                let rows = landed.rows;
                pb.inc(summary.total_rows + rows as i64);
                let fname = landed.parts().first().map(|p| p.file_name.clone());
                landed.commit(plan, summary, Some(state), chunk_index, |_| {
                    crate::test_hook::maybe_panic_at_chunk("after_chunk_file", chunk_index);
                    state.complete_chunk_task(
                        &run_id,
                        chunk_index,
                        rows as i64,
                        fname.as_deref(),
                    )?;
                    crate::test_hook::maybe_panic_at_chunk("after_chunk_complete", chunk_index);
                    Ok(())
                })?;
            }
            Err(e) => {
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
                state.fail_chunk_task(&run_id, chunk_index, &msg, retryable)?;
                if let Err(e) = failed {
                    failures.push((format!("chunk {chunk_index}"), e));
                }
            }
        }
    }

    let (pending, tasks) = state.settle_chunk_run(&run_id, planned)?;
    let met = if failures.is_empty() {
        Ok(())
    } else {
        Err(crate::pipeline::fan_in::unit_failures(failures, |lines| {
            super::chunk_failures(&plan.export_name, RUNNER, lines)
        }))
    };
    super::incomplete_run_check(
        &plan.export_name,
        RUNNER,
        pending,
        &tasks,
        &config_hint(config_path),
        met,
    )?;

    super::prune_superseded_attempts(summary, &tasks);
    pb.finish(summary.total_rows);
    state.finalize_chunk_run_completed(&run_id)?;
    super::super::run_store::RunStore::finalize(state, plan, summary)
        .with_progression(super::super::run_store::Progression::Chunked)
        .commit()?;
    log::info!(
        "export '{}': chunk checkpoint run completed (run_id={})",
        plan.export_name,
        run_id
    );
    Ok(())
}
