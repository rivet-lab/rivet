//! **Layer: Execution** — stateless chunked execution paths.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::chunked;
use crate::pipeline::commit::UnitId;
use crate::pipeline::unit_driver::{ChunkDest, ChunkSpec, Fingerprint, drive_chunk, read_chunk};
use crate::pipeline::{RunSummary, progress::ChunkProgress};
use crate::plan::ResolvedRunPlan;
use crate::resource;
use crate::source::Source;
use crate::state::StateStore;

/// Pause once before a chunk when memory is over its threshold; true when it paused.
fn pause_when_memory_is_over(
    chunk_index: i64,
    fits: impl Fn() -> bool,
    pause: impl FnOnce(),
) -> bool {
    if fits() {
        return false;
    }
    log::warn!("memory threshold exceeded, pausing 5s before chunk {chunk_index}");
    pause();
    true
}

/// Hold a chunk back while memory is over its threshold and another chunk still runs, which may free some; the number of pauses taken, at least one.
fn wait_until_memory_fits(
    chunk_index: i64,
    fits: impl Fn() -> bool,
    another_runs: impl Fn() -> bool,
    pause: impl Fn(),
) -> usize {
    if fits() {
        return 0;
    }
    log::warn!("memory threshold exceeded, waiting before chunk {chunk_index}");
    let mut pauses = 0;
    loop {
        pause();
        pauses += 1;
        let may_fall = seeded!("memory-wait-without-end", true, another_runs());
        if fits() {
            return pauses;
        }
        if !may_fall {
            log::warn!(
                "memory is still over the threshold and no other chunk is running to free any, \
                 starting chunk {chunk_index}"
            );
            return pauses;
        }
    }
}

/// Count one more finished chunk and return how many have finished, this one included.
fn count_done(completed: &AtomicUsize) -> usize {
    completed.fetch_add(1, Ordering::Relaxed) + 1
}

pub(crate) fn run_chunked_sequential(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    chunk_source: chunked::ChunkSource,
) -> Result<()> {
    let cp = crate::pipeline::chunked::chunked_plan(plan)?;

    let chunks = match chunk_source {
        chunked::ChunkSource::Detect => chunked::prepare_chunk_plan(src, plan, state, summary)?,
        chunked::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            chunked::check_drift_only(src, plan, state, summary)?;
            ranges
        }
    };

    log::info!(
        "export '{}': {} chunks to process sequentially",
        plan.export_name,
        chunks.len()
    );

    let pb = ChunkProgress::new(&plan.export_name, chunks.len());
    let streamed_rows = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));

    let _ = crate::pipeline::frame::RunnerFrame::open(plan)?;

    for (chunk_index, (start, end)) in (0_i64..).zip(chunks.iter()) {
        pause_when_memory_is_over(
            chunk_index,
            || resource::check_memory(plan.tuning.memory_threshold_mb),
            || std::thread::sleep(Duration::from_secs(5)),
        );

        log::info!(
            "export '{}': chunk {}/{} ({}..{})",
            plan.export_name,
            chunk_index + 1,
            chunks.len(),
            start,
            end
        );

        summary.journal.record(RunEvent::ChunkStarted {
            chunk_index,
            start_key: start.to_string(),
            end_key: end.to_string(),
        });

        let sealed = drive_chunk(
            src,
            plan,
            cp,
            ChunkSpec::new(
                &summary.run_id,
                (chunk_index, *start, *end),
                Some(chunked::arm_chunk_write_fault),
            ),
            ChunkDest::Fresh,
            (&pb.handle(), &streamed_rows),
            Fingerprint::Summary(summary),
        )?;
        pb.inc(summary.total_rows + sealed.rows());
        log::info!(
            "export '{}': chunk {} -- {} rows",
            plan.export_name,
            chunk_index + 1,
            sealed.rows()
        );
        sealed.commit_inline(plan, summary, state, chunk_index)?;
    }

    pb.finish(summary.total_rows);
    log::info!("export '{}': all chunks completed", plan.export_name);
    Ok(())
}

pub(in crate::pipeline) fn run_chunked_parallel(
    engines: crate::source::engine_interface::Engines,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: chunked::ChunkSource,
    meta: &mut crate::pipeline::job::MetaConn<'_>,
) -> Result<()> {
    summary.state_backed = true;
    let cp = crate::pipeline::chunked::chunked_plan(plan)?;

    let chunks = match chunk_source {
        chunked::ChunkSource::Detect => {
            chunked::prepare_chunk_plan(meta.require()?, plan, Some(state), summary)?
        }
        chunked::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            if chunked::precomputed_ranges_need_the_drift_gate(&ranges) {
                chunked::check_drift_only(meta.require()?, plan, Some(state), summary)?;
            }
            ranges
        }
    };

    let total_chunks = chunks.len();
    let parallel = cp.parallel.min(total_chunks);
    log::info!(
        "export '{}': {} chunks, {} parallel threads",
        plan.export_name,
        total_chunks,
        parallel
    );

    let completed = AtomicUsize::new(0);
    let idle_sources = chunked::IdleSources::new(engines);
    let streamed_rows = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let fan = crate::pipeline::fan_in::FanIn::default();
    let shared_fingerprint: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let semaphore = resource::Semaphore::new(parallel);
    let pb = ChunkProgress::new(&plan.export_name, total_chunks);
    let pb_handle = pb.handle();

    let governor = crate::pipeline::governor::GovernorHarness::arm(engines, plan, parallel);

    let (shared_destination, _frame_ext) = crate::pipeline::frame::RunnerFrame::open_shared(plan)?;

    std::thread::scope(|s| {
        governor.spawn_into(
            s,
            &semaphore,
            fan.finished(),
            total_chunks,
            &plan.export_name,
        );

        for (chunk_index, (start, end)) in (0_i64..).zip(chunks.iter()) {
            semaphore.acquire();

            wait_until_memory_fits(
                chunk_index,
                || resource::check_memory(plan.tuning.memory_threshold_mb),
                || semaphore.another_is_held(),
                || std::thread::sleep(Duration::from_secs(2)),
            );

            let plan_for_worker = plan.clone();
            let export_name = &plan.export_name;
            let completed = &completed;
            let idle_sources = &idle_sources;
            let fan_r = &fan;
            let shared_fingerprint = &shared_fingerprint;
            let semaphore = &semaphore;
            let pb_thread = pb_handle.clone();
            let streamed_rows = std::sync::Arc::clone(&streamed_rows);
            let start = *start;
            let end = *end;
            let shared_destination = std::sync::Arc::clone(&shared_destination);
            let spec = ChunkSpec::new(&summary.run_id, (chunk_index, start, end), None);

            fan.spawn(s, format!("chunk {chunk_index}"), move || {
                let _permit = crate::pipeline::governor::TaskPermit::adopt(semaphore);
                crate::test_hook::maybe_error_at_index("chunk_export", chunk_index)?;

                let mut thread_src = idle_sources.take(&plan_for_worker.source).map_err(|e| {
                    crate::pipeline::single::attach_connect_hint(e, &plan_for_worker.source)
                })?;
                let read = read_chunk(
                    &mut *thread_src,
                    &plan_for_worker,
                    cp,
                    spec,
                    (&pb_thread, &streamed_rows),
                )?;
                idle_sources.give(thread_src);
                let sealed = read.seal(
                    &plan_for_worker,
                    ChunkDest::Shared(&**shared_destination),
                    Fingerprint::Shared(shared_fingerprint),
                )?;
                let rows = sealed.rows();
                let mut debris = Vec::new();
                let landed = sealed.settle(&mut debris);
                for rec in debris {
                    fan_r.part(UnitId::Chunk(chunk_index), rec);
                }
                landed?.give_to_fan(fan_r, chunk_index);
                let done = count_done(completed);
                pb_thread.inc(streamed_rows.load(Ordering::Relaxed));
                log::info!(
                    "export '{}': chunk {}/{} done ({} rows)",
                    export_name,
                    done,
                    total_chunks,
                    rows
                );
                Ok(())
            });
        }
    });

    if let Some(fp) = shared_fingerprint.into_inner() {
        summary.schema_fingerprint = Some(fp);
    }

    let drained = fan.finish(
        plan,
        summary,
        Some(state),
        Some(governor),
        crate::pipeline::commit::PartKind::of_unit,
        |errs| {
            crate::error::coded(
                crate::error::codes::RUN_UNITS_FAILED,
                format!(
                    "export '{}': {} chunks failed:\n{}",
                    plan.export_name,
                    errs.len(),
                    errs.join("\n")
                ),
            )
        },
    );
    pb.finish(summary.total_rows);
    drained?;

    log::info!(
        "export '{}': all {} chunks completed",
        plan.export_name,
        total_chunks
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::test_support::test_plan;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};
    use crate::state::StateStore;

    use crate::pipeline::chunked::ChunkSource;
    use crate::source::catalog::scripted::ScriptedSource;

    fn empty_source() -> ScriptedSource {
        ScriptedSource::default().exports_nothing()
    }

    fn chunked_plan_struct() -> ResolvedRunPlan {
        ResolvedRunPlan {
            base_query: "SELECT id FROM orders".into(),
            strategy: ExtractionStrategy::Chunked(ChunkedPlan {
                column: "id".into(),
                chunk_size: 100,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: false,
                max_attempts: 3,
            }),
            ..test_plan()
        }
    }

    /// `rivet apply` must REPLAY the artifact's chunk boundaries on the SEQUENTIAL path, not re-derive them.
    #[test]
    fn apply_replays_precomputed_chunks_on_the_sequential_path() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let mut src = empty_source();

        let progress = state.claim(plan.progress_key()).expect("claim");
        crate::pipeline::single::run_export(
            crate::pipeline::single::Reader {
                engines: crate::pipeline::TEST_ENGINES,
                src: &mut src,
            },
            &state,
            &progress,
            &plan,
            &mut summary,
            "",
            ChunkSource::Precomputed(vec![(1, 100)]),
        )
        .expect("precomputed apply must not touch the source for boundaries");

        assert_eq!(summary.total_rows, 0);

        assert!(
            summary.chunks_precomputed,
            "a precomputed chunk source must be recorded on the summary, or              `check_post_run_invariants` cannot tell a by-contract skip from a bypass"
        );
    }

    fn empty_summary(plan: &ResolvedRunPlan) -> RunSummary {
        let mut s = RunSummary::stub_for_testing("test_run", plan.export_name.clone());
        s.batch_size = 10_000;
        s.mode = "chunked".into();
        s.compression = "none".into();
        s
    }

    /// Three `id` rows on the first export call, a schema with no rows after it.
    fn rows_then_empty() -> ScriptedSource {
        let mut calls = 0usize;
        ScriptedSource::default().export_with(move |_, sink| {
            use arrow::datatypes::{DataType, Field, Schema};
            let schema =
                std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            sink.on_schema(std::sync::Arc::clone(&schema))?;
            calls += 1;
            if calls > 1 {
                return Ok(());
            }
            let ids = arrow::array::Int64Array::from(vec![1, 2, 3]);
            sink.on_batch(
                &arrow::record_batch::RecordBatch::try_new(schema, vec![std::sync::Arc::new(ids)])
                    .map_err(anyhow::Error::uncoded)?,
            )
        })
    }

    /// A chunk with rows commits its part; a chunk that saw a schema but no rows writes nothing and journals its completion.
    #[test]
    fn sequential_writes_only_the_chunk_that_has_rows() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_struct();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let mut summary = empty_summary(&plan);
        run_chunked_sequential(
            &mut rows_then_empty(),
            &plan,
            &mut summary,
            None,
            ChunkSource::Precomputed(vec![(1, 100), (101, 200)]),
        )
        .unwrap();
        assert_eq!((summary.total_rows, summary.files_committed), (3, 1));
        let empty_done = summary.journal.entries.iter().any(|e| {
            matches!(
                e.event,
                RunEvent::ChunkCompleted {
                    chunk_index: 1,
                    rows: 0,
                    file_name: None
                }
            )
        });
        assert!(empty_done, "the empty chunk journals its completion");
    }

    #[test]
    fn sequential_empty_precomputed_returns_ok_with_zero_rows() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let mut src = empty_source();
        run_chunked_sequential(
            &mut src,
            &plan,
            &mut summary,
            None,
            ChunkSource::Precomputed(vec![]),
        )
        .unwrap();
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
    }

    #[test]
    fn sequential_one_chunk_zero_rows_skips_destination_write() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let mut src = empty_source();
        run_chunked_sequential(
            &mut src,
            &plan,
            &mut summary,
            None,
            ChunkSource::Precomputed(vec![(1, 100)]),
        )
        .unwrap();
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
    }

    /// The finished count includes the chunk that just finished.
    #[test]
    fn count_done_includes_the_chunk_that_just_finished() {
        let completed = AtomicUsize::new(0);
        assert_eq!(count_done(&completed), 1);
        assert_eq!(count_done(&completed), 2);
        assert_eq!(completed.load(Ordering::Relaxed), 2);
    }

    /// Memory within the threshold never pauses a sequential run; over it, it pauses once.
    #[test]
    fn sequential_pauses_once_over_the_threshold_and_never_within_it() {
        let paused = std::cell::Cell::new(0);
        let pause = || paused.set(paused.get() + 1);
        assert!(!pause_when_memory_is_over(0, || true, pause));
        assert_eq!(paused.get(), 0, "within the threshold nothing pauses");
        assert!(pause_when_memory_is_over(0, || false, pause));
        assert_eq!(paused.get(), 1, "over the threshold the run pauses once");
    }

    /// A parallel run waits while memory is over its threshold and another chunk runs, never while memory fits, and starts the chunk after one more pause once it is alone.
    #[test]
    fn parallel_waits_for_memory_only_while_another_chunk_may_free_some() {
        let waits = |fits_from_look: usize, alone_from_pause: usize| {
            let (looks, pauses) = (std::cell::Cell::new(0_usize), std::cell::Cell::new(0_usize));
            let taken = wait_until_memory_fits(
                0,
                || {
                    looks.set(looks.get() + 1);
                    looks.get() >= fits_from_look
                },
                || pauses.get() < alone_from_pause,
                || {
                    pauses.set(pauses.get() + 1);
                    assert!(pauses.get() < 50, "waited without end");
                },
            );
            assert_eq!(taken, pauses.get());
            taken
        };
        const NEVER: usize = usize::MAX;
        assert_eq!(waits(1, NEVER), 0, "within the threshold nothing waits");
        assert_eq!(waits(4, NEVER), 3, "one pause per look until memory fits");
        assert_eq!(waits(NEVER, 0), 1, "alone, it pauses once and starts");
        assert_eq!(waits(NEVER, 5), 5, "it waits as long as another chunk runs");
    }

    #[test]
    fn sequential_multiple_empty_chunks_all_processed() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let mut src = empty_source();
        run_chunked_sequential(
            &mut src,
            &plan,
            &mut summary,
            None,
            ChunkSource::Precomputed(vec![
                (1, 100),
                (101, 200),
                (201, 300),
                (301, 400),
                (401, 500),
            ]),
        )
        .unwrap();
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
    }

    #[test]
    fn parallel_empty_precomputed_returns_ok() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let state = StateStore::open_in_memory().unwrap();
        run_chunked_parallel(
            crate::pipeline::TEST_ENGINES,
            &state,
            &plan,
            &mut summary,
            ChunkSource::Precomputed(vec![]),
            &mut crate::pipeline::job::MetaConn::empty(&plan.source),
        )
        .unwrap();
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
    }
}
