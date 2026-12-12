//! **Layer: Execution** — stateless chunked execution paths.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::super::commit::UnitId;
use super::super::unit_driver::{
    ChunkDest, ChunkSpec, Fingerprint, chunk_part_kind, drive_chunk, read_chunk,
};
use super::super::{RunSummary, progress::ChunkProgress};
use crate::error::Result;
use crate::journal::RunEvent;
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

/// Wait, one pause per look, until memory is within its threshold; the number of pauses taken.
fn wait_until_memory_fits(chunk_index: i64, fits: impl Fn() -> bool, pause: impl Fn()) -> usize {
    if fits() {
        return 0;
    }
    log::warn!("memory threshold exceeded, waiting before chunk {chunk_index}");
    let mut pauses = 0;
    while !fits() {
        pause();
        pauses += 1;
    }
    pauses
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
    chunk_source: super::ChunkSource,
) -> Result<()> {
    let cp = super::chunked_plan(plan);

    let chunks = match chunk_source {
        super::ChunkSource::Detect => super::prepare_chunk_plan(src, plan, state, summary)?,
        super::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            super::check_drift_only(src, plan, state, summary)?;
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
                chunk_index,
                *start,
                *end,
                Some(super::arm_chunk_write_fault),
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
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: super::ChunkSource,
    meta: &mut crate::pipeline::job::MetaConn<'_>,
) -> Result<()> {
    summary.state_backed = true;
    let cp = super::chunked_plan(plan);

    let chunks = match chunk_source {
        super::ChunkSource::Detect => {
            super::prepare_chunk_plan(meta.require()?, plan, Some(state), summary)?
        }
        super::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            if super::precomputed_ranges_need_the_drift_gate(&ranges) {
                super::check_drift_only(meta.require()?, plan, Some(state), summary)?;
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
    let idle_sources = super::IdleSources::default();
    let streamed_rows = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let fan = crate::pipeline::fan_in::FanIn::default();
    let shared_fingerprint: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let semaphore = resource::Semaphore::new(parallel);
    let pb = ChunkProgress::new(&plan.export_name, total_chunks);
    let pb_handle = pb.handle();

    let governor = crate::pipeline::governor::GovernorHarness::arm(plan, parallel);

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
                    ChunkSpec {
                        index: chunk_index,
                        start,
                        end,
                        before_write: None,
                    },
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
        |_, unit| chunk_part_kind(unit),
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
    use crate::source::BatchSink;
    use crate::state::StateStore;

    use super::super::ChunkSource;

    struct EmptySource;

    impl crate::source::Source for EmptySource {
        #[expect(clippy::unimplemented)]
        fn query_scalar(&mut self, _sql: &str) -> crate::error::Result<Option<String>> {
            unimplemented!("not needed in chunked exec tests")
        }
        fn export(
            &mut self,
            _request: &crate::source::ExportRequest<'_>,
            _sink: &mut dyn BatchSink,
        ) -> crate::error::Result<()> {
            Ok(())
        }
        fn type_mappings(
            &mut self,
            _query: &str,
            _column_overrides: &crate::types::ColumnOverrides,
        ) -> crate::error::Result<Vec<crate::types::TypeMapping>> {
            Ok(vec![])
        }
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
        let mut src = EmptySource;

        let progress = state.claim(plan.progress_key()).expect("claim");
        crate::pipeline::single::run_export(
            &mut src,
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
    struct RowsThenEmpty(usize);

    impl crate::source::Source for RowsThenEmpty {
        #[expect(clippy::unimplemented)]
        fn query_scalar(&mut self, _sql: &str) -> crate::error::Result<Option<String>> {
            unimplemented!("not needed in chunked exec tests")
        }
        fn export(
            &mut self,
            _request: &crate::source::ExportRequest<'_>,
            sink: &mut dyn BatchSink,
        ) -> crate::error::Result<()> {
            use arrow::datatypes::{DataType, Field, Schema};
            let schema =
                std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            sink.on_schema(std::sync::Arc::clone(&schema))?;
            self.0 += 1;
            if self.0 > 1 {
                return Ok(());
            }
            let ids = arrow::array::Int64Array::from(vec![1, 2, 3]);
            sink.on_batch(&arrow::record_batch::RecordBatch::try_new(
                schema,
                vec![std::sync::Arc::new(ids)],
            )?)
        }
        fn type_mappings(
            &mut self,
            _query: &str,
            _column_overrides: &crate::types::ColumnOverrides,
        ) -> crate::error::Result<Vec<crate::types::TypeMapping>> {
            Ok(vec![])
        }
    }

    /// A chunk with rows commits its part; a chunk that saw a schema but no rows writes nothing and journals its completion.
    #[test]
    fn sequential_writes_only_the_chunk_that_has_rows() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_struct();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let mut summary = empty_summary(&plan);
        run_chunked_sequential(
            &mut RowsThenEmpty(0),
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
        let mut src = EmptySource;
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
        let mut src = EmptySource;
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

    /// A parallel run waits while memory is over its threshold, one pause per look, and never while it is within it.
    #[test]
    fn parallel_waits_until_memory_fits_and_never_while_it_does() {
        let pauses = std::cell::Cell::new(0_usize);
        let bounded_pause = || {
            pauses.set(pauses.get() + 1);
            assert!(pauses.get() < 50, "waited with memory within the threshold");
        };
        assert_eq!(wait_until_memory_fits(0, || true, bounded_pause), 0);
        assert_eq!(pauses.get(), 0, "within the threshold nothing waits");
        let looks = std::cell::Cell::new(0_usize);
        let fits_on_the_fourth_look = || {
            looks.set(looks.get() + 1);
            looks.get() >= 4
        };
        assert_eq!(
            wait_until_memory_fits(0, fits_on_the_fourth_look, bounded_pause),
            2
        );
        assert_eq!(
            pauses.get(),
            2,
            "the first look decides to wait, the second and third wait"
        );
    }

    #[test]
    fn sequential_multiple_empty_chunks_all_processed() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let mut src = EmptySource;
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
