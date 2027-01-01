//! **Layer: Execution** — stateless chunked execution paths.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::chunked::{self, attempt};
use crate::pipeline::commit::UnitId;
use crate::pipeline::unit_driver::{ChunkDest, ChunkSpec, Fingerprint, read_chunk};
use crate::pipeline::{RunSummary, progress::ChunkProgress};
use crate::plan::ResolvedRunPlan;
use crate::resource;
use crate::state::StateStore;

/// Count one more finished chunk and return how many have finished, this one included.
fn count_done(completed: &AtomicUsize) -> usize {
    completed.fetch_add(1, Ordering::Relaxed) + 1
}

pub(crate) fn run_chunked_sequential(
    mut reader: crate::pipeline::single::Reader<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    chunk_source: chunked::ChunkSource,
) -> Result<()> {
    let cp = crate::pipeline::chunked::chunked_plan(plan)?;

    let chunks = match chunk_source {
        chunked::ChunkSource::Detect => {
            chunked::prepare_chunk_plan(&mut **reader.src, plan, state, summary)?
        }
        chunked::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            chunked::check_drift_only(&mut **reader.src, plan, state, summary)?;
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

    drop(crate::pipeline::frame::RunnerFrame::open(plan)?);

    for (chunk_index, (start, end)) in (0_i64..).zip(chunks.iter()) {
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

        let spec = ChunkSpec::new(
            &summary.run_id,
            (chunk_index, *start, *end),
            Some(chunked::arm_chunk_write_fault),
        );
        let unit = format!("chunk {chunk_index}");
        let sealed = reader
            .read_unit(plan, &unit, summary, |src| {
                read_chunk(src, plan, cp, spec, (&pb.handle(), &streamed_rows))
            })?
            .seal(plan, ChunkDest::Fresh, Fingerprint::Summary(summary))?;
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

/// The ranges to read: detected now, or as the plan artifact fixed them.
fn ranges_to_read(
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    chunk_source: chunked::ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    match chunk_source {
        chunked::ChunkSource::Detect => {
            chunked::prepare_chunk_plan(meta.require()?, plan, Some(state), summary)
        }
        chunked::ChunkSource::Precomputed(ranges) => {
            summary.chunks_precomputed = true;
            if chunked::precomputed_ranges_need_the_drift_gate(&ranges) {
                chunked::check_drift_only(meta.require()?, plan, Some(state), summary)?;
            }
            Ok(ranges)
        }
    }
}

/// The error of a run some of whose chunks failed.
fn chunks_failed(export_name: &str, errs: &[String]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::RUN_UNITS_FAILED,
        format!(
            "export '{}': {} chunks failed:\n{}",
            export_name,
            errs.len(),
            errs.join("\n")
        ),
    )
}

/// What the workers of one parallel chunked read share.
struct ChunkWorkers<'r> {
    cp: &'r crate::plan::ChunkedPlan,
    idle_sources: chunked::IdleSources,
    fan: &'r crate::pipeline::fan_in::FanIn,
    fingerprint: std::sync::OnceLock<String>,
    destination: std::sync::Arc<Box<dyn crate::destination::Destination>>,
    streamed_rows: std::sync::Arc<std::sync::atomic::AtomicI64>,
    tally: attempt::RetryTally,
    completed: AtomicUsize,
    total_chunks: usize,
    pb: crate::pipeline::progress::ChunkProgressHandle,
}

impl ChunkWorkers<'_> {
    /// Read one chunk with its retries, put its parts at the destination and hand them to the fan-in.
    fn read_one(&self, plan: &ResolvedRunPlan, spec: ChunkSpec, chunk_index: i64) -> Result<()> {
        let read = attempt::run_with_retries(
            plan,
            &format!("chunk {chunk_index}"),
            &self.tally,
            |a| attempt::open_for_attempt(&self.idle_sources, &plan.source, a),
            |src| {
                let ticks = (&self.pb, &self.streamed_rows);
                read_chunk(&mut **src, plan, self.cp, spec, ticks)
            },
            |src| self.idle_sources.give(src),
        )?;
        let sealed = read.seal(
            plan,
            ChunkDest::Shared(&**self.destination),
            Fingerprint::Shared(&self.fingerprint),
        )?;
        let rows = sealed.rows();
        let mut debris = Vec::new();
        let landed = sealed.settle(&mut debris);
        for rec in debris {
            self.fan.part(UnitId::Chunk(chunk_index), rec);
        }
        landed?.give_to_fan(self.fan, chunk_index);
        let done = count_done(&self.completed);
        self.pb.inc(self.streamed_rows.load(Ordering::Relaxed));
        log::info!(
            "export '{}': chunk {}/{} done ({} rows)",
            plan.export_name,
            done,
            self.total_chunks,
            rows
        );
        Ok(())
    }
}

pub(in crate::pipeline) fn run_chunked_parallel(
    engines: crate::source::engine_interface::Engines,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: chunked::ChunkSource,
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
) -> Result<()> {
    summary.state_backed = true;
    let cp = crate::pipeline::chunked::chunked_plan(plan)?;

    let chunks = ranges_to_read(meta, plan, state, summary, chunk_source)?;

    let total_chunks = chunks.len();
    let parallel = cp.parallel.min(total_chunks);
    log::info!(
        "export '{}': {} chunks, {} parallel threads",
        plan.export_name,
        total_chunks,
        parallel
    );

    let fan = crate::pipeline::fan_in::FanIn::default();
    let semaphore = resource::Semaphore::new(parallel);
    let pb = ChunkProgress::new(&plan.export_name, total_chunks);

    let governor = crate::pipeline::governor::GovernorHarness::arm(engines, plan, parallel);

    let (destination, _ext) = crate::pipeline::frame::RunnerFrame::open_shared(plan)?;
    let shared = ChunkWorkers {
        cp,
        idle_sources: chunked::IdleSources::new(engines),
        fan: &fan,
        fingerprint: std::sync::OnceLock::new(),
        destination,
        streamed_rows: std::sync::atomic::AtomicI64::new(0).into(),
        tally: attempt::RetryTally::default(),
        completed: AtomicUsize::new(0),
        total_chunks,
        pb: pb.handle(),
    };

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

            let plan_for_worker = plan.clone();
            let shared = &shared;
            let semaphore = &semaphore;
            let spec = ChunkSpec::new(&summary.run_id, (chunk_index, *start, *end), None);

            fan.spawn(s, format!("chunk {chunk_index}"), move || {
                let _permit = crate::pipeline::governor::TaskPermit::adopt(semaphore);
                crate::test_hook::maybe_error_at_index("chunk_export", chunk_index)?;

                shared.read_one(&plan_for_worker, spec, chunk_index)
            });
        }
    });

    shared.tally.fold_into(summary);
    if let Some(fp) = shared.fingerprint.into_inner() {
        summary.schema_fingerprint = Some(fp);
    }

    let drained = fan.finish(
        plan,
        summary,
        Some(state),
        Some(governor),
        crate::pipeline::commit::PartKind::of_unit,
        |errs| chunks_failed(&plan.export_name, errs),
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
    use crate::journal::RunEvent;
    use crate::pipeline::RunSummary;
    use crate::pipeline::chunked::exec::{
        count_done, run_chunked_parallel, run_chunked_sequential,
    };
    use crate::plan::test_support::test_plan;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};
    use crate::state::StateStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::pipeline::chunked::ChunkSource;
    use crate::source::catalog::scripted::ScriptedSource;

    fn empty_source() -> Box<dyn crate::source::Source> {
        Box::new(ScriptedSource::default().exports_nothing())
    }

    /// The reader of a run over `src`.
    fn over(src: &mut Box<dyn crate::source::Source>) -> crate::pipeline::single::Reader<'_> {
        crate::pipeline::single::Reader {
            assembly: crate::pipeline::TEST_ASSEMBLY,
            src,
            types: crate::pipeline::open_columns::TypesFrom::Question,
        }
    }

    fn chunked_plan_struct() -> ResolvedRunPlan {
        ResolvedRunPlan {
            base_query: crate::sql::Statement::in_test("SELECT id FROM orders"),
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

        let progress = state.progress().claim(plan.progress_key()).expect("claim");
        crate::pipeline::single::run_export(
            over(&mut src),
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
        let mut src: Box<dyn crate::source::Source> = Box::new(rows_then_empty());
        run_chunked_sequential(
            over(&mut src),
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
            over(&mut src),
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
            over(&mut src),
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

    #[test]
    fn sequential_multiple_empty_chunks_all_processed() {
        let plan = chunked_plan_struct();
        let mut summary = empty_summary(&plan);
        let mut src = empty_source();
        run_chunked_sequential(
            over(&mut src),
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
            &mut crate::pipeline::job::meta_conn::MetaConn::empty(&plan.source),
        )
        .unwrap();
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
    }
    /// A chunk no worker could read fails the run, which names it.
    #[test]
    fn a_parallel_run_whose_chunk_is_not_read_fails() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_struct();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        plan.tuning.max_retries = 0;
        let err = run_chunked_parallel(
            crate::pipeline::TEST_ENGINES,
            &StateStore::open_in_memory().unwrap(),
            &plan,
            &mut empty_summary(&plan),
            ChunkSource::Precomputed(vec![(1, 100)]),
            &mut crate::pipeline::job::meta_conn::MetaConn::holding(
                &plan.source,
                ScriptedSource::default().exports_nothing(),
            ),
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("1 chunks failed"), "{err:#}");
    }
}
