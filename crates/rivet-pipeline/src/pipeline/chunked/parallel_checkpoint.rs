//! Multi-worker chunk-checkpoint runner — twin of `sequential_checkpoint.rs`.

use crate::scalar::to_i64;
use std::sync::atomic::Ordering;

use crate::error::Result;
use crate::pipeline::RunSummary;
use crate::pipeline::chunked;
use crate::pipeline::chunked::attempt;
use crate::pipeline::chunked::{
    ChunkSource, chunked_plan, config_hint, ensure_chunk_checkpoint_plan,
};
use crate::pipeline::commit;
use crate::pipeline::commit::{PartKind, PartRecord, UnitId};
use crate::pipeline::progress::{ChunkProgress, ChunkProgressHandle};
use crate::pipeline::run_store;
use crate::pipeline::unit_driver::{ChunkDest, ChunkSpec, Fingerprint, Landed, drive_chunk};
use crate::plan::ResolvedRunPlan;
use crate::resource;
use crate::state::StateStore;

/// The label of this runner's failures, the one `summary::compact_error` and `job::error_class::classify_error_message` read.
const RUNNER: &str = "parallel checkpoint worker";

/// Read the chunks of a checkpointed run on several workers and publish what they landed.
pub(in crate::pipeline) fn run_chunked_parallel_checkpoint(
    config_path: &str,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: ChunkSource,
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
    progress: &crate::state::ProgressClaim<'_>,
) -> Result<()> {
    summary.state_backed = true;
    let cp = chunked_plan(plan)?;

    let chunks = chunks_of(meta, state, plan, summary, chunk_source)?;
    let run_id =
        ensure_chunk_checkpoint_plan(state, plan, cp, summary, &chunks, config_path, progress)?;

    if plan.resume {
        let stats =
            chunked::apply_m8_resume_decisions(meta.warehouses(), state, &run_id, plan, summary)?;
        summary.resumed = stats.adopted_prior_work();
    }

    let planned = state.chunk_tasks().list_chunk_tasks_for_run(&run_id)?.len();
    let total_tasks = planned.max(1);
    let parallel = cp.parallel.min(total_tasks);
    let pb_cp = ChunkProgress::new(&plan.export_name, total_tasks);
    let pb_cp_handle = pb_cp.handle();
    log::info!(
        "export '{}': chunk checkpoint parallel: {} workers, run_id={}",
        plan.export_name,
        parallel,
        run_id
    );

    let streamed_rows = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let tally = attempt::RetryTally::default();
    let idle_sources = chunked::IdleSources::new(meta.engines());
    let fan = crate::pipeline::fan_in::FanIn::default();
    let shared_fingerprint: std::sync::OnceLock<String> = std::sync::OnceLock::new();

    let (shared_destination, _frame_ext) = crate::pipeline::frame::RunnerFrame::open_shared(plan)?;

    let semaphore = resource::Semaphore::new(parallel.max(1));
    let governor = crate::pipeline::governor::GovernorHarness::arm(meta.engines(), plan, parallel);

    std::thread::scope(|s| {
        governor.spawn_into(s, &semaphore, fan.finished(), parallel, &plan.export_name);

        for _ in 0..parallel {
            let worker = Worker {
                run: ChunkRun {
                    state_ref: state.state_ref(),
                    run_id: &run_id,
                    plan,
                    cp,
                },
                dest: &**shared_destination,
                tally: &tally,
                idle_sources: &idle_sources,
                fan: &fan,
                fingerprint: &shared_fingerprint,
                streamed_rows: &streamed_rows,
                pb: pb_cp_handle.clone(),
                semaphore: &semaphore,
            };
            s.spawn(move || worker.work());
        }
    });

    tally.fold_into(summary);
    if let Some(fp) = shared_fingerprint.into_inner() {
        summary.schema_fingerprint = Some(fp);
    }

    let failures = fan.drain(plan, summary, None, Some(governor), PartKind::of_unit);
    pb_cp.finish(summary.total_rows);

    let (pending, tasks, failures) =
        chunked::settle_after_reclaims(state, &run_id, planned, failures)?;
    let drained = crate::pipeline::fan_in::settle_units(plan, summary, failures, |errs| {
        chunked::chunk_failures(&plan.export_name, RUNNER, errs)
    });
    chunked::incomplete_run_check(
        &plan.export_name,
        RUNNER,
        pending,
        &tasks,
        &config_hint(config_path),
        drained,
    )?;

    chunked::prune_superseded_attempts(summary, &tasks);
    state.chunk_runs().finalize_chunk_run_completed(&run_id)?;
    run_store::RunStore::finalize(state, plan, summary)
        .with_progression(run_store::Progression::Chunked)
        .commit()?;
    log::info!(
        "export '{}': chunk checkpoint parallel run completed",
        plan.export_name
    );
    Ok(())
}

/// The chunks this run reads: a resumed run's own, the plan's, or those detected now.
fn chunks_of(
    meta: &mut crate::pipeline::job::meta_conn::MetaConn<'_>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    chunk_source: ChunkSource,
) -> Result<Vec<(i64, i64)>> {
    if plan.resume {
        chunked::resumed_chunk_plan(meta.require()?, plan, state, summary, &chunk_source)
    } else {
        match chunk_source {
            ChunkSource::Detect => {
                chunked::prepare_chunk_plan(meta.require()?, plan, Some(state), summary)
            }
            ChunkSource::Precomputed(ranges) => {
                summary.chunks_precomputed = true;
                if chunked::precomputed_ranges_need_the_drift_gate(&ranges) {
                    chunked::check_drift_only(meta.require()?, plan, Some(state), summary)?;
                }
                Ok(ranges)
            }
        }
    }
}

/// The checkpointed run the workers take chunks of.
struct ChunkRun<'a> {
    state_ref: &'a crate::state::StateRef,
    run_id: &'a str,
    plan: &'a ResolvedRunPlan,
    cp: &'a crate::plan::ChunkedPlan,
}

/// One thread that reads chunks until none is left.
struct Worker<'a> {
    run: ChunkRun<'a>,
    dest: &'a dyn crate::destination::Destination,
    tally: &'a attempt::RetryTally,
    idle_sources: &'a chunked::IdleSources,
    fan: &'a crate::pipeline::fan_in::FanIn,
    fingerprint: &'a std::sync::OnceLock<String>,
    streamed_rows: &'a std::sync::Arc<std::sync::atomic::AtomicI64>,
    pb: ChunkProgressHandle,
    semaphore: &'a resource::Semaphore,
}

impl Worker<'_> {
    /// Claim and export chunks on a state connection of its own.
    fn work(&self) {
        let _finish = crate::pipeline::governor::WorkerFinished::new(self.fan.finished());
        let st = match StateStore::open_at_ref(self.run.state_ref) {
            Ok(st) => st,
            Err(e) => {
                self.fan.fail("state open", e);
                return;
            }
        };
        loop {
            let _permit = crate::pipeline::governor::TaskPermit::acquire(self.semaphore);
            let claimed = match st.chunk_tasks().claim_next_chunk_task(self.run.run_id) {
                Ok(c) => c,
                Err(e) => {
                    self.fan.fail("claim error", e);
                    break;
                }
            };
            let Some((chunk_index, start, end)) = claimed else {
                break;
            };
            let Some(window) = self.window(&st, chunk_index, (&start, &end)) else {
                continue;
            };
            let mut debris: Vec<PartRecord> = Vec::new();
            match self.export(chunk_index, window, &mut debris) {
                Ok(landed) => match self.keep_columns(&st, &landed) {
                    Ok(()) => self.complete(&st, chunk_index, landed),
                    Err(e) => self.give_up(&st, chunk_index, landed.into_parts(), e),
                },
                Err(e) => self.give_up(&st, chunk_index, debris, e),
            }
        }
    }

    /// The bounds of a claimed chunk; one whose stored bounds are no numbers fails.
    fn window(
        &self,
        st: &StateStore,
        chunk_index: i64,
        (sk, ek): (&str, &str),
    ) -> Option<(i64, i64)> {
        if let (Ok(start), Ok(end)) = (sk.parse(), ek.parse()) {
            return Some((start, end));
        }
        let e = crate::error::coded(
            crate::error::codes::STATE_CHUNK_WINDOWS_BROKEN,
            format!("chunk {chunk_index}: invalid window {sk:?}..{ek:?}"),
        );
        self.fan.fail_on_err(
            &format!("chunk {chunk_index} state"),
            st.chunk_tasks().fail_chunk_task(
                self.run.run_id,
                chunk_index,
                &format!("{e:#}"),
                false,
            ),
        );
        self.fan.fail(&format!("chunk {chunk_index}"), e);
        None
    }

    /// Read one chunk and write its parts, with retries; parts of a failed attempt go to `debris`.
    fn export(
        &self,
        chunk_index: i64,
        (start, end): (i64, i64),
        debris: &mut Vec<PartRecord>,
    ) -> Result<Landed> {
        let ChunkRun {
            run_id, plan, cp, ..
        } = self.run;
        let result = attempt::run_with_retries(
            plan,
            &format!("chunk {chunk_index}"),
            self.tally,
            |a| attempt::open_for_attempt(self.idle_sources, &plan.source, a),
            |thread_src| {
                drive_chunk(
                    &mut **thread_src,
                    plan,
                    cp,
                    ChunkSpec::new(run_id, (chunk_index, start, end), None),
                    ChunkDest::Shared(self.dest),
                    (&self.pb, self.streamed_rows),
                    Fingerprint::Shared(self.fingerprint),
                )?
                .settle(debris)
            },
            |src| self.idle_sources.give(src),
        );
        match (
            result,
            crate::test_hook::maybe_error_at_index("chunk_export", chunk_index),
        ) {
            (Ok(landed), Err(e)) => {
                debris.extend(landed.into_parts());
                Err(e)
            }
            (result, _) => result,
        }
    }

    /// What every `file_log` row of this run says.
    fn part_row(&self) -> crate::state::DurablePart<'_> {
        let ChunkRun { run_id, plan, .. } = self.run;
        crate::state::DurablePart {
            run_id,
            export_name: &plan.export_name,
            file_name: "",
            rows: 0,
            bytes: 0,
            format: plan.format.label(),
            compression: Some(plan.compression.label()),
            mode: plan.strategy.mode_label(),
            cursor_high: None,
            content_fingerprint: "",
            content_md5: "",
        }
    }

    /// Keep the columns a landed chunk read for a process that continues the run.
    fn keep_columns(&self, st: &StateStore, landed: &Landed) -> Result<()> {
        let ChunkRun { run_id, plan, .. } = self.run;
        self.fan.keep_columns(landed.columns(), plan, (st, run_id))
    }

    /// Record a chunk that landed: its parts, then the chunk itself.
    fn complete(&self, st: &StateStore, chunk_index: i64, landed: Landed) {
        let rows = landed.rows();
        let first = landed.parts().first().map(|first| first.file_name.clone());
        record_durable_parts(st, self.part_row(), landed.parts());
        landed.give_to_fan(self.fan, chunk_index);
        crate::test_hook::maybe_panic_at_chunk("after_chunk_file", chunk_index);
        self.fan.fail_on_err(
            &format!("chunk {chunk_index} state"),
            st.chunk_tasks().complete_chunk_task(
                self.run.run_id,
                chunk_index,
                rows,
                first.as_deref(),
            ),
        );
        crate::test_hook::maybe_panic_at_chunk("after_chunk_complete", chunk_index);
        self.pb.inc(self.streamed_rows.load(Ordering::Relaxed));
    }

    /// Record a chunk that failed, and the parts its attempts left.
    fn give_up(
        &self,
        st: &StateStore,
        chunk_index: i64,
        debris: Vec<PartRecord>,
        e: anyhow::Error,
    ) {
        let msg = crate::redact::redact_error(&e);
        record_durable_parts(st, self.part_row(), &debris);
        for rec in debris {
            self.fan.part(UnitId::Chunk(chunk_index), rec);
        }
        let retryable = crate::pipeline::retry::is_transient(&e);
        self.fan.fail_on_err(
            &format!("chunk {chunk_index} state"),
            st.chunk_tasks()
                .fail_chunk_task(self.run.run_id, chunk_index, &msg, retryable),
        );
        self.fan.fail(&format!("chunk {chunk_index}"), e);
    }
}

/// Write one `file_log` row per durable part on the worker's store (the drain records with no state).
fn record_durable_parts(
    store: &StateStore,
    template: crate::state::DurablePart<'_>,
    parts: &[commit::PartRecord],
) {
    for rec in parts {
        if let Err(e) = store
            .parts()
            .record_durable_part(crate::state::DurablePart {
                file_name: &rec.file_name,
                rows: rec.rows,
                bytes: to_i64(rec.bytes),
                content_fingerprint: &rec.fingerprint,
                content_md5: &rec.md5,
                ..template
            })
        {
            log::warn!(
                "export '{}': file_log write failed for parallel checkpoint part '{}' (file was produced): {:#}",
                template.export_name,
                rec.file_name,
                e
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::chunked::parallel_checkpoint;

    #[test]
    fn every_durable_part_gets_its_own_file_log_row() {
        use crate::pipeline::commit::PartRecord;
        let d = tempfile::tempdir().unwrap();
        let cfg = d.path().join("rivet.yaml");
        let store = crate::state::StateStore::open(cfg.to_str().unwrap()).unwrap();
        let part = |name: &str, rows: i64| PartRecord {
            file_name: name.into(),
            rows,
            bytes: 10,
            fingerprint: format!("xxh3:{name}"),
            md5: format!("md5:{name}"),
        };
        parallel_checkpoint::record_durable_parts(
            &store,
            crate::state::DurablePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "",
                rows: 0,
                bytes: 0,
                format: "parquet",
                compression: None,
                mode: "chunked",
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            },
            &[part("a.parquet", 3), part("b.parquet", 4)],
        );
        let mut got: Vec<_> = store
            .parts()
            .list_files_for_run("r1")
            .unwrap()
            .into_iter()
            .map(|f| {
                (
                    f.file_name,
                    f.row_count,
                    f.bytes,
                    f.content_fingerprint,
                    f.content_md5,
                )
            })
            .collect();
        got.sort();
        let logged = |name: &str, rows| {
            (
                name.to_string(),
                rows,
                10,
                format!("xxh3:{name}"),
                format!("md5:{name}"),
            )
        };
        assert_eq!(got, [logged("a.parquet", 3), logged("b.parquet", 4)]);
    }

    /// A worker keeps the columns of the chunk it read, and a chunk whose columns cannot be kept is not completed.
    #[test]
    fn a_worker_keeps_the_columns_of_its_chunk() {
        use crate::plan::{ChunkedPlan, ExtractionStrategy};
        let d = tempfile::tempdir().unwrap();
        let cfg = d.path().join("rivet.yaml");
        let store = crate::state::StateStore::open(cfg.to_str().unwrap()).unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination.path = Some(d.path().to_string_lossy().into_owned());
        let cp = ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: true,
            max_attempts: 1,
        };
        plan.strategy = ExtractionStrategy::Chunked(cp.clone());
        let (dest, _) = crate::pipeline::frame::RunnerFrame::open_shared(&plan).unwrap();
        let left = |run_id: &str, kept: Option<&str>| {
            let runs = store.chunk_runs();
            runs.open_chunk_run(&plan.progress_key(), run_id, "h", 1, &[(1, 9)])
                .unwrap();
            let columns = crate::state::ReadColumns::of_run(&store, run_id);
            if let Some(kept) = kept {
                columns.keep(kept).unwrap();
            }
            let idle = crate::pipeline::chunked::IdleSources::new(crate::pipeline::TEST_ENGINES);
            idle.give(Box::new(three_ids()));
            let fan = crate::pipeline::fan_in::FanIn::default();
            let progress = crate::pipeline::progress::ChunkProgress::new("orders", 1);
            parallel_checkpoint::Worker {
                run: parallel_checkpoint::ChunkRun {
                    state_ref: store.state_ref(),
                    run_id,
                    plan: &plan,
                    cp: &cp,
                },
                dest: &**dest,
                tally: &Default::default(),
                idle_sources: &idle,
                fan: &fan,
                fingerprint: &Default::default(),
                streamed_rows: &Default::default(),
                pb: progress.handle(),
                semaphore: &crate::resource::Semaphore::new(1),
            }
            .work();
            let tasks = store
                .chunk_tasks()
                .list_chunk_tasks_for_run(run_id)
                .unwrap();
            runs.finalize_chunk_run_completed(run_id).unwrap();
            (tasks[0].status.clone(), columns.kept().unwrap().unwrap())
        };
        let (status, kept) = left("r1", None);
        assert_eq!(status, "completed");
        assert!(kept.contains("\"id\""), "{kept}");
        let (status, kept) = left("r2", Some("no columns"));
        assert_ne!(status, "completed");
        assert_eq!(kept, "no columns");
    }

    /// A source that streams three `id` rows whatever the query.
    fn three_ids() -> crate::source::catalog::scripted::ScriptedSource {
        use arrow::datatypes::{DataType, Field, Schema};
        crate::source::catalog::scripted::ScriptedSource::default().export_with(|request, sink| {
            let column = crate::types::SourceColumn::simple("id", "bigint", false);
            let int = crate::types::RivetType::Int64;
            let read = [crate::types::TypeMapping::from_source(&column, int)];
            request.tell(&|_| Ok(read.to_vec()), None)?;
            let id = Field::new("id", DataType::Int64, false);
            let schema = std::sync::Arc::new(Schema::new(vec![id]));
            sink.on_schema(schema.clone())?;
            let ids = arrow::array::Int64Array::from(vec![1, 2, 3]);
            sink.on_batch(
                &arrow::record_batch::RecordBatch::try_new(schema, vec![std::sync::Arc::new(ids)])
                    .map_err(anyhow::Error::uncoded)?,
            )
        })
    }
}
