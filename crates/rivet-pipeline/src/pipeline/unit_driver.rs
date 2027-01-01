//! **Layer: Execution** - the read-unit driver (ADR-0042 D1): the one order a unit is read, sealed and committed in.

use crate::pipeline::commit;
use crate::pipeline::manifest_writer;
use crate::pipeline::open_columns::TypesFrom;
use crate::pipeline::summary;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;

use crate::destination::Destination;
use crate::error::Result;
use crate::pipeline::RunSummary;
use crate::pipeline::commit::{Observations, PartKind, PartRecord, UnitChecksums, UnitId};
use crate::pipeline::fan_in::{self, FanIn};
use crate::pipeline::frame::RunnerFrame;
use crate::pipeline::progress::ChunkProgressHandle;
use crate::pipeline::restore::Window;
use crate::pipeline::sink::{ExportSink, PipelinedSink};
use crate::plan::{ChunkedPlan, ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
use crate::source::{self, Source};
use crate::state::StateStore;
use crate::types::CursorState;
use rivet_core::facade::runner::{BatchRunner, UnitPhase};

/// The runner the dispatch takes for `plan`.
pub(super) fn runner_of(plan: &ResolvedRunPlan) -> BatchRunner {
    match &plan.strategy {
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => BatchRunner::Single,
        ExtractionStrategy::Chunked(_) => {
            match (
                plan.strategy.requires_parallel_execution(),
                plan.strategy.is_resumable(),
            ) {
                (false, false) => BatchRunner::ChunkedSequential,
                (true, false) => BatchRunner::ChunkedParallel,
                (false, true) => BatchRunner::ChunkedSequentialCheckpoint,
                (true, true) => BatchRunner::ChunkedParallelCheckpoint,
            }
        }
        ExtractionStrategy::Keyset(kp) => {
            if kp.fans_out() {
                BatchRunner::KeysetParallel
            } else {
                BatchRunner::KeysetSequential
            }
        }
    }
}

/// Reaching a crash point of the unit order.
pub(super) trait ReachPhase {
    /// Reach this phase: every test hook armed for it fires here, and nowhere else.
    fn reach(self);
}

impl ReachPhase for UnitPhase {
    fn reach(self) {
        #[cfg(test)]
        reached::note(self);
        crate::test_hook::maybe_panic_at(self.hook());
        if self.blocks() {
            crate::test_hook::maybe_block_at(self.hook());
        }
    }
}

/// What a sealed unit leaves for its runner: the last cursor value its sink saw.
pub(super) struct SealedUnit {
    pub(super) last_cursor_value: Option<String>,
}

/// Read one whole-run unit through `src` and commit its parts; `None` when the source held no row.
pub(super) fn drive_unit(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    (state, types): (Option<&StateStore>, TypesFrom<'_>),
    request: &source::ExportRequest<'_>,
) -> Result<Option<SealedUnit>> {
    let mut read = |request: &source::ExportRequest<'_>| read_unit(src, plan, request, Feed::Whole);
    let mut sink = match types {
        TypesFrom::Question => read(request)?,
        TypesFrom::Read(judging) => judging.over(plan, summary, request, read)?,
    };

    sink.drain_observations_into(&mut summary.ledger);

    log::info!(
        "export '{}': {} rows written",
        plan.export_name,
        sink.total_rows
    );

    if sink.total_rows == 0 {
        log::info!("export '{}': no data to export", plan.export_name);
        return Ok(None);
    }

    let frame = RunnerFrame::open(plan)?;
    let (dest, ext) = (frame.dest, frame.ext);
    let ext = ext.as_str();

    let stamp = seeded!(
        "part-named-by-the-clock",
        chrono::Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string(),
        summary::run_scoped_stamp(&summary.run_id, &plan.export_name)
    );

    if seeded!("cursor-stored-before-the-part-is-written", true, false)
        && let (Some(v), Some(st)) = (&sink.cursor.last, state)
    {
        st.cursors().update_with_column(&plan.progress_key(), v)?;
    }
    let (parts, wrote) = commit::write_sink_parts(
        dest.as_ref(),
        &mut sink,
        plan.validate.then_some(plan.format),
        |idx, count| part_file_name(&plan.export_name, &stamp, idx, count, ext),
    );
    let checksums = wrote.map(|()| sink.take_checksums());
    fan_in::commit_unit(
        plan,
        summary,
        state,
        UnitId::Run,
        parts,
        |part_index| PartKind::File { part_index },
        Default::default(),
        checksums,
        |_| Ok(()),
    )?;

    Ok(Some(SealedUnit {
        last_cursor_value: sink.cursor.last,
    }))
}

/// How a unit's rows reach its sink: the pipelined writer a whole run may use, a chunk's plain sink ticking the progress bar, or a seek page's plain sink.
enum Feed<'a> {
    Whole,
    Chunk(RowTicks<'a>),
    Page,
}

/// The progress handle and the run-wide streamed-row counter a chunk's sink ticks.
pub(super) type RowTicks<'a> = (&'a ChunkProgressHandle, &'a Arc<AtomicI64>);

/// Read a unit's rows into a sink, reach [`UnitPhase::SourceRead`], then finish the writer.
fn read_unit(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    request: &source::ExportRequest<'_>,
    feed: Feed<'_>,
) -> Result<ExportSink> {
    finish_read(read_into_sink(src, plan, request, feed)?)
}

/// Reach [`UnitPhase::SourceRead`] for a sink whose rows are all read, then finish its writer.
fn finish_read(mut sink: ExportSink) -> Result<ExportSink> {
    UnitPhase::SourceRead.reach();
    sink.parts.finish_writer()?;
    Ok(sink)
}

/// Stream the request's rows into a sink, the pipelined writer when it is on; a failed read is refused by code where a code fits.
fn read_into_sink(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    request: &source::ExportRequest<'_>,
    feed: Feed<'_>,
) -> Result<ExportSink> {
    let refuse = |e| refuse_an_incomparable_cursor(e, request.cursor, plan);
    match feed {
        Feed::Whole => {
            if PipelinedSink::enabled() {
                let mut psink = PipelinedSink::spawn(plan)?;
                let export_result = source::read_export(src, request, &mut psink);
                let sink = psink.finish()?;
                export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
                return Ok(sink);
            }
            let mut sink = ExportSink::new(plan)?;
            let export_result = source::read_export(src, request, &mut sink);
            export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
            Ok(sink)
        }
        Feed::Chunk((handle, streamed)) => {
            let mut sink =
                ExportSink::new(plan)?.with_row_progress(handle.clone(), Arc::clone(streamed));
            let export_result = source::read_export(src, request, &mut sink);
            export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
            rest_the_source(plan, &sink);
            Ok(sink)
        }
        Feed::Page => {
            let mut sink = ExportSink::new(plan)?;
            source::read_export(src, request, &mut sink)?;
            rest_the_source(plan, &sink);
            Ok(sink)
        }
    }
}

/// Pause for `tuning.throttle_ms` after a chunk or page, once its read is closed at the source.
fn rest_the_source(plan: &ResolvedRunPlan, sink: &ExportSink) {
    std::thread::sleep(
        plan.tuning
            .pause_after(sink.total_rows, sink.shape.schema.as_ref()),
    );
}

/// A chunk of a chunked export: its index, its key window, and the step its runner runs before the chunk's parts are written.
#[derive(Clone, Copy, Debug)]
pub(super) struct ChunkSpec {
    pub(super) index: i64,
    pub(super) start: i64,
    pub(super) end: i64,
    pub(super) run_mark: u64,
    pub(super) before_write: Option<fn() -> Result<()>>,
}

impl ChunkSpec {
    /// The chunk `index` of `run_id` over `start..=end`, with `before_write` run before its parts are written.
    pub(super) fn new(
        run_id: &str,
        (index, start, end): (i64, i64, i64),
        before_write: Option<fn() -> Result<()>>,
    ) -> Self {
        Self {
            index,
            start,
            end,
            run_mark: commit::run_mark(run_id),
            before_write,
        }
    }
}

/// Where a chunk's parts land: a destination opened for the chunk, or the run's shared one.
pub(super) enum ChunkDest<'a> {
    Fresh,
    Shared(&'a dyn Destination),
}

/// Where a chunk's schema fingerprint goes: the run summary (first wins) or a cell the workers share.
pub(super) enum Fingerprint<'a> {
    Summary(&'a mut RunSummary),
    Shared(&'a std::sync::OnceLock<String>),
}

impl Fingerprint<'_> {
    /// Record the fingerprint of `schema`.
    fn record(self, schema: &arrow::datatypes::Schema) {
        match self {
            Fingerprint::Summary(summary) => {
                manifest_writer::record_run_schema_fingerprint(summary, schema);
            }
            Fingerprint::Shared(cell) => {
                cell.get_or_init(|| {
                    crate::state::schema_fingerprint(&crate::state::arrow_schema_to_columns(schema))
                });
            }
        }
    }
}

/// A chunk read, written and not yet committed: its rows, durable parts, shape and the verdict of its write.
pub(super) struct SealedChunk {
    rows: i64,
    parts: Vec<PartRecord>,
    shape: Observations,
    checksums: Result<UnitChecksums>,
}

/// A sealed chunk whose write succeeded.
pub(super) struct Landed {
    rows: i64,
    parts: Vec<PartRecord>,
    shape: Observations,
    checksums: UnitChecksums,
}

/// A chunk whose rows are all read through the source, its writer not yet finished.
pub(super) struct ReadChunk {
    sink: ExportSink,
    chunk: ChunkSpec,
}

/// Read one chunk through `src` and write its parts; an empty chunk writes none.
pub(super) fn drive_chunk(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    cp: &ChunkedPlan,
    chunk: ChunkSpec,
    dest: ChunkDest<'_>,
    ticks: RowTicks<'_>,
    fingerprint: Fingerprint<'_>,
) -> Result<SealedChunk> {
    read_chunk(src, plan, cp, chunk, ticks)?.seal(plan, dest, fingerprint)
}

/// Read one chunk's rows through `src`: the source is done with once this returns.
pub(super) fn read_chunk(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    cp: &ChunkedPlan,
    chunk: ChunkSpec,
    ticks: RowTicks<'_>,
) -> Result<ReadChunk> {
    let query = crate::plan::partition::build_chunk_query_sql(
        &plan.base_query,
        &cp.column,
        chunk.start,
        chunk.end,
        cp.by_days.is_some(),
        plan.sql_engine()?,
    )?;
    let tuning = plan.tuning.without_pauses();
    let request =
        source::ExportRequest::wrapped(&query, &plan.base_query, &tuning, &plan.column_overrides)
            .with_catalog_hint_query(plan.catalog_query.as_deref());
    let sink = read_into_sink(src, plan, &request, Feed::Chunk(ticks))?;
    Ok(ReadChunk { sink, chunk })
}

impl ReadChunk {
    /// Finish the chunk's writer and write its parts; an empty chunk writes none.
    pub(super) fn seal(
        self,
        plan: &ResolvedRunPlan,
        dest: ChunkDest<'_>,
        fingerprint: Fingerprint<'_>,
    ) -> Result<SealedChunk> {
        let Self { sink, chunk } = self;
        let mut sink = finish_read(sink)?;
        if let Some(schema) = sink.shape.schema.as_deref() {
            fingerprint.record(schema);
        }
        let rows = rows_as_i64(sink.total_rows)?;
        if sink.is_empty() {
            return Ok(SealedChunk {
                rows,
                parts: Vec::new(),
                shape: sink.take_shape(),
                checksums: Ok(sink.take_checksums()),
            });
        }
        if let Some(before_write) = chunk.before_write {
            before_write()?;
        }
        let opened;
        let (dest, ext) = match dest {
            ChunkDest::Fresh => {
                opened = RunnerFrame::open_unguarded(plan)?;
                (opened.dest.as_ref(), opened.ext.clone())
            }
            ChunkDest::Shared(shared) => (shared, RunnerFrame::extension(plan)),
        };
        let base =
            commit::chunk_part_filename(chunk.run_mark, &plan.export_name, chunk.index, &ext);
        let (parts, wrote) = commit::write_sink_parts(
            dest,
            &mut sink,
            plan.validate.then_some(plan.format),
            |idx, count| commit::part_indexed_name(&base, idx, count),
        );
        let shape = sink.take_shape();
        Ok(SealedChunk {
            rows,
            parts,
            shape,
            checksums: wrote.map(|()| sink.take_checksums()),
        })
    }
}

/// Commit a chunk's parts, shape and verdict as the chunk unit, then run its `checkpoint`.
fn commit_chunk(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    index: i64,
    sealed: (Vec<PartRecord>, Observations, Result<UnitChecksums>),
    checkpoint: impl FnOnce(&RunSummary) -> Result<()>,
) -> Result<()> {
    let (parts, shape, outcome) = sealed;
    fan_in::commit_unit(
        plan,
        summary,
        state,
        UnitId::Chunk(index),
        parts,
        |_| PartKind::Chunk { chunk_index: index },
        shape,
        outcome,
        checkpoint,
    )
}

/// Record the parts a failed chunk left durable under unit `index` and return its failure.
pub(super) fn commit_debris(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    index: i64,
    debris: Vec<PartRecord>,
    failure: anyhow::Error,
) -> Result<()> {
    commit_chunk(
        plan,
        summary,
        state,
        index,
        (debris, Observations::default(), Err(failure)),
        |_| Ok(()),
    )
}

/// One keyset page: the key it seeks from, the page size, and the optional inclusive upper bound of a range worker.
#[derive(Clone, Copy)]
pub(crate) struct PageSpec<'a> {
    pub(crate) key_plan: &'a IncrementalCursorPlan,
    pub(crate) size: usize,
    pub(crate) cursor: Option<&'a str>,
    pub(crate) upper: Option<&'a str>,
}

/// One keyset page a sink read and sealed, ready to commit.
pub(crate) struct KeysetPage {
    pub(crate) rows: usize,
    pub(crate) observed: Observations,
    pub(crate) next_cursor: Option<String>,
    pub(crate) first_cursor: Option<String>,
    pub(crate) checksums: UnitChecksums,
}

/// The parts a page read made durable, and the page (`None` when empty) or the error that stopped it.
pub(crate) type PageRead = (Vec<PartRecord>, Result<Option<KeysetPage>>);

/// A keyset page whose rows are all read through the source and its writer finished.
pub(crate) struct ReadPage {
    sink: ExportSink,
}

/// Write the parts of a page that was `read` to `dest` named by `part_base`; an empty or a failed page writes none.
pub(crate) fn seal_page(
    read: Result<Option<ReadPage>>,
    plan: &ResolvedRunPlan,
    dest: &dyn Destination,
    part_base: &str,
) -> PageRead {
    match read {
        Ok(Some(read)) => read.seal(plan, dest, part_base),
        Ok(None) => (Vec::new(), Ok(None)),
        Err(e) => (Vec::new(), Err(e)),
    }
}

/// Read one seek page's rows through `src`; `None` when the page is empty.
pub(crate) fn read_page(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    spec: PageSpec<'_>,
) -> Result<Option<ReadPage>> {
    let cursor_state = spec.cursor.map(|v| CursorState {
        export_name: plan.export_name.clone(),
        last_cursor_value: Some(v.to_string()),
        last_run_at: None,
        cursor_column: None,
    });
    let (key_rest, key_range) = match &plan.strategy {
        ExtractionStrategy::Keyset(k) => (k.key_rest.as_slice(), k.fans_out()),
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::TimeWindow { .. } => (&[][..], false),
    };
    let tuning = plan.tuning.without_pauses();
    let request =
        source::ExportRequest::unwrapped(&plan.base_query, &tuning, &plan.column_overrides)
            .with_catalog_hint_query(plan.catalog_query.as_deref())
            .with_incremental(Some(spec.key_plan))
            .with_cursor(cursor_state.as_ref())
            .with_upper_bound(spec.upper)
            .with_key_rest(key_rest)
            .with_key_range(key_range)
            .with_page_limit(spec.size);
    let sink = read_into_sink(src, plan, &request, Feed::Page)?;
    let sink = finish_read(sink)?;
    if sink.total_rows == 0 {
        return Ok(None);
    }
    Ok(Some(ReadPage { sink }))
}

/// More rows than one window of a finished run holds.
const WHOLE_WINDOW: usize = 2_000_000_000;

/// Read the rows of a finished run's `window` again through `src`; `None` when the source holds none.
pub(super) fn read_window(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    window: &Window,
) -> Result<Option<ReadPage>> {
    let read = |src: &mut dyn Source, request: &source::ExportRequest<'_>| {
        let sink = finish_read(read_into_sink(src, plan, request, Feed::Page)?)?;
        Ok((sink.total_rows > 0).then_some(ReadPage { sink }))
    };
    let (lo, hi) = match window {
        Window::Chunk { start, end, .. } => {
            let cp = crate::pipeline::chunked::chunked_plan(plan)?;
            let query = crate::plan::partition::build_chunk_query_sql(
                &plan.base_query,
                &cp.column,
                *start,
                *end,
                cp.by_days.is_some(),
                plan.sql_engine()?,
            )?;
            let request = source::ExportRequest::wrapped(
                &query,
                &plan.base_query,
                &plan.tuning,
                &plan.column_overrides,
            )
            .with_catalog_hint_query(plan.catalog_query.as_deref());
            return read(src, &request);
        }
        Window::Page { lo, hi } | Window::Run { lo, hi } => (lo.as_deref(), hi.as_str()),
    };
    if let ExtractionStrategy::Keyset(kp) = &plan.strategy {
        let spec = PageSpec {
            key_plan: &crate::pipeline::keyset::pages::key_plan_of(kp),
            size: WHOLE_WINDOW,
            cursor: lo,
            upper: Some(hi),
        };
        return read_page(src, plan, spec);
    }
    let cursor = lo.map(|v| CursorState {
        export_name: plan.export_name.clone(),
        last_cursor_value: Some(v.to_string()),
        last_run_at: None,
        cursor_column: None,
    });
    let request =
        source::ExportRequest::unwrapped(&plan.base_query, &plan.tuning, &plan.column_overrides)
            .with_catalog_hint_query(plan.catalog_query.as_deref())
            .with_incremental(plan.strategy.incremental_plan())
            .with_cursor(cursor.as_ref())
            .with_upper_bound(Some(hi));
    read(src, &request)
}

impl ReadPage {
    /// The fingerprint of the columns the page was read under, as a manifest records it.
    pub(super) fn columns(&self) -> Option<String> {
        let schema = self.sink.shape.schema.as_deref()?;
        Some(crate::state::schema_fingerprint(
            &crate::state::arrow_schema_to_columns(schema),
        ))
    }

    /// Write the page's parts to `dest`; a failed write still returns the parts that landed.
    pub(crate) fn seal(
        self,
        plan: &ResolvedRunPlan,
        dest: &dyn Destination,
        part_base: &str,
    ) -> PageRead {
        let mut sink = self.sink;
        let rows = sink.total_rows;
        let observed = sink.take_observations();
        let (parts, wrote) = commit::write_sink_parts(
            dest,
            &mut sink,
            plan.validate.then_some(plan.format),
            |idx, count| commit::part_indexed_name(part_base, idx, count),
        );
        let page = wrote.map(|()| {
            Some(KeysetPage {
                rows,
                observed,
                next_cursor: sink.effective_cursor(),
                first_cursor: sink.cursor.first.clone(),
                checksums: sink.take_checksums(),
            })
        });
        (parts, page)
    }
}

impl KeysetPage {
    /// Commit this page as unit `index` over its `parts`, then run `checkpoint`; only the last part carries the page's high-water key.
    pub(crate) fn commit(
        &mut self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        state: Option<&StateStore>,
        (index, parts): (i64, Vec<PartRecord>),
        checkpoint: impl FnOnce(&RunSummary) -> Result<()>,
    ) -> Result<()> {
        let n_parts = parts.len();
        let high_water = self.next_cursor.clone();
        fan_in::commit_unit(
            plan,
            summary,
            state,
            UnitId::Page(index),
            parts,
            |pi| PartKind::Page {
                page_index: index,
                cursor_high: page_part_cursor(pi, n_parts, &high_water),
            },
            std::mem::take(&mut self.observed),
            Ok(std::mem::take(&mut self.checksums)),
            checkpoint,
        )
    }
}

/// Record the parts a failed page left durable under unit `index` and return its failure.
pub(crate) fn commit_page_debris(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    state: Option<&StateStore>,
    index: i64,
    debris: Vec<PartRecord>,
    failure: anyhow::Error,
) -> Result<()> {
    fan_in::commit_unit(
        plan,
        summary,
        state,
        UnitId::Page(index),
        debris,
        |_| PartKind::Page {
            page_index: index,
            cursor_high: None,
        },
        Observations::default(),
        Err(failure),
        |_| Ok(()),
    )
}

/// The page's high-water key rides only on its LAST part: the point the whole page is committed.
fn page_part_cursor(pi: usize, n_parts: usize, high_water: &Option<String>) -> Option<String> {
    (pi + 1 == n_parts).then(|| high_water.clone()).flatten()
}

/// A row count as the `i64` the state store and the progress bar carry; a count past `i64::MAX` is refused by code.
fn rows_as_i64(rows: usize) -> Result<i64> {
    i64::try_from(rows).map_err(|_too_large| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("a chunk read {rows} rows, more than the state store can count"),
        )
    })
}

impl SealedChunk {
    /// The rows the chunk held, as the state store counts them.
    pub(super) fn rows(&self) -> i64 {
        self.rows
    }

    /// Commit this chunk inline: its parts and shape are recorded even when its write failed, then the failure is returned.
    pub(super) fn commit_inline(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        state: Option<&StateStore>,
        index: i64,
    ) -> Result<()> {
        commit_chunk(
            plan,
            summary,
            state,
            index,
            (self.parts, self.shape, self.checksums),
            |_| Ok(()),
        )
    }

    /// The chunk as landed, or its write failure with the parts it left behind appended to `debris`.
    pub(super) fn settle(self, debris: &mut Vec<PartRecord>) -> Result<Landed> {
        match self.checksums {
            Ok(checksums) => Ok(Landed {
                rows: self.rows,
                parts: self.parts,
                shape: self.shape,
                checksums,
            }),
            Err(e) => {
                debris.extend(self.parts);
                Err(e)
            }
        }
    }
}

impl Landed {
    /// The durable parts, in write order.
    pub(super) fn parts(&self) -> &[PartRecord] {
        &self.parts
    }

    /// The rows the chunk held, as the state store counts them.
    pub(super) fn rows(&self) -> i64 {
        self.rows
    }

    /// The durable parts, consumed.
    pub(super) fn into_parts(self) -> Vec<PartRecord> {
        self.parts
    }

    /// Commit the chunk as unit `index`, then run its `checkpoint`.
    pub(super) fn commit(
        self,
        plan: &ResolvedRunPlan,
        summary: &mut RunSummary,
        state: Option<&StateStore>,
        index: i64,
        checkpoint: impl FnOnce(&RunSummary) -> Result<()>,
    ) -> Result<()> {
        commit_chunk(
            plan,
            summary,
            state,
            index,
            (self.parts, self.shape, Ok(self.checksums)),
            checkpoint,
        )
    }

    /// Hand a chunk that wrote parts to the fan-in under unit `index`; an empty chunk leaves nothing to hand over.
    pub(super) fn give_to_fan(self, fan: &FanIn, index: i64) {
        if self.parts.is_empty() {
            return;
        }
        let unit = UnitId::Chunk(index);
        for rec in self.parts {
            fan.part(unit, rec);
        }
        fan.observe(self.shape);
        fan.contribute(unit, self.checksums);
    }
}

/// A part's file name, `<export>_<run stamp>`: a `_part<N>` suffix whenever the run seals more than one part.
fn part_file_name(
    export: &str,
    stamp: &str,
    part_idx: usize,
    part_count: usize,
    ext: &str,
) -> String {
    if part_count > 1 {
        format!("{export}_{stamp}_part{part_idx}.{ext}")
    } else {
        format!("{export}_{stamp}.{ext}")
    }
}

/// `err` as `RIVET_CONFIG_CURSOR_COLUMN_CASE` when the base query names the cursor column only in another case.
pub(super) fn refuse_a_cursor_case_miss(
    err: anyhow::Error,
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(cursor) = plan.strategy.cursor_extract_column() else {
        return err;
    };
    let Ok(columns) = src
        .catalog()
        .type_mappings(&plan.base_query, &plan.column_overrides)
    else {
        return err;
    };
    let names: Vec<&str> = columns.iter().map(|c| c.column_name.as_str()).collect();
    match seeded!(
        "cursor-case-uncoded",
        Ok(()),
        crate::types::refuse_cursor_case_miss(cursor, &names)
    ) {
        Err(refusal) => refusal,
        Ok(()) => err,
    }
}

/// `err` as `RIVET_STATE_CURSOR_INCOMPARABLE` when the source refused to convert a value while a stored cursor was compared.
pub(super) fn refuse_an_incomparable_cursor(
    err: anyhow::Error,
    cursor: Option<&crate::types::CursorState>,
    plan: &ResolvedRunPlan,
) -> anyhow::Error {
    let Some(value) = cursor.and_then(|c| c.last_cursor_value.as_deref()) else {
        return err;
    };
    if seeded!(
        "cursor-of-another-type-uncoded",
        true,
        !crate::error::retry::is_value_conversion(&err)
    ) {
        return err;
    }
    let column = plan
        .strategy
        .incremental_plan()
        .map(|p| p.column_for_storage_extract().to_string())
        .unwrap_or_default();
    let export = &plan.export_name;
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::STATE_CURSOR_INCOMPARABLE,
        format!(
            "export '{export}': the source refused the query that compares `{column}` with the stored \
             cursor `{value}`: {err:#}\n  \
             If `{value}` is not a value of `{column}` (the state was edited, or the column changed \
             type), every run stops here.\n  \
             Hint: `rivet state reset -c <config> --export {export}` starts `{column}` over with a full \
             pass."
        ),
    ))
}

/// The phases a thread reached, in order, for the tests that grade the unit order.
#[cfg(test)]
pub(super) mod reached {
    use crate::pipeline::unit_driver::UnitPhase;
    use std::cell::RefCell;

    thread_local! {
        static TRACE: RefCell<Vec<UnitPhase>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn note(phase: UnitPhase) {
        TRACE.with(|t| t.borrow_mut().push(phase));
    }

    /// Take and clear this thread's trace.
    pub(in crate::pipeline) fn take() -> Vec<UnitPhase> {
        TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
    }
}

#[cfg(test)]
mod tests {
    use crate::config::capability::RunnerCapabilities as _;
    use crate::config::{ExportMode, SourceType};
    use crate::destination::Destination;
    use crate::error::Result;
    use crate::pipeline::commit::{Observations, PartKind, PartRecord, UnitChecksums};
    use crate::pipeline::fan_in::FanIn;
    use crate::pipeline::open_columns::TypesFrom;
    use crate::pipeline::unit_driver::{
        ChunkDest, ChunkSpec, Fingerprint, PageRead, PageSpec, SealedChunk, commit_debris,
        commit_page_debris, drive_chunk, page_part_cursor, part_file_name, reached, read_page,
        refuse_an_incomparable_cursor, rows_as_i64, runner_of, seal_page,
    };
    use crate::pipeline::{RunSummary, chunked, single, unit_driver};
    use crate::plan::test_support::test_plan;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
    use crate::source::Source;
    use crate::state::StateStore;
    use rivet_core::facade::runner::{BatchRunner, UnitPhase};
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::AtomicI64;

    /// The hook names the env-surface pin list declares for the unit driver under `call`.
    fn pinned_hooks(call: &str) -> BTreeSet<String> {
        let pins = include_str!("../../../../tests/offline/harness_env_hygiene_guard.rs");
        let prefix = format!("\"crates/rivet-pipeline/src/pipeline/unit_driver.rs {call} \\\"");
        pins.lines()
            .filter_map(|l| l.trim().strip_prefix(prefix.as_str()))
            .filter_map(|rest| rest.split_once("\\\"").map(|(name, _)| name.to_string()))
            .collect()
    }

    #[test]
    fn a_phase_hook_is_the_env_pin_the_crash_cells_arm_and_only_the_pinned_parking_phase_parks() {
        let phases = UnitPhase::ALL;
        let hooks: Vec<&str> = phases.iter().map(|p| p.hook()).collect();
        let named: BTreeSet<String> = hooks.iter().map(|h| (*h).to_string()).collect();
        assert_eq!(
            named.len(),
            hooks.len(),
            "one distinct hook per phase: {hooks:?}"
        );
        assert_eq!(
            named,
            pinned_hooks("maybe_panic_at"),
            "the hooks are the pinned panic points"
        );
        let parking = pinned_hooks("maybe_block_at");
        assert!(
            parking.is_subset(&named),
            "a parking point is a phase hook: {parking:?}"
        );
        for &phase in phases {
            assert_eq!(
                phase.blocks(),
                parking.contains(phase.hook()),
                "{phase:?} parks exactly when its hook is a pinned block point"
            );
        }
    }

    /// A row count within `i64` converts as it is; one past it is refused by the run-invariant code.
    #[test]
    fn a_row_count_past_what_the_state_store_counts_is_refused() {
        assert_eq!(rows_as_i64(0).unwrap(), 0);
        assert_eq!(rows_as_i64(3).unwrap(), 3);
        if let Some(past) = usize::try_from(i64::MAX)
            .ok()
            .and_then(|m| m.checked_add(1))
        {
            crate::error::assert_coded(
                &rows_as_i64(past).unwrap_err(),
                "RIVET_INTERNAL_RUN_INVARIANT",
                6,
            );
        }
    }

    fn chunked(parallel: usize, checkpoint: bool) -> ExtractionStrategy {
        ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel,
            by_days: None,
            checkpoint,
            max_attempts: 1,
        })
    }

    fn keyset_with(parallel: usize, checkpoint: bool, incremental: bool) -> ExtractionStrategy {
        ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint,
            incremental,
            parallel,
            key_rest: Vec::new(),
        })
    }

    fn keyset(parallel: usize) -> ExtractionStrategy {
        keyset_with(parallel, false, false)
    }

    fn plan_of(strategy: ExtractionStrategy, engine: SourceType) -> ResolvedRunPlan {
        let mut plan = test_plan();
        plan.strategy = strategy;
        plan.source.source_type = engine;
        plan
    }

    #[test]
    fn the_dispatch_takes_the_runner_its_plan_names() {
        let sql = SourceType::Postgres;
        let cases = [
            (ExtractionStrategy::Snapshot, sql, BatchRunner::Single),
            (chunked(1, false), sql, BatchRunner::ChunkedSequential),
            (chunked(2, false), sql, BatchRunner::ChunkedParallel),
            (
                chunked(1, true),
                sql,
                BatchRunner::ChunkedSequentialCheckpoint,
            ),
            (
                chunked(2, true),
                sql,
                BatchRunner::ChunkedParallelCheckpoint,
            ),
            (keyset(0), sql, BatchRunner::KeysetSequential),
            (keyset(1), sql, BatchRunner::KeysetSequential),
            (keyset(2), sql, BatchRunner::KeysetParallel),
            (keyset(1), SourceType::Mongo, BatchRunner::KeysetSequential),
            (keyset(2), SourceType::Mongo, BatchRunner::KeysetParallel),
        ];
        for (strategy, engine, want) in cases {
            assert_eq!(
                runner_of(&plan_of(strategy, engine)),
                want,
                "{engine:?} {want:?}"
            );
        }
    }

    #[test]
    fn the_list_holds_exactly_the_runners_the_dispatch_reaches() {
        let mut reached = BTreeSet::new();
        for engine in SourceType::ALL {
            let mut strategies = vec![ExtractionStrategy::Snapshot];
            for parallel in 0..=3 {
                for flag in [false, true] {
                    strategies.push(chunked(parallel, flag));
                    for incremental in [false, true] {
                        strategies.push(keyset_with(parallel, flag, incremental));
                    }
                }
            }
            for strategy in strategies {
                reached.insert(runner_of(&plan_of(strategy, engine)).label());
            }
        }
        let listed: BTreeSet<&str> = BatchRunner::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(reached, listed);
    }

    /// The plans that run `runner`, each with the config mode that plans it.
    fn runs_of(runner: BatchRunner) -> Vec<(ResolvedRunPlan, ExportMode)> {
        let sql = SourceType::Postgres;
        let incremental = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        match runner {
            BatchRunner::Single => vec![
                (plan_of(ExtractionStrategy::Snapshot, sql), ExportMode::Full),
                (plan_of(incremental, sql), ExportMode::Incremental),
                (
                    plan_of(ExtractionStrategy::Snapshot, SourceType::Mongo),
                    ExportMode::Full,
                ),
            ],
            BatchRunner::ChunkedSequential => {
                vec![(plan_of(chunked(1, false), sql), ExportMode::Chunked)]
            }
            BatchRunner::ChunkedParallel => {
                vec![(plan_of(chunked(2, false), sql), ExportMode::Chunked)]
            }
            BatchRunner::ChunkedSequentialCheckpoint => {
                vec![(plan_of(chunked(1, true), sql), ExportMode::Chunked)]
            }
            BatchRunner::ChunkedParallelCheckpoint => {
                vec![(plan_of(chunked(2, true), sql), ExportMode::Chunked)]
            }
            BatchRunner::KeysetSequential => vec![
                (plan_of(keyset(1), sql), ExportMode::Chunked),
                (plan_of(keyset(1), SourceType::Mongo), ExportMode::Full),
            ],
            BatchRunner::KeysetParallel => vec![(plan_of(keyset(2), sql), ExportMode::Chunked)],
        }
    }

    /// Read one seek page through `src` and write its parts to `dest` named by `part_base`.
    fn drive_page(
        src: &mut dyn Source,
        plan: &ResolvedRunPlan,
        spec: PageSpec<'_>,
        dest: &dyn Destination,
        part_base: &str,
    ) -> PageRead {
        seal_page(read_page(src, plan, spec), plan, dest, part_base)
    }

    /// The phases, in table order, one three-row run of `plan` reaches through the dispatch and the job's cursor commit; the dispatch's error where it cannot run on the held source.
    fn traced(plan: &mut ResolvedRunPlan) -> std::result::Result<Vec<UnitPhase>, String> {
        let engines = crate::pipeline::TEST_ENGINES;
        let out = tempfile::tempdir().map_err(|e| e.to_string())?;
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let state = StateStore::open_in_memory().map_err(|e| e.to_string())?;
        let progress = state
            .progress()
            .claim(plan.progress_key())
            .map_err(|e| e.to_string())?;
        let mut summary = RunSummary::new(plan);
        let mut src: Box<dyn Source> = Box::new(streaming(3));
        let _ = reached::take();
        single::run_export(
            single::Reader {
                engines,
                src: &mut src,
                types: TypesFrom::Question,
            },
            &state,
            &progress,
            plan,
            &mut summary,
            "",
            chunked::ChunkSource::Precomputed(vec![(1, 3)]),
        )
        .map_err(|e| format!("{e:#}"))?;
        single::commit_incremental_cursor(&state, plan, &summary).map_err(|e| format!("{e:#}"))?;
        let trace = reached::take();
        Ok(UnitPhase::ALL
            .iter()
            .copied()
            .filter(|p| trace.contains(p))
            .collect())
    }

    /// Every runner's answer is the trace its dispatch leaves; a runner whose dispatch opens its own connection is untraced offline and has no crash cell.
    #[test]
    fn every_runner_reaches_exactly_the_phases_it_answers() {
        let mut untraced = Vec::new();
        for &runner in BatchRunner::ALL {
            for (mut plan, mode) in runs_of(runner) {
                assert_eq!(runner_of(&plan), runner, "{mode:?}");
                let answered: Vec<UnitPhase> = UnitPhase::ALL
                    .iter()
                    .copied()
                    .filter(|p| runner.reaches(*p, mode))
                    .collect();
                match traced(&mut plan) {
                    Ok(trace) => {
                        println!("{} {mode:?}: {trace:?}", runner.label());
                        assert_eq!(trace, answered, "{} in {mode:?}", runner.label());
                    }
                    Err(e) => {
                        println!("{} {mode:?}: untraced offline: {e}", runner.label());
                        untraced.push(runner);
                    }
                }
            }
        }
        for runner in &untraced {
            assert!(
                !runner.has_crash_cells(),
                "{runner:?} has crash cells and its dispatch did not run offline"
            );
        }
    }

    /// A source whose page is three rows over three distinct days of `d`.
    fn three_days() -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().export_with(|request, sink| {
            use arrow::datatypes::{DataType, Field, Schema};
            assert_eq!(request.tuning.throttle_ms, 0, "a page reads without pauses");
            let schema =
                std::sync::Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
            sink.on_schema(schema.clone())?;
            let days = arrow::array::Date32Array::from(vec![0, 1, 2]);
            sink.on_batch(
                &arrow::record_batch::RecordBatch::try_new(schema, vec![std::sync::Arc::new(days)])
                    .map_err(anyhow::Error::uncoded)?,
            )
        })
    }

    /// What the composite page asked the source for: the rest of the key, and whether the read was range-bounded.
    type PageAsk = std::sync::Arc<std::sync::Mutex<(Vec<String>, bool)>>;

    /// A source that streams two `(id, kind)` rows and records what the page asked for into `ask`.
    fn composite_page(ask: &PageAsk) -> crate::source::catalog::scripted::ScriptedSource {
        let ask = std::sync::Arc::clone(ask);
        crate::source::catalog::scripted::ScriptedSource::default().export_with(
            move |request, sink| {
                use arrow::datatypes::{DataType, Field, Schema};
                *ask.lock().unwrap() = (request.key_rest.to_vec(), request.key_range);
                let schema = std::sync::Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("kind", DataType::Utf8, false),
                ]));
                sink.on_schema(schema.clone())?;
                sink.on_batch(
                    &arrow::record_batch::RecordBatch::try_new(
                        schema,
                        vec![
                            std::sync::Arc::new(arrow::array::Int64Array::from(vec![1, 2])),
                            std::sync::Arc::new(arrow::array::StringArray::from(vec!["a", "z"])),
                        ],
                    )
                    .map_err(anyhow::Error::uncoded)?,
                )
            },
        )
    }

    /// A composite-key page asks the source for the rest of the key and stores the last row's key tuple.
    #[test]
    fn a_composite_key_page_reads_by_the_whole_key_and_stores_its_tuple() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: true,
            incremental: false,
            parallel: 1,
            key_rest: vec!["kind".into()],
        });
        let key = crate::plan::IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let ask: PageAsk = Default::default();
        let mut src = composite_page(&ask);
        let spec = |cursor, upper| PageSpec {
            key_plan: &key,
            size: 10,
            cursor,
            upper,
        };
        let read = read_page(&mut src, &plan, spec(None, None))
            .unwrap()
            .expect("a page with rows");
        let sink = read.sink;
        assert_eq!(ask.lock().unwrap().0, vec!["kind".to_string()]);
        assert!(
            !ask.lock().unwrap().1,
            "a sequential page is not a range worker's"
        );
        assert_eq!(sink.effective_cursor().as_deref(), Some(r#"["2","z"]"#));
        if let ExtractionStrategy::Keyset(k) = &mut plan.strategy {
            k.parallel = 4;
        }
        read_page(&mut src, &plan, spec(Some(r#"["0"]"#), Some(r#"["9"]"#))).unwrap();
        assert!(
            ask.lock().unwrap().1,
            "a parallel worker's page reads a lead-bounded range"
        );
    }

    /// `throttle_ms` for every batch's worth of a page is waited once the page is read.
    #[test]
    fn a_page_is_followed_by_the_pause_its_rows_earn() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.tuning.throttle_ms = 40;
        plan.tuning.batch_size = 1;
        plan.tuning.batch_size_memory_mb = None;
        let key = crate::plan::IncrementalCursorPlan {
            primary_column: "d".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let page = PageSpec {
            key_plan: &key,
            size: 10,
            cursor: None,
            upper: None,
        };
        let started = std::time::Instant::now();
        read_page(&mut three_days(), &plan, page).unwrap();
        assert!(started.elapsed() >= std::time::Duration::from_millis(120));
    }

    /// A page the sink rotated hands back the part that landed before a later part failed.
    #[test]
    fn a_page_that_fails_part_way_still_hands_back_its_durable_part() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.partition_rollover = Some(crate::plan::rollover::PartitionRollover {
            column: "d".into(),
            granularity: crate::config::load::Granularity::Day,
            cap: 1,
        });
        let key = crate::plan::IncrementalCursorPlan {
            primary_column: "d".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let dest = crate::pipeline::commit::tests::NthWriteFails::after(1);
        let (parts, page) = drive_page(
            &mut three_days(),
            &plan,
            PageSpec {
                key_plan: &key,
                size: 10,
                cursor: None,
                upper: None,
            },
            &dest,
            "k.parquet",
        );
        assert!(
            page.is_err(),
            "the refused second part is the page's outcome"
        );
        assert_eq!(
            parts
                .iter()
                .map(|p| p.file_name.as_str())
                .collect::<Vec<_>>(),
            vec!["k_p0.parquet"],
            "the durable first part must survive the failure"
        );
    }

    /// Only the last part of a page carries the page's high-water key; earlier parts and an unkeyed page carry none.
    #[test]
    fn only_a_pages_last_part_carries_its_high_water() {
        let hw = Some("42".to_string());
        assert_eq!(page_part_cursor(0, 3, &hw), None);
        assert_eq!(page_part_cursor(1, 3, &hw), None);
        assert_eq!(page_part_cursor(2, 3, &hw), hw);
        assert_eq!(page_part_cursor(0, 1, &hw), hw);
        assert_eq!(page_part_cursor(0, 1, &None), None);
    }

    use crate::pipeline::progress::ChunkProgress;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    /// A source that streams `n` `id` rows whatever the query.
    fn streaming(n: i64) -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().export_with(move |_, sink| {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            sink.on_schema(Arc::clone(&schema))?;
            if n == 0 {
                return Ok(());
            }
            let ids = Int64Array::from_iter_values(1..=n);
            sink.on_batch(
                &arrow::record_batch::RecordBatch::try_new(schema, vec![Arc::new(ids)])
                    .map_err(anyhow::Error::uncoded)?,
            )
        })
    }

    fn chunked_plan_for_tests() -> ChunkedPlan {
        ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: false,
            max_attempts: 1,
        }
    }

    fn drive(
        rows: i64,
        index: i64,
        dir: &std::path::Path,
        fingerprint: Fingerprint<'_>,
    ) -> Result<SealedChunk> {
        let mut plan = test_plan();
        plan.destination.path = Some(dir.to_string_lossy().into_owned());
        let progress = ChunkProgress::new("orders", 1);
        drive_chunk(
            &mut streaming(rows),
            &plan,
            &chunked_plan_for_tests(),
            ChunkSpec {
                index,
                start: 1,
                end: 10,
                run_mark: 0,
                before_write: None,
            },
            ChunkDest::Fresh,
            (&progress.handle(), &Arc::new(AtomicI64::new(0))),
            fingerprint,
        )
    }

    fn names_in(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_chunk_reaches_its_phases_in_the_order_the_driver_owns() {
        let out = tempfile::tempdir().unwrap();
        let plan = {
            let mut p = test_plan();
            p.destination.path = Some(out.path().to_string_lossy().into_owned());
            p
        };
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        let _ = reached::take();
        let sealed = drive(3, 7, out.path(), Fingerprint::Summary(&mut summary)).unwrap();
        assert_eq!(sealed.rows(), 3);
        assert_eq!(
            reached::take(),
            [UnitPhase::SourceRead],
            "the part is not durable before the driver writes it"
        );
        sealed.commit_inline(&plan, &mut summary, None, 7).unwrap();
        assert_eq!(
            reached::take(),
            [UnitPhase::FileWrite, UnitPhase::ManifestUpdate]
        );
        let names = names_in(out.path());
        assert_eq!(names.len(), 1, "one chunk, one part: {names:?}");
        assert!(names[0].starts_with("orders_"), "{names:?}");
        assert!(
            names[0].contains("_chunk7_"),
            "the part names its chunk: {names:?}"
        );
    }

    #[test]
    fn an_empty_chunk_writes_no_part_and_reaches_no_commit_phase() {
        let out = tempfile::tempdir().unwrap();
        let plan = test_plan();
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        let _ = reached::take();
        let sealed = drive(0, 0, out.path(), Fingerprint::Summary(&mut summary)).unwrap();
        assert_eq!(sealed.rows(), 0);
        assert!(names_in(out.path()).is_empty());
        sealed.commit_inline(&plan, &mut summary, None, 0).unwrap();
        assert_eq!(reached::take(), [UnitPhase::SourceRead]);
    }

    #[test]
    fn a_chunk_schema_fingerprint_is_the_first_one_the_run_saw() {
        let out = tempfile::tempdir().unwrap();
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        drive(1, 0, out.path(), Fingerprint::Summary(&mut summary)).unwrap();
        let first = summary.schema_fingerprint.clone();
        assert!(first.as_deref().is_some_and(|f| f.starts_with("xxh3:")));
        summary.schema_fingerprint = Some("xxh3:kept".into());
        drive(1, 1, out.path(), Fingerprint::Summary(&mut summary)).unwrap();
        assert_eq!(summary.schema_fingerprint.as_deref(), Some("xxh3:kept"));
        let cell = std::sync::OnceLock::new();
        drive(1, 2, out.path(), Fingerprint::Shared(&cell)).unwrap();
        assert_eq!(cell.get(), first.as_ref());
        drive(0, 3, out.path(), Fingerprint::Shared(&cell)).unwrap();
        assert_eq!(cell.get(), first.as_ref());
    }

    fn drive_one_page(rows: i64, dir: &std::path::Path) -> PageRead {
        let mut plan = plan_of(keyset(1), SourceType::Postgres);
        plan.destination.path = Some(dir.to_string_lossy().into_owned());
        let key = crate::plan::IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let frame = unit_driver::RunnerFrame::open(&plan).unwrap();
        drive_page(
            &mut streaming(rows),
            &plan,
            PageSpec {
                key_plan: &key,
                size: 10,
                cursor: None,
                upper: None,
            },
            frame.dest.as_ref(),
            "orders_page.parquet",
        )
    }

    #[test]
    fn a_page_reaches_source_read_once_its_rows_are_read_and_lands_its_parts() {
        let out = tempfile::tempdir().unwrap();
        let _ = reached::take();
        let (parts, page) = drive_one_page(3, out.path());
        let mut page = page.unwrap().expect("a page with rows");
        assert_eq!(page.rows, 3);
        assert_eq!(page.next_cursor.as_deref(), Some("3"));
        assert_eq!(page.first_cursor.as_deref(), Some("1"));
        assert_eq!(parts.len(), 1);
        assert_eq!(reached::take(), [UnitPhase::SourceRead]);
        let plan = plan_of(keyset(1), SourceType::Postgres);
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        page.commit(&plan, &mut summary, None, (4, parts), |_| Ok(()))
            .unwrap();
        assert_eq!(
            reached::take(),
            [UnitPhase::FileWrite, UnitPhase::ManifestUpdate]
        );
        assert_eq!(summary.total_rows, 3);
    }

    #[test]
    fn an_empty_page_is_none_and_writes_nothing() {
        let out = tempfile::tempdir().unwrap();
        let _ = reached::take();
        let (parts, page) = drive_one_page(0, out.path());
        assert!(parts.is_empty());
        assert!(page.unwrap().is_none());
        assert!(names_in(out.path()).is_empty());
        assert_eq!(reached::take(), [UnitPhase::SourceRead]);
    }

    fn part(name: &str) -> PartRecord {
        PartRecord {
            file_name: name.into(),
            rows: 1,
            bytes: 1,
            fingerprint: String::new(),
            md5: String::new(),
        }
    }

    #[test]
    fn a_failed_write_hands_its_parts_over_as_debris_and_a_good_one_lands() {
        let sealed = |checksums| SealedChunk {
            rows: 2,
            parts: vec![part("a.parquet"), part("b.parquet")],
            shape: Observations::default(),
            checksums,
        };
        let mut debris = Vec::new();
        let failed = sealed(Err(test_anyhow!("disk full"))).settle(&mut debris);
        assert_eq!(
            failed.err().map(|e| e.to_string()).as_deref(),
            Some("disk full")
        );
        let names: Vec<&str> = debris.iter().map(|p| p.file_name.as_str()).collect();
        assert_eq!(names, ["a.parquet", "b.parquet"]);
        let mut none = Vec::new();
        let landed = sealed(Ok(UnitChecksums::default()))
            .settle(&mut none)
            .unwrap();
        assert!(none.is_empty(), "a landed chunk leaves no debris");
        assert_eq!(landed.rows(), 2);
        assert_eq!(landed.parts().len(), 2);
        assert_eq!(landed.into_parts().len(), 2);
    }

    #[test]
    fn debris_is_recorded_and_the_failure_returned() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        let _ = reached::take();
        let err = commit_debris(
            &plan,
            &mut summary,
            None,
            4,
            vec![part("a.parquet")],
            test_anyhow!("boom"),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "boom");
        assert_eq!(
            reached::take(),
            [UnitPhase::FileWrite, UnitPhase::ManifestUpdate],
            "a part that is durable is recorded even when its chunk failed"
        );
    }

    #[test]
    fn page_debris_is_recorded_and_the_failure_returned() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        let _ = reached::take();
        let err = commit_page_debris(
            &plan,
            &mut summary,
            None,
            4,
            vec![part("a.parquet")],
            test_anyhow!("boom"),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "boom");
        assert_eq!(
            reached::take(),
            [UnitPhase::FileWrite, UnitPhase::ManifestUpdate],
            "a page part that is durable is recorded even when its page failed"
        );
    }

    #[test]
    fn a_landed_chunk_runs_its_checkpoint_after_its_parts_are_recorded() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let mut summary = RunSummary::stub_for_testing("r1", "orders");
        let landed = drive(2, 5, out.path(), Fingerprint::Summary(&mut summary))
            .unwrap()
            .settle(&mut Vec::new())
            .unwrap();
        let _ = reached::take();
        let mut seen = None;
        landed
            .commit(&plan, &mut summary, None, 5, |_| {
                seen = Some(reached::take());
                Ok(())
            })
            .unwrap();
        assert_eq!(
            seen,
            Some(vec![UnitPhase::FileWrite, UnitPhase::ManifestUpdate])
        );
    }

    #[test]
    fn a_landed_chunk_reaches_the_fan_only_when_it_wrote_a_part() {
        let out = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        for (rows, recorded) in [(2, true), (0, false)] {
            let mut summary = RunSummary::stub_for_testing("r1", "orders");
            let mut landed = drive(rows, 9, out.path(), Fingerprint::Summary(&mut summary))
                .unwrap()
                .settle(&mut Vec::new())
                .unwrap();
            landed.shape.column_max_bytes = [("id".to_string(), 8u64)].into();
            let fan = FanIn::default();
            landed.give_to_fan(&fan, 9);
            let _ = reached::take();
            fan.finish(&plan, &mut summary, None, None, PartKind::of_unit, |errs| {
                test_anyhow!("{errs:?}")
            })
            .unwrap();
            assert_eq!(
                reached::take().contains(&UnitPhase::FileWrite),
                recorded,
                "{rows} rows"
            );
            assert_eq!(
                summary.ledger.integrity.covered_units.len(),
                usize::from(recorded)
            );
            assert_eq!(
                summary.ledger.observed.column_max_bytes.get("id"),
                recorded.then_some(&8u64)
            );
        }
    }

    #[test]
    fn only_a_multi_part_run_suffixes_its_part_names() {
        assert_eq!(part_file_name("t", "ts", 0, 1, "parquet"), "t_ts.parquet");
        assert_eq!(
            part_file_name("t", "ts", 0, 2, "parquet"),
            "t_ts_part0.parquet"
        );
        assert_eq!(
            part_file_name("t", "ts", 2, 3, "parquet"),
            "t_ts_part2.parquet"
        );
    }

    #[test]
    fn only_a_conversion_error_over_a_stored_cursor_is_refused_by_code() {
        let plan = test_plan();
        let cursor = crate::types::CursorState {
            export_name: "orders".into(),
            last_cursor_value: Some("abc".into()),
            last_run_at: None,
            cursor_column: None,
        };
        let code = |e: &anyhow::Error| {
            e.downcast_ref::<crate::error::CodedError>()
                .map(|c| c.code())
        };
        let conversion = || {
            let code = crate::error::codes::SOURCE_QUERY_FAILED;
            let said = crate::error::CodedError::new(code, "ORA-01722: invalid number");
            anyhow::Error::new(said.refusing_value(true))
        };
        let refused = refuse_an_incomparable_cursor(conversion(), Some(&cursor), &plan);
        assert_eq!(code(&refused), Some("RIVET_STATE_CURSOR_INCOMPARABLE"));
        assert!(
            refused.to_string().contains("rivet state reset"),
            "{refused}"
        );
        let other = refuse_an_incomparable_cursor(
            test_anyhow!("ORA-00942: table or view does not exist"),
            Some(&cursor),
            &plan,
        );
        assert_eq!(code(&other), None);
        assert_eq!(other.to_string(), "ORA-00942: table or view does not exist");
        let first_run = refuse_an_incomparable_cursor(conversion(), None, &plan);
        assert_eq!(code(&first_run), Some("RIVET_SOURCE_QUERY_FAILED"));
    }
}
