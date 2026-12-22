//! **Layer: Execution** - the read-unit driver (ADR-0042 D1): the one order a unit is read, sealed and committed in.

use crate::config::capability::EngineCapabilities as _;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;

use super::RunSummary;
use super::commit::{Observations, PartKind, PartRecord, UnitChecksums, UnitId};
use super::fan_in::{self, FanIn};
use super::frame::RunnerFrame;
use super::progress::ChunkProgressHandle;
use super::sink::{ExportSink, PipelinedSink};
use crate::config::capability::{Capability, KeysetFanOut};
use crate::config::{ExportMode, SourceType};
use crate::destination::Destination;
use crate::error::Result;
use crate::plan::{ChunkedPlan, ExtractionStrategy, IncrementalCursorPlan, ResolvedRunPlan};
use crate::source::{self, Source};
use crate::state::StateStore;
use crate::types::CursorState;

/// The one table of crash points of the unit order, handed to `$callback` with `$carry` as `[$carry] <rows>`; the enum, its `ALL`, its hooks and the crash cells all unfold from it.
#[doc(hidden)]
#[macro_export]
macro_rules! for_each_unit_phase {
    ($callback:ident $(, $carry:tt)*) => {
        $callback! {
            [$($carry)*]
            /// The source stream is drained and the writer is not finished.
            SourceRead => after_source_read, parks: true;
            /// A part is durable at the destination and not yet in the manifest.
            FileWrite => after_file_write, parks: false;
            /// The part is in the manifest and the cursor is not advanced.
            ManifestUpdate => after_manifest_update, parks: false;
            /// The cursor is advanced and the run's last metric is not written.
            CursorCommit => after_cursor_commit, parks: false;
        }
    };
}

macro_rules! define_unit_phase {
    ([] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        /// A crash point of the unit order: variant `X` is the hook `after_<x>` of `RIVET_TEST_PANIC_AT`.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum UnitPhase {
            $($(#[doc = $doc])* $variant),+
        }

        impl UnitPhase {
            /// Every phase, in table order; the crash cells unfold this list.
            pub const ALL: &'static [UnitPhase] = &[$(UnitPhase::$variant),+];

            /// The `RIVET_TEST_PANIC_AT` hook of this phase.
            pub const fn hook(self) -> &'static str {
                match self {
                    $(UnitPhase::$variant => stringify!($hook)),+
                }
            }

            /// Whether a run can be parked here by `RIVET_TEST_BLOCK_AT`.
            pub const fn blocks(self) -> bool {
                match self {
                    $(UnitPhase::$variant => $parks),+
                }
            }
        }
    };
}

for_each_unit_phase!(define_unit_phase);

macro_rules! define_batch_runner {
    ($($(#[doc = $doc:literal])* $variant:ident => $label:literal;)+) => {
        /// A batch runner of the product: the arm the dispatch takes for a plan, and the axis the crash cells and the ledgers read.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum BatchRunner {
            $($(#[doc = $doc])* $variant),+
        }

        impl BatchRunner {
            /// Every runner the dispatch can take, in table order.
            pub const ALL: &'static [BatchRunner] = &[$(BatchRunner::$variant),+];

            /// The name a cell module, a ledger key and a ledger column carry for this runner.
            pub const fn label(self) -> &'static str {
                match self {
                    $(BatchRunner::$variant => $label),+
                }
            }
        }

/// Every engine x runner cell whose runner needs a capability, keyed `<engine>_<runner>` as a matrix's `runners:` names it; the engine column itself is the default runner.
pub fn runner_cells() -> Vec<(String, crate::config::capability_cells::CapabilityCell)> {
    SourceType::ALL
        .into_iter()
        .flat_map(|engine| {
            BatchRunner::ALL.iter().filter_map(move |runner| {
                runner.needs().map(|capability| {
                    (
                        format!("{}_{}", engine.label(), runner.label()),
                        crate::config::capability_cells::cell(engine, capability),
                    )
                })
            })
        })
        .collect()
}
    };
}

define_batch_runner! {
    /// One unit for the whole run: a full, incremental or time-window export.
    Single => "single";
    /// Key-range chunks, one after another.
    ChunkedSequential => "chunked_sequential";
    /// Key-range chunks across `parallel` workers.
    ChunkedParallel => "chunked_parallel";
    /// Key-range chunks one after another, with a checkpoint a rerun resumes from.
    ChunkedSequentialCheckpoint => "chunked_sequential_checkpoint";
    /// Key-range chunks across `parallel` workers, with a checkpoint a rerun resumes from.
    ChunkedParallelCheckpoint => "chunked_parallel_checkpoint";
    /// Keyset (seek) pages, one after another.
    KeysetSequential => "keyset_sequential";
    /// Keyset pages across `parallel` key-range workers on a SQL engine.
    KeysetParallel => "keyset_parallel";
    /// Keyset pages across `parallel` `_id`-range workers on MongoDB.
    MongoParallel => "mongo_parallel";
}

impl BatchRunner {
    /// The runner the dispatch takes for `plan`.
    pub fn of(plan: &ResolvedRunPlan) -> BatchRunner {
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
                match (kp.fans_out(), plan.source.source_type.keyset_fan_out()) {
                    (true, KeysetFanOut::IdRanges) => BatchRunner::MongoParallel,
                    (true, KeysetFanOut::KeyRanges) => BatchRunner::KeysetParallel,
                    (false, KeysetFanOut::KeyRanges | KeysetFanOut::IdRanges) => {
                        BatchRunner::KeysetSequential
                    }
                }
            }
        }
    }

    /// Whether the crash-point cells of `resilience_batch_crash` grade this runner; the others are graded by their own recovery cells.
    pub const fn has_crash_cells(self) -> bool {
        match self {
            BatchRunner::Single
            | BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::KeysetSequential => true,
            BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint
            | BatchRunner::KeysetParallel
            | BatchRunner::MongoParallel => false,
        }
    }

    /// The capability the runner's mode needs, or `None` for a runner the source family decides.
    pub(crate) fn needs(self) -> Option<Capability> {
        match self {
            BatchRunner::Single | BatchRunner::KeysetSequential => {
                Some(Capability::Mode(ExportMode::Full))
            }
            BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint => Some(Capability::Mode(ExportMode::Chunked)),
            BatchRunner::KeysetParallel | BatchRunner::MongoParallel => None,
        }
    }

    /// Whether the engine has this runner: the capability seam answers the runner's mode on it.
    pub fn runs_on(self, source: SourceType) -> bool {
        match self {
            BatchRunner::KeysetParallel => source.keyset_fan_out() == KeysetFanOut::KeyRanges,
            BatchRunner::MongoParallel => source.keyset_fan_out() == KeysetFanOut::IdRanges,
            BatchRunner::Single
            | BatchRunner::KeysetSequential
            | BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint => self
                .needs()
                .is_some_and(|capability| source.refusal(capability).is_none()),
        }
    }

    /// Whether a run of this runner in `mode` that writes a row reaches `phase`.
    pub const fn reaches(self, phase: UnitPhase, mode: ExportMode) -> bool {
        match phase {
            UnitPhase::SourceRead | UnitPhase::FileWrite | UnitPhase::ManifestUpdate => true,
            UnitPhase::CursorCommit => self.commits_cursor(mode),
        }
    }

    /// Whether a successful run of this runner in `mode` leaves a high-water the job commits as its cursor.
    const fn commits_cursor(self, mode: ExportMode) -> bool {
        match self {
            BatchRunner::Single => match mode {
                ExportMode::Incremental => true,
                ExportMode::Full
                | ExportMode::Chunked
                | ExportMode::TimeWindow
                | ExportMode::Cdc => false,
            },
            BatchRunner::KeysetSequential | BatchRunner::KeysetParallel => true,
            BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint
            | BatchRunner::MongoParallel => false,
        }
    }
}

impl UnitPhase {
    /// Reach this phase: every test hook armed for it fires here, and nowhere else.
    pub(super) fn reach(self) {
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
    state: Option<&StateStore>,
    request: &source::ExportRequest<'_>,
) -> Result<Option<SealedUnit>> {
    let mut sink = read_unit(src, plan, request, Feed::Whole)?;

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
        super::summary::run_scoped_stamp(&summary.run_id, &plan.export_name)
    );

    if seeded!("cursor-stored-before-the-part-is-written", true, false)
        && let (Some(v), Some(st)) = (&sink.last_cursor_value, state)
    {
        st.update_with_column(&plan.progress_key(), v)?;
    }
    let (parts, wrote) = super::commit::write_sink_parts(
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
        last_cursor_value: sink.last_cursor_value,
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
    sink.finish_writer()?;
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
                let export_result = src.export(request, &mut psink);
                let sink = psink.finish()?;
                export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
                return Ok(sink);
            }
            let mut sink = ExportSink::new(plan)?;
            let export_result = src.export(request, &mut sink);
            export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
            Ok(sink)
        }
        Feed::Chunk((handle, streamed)) => {
            let mut sink =
                ExportSink::new(plan)?.with_row_progress(handle.clone(), Arc::clone(streamed));
            let export_result = src.export(request, &mut sink);
            export_result.map_err(|e| refuse_a_cursor_case_miss(refuse(e), src, plan))?;
            Ok(sink)
        }
        Feed::Page => {
            let mut sink = ExportSink::new(plan)?;
            src.export(request, &mut sink)?;
            Ok(sink)
        }
    }
}

/// A chunk of a chunked export: its index, its key window, and the step its runner runs before the chunk's parts are written.
#[derive(Clone, Copy, Debug)]
pub(super) struct ChunkSpec {
    pub(super) index: i64,
    pub(super) start: i64,
    pub(super) end: i64,
    pub(super) before_write: Option<fn() -> Result<()>>,
}

impl ChunkSpec {
    /// The chunk `index` over `start..=end`, with `before_write` run before its parts are written.
    pub(super) fn new(
        index: i64,
        start: i64,
        end: i64,
        before_write: Option<fn() -> Result<()>>,
    ) -> Self {
        Self {
            index,
            start,
            end,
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
                super::manifest_writer::record_run_schema_fingerprint(summary, schema);
            }
            Fingerprint::Shared(cell) => {
                let columns = crate::state::arrow_schema_to_columns(schema);
                let _ = cell.set(crate::state::schema_fingerprint(&columns));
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
    );
    let request = source::ExportRequest::wrapped(
        &query,
        &plan.base_query,
        &plan.tuning,
        &plan.column_overrides,
    )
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
        if let Some(schema) = sink.dest_schema.as_deref() {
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
        let base = super::commit::chunk_part_filename(&plan.export_name, chunk.index, &ext);
        let (parts, wrote) = super::commit::write_sink_parts(
            dest,
            &mut sink,
            plan.validate.then_some(plan.format),
            |idx, count| super::commit::part_indexed_name(&base, idx, count),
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

/// Read one seek page through `src` and write its parts to `dest` named by `part_base`.
pub(crate) fn drive_page(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    spec: PageSpec<'_>,
    dest: &dyn Destination,
    part_base: &str,
) -> PageRead {
    match read_page(src, plan, spec) {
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
    let request =
        source::ExportRequest::unwrapped(&plan.base_query, &plan.tuning, &plan.column_overrides)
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

impl ReadPage {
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
        let (parts, wrote) = super::commit::write_sink_parts(
            dest,
            &mut sink,
            plan.validate.then_some(plan.format),
            |idx, count| super::commit::part_indexed_name(part_base, idx, count),
        );
        let page = wrote.map(|()| {
            Some(KeysetPage {
                rows,
                observed,
                next_cursor: sink.effective_cursor(),
                first_cursor: sink.first_cursor_value.clone(),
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

/// The kind a drained part is journaled under; every chunked part belongs to a chunk unit.
pub(super) fn chunk_part_kind(unit: UnitId) -> PartKind {
    match unit {
        UnitId::Chunk(chunk_index) => PartKind::Chunk { chunk_index },
        other @ (UnitId::Run | UnitId::Page(_) | UnitId::Range(_)) => {
            unreachable!("chunked parts are recorded under a chunk unit, not {other:?}")
        }
    }
}

/// A row count as the `i64` the state store and the progress bar carry; a count past `i64::MAX` is refused by code.
fn rows_as_i64(rows: usize) -> Result<i64> {
    i64::try_from(rows).map_err(|_| {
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
fn refuse_a_cursor_case_miss(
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
fn refuse_an_incomparable_cursor(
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
    use super::UnitPhase;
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
    use super::*;
    use crate::plan::test_support::test_plan;
    use std::collections::BTreeSet;

    /// The hook names the env-surface pin list declares for the unit driver under `call`.
    fn pinned_hooks(call: &str) -> BTreeSet<String> {
        let pins = include_str!("../../tests/offline/harness_env_hygiene_guard.rs");
        let prefix = format!("\"src/pipeline/unit_driver.rs {call} \\\"");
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

    #[test]
    fn every_phase_is_listed_once_and_its_hook_is_after_its_snake_case_name() {
        let names: Vec<String> = UnitPhase::ALL.iter().map(|p| format!("{p:?}")).collect();
        let distinct: BTreeSet<&String> = names.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "no phase is listed twice: {names:?}"
        );
        for (phase, name) in UnitPhase::ALL.iter().zip(&names) {
            let mut snake = String::new();
            for (i, ch) in name.chars().enumerate() {
                if ch.is_ascii_uppercase() && i > 0 {
                    snake.push('_');
                }
                snake.push(ch.to_ascii_lowercase());
            }
            assert_eq!(phase.hook(), format!("after_{snake}"), "{name}");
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

    #[test]
    fn a_runner_runs_on_the_engines_that_have_its_loop() {
        for kind in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ] {
            for &runner in BatchRunner::ALL {
                assert_eq!(
                    runner.runs_on(kind),
                    runner != BatchRunner::MongoParallel,
                    "{kind:?} {runner:?}"
                );
            }
        }
        for &runner in BatchRunner::ALL {
            let on_mongo = matches!(
                runner,
                BatchRunner::Single | BatchRunner::KeysetSequential | BatchRunner::MongoParallel
            );
            assert_eq!(runner.runs_on(SourceType::Mongo), on_mongo, "{runner:?}");
        }
    }

    #[test]
    fn every_runner_is_listed_once_under_its_own_label() {
        let labels: BTreeSet<&str> = BatchRunner::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(labels.len(), BatchRunner::ALL.len(), "{labels:?}");
        assert_eq!(
            BatchRunner::ALL.first().map(|r| r.label()),
            Some("single"),
            "the single runner leads the list"
        );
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
            (keyset(2), SourceType::Mongo, BatchRunner::MongoParallel),
        ];
        for (strategy, engine, want) in cases {
            assert_eq!(
                BatchRunner::of(&plan_of(strategy, engine)),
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
                reached.insert(BatchRunner::of(&plan_of(strategy, engine)).label());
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
            BatchRunner::MongoParallel => {
                vec![(plan_of(keyset(2), SourceType::Mongo), ExportMode::Full)]
            }
        }
    }

    /// The phases, in table order, one three-row run of `plan` reaches through the dispatch and the job's cursor commit; the dispatch's error where it cannot run on the held source.
    fn traced(plan: &mut ResolvedRunPlan) -> std::result::Result<Vec<UnitPhase>, String> {
        let engines = crate::engines::ENGINES;
        let out = tempfile::tempdir().map_err(|e| e.to_string())?;
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        let state = StateStore::open_in_memory().map_err(|e| e.to_string())?;
        let progress = state
            .claim(plan.progress_key())
            .map_err(|e| e.to_string())?;
        let mut summary = RunSummary::new(plan);
        let _ = reached::take();
        super::super::single::run_export(
            super::super::single::Reader {
                engines,
                src: &mut streaming(3),
            },
            &state,
            &progress,
            plan,
            &mut summary,
            "",
            super::super::chunked::ChunkSource::Precomputed(vec![(1, 3)]),
        )
        .map_err(|e| format!("{e:#}"))?;
        super::super::single::commit_incremental_cursor(&state, plan, &summary)
            .map_err(|e| format!("{e:#}"))?;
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
                assert_eq!(BatchRunner::of(&plan), runner, "{mode:?}");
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

    #[test]
    fn only_the_runners_the_crash_cells_drive_have_crash_cells() {
        let with: Vec<&str> = BatchRunner::ALL
            .iter()
            .filter(|r| r.has_crash_cells())
            .map(|r| r.label())
            .collect();
        assert_eq!(
            with,
            [
                "single",
                "chunked_sequential",
                "chunked_parallel",
                "keyset_sequential"
            ]
        );
    }

    /// A source whose page is three rows over three distinct days of `d`.
    fn three_days() -> crate::source::catalog::scripted::ScriptedSource {
        crate::source::catalog::scripted::ScriptedSource::default().export_with(|_, sink| {
            use arrow::datatypes::{DataType, Field, Schema};
            let schema =
                std::sync::Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
            sink.on_schema(schema.clone())?;
            let days = arrow::array::Date32Array::from(vec![0, 1, 2]);
            sink.on_batch(&arrow::record_batch::RecordBatch::try_new(
                schema,
                vec![std::sync::Arc::new(days)],
            )?)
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
                sink.on_batch(&arrow::record_batch::RecordBatch::try_new(
                    schema,
                    vec![
                        std::sync::Arc::new(arrow::array::Int64Array::from(vec![1, 2])),
                        std::sync::Arc::new(arrow::array::StringArray::from(vec!["a", "z"])),
                    ],
                )?)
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
            sink.on_batch(&arrow::record_batch::RecordBatch::try_new(
                schema,
                vec![Arc::new(ids)],
            )?)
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
        let frame = super::RunnerFrame::open(&plan).unwrap();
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
            fan.finish(
                &plan,
                &mut summary,
                None,
                None,
                |_, unit| chunk_part_kind(unit),
                |errs| test_anyhow!("{errs:?}"),
            )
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
    fn a_chunk_part_is_journaled_under_its_chunk() {
        assert!(matches!(
            chunk_part_kind(UnitId::Chunk(3)),
            PartKind::Chunk { chunk_index: 3 }
        ));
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
        let conversion = || test_anyhow!("ORA-01722: invalid number");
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
        assert_eq!(code(&first_run), None);
    }
}
