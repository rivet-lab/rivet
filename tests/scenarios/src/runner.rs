//! The runner matrices: what each export runner is, and the rows of docs/runner-coverage-matrix.yaml and docs/durability-ordering-matrix.yaml with the tests that grade them.

use rivet::pipeline::BatchRunner;

use crate::Guarantee;
use Graded::{Holds, Test};

/// One column of a runner matrix: a batch runner of the dispatch, or the change stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runner {
    Batch(BatchRunner),
    Cdc,
}

/// How a runner cuts what it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Whole,
    Windows,
    Keys,
    IdRanges,
    Stream,
}

/// What a runner is: how it cuts the source, whether workers share the cuts and whether a rerun resumes.
struct Traits {
    shape: Shape,
    parallel: bool,
    resumes: bool,
}

impl Runner {
    /// Every batch runner in dispatch order, then the change stream.
    pub fn all() -> Vec<Runner> {
        let batch = BatchRunner::ALL.iter().copied().map(Runner::Batch);
        batch.chain([Runner::Cdc]).collect()
    }

    /// The column's name in the matrix files.
    pub const fn label(self) -> &'static str {
        match self {
            Runner::Batch(runner) => runner.label(),
            Runner::Cdc => "cdc",
        }
    }

    /// What the runner is; a runner added to the product does not compile here without its answer.
    const fn traits(self) -> Traits {
        let (shape, parallel, resumes) = match self {
            Runner::Batch(BatchRunner::Single) => (Shape::Whole, false, false),
            Runner::Batch(BatchRunner::ChunkedSequential) => (Shape::Windows, false, false),
            Runner::Batch(BatchRunner::ChunkedParallel) => (Shape::Windows, true, false),
            Runner::Batch(BatchRunner::ChunkedSequentialCheckpoint) => {
                (Shape::Windows, false, true)
            }
            Runner::Batch(BatchRunner::ChunkedParallelCheckpoint) => (Shape::Windows, true, true),
            Runner::Batch(BatchRunner::KeysetSequential) => (Shape::Keys, false, true),
            Runner::Batch(BatchRunner::KeysetParallel) => (Shape::Keys, true, true),
            Runner::Batch(BatchRunner::MongoParallel) => (Shape::IdRanges, true, false),
            Runner::Cdc => (Shape::Stream, false, true),
        };
        Traits {
            shape,
            parallel,
            resumes,
        }
    }
}

/// The runners a row is about; the others have no cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    /// Every runner.
    Every,
    /// Every runner but the change stream.
    Batch,
    /// The change stream.
    Stream,
    /// The runner that reads the whole query at once.
    WholeQuery,
    /// A batch runner that reads the source in units.
    Units,
    /// A runner over key-range chunks.
    Windows,
    /// A runner over keyset pages.
    Keys,
    /// Keyset pages across parallel key ranges.
    KeyRanges,
    /// Parallel workers under one permit ceiling.
    SharedPermits,
    /// A runner that reads on after one unit failed.
    OutlivesAUnit,
    /// A batch runner a rerun resumes from a checkpoint.
    ResumableBatch,
    /// A runner a rerun resumes from a checkpoint or a stream position.
    Resumable,
    /// A runner that stores a cursor of a column.
    KeepsACursor,
    /// A runner that stores how far it delivered.
    AdvancesAPosition,
    /// A runner whose source has typed columns: every one but the MongoDB reader.
    TypedColumns,
    /// A runner MongoDB can take: every one but the chunked ones.
    NotWindowed,
}

impl Reach {
    /// The name in the matrix file.
    pub const fn label(self) -> &'static str {
        match self {
            Reach::Every => "every",
            Reach::Batch => "batch",
            Reach::Stream => "stream",
            Reach::WholeQuery => "whole_query",
            Reach::Units => "units",
            Reach::Windows => "windows",
            Reach::Keys => "keys",
            Reach::KeyRanges => "key_ranges",
            Reach::SharedPermits => "shared_permits",
            Reach::OutlivesAUnit => "outlives_a_unit",
            Reach::ResumableBatch => "resumable_batch",
            Reach::Resumable => "resumable",
            Reach::KeepsACursor => "keeps_a_cursor",
            Reach::AdvancesAPosition => "advances_a_position",
            Reach::TypedColumns => "typed_columns",
            Reach::NotWindowed => "not_windowed",
        }
    }

    /// Whether the row is about `runner`.
    pub fn holds(self, runner: Runner) -> bool {
        let traits = runner.traits();
        let stream = traits.shape == Shape::Stream;
        let units = !stream && traits.shape != Shape::Whole;
        match self {
            Reach::Every => true,
            Reach::Batch => !stream,
            Reach::Stream => stream,
            Reach::WholeQuery => traits.shape == Shape::Whole,
            Reach::Units => units,
            Reach::Windows => traits.shape == Shape::Windows,
            Reach::Keys => traits.shape == Shape::Keys,
            Reach::KeyRanges => traits.shape == Shape::Keys && traits.parallel,
            Reach::SharedPermits => {
                traits.parallel && matches!(traits.shape, Shape::Windows | Shape::Keys)
            }
            Reach::OutlivesAUnit => {
                stream || traits.parallel || (traits.shape == Shape::Windows && traits.resumes)
            }
            Reach::ResumableBatch => !stream && traits.resumes,
            Reach::Resumable => traits.resumes,
            Reach::KeepsACursor => matches!(traits.shape, Shape::Whole | Shape::Keys),
            Reach::AdvancesAPosition => traits.resumes || traits.shape == Shape::Whole,
            Reach::TypedColumns => traits.shape != Shape::IdRanges,
            Reach::NotWindowed => traits.shape != Shape::Windows,
        }
    }
}

/// A place in the code several runners pass through, so that the row's cells grade it for all of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seam {
    /// The plan of the chunks, made once for every chunked runner.
    ChunkPreamble,
    /// `RunnerFrame::open`, the only door to a batch destination.
    PartFrame,
    /// The sink every batch runner writes through.
    ExportSink,
    /// The part name made from the run's own tag.
    RunScopedName,
    /// The code around the dispatch of every export.
    JobWrapper,
    /// The code that ends every batch run.
    JobTail,
    /// The column plan graded before the dispatch.
    Admission,
    /// The engine's own conversion of a page of rows.
    RowConverter,
    /// The reader of the committed parts in `rivet load`.
    LoadParts,
    /// The one writer of a run's manifest copies.
    ManifestWriter,
    /// The manifest patch of `rivet repair`.
    RepairPatch,
}

impl Seam {
    /// The name in the matrix file.
    pub const fn label(self) -> &'static str {
        match self {
            Seam::ChunkPreamble => "chunk_preamble",
            Seam::PartFrame => "part_frame",
            Seam::ExportSink => "export_sink",
            Seam::RunScopedName => "run_scoped_name",
            Seam::JobWrapper => "job_wrapper",
            Seam::JobTail => "job_tail",
            Seam::Admission => "admission",
            Seam::RowConverter => "row_converter",
            Seam::LoadParts => "load_parts",
            Seam::ManifestWriter => "manifest_writer",
            Seam::RepairPatch => "repair_patch",
        }
    }

    /// Whether `runner` passes through the seam.
    pub fn covers(self, runner: Runner) -> bool {
        let traits = runner.traits();
        let stream = traits.shape == Shape::Stream;
        match self {
            Seam::ChunkPreamble => traits.shape == Shape::Windows,
            Seam::PartFrame => !stream,
            Seam::ExportSink => !stream,
            Seam::RunScopedName => !stream,
            Seam::JobWrapper => true,
            Seam::JobTail => !stream,
            Seam::Admission => !stream,
            Seam::RowConverter => !stream,
            Seam::LoadParts => true,
            Seam::ManifestWriter => true,
            Seam::RepairPatch => !stream && traits.shape != Shape::Whole,
        }
    }
}

/// The matrix a runner row belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerMatrix {
    Coverage,
    Durability,
}

impl RunnerMatrix {
    /// Both matrices.
    pub const ALL: [RunnerMatrix; 2] = [RunnerMatrix::Coverage, RunnerMatrix::Durability];

    /// The matrix file's name: `docs/<slug>-matrix.yaml`.
    pub const fn slug(self) -> &'static str {
        match self {
            RunnerMatrix::Coverage => "runner-coverage",
            RunnerMatrix::Durability => "durability-ordering",
        }
    }

    /// The comment block that opens the matrix file.
    pub const fn header(self) -> &'static str {
        match self {
            RunnerMatrix::Coverage => COVERAGE_HEADER,
            RunnerMatrix::Durability => DURABILITY_HEADER,
        }
    }
}

const COVERAGE_HEADER: &str = "\
# Runner-coverage matrix: every per-export feature is applied on every runner that can have it. Generated from tests/scenarios/src/runner.rs; do not edit.
# Columns: `BatchRunner::ALL` (crates/rivet-core/src/runner.rs), then the change stream.
# `reach:` names the runners a row is about; a runner outside it has no cell.
# `seam:` names a place in the code the runners with no cell pass through: the row's cells grade it for them.

";

const DURABILITY_HEADER: &str = "\
# Durability-ordering matrix: a delivery position (cursor, checkpoint, slot) advances only after the destination manifest is durable (ADR-0001). Generated from tests/scenarios/src/runner.rs; do not edit.
# Every test reads by the manifest, as `rivet load` does, never by a parquet glob, which hides an orphan part.
# Columns, `reach:` and `seam:` as in runner-coverage-matrix.yaml; `guarantee:` names a `Guarantee` of tests/scenarios/src/lib.rs that a crash body declares.

";

/// What grades a row for some runners.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Graded {
    Test(&'static str),
    Holds(Guarantee),
}

/// One row: the promise, the runners it is about, the seam that carries it for those with no cell, and the cells.
pub struct RunnerRow {
    pub matrix: RunnerMatrix,
    pub id: &'static str,
    pub what: &'static str,
    pub reach: Reach,
    pub seam: Option<Seam>,
    pub cells: &'static [(&'static [Runner], Graded)],
}

impl RunnerRow {
    /// What grades the row on `runner`; none for a runner the seam carries or the row is not about.
    pub fn graded(&self, runner: Runner) -> Option<Graded> {
        let mut cells = self.cells.iter();
        cells
            .find(|(runners, _)| runners.contains(&runner))
            .map(|&(_, graded)| graded)
    }

    /// What is wrong with the row over `runners`: a cell outside its reach, a runner graded twice, one with neither a cell nor the seam, or a seam no runner needs.
    pub fn faults(&self, runners: &[Runner]) -> Vec<String> {
        let mut faults = Vec::new();
        let mut carried = false;
        for &runner in runners {
            let cells = self.cells.iter().filter(|(on, _)| on.contains(&runner));
            let name = runner.label();
            match (self.reach.holds(runner), cells.count()) {
                (true, 1) | (false, 0) => {}
                (true, 0) if self.seam.is_some_and(|seam| seam.covers(runner)) => carried = true,
                (true, 0) => faults.push(format!("{}: {name} has no cell and no seam", self.id)),
                (false, _) => faults.push(format!("{}: {name} is outside its reach", self.id)),
                (true, _) => faults.push(format!("{}: {name} is graded twice", self.id)),
            }
        }
        if self.cells.is_empty() || carried != self.seam.is_some() {
            faults.push(format!("{}: no cell, or a seam no runner needs", self.id));
        }
        faults
    }
}

const SINGLE: Runner = Runner::Batch(BatchRunner::Single);
const CHUNKED: Runner = Runner::Batch(BatchRunner::ChunkedSequential);
const CHUNKED_PARALLEL: Runner = Runner::Batch(BatchRunner::ChunkedParallel);
const CHUNKED_CHECKPOINT: Runner = Runner::Batch(BatchRunner::ChunkedSequentialCheckpoint);
const CHUNKED_PARALLEL_CHECKPOINT: Runner = Runner::Batch(BatchRunner::ChunkedParallelCheckpoint);
const KEYSET: Runner = Runner::Batch(BatchRunner::KeysetSequential);
const KEYSET_PARALLEL: Runner = Runner::Batch(BatchRunner::KeysetParallel);
const MONGO_PARALLEL: Runner = Runner::Batch(BatchRunner::MongoParallel);
const CDC: Runner = Runner::Cdc;

/// Every row, in file order.
pub const RUNNER_ROWS: &[RunnerRow] = &[
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "failed_chunk_fails_the_run",
        what: "a chunk/worker that FAILS (not crashes) must fail the run rather than ship a short export. Measured 2026-08-03: disabling the sequential guard (`pending > 0`) left 14 live tests green while a run shipped 100 of 150 rows as SUCCESS; disabling BOTH parallel-checkpoint guards left 56 green. Every prior test injected a PANIC, and a panic never reaches a guard that only runs once the loop finishes — hence the RIVET_TEST_ERROR_AT=chunk_export:N hook these tests added.",
        reach: Reach::OutlivesAUnit,
        seam: None,
        cells: &[
            (
                &[CHUNKED_PARALLEL],
                Test("a_failed_chunk_must_fail_the_plain_parallel_run_not_ship_a_short_export"),
            ),
            (
                &[CHUNKED_CHECKPOINT],
                Test("a_failed_chunk_must_fail_the_run_not_ship_a_short_export"),
            ),
            (
                &[CHUNKED_PARALLEL_CHECKPOINT],
                Test("a_failed_chunk_must_fail_the_parallel_run_not_ship_a_short_export"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("parallel_keyset_worker_error_still_counts_the_durable_parts_postgres"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_worker_error_still_counts_the_durable_parts"),
            ),
            (
                &[CDC],
                Test("a_failed_part_upload_still_records_the_siblings_durable_part"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "adaptive_concurrency_governor",
        what: "the adaptive governor sheds parallel workers while the source is under pressure, down to `min_parallel`, and takes them back as the pressure eases; the run journal records each ParallelismAdjusted. It needs a runner whose workers share one permit ceiling. Which counter each engine and server version is sampled by is the engines' own tests, not this row",
        reach: Reach::SharedPermits,
        seam: None,
        cells: &[
            (
                &[CHUNKED_PARALLEL],
                Test("governor_backs_off_under_concurrent_write_pressure"),
            ),
            (
                &[CHUNKED_PARALLEL_CHECKPOINT],
                Test("checkpoint_governor_backs_off_under_concurrent_write_pressure"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("keyset_governor_backs_off_under_concurrent_write_pressure"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "schema_drift_gate",
        what: "on_schema_drift enforcement — a drifted schema under `fail` aborts (exit 4). Round-8: keyset + mongo_parallel had SILENTLY dropped it (exit 0 on drift) — each runner re-applied the gate by hand then. Since ADR-0028 the gate runs ONCE at the finalize_export seam from the ledger's drift schema; runners only FEED the schema they resolved (chunked feeds none — its gate is pre-chunk via check_from_type_mappings, ADR-0021). The test cells grade the feed + seam end-to-end.",
        reach: Reach::TypedColumns,
        seam: Some(Seam::ChunkPreamble),
        cells: &[
            (&[SINGLE], Test("schema_drift_removed_column_is_detected")),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("chunked_range_export_enforces_on_schema_drift_fail"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_export_enforces_on_schema_drift_fail"),
            ),
            (
                &[CDC],
                Test("mysql_cdc_retyped_column_refuses_under_fail_and_defers_not_drops"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "quality_gates",
        what: "the `quality:` block (row_count_min and max, null_ratio_max, unique_columns): every sink measures, the ledger merges the sinks and `finalize_export` grades the merge once, exit 3 for a failed gate. Each SQL cell duplicates a value across two middle chunks, pages or ranges, so a runner that fed one end of its run stays red",
        reach: Reach::Batch,
        seam: None,
        cells: &[
            (
                &[SINGLE],
                Test("quality_gate_fails_a_duplicate_on_the_single_runner"),
            ),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("quality_gate_fails_a_duplicate_split_across_chunks"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("quality_gate_fails_a_duplicate_split_across_checkpoint_chunks"),
            ),
            (
                &[KEYSET],
                Test("quality_gate_fails_a_duplicate_split_across_keyset_pages"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("quality_gate_fails_a_duplicate_split_across_parallel_keyset_ranges"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("quality_gate_fails_a_short_mongo_parallel_export"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "refused_run_keeps_refusing",
        what: "a run a post-data gate refused (quality content rule, on_schema_drift: fail) refuses again on every re-run until the cause is fixed: the next run must READ the rows again, never adopt the refused run's checkpoint and grade nothing. Three cycles, then the remedy, re-reading the destination and the state store (exit, _SUCCESS, declared rows, run_status, cursor).",
        reach: Reach::ResumableBatch,
        seam: None,
        cells: &[
            (
                &[CHUNKED_CHECKPOINT],
                Test("a_refused_chunked_checkpoint_run_keeps_refusing_a_duplicate_postgres"),
            ),
            (
                &[CHUNKED_PARALLEL_CHECKPOINT],
                Test(
                    "a_refused_parallel_chunked_checkpoint_run_keeps_refusing_a_duplicate_postgres",
                ),
            ),
            (
                &[KEYSET],
                Test("a_refused_keyset_checkpoint_run_keeps_refusing_a_duplicate_postgres"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test(
                    "a_refused_parallel_keyset_checkpoint_run_keeps_refusing_a_duplicate_postgres",
                ),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "shape_drift_warn",
        what: "detect_shape_drift — advisory warning when a string/binary column's max byte length grows past the factor. Applied once at the finalize_export seam from the ledger's max-merged shape bytes; every runner feeds its sinks' bytes (Observations via take_observations / take_shape). Each test widens ONE row in a MIDDLE chunk/page/range, so a runner that fed only its first or only its last sink stays RED.",
        reach: Reach::Batch,
        seam: None,
        cells: &[
            (&[SINGLE], Test("shape_drift_warns_on_the_single_runner")),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("shape_drift_warns_on_the_chunked_runner"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("shape_drift_warns_on_the_checkpoint_runner"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("shape_drift_warns_on_the_keyset_runner"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("shape_drift_warns_on_the_mongo_parallel_runner"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "skip_empty_status",
        what: "skip_empty: a run that delivered nothing (0 rows, 0 manifest parts) is recorded `skipped` with a skip_reason instead of `success`. Decided once by job.rs::ok_status after the runner returns, so no runner re-implements it; each test exports an EMPTY source and reads the status back from export_metrics.",
        reach: Reach::Batch,
        seam: None,
        cells: &[
            (&[SINGLE], Test("skip_empty_skips_on_the_single_runner")),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("skip_empty_skips_on_the_chunked_runner"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("skip_empty_skips_on_the_checkpoint_runner"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("skip_empty_skips_on_the_keyset_runner"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("skip_empty_skips_on_the_mongo_parallel_runner"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "value_checksum_form_b",
        what: "the per-column value checksums the sinks compute reach the destination manifest, so `rivet validate` can re-read the parts and verify the Parquet encoding. A runner feeds them under the same UnitId as the part they cover; a part whose unit gave no checksum suppresses the record",
        reach: Reach::Every,
        seam: None,
        cells: &[
            (&[SINGLE], Test("array_columns_reach_the_value_checksum")),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("chunked_export_records_form_b_checksums_and_validate_passes"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("chunked_checkpoint_resume_suppresses_form_b_so_validate_does_not_false_fail"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_export_records_form_b_checksums_and_validate_passes"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_export_records_form_b_checksum"),
            ),
            (
                &[CDC],
                Test("cdc_manifest_records_form_b_checksums_and_validate_verifies_them"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "validate_source_readback",
        what: "`rivet validate --depth source` reads the delivered Parquet back against the source server's own COUNT(*) and COUNT(col) over the export's query (RIVET_VERIFY_SOURCE_READBACK, exit 3). It is graded at the destination, so only an export that delivers its whole query in one run is covered: `mode: full`; every other mode gets RIVET_VERIFY_SOURCE_READBACK_NOT_AVAILABLE naming why.",
        reach: Reach::WholeQuery,
        seam: None,
        cells: &[(
            &[SINGLE],
            Test("validate_source_finds_a_value_the_files_lack_postgres"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "files_committed_on_abort",
        what: "a run that aborts still counts the parts it made durable in `files_committed`, the only input of the retry duplicate guard: a runner that reports zero is retried over its own parts and duplicates rows",
        reach: Reach::Batch,
        seam: None,
        cells: &[
            (
                &[SINGLE],
                Test("single_commit_error_still_counts_the_durable_parts_postgres"),
            ),
            (
                &[CHUNKED],
                Test("a_part_write_failing_mid_chunk_counts_the_earlier_parts_plain_sequential"),
            ),
            (
                &[CHUNKED_PARALLEL],
                Test("a_part_write_failing_mid_chunk_counts_the_earlier_parts_plain_parallel"),
            ),
            (
                &[CHUNKED_CHECKPOINT],
                Test(
                    "a_part_write_failing_mid_chunk_counts_the_earlier_parts_sequential_checkpoint",
                ),
            ),
            (
                &[CHUNKED_PARALLEL_CHECKPOINT],
                Test("a_part_write_failing_mid_chunk_counts_the_earlier_parts_parallel_checkpoint"),
            ),
            (
                &[KEYSET],
                Test("a_part_write_failing_mid_page_counts_the_earlier_parts_sequential_keyset"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("parallel_keyset_worker_error_still_counts_the_durable_parts_postgres"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_worker_error_still_counts_the_durable_parts"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "worker_failure_keeps_its_class",
        what: "a coded stop met by one parallel worker exits with that stop's RIVET_* code and exit class, as the same export does with one worker, not as the aggregate RIVET_RUN_UNITS_FAILED",
        reach: Reach::Units,
        seam: None,
        cells: &[
            (
                &[CHUNKED, CHUNKED_PARALLEL, KEYSET, KEYSET_PARALLEL],
                Test("a_refusal_in_one_worker_exits_as_with_one_worker_postgres"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test(
                    "a_refusal_in_a_checkpointed_chunk_exits_by_code_and_so_does_its_resume_postgres",
                ),
            ),
            (
                &[MONGO_PARALLEL],
                Test("a_coded_failure_in_one_worker_keeps_its_code_mongo"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "guard_manifest_mode",
        what: "a batch export refuses to overwrite a CDC manifest at the same prefix, and a CDC export a batch one. The batch guard sits in `RunnerFrame::open`, the only door to a batch destination",
        reach: Reach::Every,
        seam: Some(Seam::PartFrame),
        cells: &[
            (
                &[SINGLE],
                Test("cdc_scaffold_gets_its_own_prefix_and_cross_shape_overwrite_is_refused"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test(
                    "a_batch_export_over_a_cdc_prefix_is_refused_before_a_plan_anchor_or_cursor_is_stored_postgres",
                ),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_export_refuses_to_clobber_a_cdc_manifest"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_export_refuses_to_clobber_a_cdc_manifest"),
            ),
            (
                &[CDC],
                Test("a_cdc_stream_into_a_batch_prefix_refuses_before_its_first_part"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "meta_columns",
        what: "__rivet_* meta columns (plan.meta_columns) injected into the output schema + batches.",
        reach: Reach::Batch,
        seam: Some(Seam::ExportSink),
        cells: &[(&[SINGLE], Test("stand_meta_columns_postgres"))],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "row_hash_and_its_contract",
        what: "`meta_columns.row_hash`: the `_rivet_row_hash` column, and the contract (covered columns and rendering) recorded in the run manifest. The export sink writes the column and the plan snapshot carries the contract",
        reach: Reach::Every,
        seam: Some(Seam::ExportSink),
        cells: &[
            (
                &[SINGLE],
                Test("plan_snapshot_records_the_row_hash_contract_the_run_applies"),
            ),
            (
                &[CDC],
                Test("cdc_drain_row_hash_matches_the_independent_implementation"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "run_unique_part_naming",
        what: "two runs into ONE destination prefix must not clobber — part filenames carry a run-unique token (the run id's millisecond stamp and process id, a random nonce, or both), never a wall-clock stamp two runs can share.",
        reach: Reach::Every,
        seam: Some(Seam::RunScopedName),
        cells: &[
            (
                &[SINGLE],
                Test("rapid_incremental_runs_keep_every_part_postgres"),
            ),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("chunk_part_filename_is_collision_proof_for_same_chunk"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("parallel_keyset_two_full_runs_into_same_prefix_no_clobber_postgres"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_two_rapid_runs_into_same_prefix_do_not_clobber"),
            ),
            (
                &[CDC],
                Test("roast_second_run_into_same_prefix_must_not_clobber_prior_parts"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "part_name_not_export_doubled",
        what: "a part filename carries the export name EXACTLY ONCE. The keyset part-name format prepends `<export>_` AND used the run_id for run-uniqueness — but the production run_id is itself `<export>_<stamp>` (job.rs), so real runs wrote `<export>_<export>_<stamp>_pk_w…` (field-run, 0.24.5). The chunked sibling keys its middle segment off a FRESH Utc stamp, not the run_id, so it never doubled. Fix: `run_scoped_tag` strips a redundant leading `<export>_` from the run tag; the single and MongoDB parallel runners stamp their parts through it too (`run_scoped_stamp`).",
        reach: Reach::Batch,
        seam: Some(Seam::RunScopedName),
        cells: &[
            (
                &[SINGLE],
                Test("incremental_runs_started_together_each_declare_their_own_part_postgres"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_part_names_do_not_double_the_export_name"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("parallel_parts_are_named_after_their_run_mongo"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "durable_manifest_before_advance",
        what: "the destination manifest covering a run's parts is durable BEFORE the delivery position advances past them (the silent-loss ordering) — cross-references docs/durability-ordering-matrix.yaml.",
        reach: Reach::AdvancesAPosition,
        seam: None,
        cells: &[
            (
                &[SINGLE],
                Test("f2_crash_window_manifest_written_cursor_absent"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("chunked_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET],
                Test("keyset_checkpoint_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("keyset_parallel_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[CDC],
                Test("roast_manifest_is_durable_before_the_slot_is_acked"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "manifest_gap_is_a_failed_run",
        what: "a run whose terminal manifest.json write failed is `failed` in the run journal (`rivet journal`) and on the run card, on `rivet run` and `rivet apply`; the journal row and the card are written by the shared tail `execute_resolved_plan` after `finalize_manifest`, never by a runner.",
        reach: Reach::Batch,
        seam: Some(Seam::JobTail),
        cells: &[
            (
                &[SINGLE],
                Test("run_journals_a_run_whose_manifest_never_landed_as_failed_postgres"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("run_journals_a_run_whose_manifest_never_landed_as_failed_mongo"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "cursor_ownership_guard",
        what: "a persisted cursor records its column/key on write (export_state.cursor_column, v26) and a run on another column refuses it instead of matching nothing",
        reach: Reach::KeepsACursor,
        seam: None,
        cells: &[
            (&[SINGLE], Test("incremental_cursor_change_mysql")),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_incremental_key_change_mysql"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "incremental_settle_window",
        what: "exports[].settle bounds the incremental query below the source-clock threshold",
        reach: Reach::WholeQuery,
        seam: None,
        cells: &[(
            &[SINGLE],
            Test("settle_holds_back_young_rows_until_they_age_mysql"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "sparse_chunk_warn",
        what: "run-start sparse-key cost warning (sparse_chunk_action) — a key span that divides into far more windows than the row count justifies is flagged at warn level before the windows execute.",
        reach: Reach::Windows,
        seam: Some(Seam::ChunkPreamble),
        cells: &[(
            &[CHUNKED, CHUNKED_PARALLEL],
            Test("no_estimate_egregious_count_warns_never_bails"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "resume_checkpoint",
        what: "--resume / checkpoint continuation from the last durably-committed position.",
        reach: Reach::Resumable,
        seam: None,
        cells: &[
            (
                &[CHUNKED_CHECKPOINT],
                Test("range_crash_after_commit_resume_checkpoint_postgres"),
            ),
            (
                &[CHUNKED_PARALLEL_CHECKPOINT],
                Test("parallel_range_crash_resume_checkpoint_postgres"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_resume_two_run_mysql"),
            ),
            (&[CDC], Test("mysql_cdc_resume_captures_only_new_changes")),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "open_forensics",
        what: "v18 failure forensics captured at run OPEN by capture_open_forensics — server_context_json (source version + limits, so a statement timeout / ERROR 3024 is explainable) + schema-at-open (columns/types via type_mappings LIMIT-0, so a run that fails BEFORE finalize still records its schema; export_schema was success-only, which left the field DB's 43 failures with none). Called once in run_export_job BEFORE the strategy branch, so all four runners share the seam; the runner-bypass risk was the SEPARATE apply entry point (run_export_job_with_chunk_source), now re-calling it explicitly.",
        reach: Reach::Every,
        seam: Some(Seam::JobWrapper),
        cells: &[
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("keyset_export_persists_v18_forensics_columns"),
            ),
            (
                &[CDC],
                Test("mysql_cdc_run_persists_source_harm_and_server_context_even_when_it_fails"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "bytes_read_metric",
        what: "the v23 bytes_read metric (decoded Arrow bytes read from the source) must count EVERY runner's reads — a per-runner harvest would be the exact bypass class (a runner that forgets it reports 0). Wired shared-seam instead: the counter is an Arc on the PLAN (plan.bytes_read), every ExportSink::on_batch increments it (per-chunk sinks and plan-cloning workers share the Arc by construction), and run_export_job harvests it ONCE after the runner returns. No runner-specific code exists to forget (#175, 2026-08-09).",
        reach: Reach::Every,
        seam: Some(Seam::ExportSink),
        cells: &[
            (
                &[SINGLE],
                Test("bytes_read_accumulates_across_sinks_sharing_the_plan_counter"),
            ),
            (&[CDC], Test("read_bytes_counts_payload_not_resident")),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "source_harm_and_diagnosis",
        what: "the source-harm counters are read before and after the run and stored in export_harm with the temp bytes spilled, and the DIAGNOSIS line is printed, on `rivet run` and `rivet apply`",
        reach: Reach::Every,
        seam: Some(Seam::JobWrapper),
        cells: &[(
            &[CDC],
            Test("mysql_cdc_run_persists_source_harm_and_server_context_even_when_it_fails"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "throughput_self_check",
        what: "every finished export is compared with its own previous success and a slowdown is warned about, once, on every command that runs exports. One seam (`run::self_check_throughput`) does it in the orchestrator's tail",
        reach: Reach::Every,
        seam: Some(Seam::JobWrapper),
        cells: &[(
            &[SINGLE],
            Test("apply_warns_when_the_same_export_degrades_run_over_run"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "memory_threshold_throttle",
        what: "the `memory_threshold_mb` throttle pauses between chunks while the process is above the limit. Only the chunked runners have it, as docs/reference/tuning.md says; the pin is red both when a chunked runner loses the call and when another runner gains it",
        reach: Reach::Windows,
        seam: None,
        cells: &[(
            &[
                CHUNKED,
                CHUNKED_PARALLEL,
                CHUNKED_CHECKPOINT,
                CHUNKED_PARALLEL_CHECKPOINT,
            ],
            Test("the_memory_throttle_is_wired_into_every_chunked_variant"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "load_spec_record",
        what: "ADR-0034 D1: a successful run of an export in a config with a `load:` block records its resolved column types and source primary key in export_load_spec (state v27), so `rivet load` plans without the source. Recorded once in the run_export_job wrapper after the runner (or the CDC runner) returns Ok, so no runner can bypass it; the separate apply entry point (run_export_job_with_chunk_source) re-calls it.",
        reach: Reach::Every,
        seam: Some(Seam::JobWrapper),
        cells: &[
            (
                &[SINGLE],
                Test("run_records_the_load_spec_key_in_key_order_mysql"),
            ),
            (
                &[CDC],
                Test("the_recipe_column_types_reach_the_stream_and_the_recorded_spec"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "cdc_backfill_leg",
        what: "the CDC baseline leg under `cdc.backfill:` BORROWS its recipe's read (mode, key, workers, page size, resume, tuning, column types narrowed by the table label) and keeps its own identity and prefix — built once in `apply_backfill_recipe` and dispatched through the ordinary `run_export_job`, so WHICH runner runs is the recipe's mode, and no runner re-applies anything the leg could bypass. The cells name the recipe mode each is proven with.",
        reach: Reach::Every,
        seam: Some(Seam::JobWrapper),
        cells: &[
            (&[SINGLE], Test("full_cdc_cycle_mysql")),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("a_plain_chunked_baseline_reads_each_id_once_in_its_recipe_chunks"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("a_crashed_chunked_baseline_finishes_on_the_next_plain_run"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("a_crashed_keyset_baseline_finishes_on_the_next_plain_run"),
            ),
            (
                &[CDC],
                Test("the_recipe_column_types_reach_the_stream_and_the_recorded_spec"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "partition_budget_footer_note",
        what: "the writer keeps every part inside the load job's partition cap and records the number of partitions it measured in the Parquet footer (`rivet.partition_buckets`), on every part including the last, which each runner closes itself",
        reach: Reach::TypedColumns,
        seam: None,
        cells: &[
            (
                &[SINGLE],
                Test("the_single_runner_rotates_at_the_partition_budget_and_notes_every_part"),
            ),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("every_chunked_part_notes_its_partitions_sequential_and_parallel"),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("every_chunked_checkpoint_part_notes_its_partitions_sequential_and_parallel"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("every_keyset_page_notes_its_partitions_sequential_and_parallel"),
            ),
            (
                &[CDC],
                Test(
                    "mysql_cdc_flush_past_the_partition_budget_is_cut_and_every_part_notes_its_partitions",
                ),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "type_policy_gate",
        what: "the type policy grades the export's column plan before any data is read: a lossy or unsupported column warns, `rivet run --strict` refuses it with RIVET_TYPE_UNSAFE_MAPPING, and a column no Arrow type carries, or one the export's `format:` cannot write, is refused under any policy. `check`, `doctor` and `plan` give the same verdicts",
        reach: Reach::TypedColumns,
        seam: Some(Seam::Admission),
        cells: &[
            (
                &[SINGLE],
                Test("oracle_batch_timestamp9_is_delivered_as_text_undeclared_under_every_policy"),
            ),
            (
                &[CDC],
                Test(
                    "oracle_cdc_timestamp9_is_delivered_as_text_undeclared_and_a_declared_timestamp_delivers_the_row",
                ),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "narrowing_time_override_is_graded_by_the_result_column",
        what: "a `timestamp` or `timestamp_tz` override over a result column finer than a microsecond reads `lossy` in `check --type-report` and is refused by `run --strict` with RIVET_TYPE_UNSAFE_MAPPING. The verdict follows the column the query returns: an alias or a join stays lossy, a CAST to a coarser type is exact, a failed describe is lossy with its cause",
        reach: Reach::TypedColumns,
        seam: Some(Seam::Admission),
        cells: &[
            (
                &[SINGLE],
                Test("a_mssql_batch_time_override_is_graded_by_the_result_column_it_lands_on"),
            ),
            (
                &[CDC],
                Test("a_mssql_cdc_time_override_is_graded_as_the_batch_override"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "oracle_value_the_type_cannot_carry_is_refused",
        what: "an Oracle NUMBER or FLOAT holding infinity (or an exact 1E125 the client prints with the same bytes) and an INTERVAL DAY TO SECOND with a sub-microsecond fraction stop the run with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5), naming the column and the `TO_CHAR(col) AS col` remedy, before any part is written (a CDC run refuses the NUMBER infinity LogMiner prints as `~` the same way); finite values and microsecond-exact intervals are delivered unchanged",
        reach: Reach::TypedColumns,
        seam: Some(Seam::RowConverter),
        cells: &[
            (
                &[SINGLE],
                Test(
                    "an_oracle_number_infinity_is_refused_by_code_and_to_char_delivers_the_server_text",
                ),
            ),
            (
                &[CDC],
                Test("oracle_batch_and_cdc_deliver_number_and_float_specials_alike"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "clickhouse_load_refuses_a_null_array",
        what: "a part holding a NULL list column value is refused by `rivet load` into ClickHouse with RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE (exit 5) naming the column and the `COALESCE(col, '{}') AS col` and `col::text AS col` remedies, before a table is created or a row inserted, because a ClickHouse Array cannot be NULL and the load would turn it into []; an empty list, a list with a NULL element and a change-log delete row (non-key columns NULL) load unchanged (one seam: checked_part_rows reads the list leaf columns of every part, for a full load and a change log alike)",
        reach: Reach::TypedColumns,
        seam: Some(Seam::LoadParts),
        cells: &[
            (
                &[SINGLE],
                Test("a_null_array_is_refused_not_loaded_as_an_empty_array"),
            ),
            (
                &[CDC],
                Test(
                    "a_postgres_cdc_delete_of_a_row_with_an_array_column_still_loads_and_a_null_array_insert_is_refused",
                ),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "bigquery_load_refuses_a_null_list",
        what: "a part holding a NULL list column value is refused by `rivet load` into BigQuery with RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE (exit 5) naming the column and the `COALESCE(col, '{}') AS col` and `col::text AS col` remedies (a CDC export: the source fix and the re-baseline), before the warehouse write, because a BigQuery REPEATED field cannot be NULL and the load would turn it into []; an empty list, a list with a NULL element, a column the plan does not declare an array and a change-log delete row load unchanged (one seam: refuse_unholdable_parts reads the list leaf columns of every part, for a full load and a change log alike)",
        reach: Reach::TypedColumns,
        seam: Some(Seam::LoadParts),
        cells: &[(
            &[SINGLE, CDC],
            Test("a_null_list_part_is_refused_before_the_warehouse_write"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "clickhouse_cdc_null_array_refusal_names_the_rebaseline",
        what: "the NULL-list refusal of a `mode: cdc` export (a change-log part or the baseline) names the re-baseline recipe and a source fix, never a `query:` rewrite its config cannot hold, and says the staged part keeps the refusal until the stream is re-baselined; after the source fix and the printed re-baseline the stream loads and the view equals the source (one seam: null_list_remedy keyed by the loader's part role)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test(
                "a_cdc_null_array_refusal_names_the_rebaseline_not_a_query_and_the_rebaseline_loads",
            ),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "check_plan_doctor_refuse_what_run_refuses",
        what: "a batch export, or the pending baseline leg of a `mode: cdc` export (`initial: snapshot` or `backfill:` with no `snapshot/_SUCCESS` marker: `pending_snapshot_legs`), whose column the export's `format:` cannot write, or that no Arrow type carries and no `columns:` entry declares, is refused before any read by `check`, `doctor` and `run` (and by `plan` for a batch export) with the same code (RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED, RIVET_TYPE_UNSAFE_MAPPING): one `plan_open_columns` (format::refuse_unwritable_columns) and one `refuse_unmapped` in `probe_mappings`, both reached through `plan_run`",
        reach: Reach::TypedColumns,
        seam: Some(Seam::Admission),
        cells: &[
            (
                &[SINGLE],
                Test("admit_columns_refuses_unmapped_and_unwritable_columns_and_admits_the_rest"),
            ),
            (
                &[CDC],
                Test("a_pending_baseline_wire_mismatch_is_refused_by_check_postgres"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "check_doctor_ask_the_cdc_prerequisites_run_asks",
        what: "every selected `mode: cdc` export, with or without a baseline, is asked the capture prerequisites its run refuses by (RIVET_SOURCE_CDC_PREREQUISITE and the engine's own refusals) by `check` and `doctor` through `plan_run`, before any read, by the one function `cdc_job::refuse_unmet_prerequisites` that `run` asks before its baseline; a source that asks nothing (MongoDB without `columns_from: grants`) adds no verdict, and `plan` reads no CDC export",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_stream_only_cdc_export_is_asked_the_runs_prerequisites"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "check_refuses_an_override_it_could_not_admit",
        what: "an export that declares `columns:` and whose source connection failed is refused by `check`, `doctor` and `plan` with RIVET_SOURCE_CONNECT_FAILED (exit 2) naming the export and the driver's words, never passed as a plan whose overrides were not checked against the catalog; an export with no `columns:` plans as before and a `columns_from: grants` export still stops on the connect error (one seam: `plan_and_admit`, reached through `plan_run`, for a batch export and for the pending baseline leg of a `mode: cdc` export)",
        reach: Reach::TypedColumns,
        seam: Some(Seam::Admission),
        cells: &[(
            &[SINGLE, CDC],
            Test("an_unreachable_source_refuses_an_unadmitted_override_and_not_a_plain_plan"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "mongo_flat_id_label",
        what: "the flat Mongo `_id` column's `rivet.native_type` / `rivet.fidelity` names the BSON type the collection holds (one seam: MongoSource::flat_mappings, read by export() and type_mappings)",
        reach: Reach::NotWindowed,
        seam: None,
        cells: &[
            (
                &[SINGLE, KEYSET, KEYSET_PARALLEL, MONGO_PARALLEL],
                Test("mongo_batch_flat_id_is_labelled_by_the_bson_types_the_collection_holds"),
            ),
            (
                &[CDC],
                Test("mongo_cdc_flat_id_is_labelled_by_the_bson_types_the_collection_holds"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "pg_unmapped_type_server_text",
        what: "a PostgreSQL column of a type with no Arrow mapping is delivered as the server's text (one seam: pg_run_export re-declares the cursor over a text projection when pg_server_text names a column)",
        reach: Reach::TypedColumns,
        seam: Some(Seam::RowConverter),
        cells: &[
            (
                &[SINGLE],
                Test("a_table_of_every_unmapped_type_is_delivered_as_server_text_full_postgres"),
            ),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("a_table_of_every_unmapped_type_is_delivered_as_server_text_range_postgres"),
            ),
            (
                &[KEYSET, KEYSET_PARALLEL],
                Test("a_table_of_every_unmapped_type_is_delivered_as_server_text_keyset_postgres"),
            ),
            (
                &[CDC],
                Test("postgres_batch_and_cdc_deliver_every_text_type_alike"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "a_refused_run_leaves_the_stored_baseline",
        what: "a run refused after the drift check (the quality gate, a coded stop of the CDC window or the load key) leaves the export's stored schema baseline as it found it, so the next run reads the drift again; only a run that ends clean stores the schema it observed (one seam: PendingBaselines, committed by job.rs and cdc_job.rs after the result is Ok)",
        reach: Reach::TypedColumns,
        seam: Some(Seam::JobTail),
        cells: &[
            (
                &[SINGLE],
                Test("a_refused_single_run_leaves_the_stored_baseline_as_it_found_it_pg"),
            ),
            (
                &[CHUNKED, CHUNKED_PARALLEL],
                Test("a_refused_chunked_run_leaves_the_stored_baseline_as_it_found_it_pg"),
            ),
            (
                &[CDC],
                Test("pg_cdc_a_refused_run_leaves_the_stored_baseline_as_it_found_it"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "manifest_durable_before_state_advance",
        what: "the destination manifest covering a run's parts is durable BEFORE the delivery position (cursor / slot-ack / chunk_task / keyset cursor) advances past them — or, where state advances first (chunked/keyset), a resume RECONSTRUCTS a complete manifest before finalize.",
        reach: Reach::AdvancesAPosition,
        seam: None,
        cells: &[
            (
                &[SINGLE],
                Holds(Guarantee::ManifestDurableBeforeStateAdvance),
            ),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("chunked_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET],
                Test("keyset_checkpoint_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("parallel_keyset_crash_recovery_mysql"),
            ),
            (
                &[CDC],
                Test("roast_manifest_is_durable_before_the_slot_is_acked"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "manifest_driven_recovery",
        what: "a crash at the state-advance boundary recovers with ZERO loss when read MANIFEST-DRIVEN (only parts a Success manifest declares, as `rivet load` reads) — the parquet-glob / file_log path masks the orphan class.",
        reach: Reach::AdvancesAPosition,
        seam: None,
        cells: &[
            (&[SINGLE], Holds(Guarantee::ManifestDrivenRecovery)),
            (
                &[CHUNKED_CHECKPOINT, CHUNKED_PARALLEL_CHECKPOINT],
                Test("chunked_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET],
                Test("keyset_checkpoint_crash_resume_writes_a_complete_destination_manifest"),
            ),
            (
                &[KEYSET_PARALLEL],
                Test("parallel_keyset_crash_recovery_mysql"),
            ),
            (
                &[CDC],
                Test("cdc_crash_before_manifest_loses_nothing_on_a_manifest_driven_read"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "parallel_keyset_per_range_manifest_complete",
        what: "the PARALLEL keyset per-RANGE checkpoint (commit_keyset_range: file_log + keyset_range done=1 in ONE transaction) advances a range's durable position before the terminal manifest; a crash mid-run + resume RECONSTRUCTS the done range's parts into a complete destination manifest. A DISTINCT recovery unit from the sequential per-PAGE cursor above (the keyset cell there = keyset_SEQUENTIAL).",
        reach: Reach::KeyRanges,
        seam: None,
        cells: &[(
            &[KEYSET_PARALLEL],
            Test("parallel_keyset_crash_recovery_mysql"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "canonical_success_pair_consistent",
        what: "a mid-run/mid-roll manifest write never overwrites the canonical manifest.json while leaving _SUCCESS (which fingerprints it) stale — validate must not flag SuccessMarkerStale on intact data.",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("mid_roll_manifest_write_does_not_touch_canonical_or_success"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "run_unique_sidecar_survives_shared_prefix",
        what: "repeated runs into ONE destination prefix (the until_current scheduler / rapid-incremental model) each keep their immutable run-unique manifest copy — the sidecar is never clobbered by the next run.",
        reach: Reach::Every,
        seam: Some(Seam::ManifestWriter),
        cells: &[
            (
                &[SINGLE],
                Test("rapid_incremental_runs_keep_every_part_postgres"),
            ),
            (
                &[MONGO_PARALLEL],
                Test("mongo_parallel_two_rapid_runs_into_same_prefix_do_not_clobber"),
            ),
            (
                &[CDC],
                Test("roast_second_run_into_same_prefix_must_not_clobber_prior_manifest"),
            ),
        ],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "repair_updates_the_run_unique_sidecar",
        what: "`rivet repair` re-exports missing parts and MUST update the run-unique manifest-<run_id>.json copy the loader reads, not just the canonical manifest.json — else the loader (manifest-authoritative, prefers the run-unique copy) reads the pre-repair part list and silently drops the repaired rows (round-7 HIGH).",
        reach: Reach::Units,
        seam: Some(Seam::RepairPatch),
        cells: &[(
            &[
                CHUNKED,
                CHUNKED_PARALLEL,
                CHUNKED_CHECKPOINT,
                CHUNKED_PARALLEL_CHECKPOINT,
            ],
            Test("repair_updates_the_run_unique_manifest_copy_not_just_the_canonical"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "resume_never_quarantines_a_committed_part",
        what: "the chunked M8 resume preamble moves 'untracked surplus' objects to _quarantine, but MUST NOT move a part the state DB's file_log records as committed (a resume that committed then crashed before re-finalizing leaves it absent from the stale manifest yet durable) — quarantining it drops the exact rows finalize rehydrates (round-7 MEDIUM silent-loss).",
        reach: Reach::Windows,
        seam: None,
        cells: &[(
            &[
                CHUNKED,
                CHUNKED_PARALLEL,
                CHUNKED_CHECKPOINT,
                CHUNKED_PARALLEL_CHECKPOINT,
            ],
            Test("m8_does_not_quarantine_a_part_recorded_in_the_state_file_log"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "keyset_fresh_crash_before_first_page_rereads_not_skips",
        what: "a FRESH non-incremental keyset run that crashes after open but before its first page commit must re-read from the start on recovery, never resume from a prior completed run's stale high-water mark (whole-table silent skip).",
        reach: Reach::Keys,
        seam: None,
        cells: &[(
            &[KEYSET, KEYSET_PARALLEL],
            Test("keyset_fresh_run_crash_before_first_page_does_not_skip_the_table"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "keyset_post_data_failure_non_incremental_clears_anchor",
        what: "a NON-incremental keyset run that commits all data then fails a post-data gate must NOT leave a resume anchor — the operator's intended full re-run must re-read, not resume-skip rows updated since.",
        reach: Reach::Keys,
        seam: None,
        cells: &[(
            &[KEYSET, KEYSET_PARALLEL],
            Test("keyset_failure_after_data_complete_does_not_resume_and_skip_on_the_next_run"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "keyset_incremental_crash_before_finalize_rehydrates_not_orphans",
        what: "an INCREMENTAL keyset run that commits all pages then crashes BEFORE finalize_manifest must KEEP its resume anchor so recovery rehydrates the committed pages into the manifest; clearing it early orphans them (the manifest-authoritative loader silently drops the rows — the parquet survives, so ONLY a manifest oracle catches it). Round-2-hunt HIGH regression of the crash-recovery/incremental split.",
        reach: Reach::Keys,
        seam: None,
        cells: &[(
            &[KEYSET, KEYSET_PARALLEL],
            Test("keyset_incremental_crash_before_finalize_rehydrates_not_orphans_the_manifest"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "cdc_anchor_before_backfill_baseline",
        what: "under `cdc.backfill:` the anchor (slot / checkpoint pin) is taken BEFORE the recipe reads the baseline, so the baseline overlaps the stream (duplicates, which at-least-once dedups) instead of leaving a gap between snapshot and anchor; the next run captures ONLY the delta, judged by the source's own COUNT/SUM, not rivet's summary",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_backfill_cycle_anchors_then_captures_only_the_delta_on_the_next_run"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "keyset_ranges_bound_to_their_key_column",
        what: "a parallel keyset run persists its sampled ranges and a resume reloads them with their `done` flags — but the ranges bound the KEY they were sampled on; `chunk_by_key` changed between the crash and the resume (a backfill recipe edited) made a `done` range skip rows of the new key, `status: success`. v29 records `key_column` with the ranges; a resume asking with another key gets none and re-samples. A pre-v29 set (no key recorded) still loads.",
        reach: Reach::Keys,
        seam: None,
        cells: &[(
            &[KEYSET, KEYSET_PARALLEL],
            Test("persisted_ranges_are_not_reloaded_for_a_different_key_column"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "cdc_ack_follows_the_write",
        what: "a part that rolls mid-window acknowledges the source only up to its own last commit; transactions already read into the same window but not yet written stay owed, so a failed final part leaves the slot at the last WRITTEN commit and the next run delivers the rest (read MANIFEST-DRIVEN, plus the slot's own confirmed_flush_lsn).",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("pg_cdc_a_failed_final_part_after_a_mid_window_roll_leaves_the_slot_behind_it"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "load_crosses_a_rolling_cdc_run",
        what: "a load from a state that holds no ledger row for a CDC run still rolling counts the run as possibly still writing, so the rolls that follow its first load are loaded by the next one; the warehouse read back by a second client equals the source (HDW-1)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_load_from_another_state_db_does_not_strand_a_rolling_cdc_run_mysql"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "gc_spares_a_rolling_cdc_run_mysql",
        what: "a load with gc_orphans from a state that holds no ledger row for a MySQL CDC run still rolling spares the part the run uploaded and has not manifested yet; the warehouse read back by a second client equals the source (HDW-1 rework)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_mysql"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "gc_spares_a_rolling_cdc_run_postgres",
        what: "the same cycle over a PostgreSQL CDC run: the orphan sweep spares the rolling run's unmanifested part and the warehouse equals the source (HDW-1 rework)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_gc_orphans_load_from_another_state_db_spares_a_rolling_cdc_runs_part_postgres"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "gc_spares_a_cdc_runs_first_part_mysql",
        what: "a load with gc_orphans from a state that holds no ledger row for a MySQL CDC run, taken between the run's first upload and its first manifest, spares the first part; the warehouse read back by a second client equals the source (CDC-RUN-START)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_gc_orphans_load_from_another_state_db_spares_a_cdc_runs_first_part_mysql"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "gc_spares_a_cdc_runs_first_part_postgres",
        what: "the same cycle over a PostgreSQL CDC run (CDC-RUN-START)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_gc_orphans_load_from_another_state_db_spares_a_cdc_runs_first_part_postgres"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "cdc_run_marks_each_table_running_before_its_first_part",
        what: "a CDC table's running manifest is at the destination, declaring no part, when its first part is written; a run killed mid-roll leaves it (CDC-RUN-START, every engine)",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_cdc_table_marks_itself_running_before_its_first_part_lands"),
        )],
    },
    RunnerRow {
        matrix: RunnerMatrix::Durability,
        id: "cdc_failed_run_closes_its_running_marker",
        what: "a CDC run that fails before any part of a table reached the store removes that table's running marker; one that failed after a part reached it rewrites the marker failed over those parts",
        reach: Reach::Stream,
        seam: None,
        cells: &[(
            &[CDC],
            Test("a_cdc_run_that_fails_before_its_first_part_removes_its_running_marker"),
        )],
    },
];
