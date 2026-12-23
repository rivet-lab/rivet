//! The `batch_crash_*` rows of the resilience matrix, derived: a row per `UnitPhase`, a cell per engine and runner whose run reaches the phase.

use rivet::config::capability::{Capability, EngineCapabilities as _, RunnerCapabilities as _};
use rivet::config::{ExportMode, SourceType};
use rivet::pipeline::{BatchRunner, UnitPhase};

use crate::Guarantee;
use crate::leftover::column_runner;

/// The id prefix of every crash row.
pub const ROW_PREFIX: &str = "batch_crash_";

/// The row of `phase`: `UnitPhase::FileWrite` is `batch_crash_after_file_write`.
pub fn row_id(phase: UnitPhase) -> String {
    format!("{ROW_PREFIX}{}", phase.hook())
}

/// What a crash at `phase` must leave, in the row's words.
pub const fn what(phase: UnitPhase) -> &'static str {
    match phase {
        UnitPhase::SourceRead => {
            "crash after reading the source, before any write: state stays completely clean"
        }
        UnitPhase::FileWrite => {
            "crash after the part file, before the manifest: file present, no manifest or cursor, recoverable"
        }
        UnitPhase::ManifestUpdate => {
            "crash after the manifest, before the cursor: file and manifest present, no cursor, recoverable"
        }
        UnitPhase::CursorCommit => {
            "crash after the cursor commit: fully recoverable with complete state"
        }
    }
}

/// The one guarantee of `guarantees(phase)` the row's cells cite: the one that names what this boundary adds.
pub const fn headline(phase: UnitPhase) -> Guarantee {
    match phase {
        UnitPhase::SourceRead => Guarantee::NoIncompleteFileAtTheDestination,
        UnitPhase::FileWrite => Guarantee::CursorAndManifestStayBehindACrashAfterTheWrite,
        UnitPhase::ManifestUpdate => Guarantee::ManifestDurableBeforeStateAdvance,
        UnitPhase::CursorCommit => Guarantee::ManifestDrivenRecovery,
    }
}

/// The mode a crash cell runs `runner` in on `kind`: the single runner keeps a cursor wherever the engine has one.
pub fn mode_of(kind: SourceType, runner: BatchRunner) -> ExportMode {
    match runner {
        BatchRunner::Single => match kind.refusal(Capability::Mode(ExportMode::Incremental)) {
            None => ExportMode::Incremental,
            Some(_) => ExportMode::Full,
        },
        BatchRunner::KeysetSequential
        | BatchRunner::KeysetParallel
        | BatchRunner::MongoParallel => ExportMode::Full,
        BatchRunner::ChunkedSequential
        | BatchRunner::ChunkedParallel
        | BatchRunner::ChunkedSequentialCheckpoint
        | BatchRunner::ChunkedParallelCheckpoint => ExportMode::Chunked,
    }
}

/// The runners the live crash cells drive on `kind`: every runner with crash cells, the keyset one only as the engine's column runner.
pub fn runners_of(kind: SourceType) -> Vec<BatchRunner> {
    BatchRunner::ALL
        .iter()
        .copied()
        .filter(|r| r.has_crash_cells())
        .filter(|&r| r != BatchRunner::KeysetSequential || r == column_runner(kind))
        .collect()
}

/// The name of a crash cell: the engine for its column runner, else `<engine>_<runner>`.
pub fn cell_name(kind: SourceType, runner: BatchRunner) -> String {
    if runner == column_runner(kind) {
        kind.label().to_string()
    } else {
        format!("{}_{}", kind.label(), runner.label())
    }
}

/// The cells of the row of `phase`: every runner of [`runners_of`] the engine accepts and whose run reaches the phase.
pub fn cells(phase: UnitPhase) -> Vec<(SourceType, BatchRunner)> {
    SourceType::ALL
        .iter()
        .flat_map(|&kind| runners_of(kind).into_iter().map(move |r| (kind, r)))
        .filter(|&(kind, r)| r.runs_on(kind) && r.reaches(phase, mode_of(kind, r)))
        .collect()
}
