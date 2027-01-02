//! The derived rows of the sabotage matrix: one per state table (`TABLE_ROLES`) whose rows are lost between two runs, one per command (`Leaf::ALL`) that meets a live run.

use rivet::cli_for_tests::Leaf;
use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::{ExportMode, SourceType};
use rivet::pipeline::BatchRunner;
use rivet::state::for_tests::TABLE_ROLES;

use crate::attr::Scenario;

/// The file of the two bodies the derived cells run.
pub const FILE: &str = "tests/live/live_sabotage_walks.rs";

/// The body of a table's cells, over the engine and the table.
pub const LOST_BODY: &str = "a_state_table_loses_its_rows";

/// The body of a command's cells, over the engine and the command.
pub const BESIDE_BODY: &str = "a_command_meets_a_live_run";

/// What an export did before a state table lost its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// It ran to its end once with a cursor (MongoDB: `resume`), and the source has grown.
    Continued,
    /// Two exports of one config ran to their end in one `rivet run`.
    Together,
    /// A range-chunked run with a checkpoint was killed after its third chunk.
    KilledChunks,
    /// A parallel keyset run was killed as the last of its key ranges was committed.
    KilledRanges,
    /// A stream delivered its baseline, and the source has changed.
    Streamed,
}

impl Stage {
    /// The stage as a sentence names it.
    const fn what(self) -> &'static str {
        match self {
            Stage::Continued => "between two runs of an export with a cursor",
            Stage::Together => "between two runs of a config of two exports",
            Stage::KilledChunks => "after the kill of a range-chunked run with a checkpoint",
            Stage::KilledRanges => "after the kill of a parallel keyset run",
            Stage::Streamed => "between two runs of a change stream with a baseline",
        }
    }

    /// The engines an export reaches the stage on: MongoDB has no `chunked` mode.
    pub fn engines(self) -> Vec<SourceType> {
        let paged = matches!(self, Stage::KilledChunks | Stage::KilledRanges);
        let mut all = SourceType::ALL.to_vec();
        all.retain(|&kind| !paged || kind != SourceType::Mongo);
        all
    }

    /// What an engine must run to reach the stage.
    pub const fn needs(self) -> &'static [Capability] {
        match self {
            Stage::KilledChunks | Stage::KilledRanges => &[Capability::Mode(ExportMode::Chunked)],
            Stage::Continued | Stage::Together | Stage::Streamed => &[],
        }
    }
}

/// What grades the loss of the rows of one state table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// A derived row, after this stage.
    After(Stage),
    /// This scenario row.
    Row(Scenario),
    /// Nothing: a SQLite state never holds a row of it, for this reason.
    NoRows(&'static str),
}

/// A table of the state database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateTable(&'static str);

impl StateTable {
    /// The table `name`, as a generated cell spells it.
    pub const fn named(name: &'static str) -> Self {
        Self(name)
    }

    /// Every table the state schema creates.
    pub fn all() -> impl Iterator<Item = StateTable> {
        TABLE_ROLES.iter().map(|(name, _)| StateTable(name))
    }

    /// The table's name.
    pub const fn name(self) -> &'static str {
        self.0
    }

    /// What grades the loss of the table's rows; none for a table this list does not know yet.
    pub fn lost(self) -> Option<Lost> {
        Some(match self.0 {
            "export_metrics"
            | "run_status"
            | "run_journal"
            | "export_harm"
            | "export_shape"
            | "file_log"
            | "export_schema"
            | "export_state"
            | "export_progression"
            | "export_load_spec"
            | "export_load_spec_run"
            | "load_spec_version"
            | "schema_version" => Lost::After(Stage::Continued),
            "run_aggregate" => Lost::After(Stage::Together),
            "run_shape" => Lost::After(Stage::KilledChunks),
            "keyset_range" => Lost::After(Stage::KilledRanges),
            "cdc_snapshot" | "cdc_position" => Lost::After(Stage::Streamed),
            "chunk_run" => Lost::Row(Scenario::SabotageCorruptChunkRunDeleted),
            "chunk_task" => Lost::Row(Scenario::SabotageCorruptChunkTasksDeleted),
            "load_run" | "loaded_source_run" => Lost::Row(Scenario::SabotageFirstLedgerRowLostFull),
            "strategy_snapshot" => Lost::NoRows("`rivet init` writes it and no command reads it"),
            "state_lease" => Lost::NoRows("the leases of a SQLite state are lock files"),
            "rivet_schema_version" => Lost::NoRows("the version table of a Postgres state"),
            _ => return None,
        })
    }

    /// Whether the next run on `kind` is refused until the state is put back; over every other table it delivers.
    pub fn stops_the_run(self, kind: SourceType) -> bool {
        match self.0 {
            "schema_version" => true,
            "cdc_position" => !kind.pins_log_for_reader(),
            _ => false,
        }
    }

    /// The table's row and what it promises after `stage`.
    pub fn row(self, stage: Stage) -> (String, String) {
        let stops = |kind: &SourceType| self.stops_the_run(*kind);
        let ends = if SourceType::ALL.iter().all(stops) {
            "every run is refused by code until the state is put back, and then delivers the source"
        } else if SourceType::ALL.iter().any(stops) {
            "every run is refused by code until the state is put back, and then delivers the source; where the server holds the log for its reader the next run delivers it"
        } else {
            "the next run delivers the source"
        };
        (
            format!("lost_{}", self.0),
            format!(
                "every row of the state table `{}` lost {}: {ends}",
                self.0,
                stage.what()
            ),
        )
    }
}

/// What grades a command that meets a live run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beside {
    /// A derived row.
    Derived,
    /// This scenario row.
    Row(Scenario),
    /// Nothing: the command prints text the binary holds and opens neither the state nor a destination.
    Static,
}

/// What grades `leaf` beside a live run.
pub const fn beside(leaf: Leaf) -> Beside {
    match leaf {
        Leaf::Run => Beside::Row(Scenario::SabotageBesideRunRange),
        Leaf::Cdc => Beside::Row(Scenario::SabotageBesideRunCdc),
        Leaf::Load => Beside::Row(Scenario::SabotageBesideLoad),
        Leaf::StateReset | Leaf::StateResetChunks => {
            Beside::Row(Scenario::SabotageBesideStateReset)
        }
        Leaf::Validate => Beside::Row(Scenario::SabotageBesideValidate),
        Leaf::Reconcile => Beside::Row(Scenario::SabotageBesideReconcile),
        Leaf::Repair => Beside::Row(Scenario::SabotageBesideRepair),
        Leaf::Completions | Leaf::SchemaConfig | Leaf::SchemaCli | Leaf::SchemaErrors => {
            Beside::Static
        }
        Leaf::Check
        | Leaf::Doctor
        | Leaf::Compact
        | Leaf::StateShow
        | Leaf::StateAccept
        | Leaf::StateMoveSlot
        | Leaf::StateMoveTarget
        | Leaf::StateFiles
        | Leaf::StateChunks
        | Leaf::StateProgression
        | Leaf::StateRuns
        | Leaf::StateFinishRun
        | Leaf::StateCopy
        | Leaf::StateVacuum
        | Leaf::StateLoads
        | Leaf::Init
        | Leaf::Plan
        | Leaf::Apply
        | Leaf::Metrics
        | Leaf::Journal => Beside::Derived,
    }
}

/// The scenario row that kills a run of `runner`, or none for a runner the crash points of docs/resilience-matrix.yaml kill.
pub const fn killed_by(runner: BatchRunner) -> Option<Scenario> {
    match runner {
        BatchRunner::Single => Some(Scenario::SabotageKillFull),
        BatchRunner::ChunkedSequential => Some(Scenario::SabotageKillRange),
        BatchRunner::ChunkedParallel => None,
        BatchRunner::ChunkedSequentialCheckpoint => Some(Scenario::SabotageKillRangeCheckpoint),
        BatchRunner::ChunkedParallelCheckpoint => {
            Some(Scenario::SabotageKillRangeCheckpointParallel)
        }
        BatchRunner::KeysetSequential => Some(Scenario::SabotageKillKeyset),
        BatchRunner::KeysetParallel => Some(Scenario::SabotageKillKeysetCheckpointParallel),
    }
}

/// The row of a command that meets a live run and what it promises.
pub fn beside_row(leaf: Leaf) -> (String, String) {
    let id = format!("beside_{}", leaf.path().replace([' ', '-'], "_"));
    let what = format!(
        "`rivet {}` beside a live checkpointed run: a command that only reads answers, any other delivers or is refused by code; the run delivers or is refused by code, and a run then delivers the source and `validate` passes",
        leaf.path()
    );
    (id, what)
}
