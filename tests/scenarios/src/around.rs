//! The derived rows of the changes around rivet: what moves in the source, in the delivered files and in the warehouse table while nobody tells rivet, at every moment of a run and its load.

use rivet::config::SourceType;
use rivet::pipeline::UnitPhase;
use rivet::pipeline::for_tests::ModeClass;

use crate::cdc_axis::CdcHook;

/// The file of the body the derived cells run.
pub const FILE: &str = "tests/live/live_around.rs";

/// The body of a change's cells, over the engine and the change: it walks every class the engine runs at every moment.
pub const BODY: &str = "a_change_around_rivet";

/// Who changes what rivet reads or wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    /// One row is added to the source, and no other change follows it: a second one would hide a stream that forgets the first.
    RowWritten,
    /// A transaction that was open before the run, with a row in it, commits.
    TransactionCommitted,
    /// A part of the newest run is deleted.
    PartGone,
    /// A part of the newest run is cut in half.
    PartCut,
    /// The warehouse table is dropped.
    TableDropped,
    /// Another process loads the export for the first time ever.
    FirstLoad,
}

/// When the change happens, in a cycle of one run and its load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moment {
    /// After the last load and before the run.
    BeforeRun,
    /// With the run held at this pause point.
    DuringRun(&'static str),
    /// Right before each message a run sends its source, one run for each.
    AtEachMessage,
    /// With the run held in the middle of the answer that carries its rows, more than a megabyte of them.
    MidRead,
    /// With the run's manifest and `_SUCCESS` in the store and its end not in the state yet: the store keeps its answer back.
    BeforeRunEnds,
    /// Between the run and its load.
    BeforeLoad,
    /// With the load held after the first part it read.
    DuringLoad,
    /// With `rivet compact` held in the middle of a file of an Iceberg table.
    DuringCompact,
}

/// What one cell walks: a change, and the part of a cycle it meets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Walk {
    /// The steps of a run and its load.
    Steps(Change),
    /// What a run and its source say to each other.
    OnTheWire(Change),
    /// The compaction of the Iceberg table of an export that adds to it.
    InACompact(Change),
}

impl Walk {
    /// Every walk, in ledger order: a source that lives on is met on the wire and beside a compaction too.
    pub fn all() -> Vec<Walk> {
        let steps = Change::ALL.map(Walk::Steps);
        let living = || Change::ALL.into_iter().filter(|c| c.is_the_source_living());
        let wire = living().map(Walk::OnTheWire);
        let compact = living().map(Walk::InACompact);
        steps.into_iter().chain(wire).chain(compact).collect()
    }

    /// The change of the walk.
    pub const fn change(self) -> Change {
        match self {
            Walk::Steps(change) | Walk::OnTheWire(change) | Walk::InACompact(change) => change,
        }
    }

    /// The moments the walk can meet an export of `class` at.
    pub fn at(self, class: ModeClass) -> Vec<Moment> {
        match self {
            Walk::Steps(change) => change.at(class),
            Walk::OnTheWire(_) => vec![Moment::AtEachMessage, Moment::MidRead],
            Walk::InACompact(_) => match class {
                ModeClass::Cursor | ModeClass::Cdc => vec![Moment::DuringCompact],
                ModeClass::Snapshot
                | ModeClass::CheckpointedPaging
                | ModeClass::UncheckpointedPaging
                | ModeClass::SplitUnit => Vec::new(),
            },
        }
    }

    /// The row of the walk: `around_part_gone`.
    pub fn row_id(self) -> String {
        match self {
            Walk::Steps(change) => format!("around_{}", change.label()),
            Walk::OnTheWire(change) => format!("around_{}_on_the_wire", change.label()),
            Walk::InACompact(change) => format!("around_{}_in_a_compact", change.label()),
        }
    }

    /// What the row promises.
    pub fn what(self) -> String {
        let (change, steps) = self.change().told();
        if matches!(self, Walk::InACompact(_)) {
            return format!(
                "{change}, run and loaded while `rivet compact` is in the middle of a file, over every class that adds to its table: the Iceberg table holds the source, and the compaction does not stop"
            );
        }
        let moments = match self {
            Walk::Steps(_) => steps,
            Walk::OnTheWire(_) | Walk::InACompact(_) => {
                "before each message a run sends its source, and in the middle of a long read"
            }
        };
        let ends = match self.change().ends() {
            Ends::Delivers => {
                "ClickHouse holds the source once the source is silent, and no run and no load stops"
            }
            Ends::DeliversOrStops => "ClickHouse holds the source, or rivet stops by a code twice",
        };
        format!("{change} {moments}, over every mode class: {ends}")
    }
}

/// The pause point of a load into ClickHouse every mode class passes.
pub const LOAD_HOLD: &str = "clickhouse_after_part:0";

/// How rivet may end once the change was made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ends {
    /// It delivers: the change is the ordinary life of a source.
    Delivers,
    /// It delivers, or it stops by a code.
    DeliversOrStops,
}

/// Whether a run of `class` passes `phase`: only a cursor is advanced.
const fn passes(class: ModeClass, phase: UnitPhase) -> bool {
    match phase {
        UnitPhase::SourceRead | UnitPhase::FileWrite | UnitPhase::ManifestUpdate => true,
        UnitPhase::CursorCommit => matches!(class, ModeClass::Cursor),
    }
}

/// The pause points a run of `class` passes, in the product's order.
fn run_holds(class: ModeClass) -> Vec<&'static str> {
    if class == ModeClass::Cdc {
        return CdcHook::ALL.iter().map(|hook| hook.id()).collect();
    }
    let passed = UnitPhase::ALL.iter().filter(|p| passes(class, **p));
    passed.map(|phase| phase.hook()).collect()
}

impl Change {
    /// Every change, in ledger order.
    pub const ALL: [Change; 6] = [
        Change::RowWritten,
        Change::TransactionCommitted,
        Change::PartGone,
        Change::PartCut,
        Change::TableDropped,
        Change::FirstLoad,
    ];

    /// Whether the change is the life of the source itself, which goes on whatever rivet does.
    const fn is_the_source_living(self) -> bool {
        match self {
            Change::RowWritten => true,
            Change::TransactionCommitted
            | Change::PartGone
            | Change::PartCut
            | Change::TableDropped
            | Change::FirstLoad => false,
        }
    }

    /// The steps of a cycle the change can meet an export of `class` at.
    fn at(self, class: ModeClass) -> Vec<Moment> {
        match self {
            Change::RowWritten => {
                let during = run_holds(class).into_iter().map(Moment::DuringRun);
                let ends = [
                    Moment::BeforeRunEnds,
                    Moment::BeforeLoad,
                    Moment::DuringLoad,
                ];
                [Moment::BeforeRun]
                    .into_iter()
                    .chain(during)
                    .chain(ends)
                    .collect()
            }
            Change::TransactionCommitted => {
                if !matches!(class, ModeClass::Cdc) {
                    return Vec::new();
                }
                let during = run_holds(class).into_iter().map(Moment::DuringRun);
                let ends = [Moment::BeforeRunEnds, Moment::BeforeLoad];
                during.chain(ends).collect()
            }
            Change::PartGone | Change::PartCut => {
                vec![Moment::BeforeLoad, Moment::DuringLoad]
            }
            Change::TableDropped => {
                vec![Moment::BeforeRun, Moment::BeforeLoad, Moment::DuringLoad]
            }
            Change::FirstLoad => vec![Moment::BeforeRunEnds],
        }
    }

    /// How rivet may end after the change.
    pub const fn ends(self) -> Ends {
        match self {
            Change::RowWritten | Change::TransactionCommitted | Change::FirstLoad => Ends::Delivers,
            Change::PartGone | Change::PartCut | Change::TableDropped => Ends::DeliversOrStops,
        }
    }

    /// The change as a row id spells it.
    const fn label(self) -> &'static str {
        match self {
            Change::RowWritten => "row_written",
            Change::TransactionCommitted => "transaction_committed",
            Change::PartGone => "part_gone",
            Change::PartCut => "part_cut",
            Change::TableDropped => "table_dropped",
            Change::FirstLoad => "first_load",
        }
    }

    /// The change, and the steps it is made at, as a row tells them.
    const fn told(self) -> (&'static str, &'static str) {
        match self {
            Change::RowWritten => (
                "one row added at the source and nothing after it",
                "before a run, at each phase of it, between its manifest and its end, before its load and during it",
            ),
            Change::TransactionCommitted => (
                "a transaction open since before a stream's run committed",
                "at each phase of the run, between its manifest and its end, and before its load",
            ),
            Change::PartGone => ("a part deleted", "between a run and its load and during it"),
            Change::PartCut => (
                "a part cut in half",
                "between a run and its load and during it",
            ),
            Change::FirstLoad => (
                "the first load ever made",
                "between a run's manifest and its end",
            ),
            Change::TableDropped => (
                "the warehouse table dropped",
                "before a run, before its load and during it",
            ),
        }
    }

    /// The engines the change can happen on.
    pub fn engines(self) -> Vec<SourceType> {
        SourceType::ALL.to_vec()
    }
}
