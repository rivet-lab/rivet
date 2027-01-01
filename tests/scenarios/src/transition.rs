//! The derived rows of the mode-transition matrix: one per ordered pair of `ModeClass::ALL` an export's config can name, one per `VerdictKind::ALL` a `--resume` finds.

use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::{ExportMode, SourceType};
use rivet::error::codes;
use rivet::pipeline::for_tests::{ModeClass, VerdictKind};

use crate::attr::Scenario;

/// The file of the two bodies the derived cells run.
pub const FILE: &str = "tests/live/live_mode_switch.rs";

/// The body of a pair's cells, over the engine and the pair.
pub const SWITCH_BODY: &str = "a_switch_of_mode_class";

/// The body of a verdict's cells, over the engine and the verdict: it walks every class the engine runs.
pub const RESUME_BODY: &str = "a_resume_over";

/// What the first run after a switch does with the rows the source holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It reads every row again.
    FullPass,
    /// It reads the rows past the stored position only.
    Continues,
    /// It stops before a read: a stream and a batch export never share a prefix.
    Refused,
}

/// An export whose mode class changes from `from` to `to` under one name, state and prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Switch {
    pub from: ModeClass,
    pub to: ModeClass,
}

/// The class as a row id spells it.
const fn label(class: ModeClass) -> &'static str {
    match class {
        ModeClass::Snapshot => "snapshot",
        ModeClass::CheckpointedPaging => "checkpointed_paging",
        ModeClass::UncheckpointedPaging => "paging",
        ModeClass::Cursor => "cursor",
        ModeClass::Cdc => "cdc",
        ModeClass::SplitUnit => "split_unit",
    }
}

/// Whether an export of `kind` can be of `class`: a cursor is the `resume` of MongoDB, which has no incremental mode, and no config names a unit of a split plan.
fn runs_on(class: ModeClass, kind: SourceType) -> bool {
    let mode = match class {
        ModeClass::Snapshot | ModeClass::Cursor => return true,
        ModeClass::CheckpointedPaging | ModeClass::UncheckpointedPaging => ExportMode::Chunked,
        ModeClass::Cdc => ExportMode::Cdc,
        ModeClass::SplitUnit => return false,
    };
    kind.refusal(Capability::Mode(mode)).is_none()
}

/// The classes an export of `kind` can be of.
pub fn classes(kind: SourceType) -> Vec<ModeClass> {
    let mut all = ModeClass::ALL.to_vec();
    all.retain(|class| runs_on(*class, kind));
    all
}

impl Switch {
    /// The pair as a generated cell spells it.
    pub const fn between(from: ModeClass, to: ModeClass) -> Self {
        Self { from, to }
    }

    /// Every ordered pair of two classes a config can name.
    pub fn all() -> Vec<Switch> {
        let all = ModeClass::ALL;
        all.into_iter()
            .flat_map(|from| all.map(|to| Switch { from, to }))
            .filter(|s| s.from != s.to && !s.engines().is_empty())
            .collect()
    }

    /// The scenario row that walks the pair already; a pair with none is a derived row.
    pub const fn held_by(self) -> Option<Scenario> {
        match (self.from, self.to) {
            (ModeClass::Snapshot, ModeClass::Cursor) => {
                Some(Scenario::TransitionFullThenIncremental)
            }
            (ModeClass::CheckpointedPaging, ModeClass::Cursor) => {
                Some(Scenario::TransitionKeysetCheckpointThenIncrementalSameKey)
            }
            (ModeClass::UncheckpointedPaging, ModeClass::Cursor) => {
                Some(Scenario::TransitionKeysetThenIncrementalSameKey)
            }
            _ => None,
        }
    }

    /// What the first run after the switch must do.
    pub const fn outcome(self) -> Outcome {
        match (self.from, self.to) {
            (ModeClass::Cdc, _) | (_, ModeClass::Cdc) => Outcome::Refused,
            (
                ModeClass::CheckpointedPaging | ModeClass::UncheckpointedPaging,
                ModeClass::Cursor,
            ) => Outcome::Continues,
            _ => Outcome::FullPass,
        }
    }

    /// The engines an export of both classes runs on.
    pub fn engines(self) -> Vec<SourceType> {
        let mut all = SourceType::ALL.to_vec();
        all.retain(|&kind| runs_on(self.from, kind) && runs_on(self.to, kind));
        all
    }

    /// What an engine must run to have a cell of the pair.
    pub const fn needs(self) -> &'static [Capability] {
        const PAGED: ModeClass = ModeClass::CheckpointedPaging;
        const PLAIN: ModeClass = ModeClass::UncheckpointedPaging;
        match (self.from, self.to) {
            (PAGED | PLAIN, _) | (_, PAGED | PLAIN) => &[Capability::Mode(ExportMode::Chunked)],
            _ => &[],
        }
    }

    /// The row of the pair: `switch_snapshot_to_cdc`.
    pub fn row_id(self) -> String {
        format!("switch_{}_to_{}", label(self.from), label(self.to))
    }

    /// What the row promises.
    pub fn what(self) -> String {
        let then = match self.outcome() {
            Outcome::FullPass => "the next run reads every row again",
            Outcome::Continues => "the next run reads only the rows past the stored position",
            Outcome::Refused => {
                "every run stops with RIVET_DEST_PREFIX_MODE_MISMATCH and writes nothing, and over a prefix of its own the export delivers"
            }
        };
        format!(
            "an export switched from {} to {} under one name, state and prefix: {then}",
            means(self.from),
            means(self.to)
        )
    }

    /// The generated test of the pair's cell on `engine`.
    pub fn test(self, engine: SourceType) -> String {
        format!("{}_{}", self.row_id(), engine.label())
    }
}

/// The class as a sentence names it.
const fn means(class: ModeClass) -> &'static str {
    match class {
        ModeClass::Snapshot => "a snapshot",
        ModeClass::CheckpointedPaging => "paging with a checkpoint",
        ModeClass::UncheckpointedPaging => "paging without a checkpoint",
        ModeClass::Cursor => "a cursor",
        ModeClass::Cdc => "a change stream",
        ModeClass::SplitUnit => "a unit of a split plan",
    }
}

/// What a run with `--resume` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resumed {
    /// It delivers every row of the source.
    Every,
    /// It delivers the rows the runs before did not.
    Rest,
    /// It reads the rows of the parts that are gone again, and a cursor then the rows added since.
    Again,
    /// It stops with this code and exit class and writes nothing.
    Refused(&'static str, i32),
}

/// What `--resume` must do for an export of `kind` and `class` that finds `verdict` at its prefix (ADR-0041 D2; a change stream goes by its own position and stops at a batch manifest alone).
pub const fn resumed(kind: SourceType, verdict: VerdictKind, class: ModeClass) -> Resumed {
    use ModeClass as M;
    use VerdictKind as V;
    let paged = match class {
        M::CheckpointedPaging | M::UncheckpointedPaging | M::SplitUnit => true,
        M::Cursor => matches!(kind, SourceType::Mongo),
        M::Snapshot | M::Cdc => false,
    };
    match (verdict, class) {
        (V::ForeignMode, _) => Resumed::Refused(codes::DEST_PREFIX_MODE_MISMATCH.id, 5),
        (_, M::Cdc) => Resumed::Rest,
        (V::ForeignExport, _) => Resumed::Refused(codes::DEST_PREFIX_FOREIGN_EXPORT.id, 5),
        (V::Unreadable, _) => Resumed::Refused(codes::DEST_PREFIX_UNLISTABLE.id, 1),
        (V::NotInspectable, _) if paged => Resumed::Refused(codes::PLAN_REJECTED.id, 1),
        (_, M::UncheckpointedPaging) => Resumed::Refused(codes::CLI_OPTION_UNSUPPORTED.id, 1),
        (V::CompleteGone, M::CheckpointedPaging | M::Cursor) | (V::Lost, M::Cursor) => {
            Resumed::Again
        }
        (V::CompleteGone | V::Lost, _) => Resumed::Refused(codes::DEST_COMMITTED_PART_GONE.id, 5),
        (V::Complete, M::Cursor) => Resumed::Rest,
        (V::Complete, _) => Resumed::Refused(codes::DEST_ALREADY_COMPLETE.id, 5),
        (V::Partial, _) if paged => Resumed::Rest,
        (V::Absent | V::Untracked | V::Partial | V::NotInspectable, _) => Resumed::Every,
    }
}

/// The row of `verdict` and what it promises.
pub const fn verdict_row(verdict: VerdictKind) -> (&'static str, &'static str) {
    match verdict {
        VerdictKind::Absent => (
            "resume_over_absent",
            "`run --resume` over an empty prefix delivers every row; paging without a checkpoint is refused, for it has nothing to continue",
        ),
        VerdictKind::Untracked => (
            "resume_over_untracked",
            "`run --resume` over a prefix that holds a file rivet did not write delivers every row and leaves that file; paging without a checkpoint is refused",
        ),
        VerdictKind::Partial => (
            "resume_over_partial",
            "`run --resume` after a kill in the middle of a run: paging with a checkpoint and a change stream deliver the rest, a snapshot and an incremental run read again from their start, paging without a checkpoint is refused",
        ),
        VerdictKind::Complete => (
            "resume_over_complete",
            "`run --resume` over a finished export: a snapshot and paging are refused, a cursor and a change stream deliver the rows added since",
        ),
        VerdictKind::CompleteGone => (
            "resume_over_complete_gone",
            "`run --resume` over a finished export whose parts are gone: paging with a checkpoint reads the rows of the one again, a cursor those of both its runs, a snapshot is refused; a change stream goes on, its parts belong to the consumer",
        ),
        VerdictKind::Lost => (
            "resume_over_lost",
            "`run --resume` over a prefix without the manifest and marker of a run the state records as finished: a cursor writes them again and goes on, a snapshot and paging are refused; a change stream goes on from its own position",
        ),
        VerdictKind::ForeignMode => (
            "resume_over_foreign_mode",
            "`run --resume` over the manifest of the other mode, batch beside a change stream, is refused for every class",
        ),
        VerdictKind::ForeignExport => (
            "resume_over_foreign_export",
            "`run --resume` over the manifest of another export is refused; a change stream goes on, it does not judge the manifest's export yet (ADR-0041 D4 step 2)",
        ),
        VerdictKind::Unreadable => (
            "resume_over_unreadable",
            "`run --resume` over a manifest that is no JSON is refused; a change stream goes on, it does not judge the manifest yet (ADR-0041 D4 step 2)",
        ),
        VerdictKind::NotInspectable => (
            "resume_over_not_inspectable",
            "`run --resume` into stdout, which keeps no objects, writes every row; paging, which needs more than one file, is refused",
        ),
    }
}

/// The generated test of the verdict's cell on `engine`.
pub fn verdict_test(verdict: VerdictKind, engine: SourceType) -> String {
    format!("{}_{}", verdict_row(verdict).0, engine.label())
}
