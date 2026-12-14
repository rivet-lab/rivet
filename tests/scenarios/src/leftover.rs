//! What a run that did not exit 0 may leave: the leftover kinds, the env a raw run declares them by, the role of each state table, and the stand facts the crash bodies read.

use rivet::config::SourceType;
use rivet::pipeline::BatchRunner;

macro_rules! define_leftover {
    ($($variant:ident => $slug:literal;)+) => {
        /// One kind of thing a run that did not exit 0 can leave behind.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum Leftover {
            $($variant),+
        }

        impl Leftover {
            /// Every kind, in report order.
            pub const ALL: &'static [Leftover] = &[$(Leftover::$variant),+];

            /// The kind's name in verdict lines, the env and known-defect classes.
            pub const fn slug(self) -> &'static str {
                match self {
                    $(Leftover::$variant => $slug),+
                }
            }
        }
    };
}

define_leftover! {
    FailureRecord => "failure-record";
    FailedManifest => "failed-manifest";
    ManifestBeforeAWrite => "failed-manifest-before-a-write";
    FirstFailedManifest => "first-failed-manifest";
    OrphanPart => "orphan-part";
    CdcCheckpoint => "cdc-checkpoint";
    CdcFlush => "cdc-committed-flush";
    DeliveredRun => "delivered-run";
    FileLog => "file-log";
    ObservedSchema => "observed-schema";
    ChunkCheckpoint => "chunk-checkpoint";
    ResumePoint => "resume-point";
    LoadAttempt => "load-attempt";
    ChangedFile => "changed-file";
    SuccessMarker => "success-marker";
    SuccessManifest => "success-manifest";
    SuccessRecord => "success-record";
    UnfinishedRecord => "unfinished-record";
    UnknownStatus => "unknown-status";
}

/// The env a raw run sets to the comma-separated [`Leftover`] kinds its failure may leave.
pub const FAILED_RUN_LEAVES_ENV: &str = "RIVET_TEST_FAILED_RUN_LEAVES";

/// How the default oracle reads the rows of one state table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Telemetry,
    Journal,
    Rows(Leftover),
}

/// Every table the state schema creates and how its rows are read; a table not named here is a resume point.
pub const STATE_TABLES: &[(&str, Role)] = &[
    ("export_metrics", Role::Journal),
    ("run_status", Role::Journal),
    ("load_run", Role::Journal),
    ("run_journal", Role::Telemetry),
    ("run_aggregate", Role::Telemetry),
    ("export_harm", Role::Telemetry),
    ("export_shape", Role::Telemetry),
    ("strategy_snapshot", Role::Telemetry),
    ("state_lease", Role::Telemetry),
    ("schema_version", Role::Telemetry),
    ("rivet_schema_version", Role::Telemetry),
    ("file_log", Role::Rows(Leftover::FileLog)),
    ("export_schema", Role::Rows(Leftover::ObservedSchema)),
    ("chunk_run", Role::Rows(Leftover::ChunkCheckpoint)),
    ("chunk_task", Role::Rows(Leftover::ChunkCheckpoint)),
    ("keyset_range", Role::Rows(Leftover::ChunkCheckpoint)),
    ("run_shape", Role::Rows(Leftover::ChunkCheckpoint)),
    ("export_state", Role::Rows(Leftover::ResumePoint)),
    ("export_progression", Role::Rows(Leftover::ResumePoint)),
    ("loaded_source_run", Role::Rows(Leftover::ResumePoint)),
    ("cdc_snapshot", Role::Rows(Leftover::ResumePoint)),
    ("export_load_spec", Role::Rows(Leftover::ResumePoint)),
    ("export_load_spec_run", Role::Rows(Leftover::ResumePoint)),
    ("load_spec_version", Role::Rows(Leftover::ResumePoint)),
];

/// How the oracle reads `table`; a table `STATE_TABLES` does not name is a resume point.
pub fn role_of(table: &str) -> Role {
    STATE_TABLES
        .iter()
        .find(|(name, _)| *name == table)
        .map_or(Role::Rows(Leftover::ResumePoint), |(_, role)| *role)
}

impl Leftover {
    /// The kind a slug names; an unknown slug is a harness error.
    pub fn from_slug(slug: &str) -> Leftover {
        Leftover::ALL
            .iter()
            .copied()
            .find(|k| k.slug() == slug)
            .unwrap_or_else(|| {
                panic!(
                    "unknown leftover kind `{slug}`; one of {:?}",
                    Leftover::ALL.iter().map(|k| k.slug()).collect::<Vec<_>>()
                )
            })
    }

    /// Whether a test may declare this kind.
    pub fn declarable(self) -> bool {
        !matches!(
            self,
            Leftover::ManifestBeforeAWrite
                | Leftover::SuccessMarker
                | Leftover::SuccessManifest
                | Leftover::SuccessRecord
                | Leftover::UnknownStatus
        )
    }

    /// The kind a known-defect class `a failed run left: <slug>` names, else `None`.
    pub fn of_known_defect_class(class: &str) -> Option<Leftover> {
        class
            .strip_prefix("a failed run left: ")
            .map(Leftover::from_slug)
    }
}

/// Whether the next run removes the parts a dead run left outside every manifest.
pub const fn removes_dead_parts(tracks_cursor: bool, page_size: Option<i64>) -> bool {
    !tracks_cursor && page_size.is_none()
}

/// Rows the first `parts` parts of a `rows`-row export hold.
pub fn rows_in_first_parts(page_size: Option<i64>, parts: usize, rows: i64) -> i64 {
    match page_size {
        Some(page) => rows.min(page.saturating_mul(i64::try_from(parts).unwrap_or(i64::MAX))),
        None => rows,
    }
}

/// The runner a crash row's engine column grades: the single runner on a SQL engine, the keyset runner on MongoDB; `runners:` holds the others.
pub const fn column_runner(kind: SourceType) -> BatchRunner {
    if kind.is_sql() {
        BatchRunner::Single
    } else {
        BatchRunner::KeysetSequential
    }
}

/// Manifest files a run that dies before its first write leaves, per runner a crash cell drives; `None` for the others.
pub const fn failed_run_manifest_files(runner: BatchRunner) -> Option<usize> {
    match runner {
        BatchRunner::Single | BatchRunner::ChunkedSequential | BatchRunner::KeysetSequential => {
            Some(0)
        }
        BatchRunner::ChunkedParallel => Some(2),
        BatchRunner::ChunkedSequentialCheckpoint
        | BatchRunner::ChunkedParallelCheckpoint
        | BatchRunner::KeysetParallel
        | BatchRunner::MongoParallel => None,
    }
}
