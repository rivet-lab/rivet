//! The rows of the cdc-axis matrix: a field of the `cdc:` block, a crash point of the stream, or a promise about what a run records, each graded by a live cell per engine.

use rivet::config::SourceType;

/// The file of the bodies every generated cell runs.
pub const FILE: &str = "tests/live/live_cdc_axis.rs";

/// What a live cell does to one stream driven by a config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CdcDrill {
    /// `backfill: auto` over a batch export of the table, then the delta, then an idle run.
    Backfill,
    /// `initial: snapshot`, then the delta, then an idle run.
    Initial,
    /// The position file put back to an earlier one; PostgreSQL: its slot dropped.
    Checkpoint,
    /// A continuous run held at its open while the changes are made, ended at its cap, a CSV part per commit; then a bounded run.
    Capped,
    /// Commits past a part's memory budget.
    MemoryRoll,
    /// A bounded run held at each of its crash points while a change is made, then a quiet source and a next run.
    Held,
    /// The fields that name the engine's own stream.
    OwnStream,
    /// Two tables in one export.
    Tables,
}

impl CdcDrill {
    /// The body that runs the drill.
    pub const BODY: &'static str = "a_cdc_stream";

    /// The generated test of the drill on `engine`.
    pub fn test(self, engine: SourceType) -> String {
        let stem = match self {
            CdcDrill::Backfill => "backfill",
            CdcDrill::Initial => "initial",
            CdcDrill::Checkpoint => "checkpoint",
            CdcDrill::Capped => "capped",
            CdcDrill::MemoryRoll => "memory_roll",
            CdcDrill::Held => "held",
            CdcDrill::OwnStream => "own_stream",
            CdcDrill::Tables => "tables",
        };
        format!("cdc_axis_{stem}_{}", engine.label())
    }
}

macro_rules! define_rows {
    ($name:ident { $($variant:ident => $id:literal: $what:literal;)+ }) => {
        /// A kind of row of the matrix.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $name {
            $($variant,)+
        }

        impl $name {
            /// Every row, in ledger order.
            pub const ALL: &'static [$name] = &[$($name::$variant,)+];

            /// The row's id.
            pub const fn id(self) -> &'static str {
                match self {
                    $($name::$variant => $id,)+
                }
            }

            /// What the row promises.
            pub const fn what(self) -> &'static str {
                match self {
                    $($name::$variant => $what,)+
                }
            }
        }
    };
}

define_rows! {
    CdcField {
        Backfill => "backfill": "the first run reads the baseline through the paired batch export, the next one delivers the later change alone, and an idle run adds nothing";
        Initial => "initial": "`snapshot`: the first run holds the rows that were there before the anchor, the next one delivers the later change alone, and an idle run adds nothing";
        Checkpoint => "checkpoint": "the run starts where the file an earlier release left says, and moves it into the state: an earlier position in it delivers the change made since it again (PostgreSQL, where the slot holds the changes: with the file present a dropped slot is refused)";
        UntilCurrent => "until_current": "`false`: the run also delivers what is committed after it opened, up to its cap (Oracle: refused, its drain is always bounded); `true`: it delivers what is pending and ends";
        MaxEvents => "max_events": "a cap reached inside a transaction stops the run after its commit (MongoDB: at the change, each has a resume token), and the next runs deliver the rest once";
        Rollover => "rollover": "one row per part cuts a part at each commit";
        RolloverMemoryMb => "rollover_memory_mb": "changes past the budget are cut into more than one part, far below the row count of `rollover`, and none is lost";
        ServerId => "server_id": "the binlog dump is registered at the server under the given id";
        Slot => "slot": "the run reads the named slot: under another name the pending change is not delivered, under its own it is";
        Publication => "publication": "the run reads through the named publication: it delivers with the default one gone, and is refused by name with the named one gone";
        CaptureInstance => "capture_instance": "the run reads the named capture instance: a name no instance has is refused, and the pending change is delivered under the right one";
    }
}

define_rows! {
    CdcHook {
        AfterOpen => "cdc_after_open": "a crash with the stream open and nothing read: the next run delivers every change once";
        BeforeResolve => "cdc_before_resolve": "a crash before the columns are resolved: the next run delivers every change once";
        AfterFlushBeforeAck => "cdc_after_flush_before_ack": "a crash with a part written and the source not acknowledged: the next run reads the changes again, none lost";
        AfterCheckpointBeforeAck => "cdc_after_checkpoint_before_ack": "a crash with the checkpoint written and the source not acknowledged: the crashed and the next run together hold every change";
        AfterAck => "cdc_after_ack": "a crash after an acknowledgement: the crashed and the next run together hold every change";
        AfterAckOfParts => "cdc_after_ack_of_parts": "a crash after the acknowledgement of written parts: the crashed run's parts are declared, and the next run delivers the rest once";
        BeforeManifest => "cdc_before_manifest": "a crash with every part written and the run not closed: the parts are declared, and the next run adds nothing";
    }
}

define_rows! {
    CdcPromise {
        Tables => "tables": "two tables in one export: each lands under a prefix of its own with a manifest of its own, and the next run adds nothing (SQL Server: refused, a capture instance holds one table)";
        Format => "format": "`csv` writes the changes as CSV parts and no Parquet";
        Resume => "resume": "a run over an unchanged source adds nothing";
        ChangeDuringRun => "change_during_the_run": "a change made while a bounded run stands at any of its crash points, with nothing after it, is delivered once by that run or the next";
        ManifestCopies => "manifest_copies": "the manifests of all runs together declare every change; each one's part count, row count, sizes and digests are those of its files";
        OrphanParts => "orphan_parts": "without a crash every data file is declared by a manifest";
        LedgerFiles => "ledger_covers_every_durable_file": "every data file on disk has its `file_log` row, a crashed run's too";
        LedgerRun => "ledger_records_the_run_in_flight": "a crashed run that wrote parts has one `export_metrics` row, `running`, with the rows of its parts; a finished run has one, not `running`";
        RunStatus => "run_status_lifecycle": "a crashed run stays `running` in `run_status` and the runs before and after it are finished";
    }
}

/// A row no live cell of this matrix grades: its id, what it promises, and the test that holds it or why none does.
pub struct Elsewhere {
    pub id: &'static str,
    pub what: &'static str,
    pub held: Result<&'static str, &'static str>,
}

/// The rows graded by a test of another suite, and the ones open.
pub const ELSEWHERE: &[Elsewhere] = &[
    Elsewhere {
        id: "cloud_destination",
        what: "a stream staged on an object store commits there and loads from there",
        held: Ok("a_cdc_stream_staged_on_s3_loads_into_clickhouse"),
    },
    Elsewhere {
        id: "schema_fingerprint",
        what: "a CDC manifest records the fingerprint of the schema it was written under",
        held: Err(
            "a CDC manifest records an empty `schema_fingerprint`; a batch manifest records a real one",
        ),
    },
    Elsewhere {
        id: "continuous_daemon_lifetime",
        what: "a stream left running for hours keeps its memory and its checkpoint cadence",
        held: Err(
            "`until_current: false` is graded up to its cap; dev/pytools/cdc_soak.py is the long run and no job starts it",
        ),
    },
];

impl CdcField {
    /// The engines that read the field: one for a field of its own stream, else every one.
    pub fn engines(self) -> Vec<SourceType> {
        match self {
            CdcField::Slot | CdcField::Publication => vec![SourceType::Postgres],
            CdcField::CaptureInstance => vec![SourceType::Mssql],
            CdcField::ServerId => vec![SourceType::Mysql],
            CdcField::Backfill
            | CdcField::Initial
            | CdcField::Checkpoint
            | CdcField::UntilCurrent
            | CdcField::MaxEvents
            | CdcField::Rollover
            | CdcField::RolloverMemoryMb => SourceType::ALL.to_vec(),
        }
    }

    /// The drill that grades the field.
    pub const fn drill(self) -> CdcDrill {
        match self {
            CdcField::Backfill => CdcDrill::Backfill,
            CdcField::Initial => CdcDrill::Initial,
            CdcField::Checkpoint => CdcDrill::Checkpoint,
            CdcField::UntilCurrent | CdcField::MaxEvents | CdcField::Rollover => CdcDrill::Capped,
            CdcField::RolloverMemoryMb => CdcDrill::MemoryRoll,
            CdcField::ServerId
            | CdcField::Slot
            | CdcField::Publication
            | CdcField::CaptureInstance => CdcDrill::OwnStream,
        }
    }
}

impl CdcHook {
    /// The body that crashes a run at the point.
    pub const BODY: &'static str = "a_crash_at";

    /// The generated test of the point on `engine`.
    pub fn test(self, engine: SourceType) -> String {
        let point = self.id().trim_start_matches("cdc_");
        format!("cdc_axis_crash_{point}_{}", engine.label())
    }
}

/// The live cell that grades a promise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GradedBy {
    Drill(CdcDrill),
    Crash(CdcHook),
}

impl CdcPromise {
    /// What grades the promise.
    pub const fn graded_by(self) -> GradedBy {
        match self {
            CdcPromise::Tables => GradedBy::Drill(CdcDrill::Tables),
            CdcPromise::Format | CdcPromise::OrphanParts => GradedBy::Drill(CdcDrill::Capped),
            CdcPromise::Resume => GradedBy::Drill(CdcDrill::Initial),
            CdcPromise::ChangeDuringRun => GradedBy::Drill(CdcDrill::Held),
            CdcPromise::ManifestCopies => GradedBy::Drill(CdcDrill::MemoryRoll),
            CdcPromise::LedgerFiles | CdcPromise::LedgerRun | CdcPromise::RunStatus => {
                GradedBy::Crash(CdcHook::AfterAckOfParts)
            }
        }
    }
}
