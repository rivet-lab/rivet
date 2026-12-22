//! What each lifecycle scenario leaves behind, in the state database, under the destination prefix and beside the config: the rows of docs/scenario-artifact-matrix.yaml, run by dev/pytools/scenario_artifacts.py.

use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::{ExportMode, SourceType};

/// The head of the generated matrix.
pub const HEADER: &str = "\
# Scenario x artifact matrix: what rivet leaves behind after each lifecycle event.
#
# Generated from the registry in tests/scenarios/src/artifact.rs, do not edit:
# RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite the_scenario_matrices_are
#
# dev/pytools/scenario_artifacts.py runs each scenario on each of its `engines`, snapshots every
# artifact class and compares the snapshot with `expect`: a count, a bound (\">0\", \">=2\"), or
# `[]`, must be empty. An engine under `gaps:` could run the scenario and has no driver in the
# runner yet; the runner prints and counts these. An engine under `refused:` is one the product
# refuses the named capability.

";

macro_rules! define_artifact_class {
    ($($variant:ident => $id:literal, $what:literal;)+) => {
        /// One class of artifact every snapshot collects.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum ArtifactClass {
            $($variant),+
        }

        impl ArtifactClass {
            /// Every class, in matrix order.
            pub const ALL: &'static [ArtifactClass] = &[$(ArtifactClass::$variant),+];

            /// The class's key in an `expect:` block and in the runner's snapshot.
            pub const fn id(self) -> &'static str {
                match self {
                    $(ArtifactClass::$variant => $id),+
                }
            }

            /// What the count is of.
            pub const fn what(self) -> &'static str {
                match self {
                    $(ArtifactClass::$variant => $what),+
                }
            }
        }
    };
}

define_artifact_class! {
    RunStatusRunning => "run_status_running", "run_status rows still marked `running`. A COMPLETED run must leave none — a survivor makes `has_active_run_on_prefix` answer true forever, which defers gc and (since the load excludes active runs from its consumed set) stops the load recording progress on that prefix.";
    RunStatusTerminal => "run_status_terminal", "run_status rows in a terminal status (success/failed/interrupted).";
    ExportMetricsRows => "export_metrics_rows", "export_metrics rows — one per run attempt, carrying files_committed, the retry guard's only input.";
    FilesCommitted => "files_committed", "the newest export_metrics row's files_committed. Must equal the parts actually on disk, INCLUDING after an abort: the duplicate guard reads this and nothing else.";
    ChunkRunRows => "chunk_run_rows", "chunk_run rows (chunk-checkpoint plans).";
    ChunkTaskRunning => "chunk_task_running", "chunk_task rows stuck `running` — a crash leaves these; a resume must reset them.";
    FileLogRows => "file_log_rows", "file_log rows — the per-part journal a resume rehydrates from.";
    LoadRunRows => "load_run_rows", "load_run audit rows, one per load attempt per table.";
    LoadedSourceRunIds => "loaded_source_run_ids", "the load skip set. An IN-FLIGHT source run must NOT appear (its manifest can still grow); a terminal one must.";
    CommittedMatchesParts => "committed_matches_parts", "1 iff the meta-DB's `files_committed` EQUALS the parquet parts actually under the prefix — the two sides reconciled against each other, not each against its own `>0`. Only meaningful for a single-run scenario: on a repeated run the parts accumulate while `files_committed` is the newest run's, so the scenarios that mean it ask for it by name.";
    PartsOnDisk => "parts_on_disk", "*.parquet under the destination prefix.";
    ManifestsSuccess => "manifests_success", "manifest-<run_id>.json with status success.";
    ManifestsNonSuccess => "manifests_non_success", "manifest-<run_id>.json with any other status. These are never deleted by gc, so a scenario that leaves one must say so — one such file used to make every later run unloadable.";
    SuccessMarker => "success_marker", "_SUCCESS at the prefix (1 or 0).";
    CanonicalManifest => "canonical_manifest", "manifest.json — the last-writer-wins pointer.";
    CheckpointFile => "checkpoint_file", "the CDC checkpoint sidecar (1 or 0).";
}

/// How many artifacts of one class a scenario must leave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expected {
    Empty,
    Exactly(u32),
    AtLeast(u32),
}

impl Expected {
    /// The expectation as the runner reads it.
    pub fn spelling(self) -> String {
        match self {
            Expected::Empty => "[]".to_string(),
            Expected::Exactly(n) => n.to_string(),
            Expected::AtLeast(1) => "\">0\"".to_string(),
            Expected::AtLeast(n) => format!("\">={n}\""),
        }
    }
}

/// One lifecycle scenario: what it does, what it needs of an engine, the engines the runner cannot drive it on yet, and what it must leave.
#[derive(Clone, Copy, Debug)]
pub struct ArtifactScenario {
    pub id: &'static str,
    pub what: &'static str,
    pub needs: &'static [Capability],
    pub open: &'static [(SourceType, &'static str)],
    pub expect: &'static [(ArtifactClass, Expected)],
}

/// Why the runner drives no scenario at all on `engine`, or `None` where it has a seeded source.
pub fn undriven(engine: SourceType) -> Option<&'static str> {
    (engine == SourceType::Oracle).then_some("the runner has no Oracle golden-seed mapping")
}

impl ArtifactScenario {
    /// The first capability the scenario needs that the product refuses `engine`.
    pub fn refused(&self, engine: SourceType) -> Option<Capability> {
        self.needs
            .iter()
            .copied()
            .find(|&n| engine.refusal(n).is_some())
    }

    /// Whether the product runs what the scenario does on `engine`.
    pub fn admits(&self, engine: SourceType) -> bool {
        self.refused(engine).is_none()
    }

    /// Why an admitted `engine` is not run yet, or `None` when the runner drives it.
    fn gap(&self, engine: SourceType) -> Option<&'static str> {
        let own = self.open.iter().find(|(e, _)| *e == engine);
        own.map(|(_, why)| *why).or_else(|| undriven(engine))
    }

    /// The engines the runner drives the scenario on.
    pub fn engines(&self) -> Vec<SourceType> {
        SourceType::ALL
            .into_iter()
            .filter(|&e| self.admits(e) && self.gap(e).is_none())
            .collect()
    }

    /// The admitted engines the runner does not drive yet, each with the reason.
    pub fn gaps(&self) -> Vec<(SourceType, &'static str)> {
        SourceType::ALL
            .into_iter()
            .filter(|&e| self.admits(e))
            .filter_map(|e| self.gap(e).map(|why| (e, why)))
            .collect()
    }
}

/// What a range-chunked or keyset scenario needs.
const CHUNKED: &[Capability] = &[Capability::Mode(ExportMode::Chunked)];
/// What a change-stream scenario needs.
const CDC: &[Capability] = &[Capability::Mode(ExportMode::Cdc)];
/// What a scenario that loads a change stream needs.
const CDC_LOADED: &[Capability] = &[Capability::Mode(ExportMode::Cdc), Capability::CdcLoad];

/// The runner's change-stream drivers speak SQL to the CDC stands.
const MONGO_STREAM: (SourceType, &str) = (
    SourceType::Mongo,
    "the runner has no MongoDB change-stream driver",
);
/// The keyset scenarios on SQL Server.
const MSSQL_KEYSET: (SourceType, &str) = (
    SourceType::Mssql,
    "the runner's keyset key is not wired for the SQL Server seed table",
);

/// Every scenario, in matrix order.
pub const SCENARIOS: &[ArtifactScenario] = &[
    ArtifactScenario {
        id: "clean_full",
        what: "a plain `mode: full` export against the golden seed, no checkpoint, no load.",
        needs: &[],
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::RunStatusTerminal, Expected::Exactly(1)),
            (ArtifactClass::ExportMetricsRows, Expected::Exactly(1)),
            (ArtifactClass::PartsOnDisk, Expected::AtLeast(1)),
            (ArtifactClass::CommittedMatchesParts, Expected::Exactly(1)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(1)),
            (ArtifactClass::ManifestsNonSuccess, Expected::Empty),
            (ArtifactClass::SuccessMarker, Expected::Exactly(1)),
            (ArtifactClass::CanonicalManifest, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "clean_chunked",
        what: "range-chunked export over the seed's integer PK, no checkpoint.",
        needs: CHUNKED,
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::PartsOnDisk, Expected::AtLeast(1)),
            (ArtifactClass::CommittedMatchesParts, Expected::Exactly(1)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(1)),
            (ArtifactClass::ManifestsNonSuccess, Expected::Empty),
            (ArtifactClass::ChunkRunRows, Expected::Exactly(0)),
            (ArtifactClass::SuccessMarker, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "clean_chunked_checkpoint",
        what: "chunk-checkpoint export, clean. The checkpoint plan is recorded and every task completes.",
        needs: CHUNKED,
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::ChunkRunRows, Expected::Exactly(1)),
            (ArtifactClass::ChunkTaskRunning, Expected::Empty),
            (ArtifactClass::FileLogRows, Expected::AtLeast(1)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(1)),
            (ArtifactClass::SuccessMarker, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "crash_then_resume",
        what: "crash mid-chunk (`RIVET_TEST_PANIC_AT=after_chunk_file:0`), then `run --resume`. THE scenario that caught the ledger leak: the resume opens a row under a fresh id, adopts the prior one, and must close BOTH.",
        needs: CHUNKED,
        open: &[(
            SourceType::Mssql,
            "the crash and resume is not wired for SQL Server in the runner",
        )],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::ChunkTaskRunning, Expected::Empty),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(1)),
            (ArtifactClass::SuccessMarker, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "keyset_parallel_clean",
        what: "parallel keyset over the seed's unique key.",
        needs: CHUNKED,
        open: &[MSSQL_KEYSET],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::PartsOnDisk, Expected::AtLeast(1)),
            (ArtifactClass::CommittedMatchesParts, Expected::Exactly(1)),
            (ArtifactClass::FilesCommitted, Expected::AtLeast(1)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(1)),
            (ArtifactClass::SuccessMarker, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "keyset_parallel_worker_error",
        what: "one worker errors (`RIVET_TEST_ERROR_AT=keyset_parallel_worker:2`). The successful ranges' parts are durable and MUST be counted — the retry guard reads files_committed and nothing else.",
        needs: CHUNKED,
        open: &[
            (
                SourceType::Mysql,
                "the injected worker error is wired for PostgreSQL only",
            ),
            MSSQL_KEYSET,
        ],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::PartsOnDisk, Expected::AtLeast(1)),
            (ArtifactClass::FilesCommitted, Expected::AtLeast(1)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(0)),
            (ArtifactClass::SuccessMarker, Expected::Exactly(0)),
        ],
    },
    ArtifactScenario {
        id: "incremental_twice",
        what: "two incremental runs over a cursor column, the second after new rows.",
        needs: &[],
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::ExportMetricsRows, Expected::Exactly(2)),
            (ArtifactClass::ManifestsSuccess, Expected::Exactly(2)),
            (ArtifactClass::ManifestsNonSuccess, Expected::Empty),
        ],
    },
    ArtifactScenario {
        id: "cdc_until_current_twice",
        what: "two bounded CDC cycles into one prefix. Both runs' parts must survive — the sink names parts run-uniquely so cycle 2 cannot clobber cycle 1.",
        needs: CDC,
        open: &[MONGO_STREAM],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::CheckpointFile, Expected::Exactly(1)),
            (ArtifactClass::ManifestsSuccess, Expected::AtLeast(2)),
            (ArtifactClass::ManifestsNonSuccess, Expected::Empty),
        ],
    },
    ArtifactScenario {
        id: "cdc_initial_snapshot",
        what: "`initial: snapshot` — the synthesized leg plus the drain, sharing a prefix by design. The leg's family must be its PARENT export, or the load refuses rivet's own output.",
        needs: CDC,
        open: &[MONGO_STREAM],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::CheckpointFile, Expected::Exactly(1)),
            (ArtifactClass::ManifestsSuccess, Expected::AtLeast(2)),
        ],
    },
    ArtifactScenario {
        id: "load_full_replace",
        what: "export then load into the warehouse, replace semantics. Warehouse-bound: BigQuery credentials, else a named skip.",
        needs: &[],
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::LoadRunRows, Expected::Exactly(1)),
            (ArtifactClass::LoadedSourceRunIds, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "load_cdc_append_twice",
        what: "two CDC load cycles. Each terminal source run is recorded consumed exactly once — the second load must not re-append the first cycle. `loaded_source_run_ids` is a bound because the first, anchoring run captures nothing on SQL Server, and a run with no files is not recorded as consumed. Warehouse-bound: BigQuery credentials, else a named skip.",
        needs: CDC_LOADED,
        open: &[MONGO_STREAM],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::LoadRunRows, Expected::Exactly(2)),
            (ArtifactClass::LoadedSourceRunIds, Expected::AtLeast(2)),
        ],
    },
    ArtifactScenario {
        id: "load_racing_an_active_run",
        what: "a load fired while a source run is still `running` on the prefix. The in-flight run must NOT enter the skip set — its manifest can still grow, and recording it strands every part written afterwards. Warehouse-bound: BigQuery credentials, else a named skip.",
        needs: CDC_LOADED,
        open: &[MONGO_STREAM],
        expect: &[
            (ArtifactClass::LoadedSourceRunIds, Expected::Exactly(0)),
            (ArtifactClass::LoadRunRows, Expected::Exactly(1)),
        ],
    },
    ArtifactScenario {
        id: "load_after_a_failed_run",
        what: "a Failed manifest sits under the prefix beside successful runs. The successful ones must still load — nothing ever deletes a terminal manifest, so a blocking check is a permanent stall. MUST be driven in an APPEND mode: in `full` the loader takes `latest_full` (the newest manifest only), so the Failed one never reaches `reconcile` and the scenario grades nothing — verified by re-introducing the defect against a `full` fixture and watching the cell stay GREEN. The aborted export runs twice, and the first of the two loads creates the append target. Warehouse-bound: BigQuery credentials, else a named skip.",
        needs: &[],
        open: &[],
        expect: &[
            (ArtifactClass::ManifestsNonSuccess, Expected::AtLeast(1)),
            (ArtifactClass::LoadRunRows, Expected::Exactly(2)),
            (ArtifactClass::LoadedSourceRunIds, Expected::AtLeast(1)),
        ],
    },
    ArtifactScenario {
        id: "gc_orphans_after_crash",
        what: "gc with a crash orphan and a live run present: the orphan goes, the live run's parts stay. Warehouse-bound: BigQuery credentials, else a named skip.",
        needs: &[],
        open: &[],
        expect: &[
            (ArtifactClass::RunStatusRunning, Expected::Empty),
            (ArtifactClass::ManifestsSuccess, Expected::AtLeast(1)),
        ],
    },
];
