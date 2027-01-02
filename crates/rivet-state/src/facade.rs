//! The public surface of rivet-state: every item named outside the crate, by module path.

pub mod state {
    pub use crate::state::{
        Accepted, BaselineLog, BaselineRecord, Boundary, Break, CatalogMark, ChunkRuns,
        ChunkTaskInfo, ChunkTasks, ContinuedRun, Cursors, DeliveredRun, Due, DurablePart,
        ExportMetric, ExportProgression, FilePart, FileRecord, FinishOutcome, FoundTable, Journals,
        KeysetRangePart, KeysetRangeRow, KeysetRanges, Landing, Leases, LoadLease, LoadRecord,
        LoadSpec, LoadSpecColumn, LoadSpecs, LoadStatus, Loads, MetricRow, Metrics, NOTHING_DONE,
        OnLeaseLoss, PartLog, PendingBaselines, Progress, ProgressClaim, ProgressKey, Progression,
        Promise, PromisedRun, REPAIR_MODE, ReadRange, RecordedRun, RunAggregate, RunAggregateEntry,
        RunScope, RunShape, Runs, RunsAt, SchemaChange, SchemaColumn, Schemas, SlotPositions,
        SlotStream, Standing, StateRef, StateStore, StrategySnapshot, TargetTable, UnfinishedRuns,
        arrow_schema_to_columns, file_token, incarnation_of_tables, joins_capture, lock_wait_s,
        population_of, schema_change_between, schema_fingerprint, set_lock_wait, shown_source,
        source_table_field, split_giant,
    };
    pub mod copy {
        pub use crate::state::copy::{copy_sqlite_to_postgres, done_note, endpoints};
    }
    #[doc(hidden)]
    pub mod for_tests {
        pub use crate::state::for_tests::{TABLE_ROLES, TableRole};
    }
}
