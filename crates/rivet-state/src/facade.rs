//! The public surface of rivet-state: every item named outside the crate, by module path.

pub mod state {
    pub use crate::state::{
        Accepted, Boundary, ChunkTaskInfo, DeliveredRun, DurablePart, ExportMetric,
        ExportProgression, FilePart, FileRecord, FinishOutcome, KeysetRangePart, KeysetRangeRow,
        Landing, LoadLease, LoadRecord, LoadSpec, LoadSpecColumn, LoadStatus, MetricRow,
        NOTHING_DONE, OnLeaseLoss, PendingBaselines, ProgressClaim, ProgressKey, RecordedRun,
        RunAggregate, RunAggregateEntry, RunShape, SchemaChange, SchemaColumn, StateRef,
        StateStore, StrategySnapshot, arrow_schema_to_columns, file_token, found_table,
        incarnation_of_tables, joins_capture, lock_wait_s, numbered, picked_by_the_login,
        population_of, schema_change_between, schema_fingerprint, set_lock_wait,
    };
    pub mod copy {
        pub use crate::state::copy::{copy_sqlite_to_postgres, done_note, endpoints};
    }
    #[doc(hidden)]
    pub mod for_tests {
        pub use crate::state::for_tests::{TABLE_ROLES, TableRole};
    }
}
