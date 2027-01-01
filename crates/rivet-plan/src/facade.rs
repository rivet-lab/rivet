//! The public surface of rivet-plan: every item named outside the crate, by module path.

pub mod plan {
    pub use crate::config::{
        CompressionType, DestinationConfig, DestinationType, FormatType, MetaColumns,
    };
    pub use crate::plan::artifact::{
        ComputedPlanData, PlanArtifact, PlanDiagnostics, PlanPrioritizationSnapshot, StalenessCheck,
    };
    pub use crate::plan::build::{build_plan, parse_column_overrides_pub};
    pub use crate::plan::contract::{
        ChunkedPlan, ExtractionStrategy, IncrementalCursorPlan, KeysetPlan, NulledCells,
        ResolvedRunPlan, SettlePlan, build_time_window_query,
    };
    pub use crate::plan::explain::explain_strategy;
    pub use crate::plan::history::HistorySnapshot;
    pub use crate::plan::prioritization::{CostClass, ExportRecommendation, PrioritizationInputs};
    pub use crate::plan::reconcile::{
        PartitionKind, PartitionResult, PartitionStatus, ReconcileReport, ReconcileSummary,
    };
    pub use crate::plan::repair::{RepairAction, RepairOutcome, RepairPlan, RepairReport};
    pub use crate::plan::validate::{DiagnosticLevel, validate_plan};
    pub use rivet_load::facade::{load_settings, rollover};
    pub mod analysis {
        pub use crate::plan::analysis::{
            ChunkSparsityInfo, build_suggestion, check_connection_limit,
            check_dense_surrogate_cost, check_parallel_memory_risk, check_sparse_range,
            chunk_sparsity_from_counts, compute_verdict, derive_strategy, overlay_measured_rows,
            recommend_parallelism,
        };
    }
    pub mod build {
        pub use crate::plan::build::{
            build_plan_on, cdc_partition_rollover, chunk_column_not_integer,
            chunked_without_table_error, connect_source, expand_destination_templates,
            export_as_planned, parse_column_overrides_pub, project_table_read,
        };
        pub use rivet_load::facade::load_settings::continued_key;
    }
    pub mod campaign {
        pub use crate::plan::campaign::recommend_campaign;
    }
    pub mod cursor_admission {
        pub use crate::plan::cursor_admission::{Admission, admit_exports, cursor_renders};
    }
    pub mod diagnostic {
        pub use crate::plan::diagnostic::{
            ExportDiagnostic, HealthVerdict, RowSource, Severity, WarnedBy, Warning,
        };
    }
    pub mod explain {
        pub use crate::plan::explain::SMALL_TABLE_ROW_THRESHOLD;
    }
    pub mod inputs {
        pub use crate::plan::inputs::{PrioritizationHints, build_prioritization_inputs};
    }
    pub mod partition {
        pub use crate::plan::partition::{
            HIVE_NULL_PARTITION, NULL_BUCKET_LABEL, build_chunk_query_sql, build_null_count_query,
            generate_ranges, is_child_label,
        };
    }
    pub mod preflight {
        pub use crate::plan::preflight::{diagnose_exports, get_export_diagnostic};
    }
    pub mod recommend {
        pub use crate::plan::recommend::recommend_export;
    }
    #[cfg(any(test, feature = "testkit"))]
    pub mod test_support {
        pub use crate::plan::test_support::test_plan;
    }
    pub mod type_probe {
        pub use crate::plan::type_probe::{
            CapturedUnit, OnUnresolvedCapture, ReadAs, ReportUnit, SourceReach, capture_load_units,
            described_mappings, finer_than_microsecond_of, is_stream, on_source, probe_mappings,
            refuse_override_wire_mismatch_on, report_units, resolved_units, unit_overrides,
        };
    }
    pub mod validate {
        pub use crate::plan::validate::{Diagnostic, DiagnosticLevel, validate_plan};
    }
    pub mod waves {
        pub use crate::plan::waves::{PackItem, PackedWave, pack};
    }
}
