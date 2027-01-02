pub(crate) mod analysis;
pub(crate) mod artifact;
pub(crate) mod campaign;
pub(crate) mod diagnostic;
pub(crate) mod explain;
pub(crate) mod history;
pub(crate) mod inputs;
pub(crate) use rivet_load::facade::load_settings;
pub(crate) mod partition;
pub(crate) mod preflight;
pub(crate) mod prioritization;
pub(crate) mod recommend;
pub(crate) mod reconcile;
pub(crate) mod repair;
pub(crate) use rivet_load::facade::rollover;
pub(crate) mod type_probe;
pub(crate) mod validate;
pub(crate) mod waves;

#[allow(unused_imports)]
pub(crate) use history::{HistorySnapshot, LastStatus};

pub(crate) use artifact::{ComputedPlanData, PlanDiagnostics};
#[allow(unused_imports)]
pub(crate) use explain::explain_strategy;
#[allow(unused_imports)]
pub(crate) use prioritization::{
    CampaignRecommendation, CostClass, CursorQuality, ExportRecommendation, PrioritizationInputs,
    PrioritizationStrategyKind, PriorityClass, RecommendationReason, RecommendationReasonKind,
    RecommendedWave, RiskClass, SourceFreshnessHint,
};
#[allow(unused_imports)]
pub(crate) use reconcile::{
    PartitionKind, PartitionResult, PartitionStatus, ReconcileReport, ReconcileSummary,
};
#[allow(unused_imports)]
pub(crate) use repair::{RepairAction, RepairOutcome, RepairPlan, RepairReport, RepairSummary};

#[allow(unused_imports)]
pub(crate) use crate::config::{
    CompressionType, DestinationConfig, DestinationType, FormatType, MetaColumns, QualityConfig,
    SchemaDriftPolicy, SourceConfig, TimeColumnType,
};

pub(crate) mod build;
pub(crate) mod contract;
pub(crate) mod cursor_admission;
pub(crate) mod day_admission;
mod shape;
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod test_support;

pub(crate) use contract::{ExtractionStrategy, ResolvedRunPlan, SettlePlan};
