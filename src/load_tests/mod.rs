//! The shared load code graded over each warehouse (ADR-0044: the cross-crate half of the former `load` tests).

mod bigquery;
mod cdc;
mod clickhouse;
mod compact;
pub(crate) mod driver;
mod move_target;
mod orchestrate;
mod partition;
mod partition_budget;
mod plan;
mod renamed;
mod status;
mod target_range;
mod warehouses;

pub(crate) use driver::*;

/// A plan for `mode` under the target choice the bin assembles.
pub(crate) fn test_plan(
    mode: crate::load::plan::LoadMode,
    gcs_prefix: &str,
) -> crate::load::plan::LoadPlan {
    rivet_load::facade::load::plan::test_plan(mode, gcs_prefix, crate::targets::targets())
}
