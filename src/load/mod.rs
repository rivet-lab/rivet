//! Warehouse load layer: the shared interface and driver of `rivet-load`, the three target crates and the target assembly (ADR-0044 Rule 7).

mod assemble;

pub use assemble::{Assembly, build_loader, targets};
pub use rivet_load::load::*;
pub use rivet_load_bigquery::{bigquery, bq_rest};
pub use rivet_load_clickhouse::clickhouse;
pub use rivet_load_snowflake::{snowflake, snowflake_rest};

#[cfg(test)]
mod tests;
