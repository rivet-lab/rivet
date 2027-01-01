//! The answers an Iceberg table gives shared load code: it runs no SQL, has no partitions here and keeps no change log.

use anyhow::Result;

use crate::config::SourceType;
use crate::config::load::PartitionSpec;
use crate::load::plan::{LoadMode, PartitionKey};
use crate::load::target::Warehouse;
use crate::types::target::{IceType, TargetType, TemporalKind, ValueRange};

/// The Iceberg target.
#[derive(Debug)]
pub struct Iceberg;

impl Warehouse for Iceberg {
    fn label(&self) -> &'static str {
        "Iceberg"
    }

    fn except_keyword(&self) -> &'static str {
        "EXCEPT"
    }

    fn quote_fqtn(&self, fqtn: &str) -> String {
        format!("`{fqtn}`")
    }

    fn quote_ident(&self, col: &str) -> String {
        format!("\"{col}\"")
    }

    fn position_order(&self, _engine: SourceType) -> Vec<String> {
        Vec::new()
    }

    fn parse_text(&self, _text: &str, _ty: &TargetType) -> Option<String> {
        None
    }

    fn sorts_null_first_descending(&self) -> bool {
        false
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        (
            TargetType::Iceberg(IceType::String),
            TargetType::Iceberg(IceType::Long),
        )
    }

    fn flag_type(&self) -> TargetType {
        TargetType::Iceberg(IceType::Boolean)
    }

    fn shape_unverified_note(&self, fqtn: &str) -> String {
        format!("  note: `{fqtn}` is written as a new snapshot; the ones before it stay readable")
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        true
    }

    fn partition_expr(
        &self,
        export: &str,
        _spec: &PartitionSpec,
        _column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(PartitionKey, String)> {
        rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: rivet writes unpartitioned Iceberg tables; drop `partition`"
        )
    }

    fn cluster_limit(&self) -> Option<usize> {
        None
    }

    fn unclusterable(&self, _t: &TargetType) -> Option<&'static str> {
        None
    }

    fn case_twins(&self) -> crate::load::target::CaseTwins {
        crate::load::target::CaseTwins::HeldNotRead(
            "DuckDB reads NULL for the first and its value for the second; Spark names either only with `spark.sql.caseSensitive=true`",
        )
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        false
    }

    fn caps_partitions_per_table(&self) -> bool {
        false
    }

    fn orchestrated_ranges(&self) -> &'static [(TemporalKind, ValueRange)] {
        &[]
    }

    fn refuses_null_lists(&self) -> bool {
        false
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        false
    }

    fn scratch_tables(&self, _table: &str, _mode: LoadMode) -> Vec<String> {
        Vec::new()
    }

    fn table_identity(&self, table: &str) -> String {
        table.to_string()
    }
}

#[cfg(test)]
mod tests;
