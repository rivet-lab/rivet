//! The answers an Iceberg table gives shared load code: it runs no SQL, has no partitions here and keeps no change log.

use anyhow::Result;

use rivet_load::facade::partition_layout::{PartitionField, PartitionLayout};

use crate::config::load::{PartitionForm, PartitionSpec};
use crate::config::{DestinationType, SourceType};
use crate::iceberg::table::HINT;
use crate::load::plan::{LoadMode, PartitionKey};
use crate::load::target::{TypeClash, Warehouse};
use crate::types::target::{IceType, TargetType, TemporalKind, ValueRange};

/// The start of the names, under a table's location, of the files `rivet compact` writes.
pub(super) const COMPACTED_PREFIX: &str = "data/compact-";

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
        spec: &PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(PartitionKey, String)> {
        let PartitionForm::Column {
            column,
            granularity,
        } = &spec.form
        else {
            rivet_bail!(
                crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
                "export `{export}`: an Iceberg table is partitioned by a date or time `column`"
            );
        };
        let layout = PartitionLayout::parse(column, Some(*granularity))?;
        for name in layout.columns() {
            column_type(name)?;
        }
        let first = layout.columns().next().map(str::to_string);
        let key = PartitionKey::Time {
            column: first,
            granularity: *granularity,
        };
        let when = if layout.later { " later" } else { "" };
        let text = layout.fields.iter().map(PartitionField::text);
        Ok((
            key,
            format!("{}{when}", text.collect::<Vec<_>>().join(", ")),
        ))
    }

    fn cluster_limit(&self) -> Option<usize> {
        None
    }

    fn unclusterable(&self, _t: &TargetType) -> Option<&'static str> {
        None
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        false
    }

    fn caps_partitions_per_table(&self) -> bool {
        false
    }

    fn orchestrated_ranges(&self, _ty: &TargetType) -> &'static [(TemporalKind, ValueRange)] {
        &[]
    }

    fn null_list_refusal(&self, _ty: &TargetType) -> Option<&'static str> {
        None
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

    fn type_clash(&self, _writes: &TargetType, _held: &TargetType) -> Option<TypeClash> {
        None
    }

    fn place(&self, _names: &[&str]) -> String {
        "Iceberg tables over the exported files".to_string()
    }

    fn keeps_beside_the_parts(&self, key: &str, dir: &str) -> bool {
        let dir = dir.trim_end_matches('/');
        let under = match dir.is_empty() {
            true => Some(key),
            false => key.strip_prefix(dir).and_then(|k| k.strip_prefix('/')),
        };
        under.is_some_and(|name| {
            name == HINT
                || name.starts_with("metadata/")
                    && [".metadata.json", ".avro", ".puffin"]
                        .iter()
                        .any(|end| name.ends_with(end))
        })
    }

    fn server_key(&self, _address: &str) -> String {
        String::new()
    }

    fn reads_from(&self, dest: DestinationType) -> bool {
        matches!(
            dest,
            DestinationType::Local | DestinationType::Gcs | DestinationType::S3
        )
    }

    fn readable_destinations(&self) -> &'static str {
        "a local directory, S3 or GCS. Export to one of them, or drop the load block."
    }

    fn names_jobs(&self) -> bool {
        false
    }

    fn renames_lookalikes(&self) -> bool {
        false
    }

    fn budgets_partitions(&self) -> bool {
        false
    }

    fn fills_an_added_column(&self) -> bool {
        false
    }

    fn renames_a_column(&self) -> bool {
        false
    }

    fn stops_at_a_retype(&self, _was: &str, _now: &str) -> bool {
        false
    }

    fn keeps_column_types(&self, mode: LoadMode) -> bool {
        mode != LoadMode::Full
    }

    fn draft(
        &self,
        _flag: &dyn Fn(&str) -> Option<crate::secret::Secret>,
    ) -> Option<crate::load::target::LoadDraft> {
        None
    }
}

#[cfg(test)]
mod tests;
