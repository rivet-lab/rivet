//! The warehouse assembly of a pipeline unit test: each warehouse answers what the pipeline asks and nothing else.

use anyhow::Result;

use crate::config::DestinationType;
use crate::config::load::{LoadTargetKind, PartitionSpec};
use crate::load::plan::{LoadMode, PartitionKey};
use crate::load::target::{TypeClash, Warehouse, Warehouses};
use crate::types::target::{TargetType, TemporalKind, ValueRange};

/// A warehouse of the answers the pipeline reads.
#[derive(Debug)]
struct Answers {
    fills: bool,
    renames: bool,
    stops: bool,
    beside: bool,
    keeps: fn(LoadMode) -> bool,
}

/// The warehouses by the target a test config names.
pub(crate) const TEST_WAREHOUSES: Warehouses = Warehouses { of: answers };

/// The answers a test config's target gives.
fn answers(kind: LoadTargetKind) -> &'static dyn Warehouse {
    match kind {
        LoadTargetKind::Bigquery => &Answers {
            fills: false,
            renames: true,
            stops: false,
            beside: false,
            keeps: |_| true,
        },
        LoadTargetKind::Snowflake => &Answers {
            fills: false,
            renames: false,
            stops: false,
            beside: false,
            keeps: |_| false,
        },
        LoadTargetKind::Clickhouse => &Answers {
            fills: true,
            renames: true,
            stops: true,
            beside: false,
            keeps: |mode| mode != LoadMode::Full,
        },
        LoadTargetKind::Iceberg => &Answers {
            fills: false,
            renames: false,
            stops: false,
            beside: true,
            keeps: |mode| mode != LoadMode::Full,
        },
    }
}

impl Warehouse for Answers {
    fn label(&self) -> &'static str {
        "a test warehouse"
    }

    fn except_keyword(&self) -> &'static str {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn quote_fqtn(&self, _fqtn: &str) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn quote_ident(&self, _col: &str) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn position_order(&self, _engine: crate::config::SourceType) -> Vec<String> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn parse_text(&self, _text: &str, _ty: &TargetType) -> Option<String> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn sorts_null_first_descending(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn flag_type(&self) -> TargetType {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn shape_unverified_note(&self, _fqtn: &str) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn partition_expr(
        &self,
        _export: &str,
        _spec: &PartitionSpec,
        _column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(PartitionKey, String)> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn cluster_limit(&self) -> Option<usize> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn unclusterable(&self, _t: &TargetType) -> Option<&'static str> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn caps_partitions_per_table(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn orchestrated_ranges(&self, _ty: &TargetType) -> &'static [(TemporalKind, ValueRange)] {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn checked_list(&self, _: &TargetType) -> Option<crate::load::target::ListShape> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn null_list_refusal(&self, _ty: &TargetType) -> Option<&'static str> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn scratch_tables(&self, _table: &str, _mode: LoadMode) -> Vec<String> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn table_identity(&self, _table: &str) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn type_clash(&self, _writes: &TargetType, _held: &TargetType) -> Option<TypeClash> {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn place(&self, _names: &[&str]) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn keeps_beside_the_parts(&self, key: &str, _dir: &str) -> bool {
        self.beside && key.ends_with(".metadata.json")
    }

    fn server_key(&self, _address: &str) -> String {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn reads_from(&self, _dest: DestinationType) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn readable_destinations(&self) -> &'static str {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn names_jobs(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn renames_lookalikes(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn budgets_partitions(&self) -> bool {
        unreachable!("no pipeline code asks a warehouse this")
    }

    fn fills_an_added_column(&self) -> bool {
        self.fills
    }

    fn renames_a_column(&self) -> bool {
        self.renames
    }

    fn stops_at_a_retype(&self, was: &str, now: &str) -> bool {
        self.stops && was != now && !(was.starts_with("Timestamp") && now.starts_with("Timestamp"))
    }

    fn keeps_column_types(&self, mode: LoadMode) -> bool {
        (self.keeps)(mode)
    }

    fn draft(
        &self,
        _flag: &dyn Fn(&str) -> Option<crate::secret::Secret>,
    ) -> Option<crate::load::target::LoadDraft> {
        unreachable!("no pipeline code asks a warehouse this")
    }
}
