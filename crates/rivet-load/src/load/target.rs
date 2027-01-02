//! The warehouse target interface: every question shared load code puts to a target, answered once by each target.

use anyhow::Result;

use crate::config::DestinationType;
use crate::config::load::{Granularity, LoadTargetKind, PartitionSpec};
use crate::load::plan::{LoadMode, PartitionKey};
use crate::secret::Secret;
use crate::types::target::{TargetType, TemporalKind, ValueRange};

/// What a column of repeated values takes from a staged part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListShape {
    /// The name the list's element must have in the file.
    pub element: &'static str,
    /// Whether the column can hold a NULL element.
    pub holds_null: bool,
}

/// How the column a table holds differs from the one a load writes, where one column cannot take both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeClash {
    /// Text on its way into a column of the warehouse's own JSON type.
    TextIntoJson,
    /// Lists of text on their way into lists of the warehouse's own JSON type, which `columns:` has no name for.
    TextsIntoJsonList,
    /// The warehouse's own JSON type on its way into a text column.
    JsonIntoText,
    /// A plain array on its way into a column of repeated records.
    PlainIntoNested,
    /// Repeated records on their way into a plain array.
    NestedIntoPlain,
}

/// A warehouse target: its SQL dialect, its type and partition rules and what its load checks, as the shared driver asks them.
pub trait Warehouse: Send + Sync + std::fmt::Debug {
    /// The warehouse's name in operator-facing notes.
    fn label(&self) -> &'static str;

    /// The `SELECT *`-minus-columns keyword.
    fn except_keyword(&self) -> &'static str;

    /// Quote a `project.dataset.table` / `db.schema.table` identifier.
    fn quote_fqtn(&self, fqtn: &str) -> String;

    /// Quote a single column identifier.
    fn quote_ident(&self, col: &str) -> String;

    /// The `ORDER BY` expressions of a change log's position from `engine`, most significant first.
    fn position_order(&self, engine: crate::config::SourceType) -> Vec<String>;

    /// `text` read as a value of type `ty`, NULL when it is none; `None` for a type with no text form here.
    fn parse_text(&self, text: &str, ty: &TargetType) -> Option<String>;

    /// Whether `ORDER BY … DESC` puts NULL first.
    fn sorts_null_first_descending(&self) -> bool;

    /// The string and integer types of the CDC meta columns.
    fn meta_types(&self) -> (TargetType, TargetType);

    /// The type of the delete-flag column.
    fn flag_type(&self) -> TargetType;

    /// The one line a load prints when this warehouse cannot verify a table's shape.
    fn shape_unverified_note(&self, fqtn: &str) -> String;

    /// Whether a CDC stream without `initial: snapshot` may keep an earlier full-load table's rows as its baseline.
    fn keeps_a_full_table_as_baseline(&self) -> bool;

    /// The partition key and the expression that creates it for `spec`.
    fn partition_expr(
        &self,
        export: &str,
        spec: &PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(PartitionKey, String)>;

    /// The most clustering columns a table takes, `None` when unbounded here.
    fn cluster_limit(&self) -> Option<usize>;

    /// The clusterable types, named, when a column of type `t` cannot be clustered on.
    fn unclusterable(&self, t: &TargetType) -> Option<&'static str>;

    /// Whether a change log keeps only one version per key within a partition, never across partitions.
    fn dedups_within_a_partition_only(&self) -> bool;

    /// Whether a table holds a bounded number of partitions.
    fn caps_partitions_per_table(&self) -> bool;

    /// The date and timestamp ranges the shared driver checks the staged footers of a column of type `ty` against before a load; empty when it checks none.
    fn orchestrated_ranges(&self, ty: &TargetType) -> &'static [(TemporalKind, ValueRange)];

    /// How a staged part must hold the lists of a column of type `t`, checked before a load; `None` when the driver checks no list of it.
    fn checked_list(&self, t: &TargetType) -> Option<ListShape>;

    /// Why a NULL list staged for a column of type `ty` is refused before a load; `None` when the table keeps it.
    fn null_list_refusal(&self, ty: &TargetType) -> Option<&'static str>;

    /// Whether `rivet check` asks this warehouse with the credential of the export's destination rather than the ambient one.
    fn asks_with_the_destination_credential(&self) -> bool;

    /// The names a load of `table` creates beside it for its own work, so no export may target them.
    fn scratch_tables(&self, table: &str, mode: LoadMode) -> Vec<String>;

    /// The name this warehouse files a table written as `table` under: two spellings with one answer are one table.
    fn table_identity(&self, table: &str) -> String;

    /// Why a table whose column is of type `held` cannot take rows written as `writes`, or `None` when this warehouse knows no reason.
    fn type_clash(&self, writes: &TargetType, held: &TargetType) -> Option<TypeClash>;

    /// The place a load writes to, by the `names` its tables stand under.
    fn place(&self, names: &[&str]) -> String;

    /// Whether `key` is a file this warehouse keeps of its own beside the parts exported into `dir`.
    fn keeps_beside_the_parts(&self, key: &str, dir: &str) -> bool;

    /// The one spelling of the server `address` names, without its scheme, login and path; empty where a table's full name says which server holds it, and for an address no client could dial.
    fn server_key(&self, address: &str) -> String;

    /// Whether a load can read an export staged on `dest`.
    fn reads_from(&self, dest: DestinationType) -> bool;

    /// Where a load reads the exported files, as a refusal lists it.
    fn readable_destinations(&self) -> &'static str;

    /// Whether the warehouse names each job or statement rivet runs.
    fn names_jobs(&self) -> bool;

    /// Whether a load renames a column spelled with look-alike letters.
    fn renames_lookalikes(&self) -> bool;

    /// Whether one load job may write only a bounded number of partitions.
    fn budgets_partitions(&self) -> bool;

    /// Whether a load can show a value in rows loaded before their column was added.
    fn fills_an_added_column(&self) -> bool;

    /// Whether a load gives a column of the loaded tables the name the source renamed it to.
    fn renames_a_column(&self) -> bool;

    /// Whether a load stops by itself at a column whose type `was` and is `now`, both as a schema baseline records them.
    fn stops_at_a_retype(&self, was: &str, now: &str) -> bool;

    /// Whether a load in `mode` writes into a table that keeps the column types an earlier load gave it.
    fn keeps_column_types(&self, mode: LoadMode) -> bool;

    /// The `load:` block `rivet init` drafts from the flags that name this warehouse; `None` when they do not name it whole.
    fn draft(&self, flag: &dyn Fn(&str) -> Option<Secret>) -> Option<LoadDraft>;
}

/// What a warehouse puts into the `load:` block `rivet init` drafts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadDraft {
    /// The comment lines above the block.
    pub intro: &'static [&'static str],
    /// The warehouse's own lines, in order.
    pub own: Vec<DraftLine>,
    /// The partition granularity init proposes, and why.
    pub partition: (Granularity, &'static str),
}

/// One line of a drafted `load:` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DraftLine {
    /// A key, the value the operator gave, and the comment behind it.
    Value(&'static str, Secret, &'static str),
    /// A line written as it stands.
    Fixed(&'static str),
}

/// The warehouse assembly the bin hands to shared code as a value (ADR-0044 rule 7).
#[derive(Debug, Clone, Copy)]
pub struct Warehouses {
    /// The warehouse that answers for a `load:` target.
    pub of: fn(LoadTargetKind) -> &'static dyn Warehouse,
}

impl Warehouses {
    /// The warehouse the `rivet init` flags name, and its draft of a `load:` block.
    pub fn draft(
        self,
        flag: &dyn Fn(&str) -> Option<Secret>,
    ) -> Option<(LoadTargetKind, LoadDraft)> {
        LoadTargetKind::ALL
            .into_iter()
            .find_map(|kind| Some((kind, (self.of)(kind).draft(flag)?)))
    }

    /// Whether the warehouse of `kind` partitions by `spec` a column that lands there as `landed`.
    pub fn partitions(
        self,
        kind: LoadTargetKind,
        spec: &PartitionSpec,
        landed: &TargetType,
    ) -> bool {
        (self.of)(kind)
            .partition_expr("init", spec, &|_| Ok(landed.clone()))
            .is_ok()
    }

    /// Whether `key` is a file some warehouse keeps of its own beside the parts exported into `dir`.
    pub fn keep_beside_the_parts(self, key: &str, dir: &str) -> bool {
        LoadTargetKind::ALL
            .into_iter()
            .any(|kind| (self.of)(kind).keeps_beside_the_parts(key, dir))
    }

    /// The warehouse `config` loads into, `None` without a `load:` block.
    pub fn of_config(self, config: &crate::config::Config) -> Option<&'static dyn Warehouse> {
        config.load.as_ref().map(|l| (self.of)(l.target.kind()))
    }
}

/// The target choice the `rivet` bin assembles (ADR-0044 Rule 7): the warehouse, the loader and the check's question each `load:` target names.
pub trait Targets: Send + Sync + std::fmt::Debug {
    /// The warehouse `target` names.
    fn warehouse_of(&self, target: &crate::config::load::LoadTarget) -> &'static dyn Warehouse;

    /// The loader a resolved plan's target maps to.
    fn build_loader(
        &self,
        plan: &crate::load::plan::LoadPlan,
        run_id: &str,
        journal: &crate::load::result::JobJournal,
    ) -> Box<dyn crate::load::TargetLoader>;

    /// The question `rivet check` puts to the warehouse `target` names, with the login the load uses.
    fn ask_warehouse(
        &self,
        target: &crate::config::load::LoadTarget,
        credential: &crate::config::DestinationCredential,
    ) -> Result<Option<crate::load::Missing>>;
}

/// The shape note of a warehouse that has no shape control.
pub fn no_shape_control_note(warehouse: &dyn Warehouse, fqtn: &str) -> String {
    format!(
        "  note: `{fqtn}` — {} has no shape control here, so its partitioning and clustering \
         are not compared with the config",
        warehouse.label()
    )
}

/// A target choice for tests that never reach a warehouse.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct NoTargets;

#[cfg(test)]
impl Targets for NoTargets {
    fn warehouse_of(&self, _: &crate::config::load::LoadTarget) -> &'static dyn Warehouse {
        unreachable!("a test that reaches a warehouse takes the bin's target choice")
    }

    fn build_loader(
        &self,
        _: &crate::load::plan::LoadPlan,
        _: &str,
        _: &crate::load::result::JobJournal,
    ) -> Box<dyn crate::load::TargetLoader> {
        unreachable!("a test that reaches a loader takes the bin's target choice")
    }

    fn ask_warehouse(
        &self,
        _: &crate::config::load::LoadTarget,
        _: &crate::config::DestinationCredential,
    ) -> Result<Option<crate::load::Missing>> {
        unreachable!("a test that reaches a warehouse takes the bin's target choice")
    }
}
