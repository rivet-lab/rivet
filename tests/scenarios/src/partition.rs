//! The forms of a `partition:` block and what the load-spec matrix asks of each; its rows are read here and by the generator.

use rivet::types::kind::CommonKind;

/// What a `partition:` block partitions by, named as the product's `PartitionForm` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionBy {
    Column,
    Range,
    Ingestion,
}

/// The file of the test that resolves every form over every kind of column.
pub const FILE: &str = "src/load_tests/partition.rs";

/// The test that resolves every form for every load target.
pub const TEST: &str = "every_partition_form_has_its_expression_or_a_coded_refusal";

impl PartitionBy {
    /// Every form, in row order; the offline guard compares it with `PartitionForm::VARIANT_NAMES`.
    pub const ALL: [Self; 3] = [Self::Column, Self::Range, Self::Ingestion];

    /// The rows of the form, each an id and what it asks: the column form has one per common kind.
    pub fn rows(self) -> Vec<(String, String)> {
        match self {
            Self::Column => CommonKind::ALL.map(by_column_of).to_vec(),
            Self::Range => vec![(
                "partition_range".into(),
                "a `range` partition has its expression over an integer column and is refused by code over every other kind, or on a warehouse with no integer ranges".into(),
            )],
            Self::Ingestion => vec![(
                "partition_ingestion".into(),
                "an `ingestion` partition has its expression at every granularity, or is refused by code on a warehouse with no load-time partitions".into(),
            )],
        }
    }
}

/// The row of a column read as `kind`.
fn by_column_of(kind: CommonKind) -> (String, String) {
    let kind = kind.label();
    (
        format!("partition_column_{kind}"),
        format!(
            "a `column` partition over a column read as `{kind}` has its expression or is refused by code, at every granularity and in every load mode"
        ),
    )
}
