//! The answers of the Iceberg target.

use crate::config::SourceType;
use crate::iceberg::warehouse::Iceberg;
use crate::load::plan::LoadMode;
use crate::load::target::Warehouse as _;
use crate::types::target::{IceType, TargetType};

/// A table named by its path is quoted, identified and described by that path, and has no scratch table beside it.
#[test]
fn a_table_is_named_by_its_path() {
    let at = "gs://b/orders";
    assert_eq!(Iceberg.label(), "Iceberg");
    assert_eq!(Iceberg.quote_fqtn(at), "`gs://b/orders`");
    assert_eq!(Iceberg.quote_ident("id"), "\"id\"");
    assert_eq!(Iceberg.table_identity(at), at);
    assert!(Iceberg.shape_unverified_note(at).contains(at));
    for mode in [LoadMode::Full, LoadMode::Incremental, LoadMode::Cdc] {
        assert!(Iceberg.scratch_tables("t", mode).is_empty());
    }
}

/// The target has no partition, no cluster key, no SQL order and no bound of its own on a value.
#[test]
fn the_target_has_no_sql_and_no_limits() {
    let long = TargetType::Iceberg(IceType::Long);
    assert_eq!(Iceberg.except_keyword(), "EXCEPT");
    assert!(Iceberg.position_order(SourceType::Mysql).is_empty());
    assert_eq!(Iceberg.parse_text("a", &long), None);
    assert_eq!(Iceberg.type_clash(&long, &long), None);
    assert_eq!(Iceberg.cluster_limit(), None);
    assert_eq!(Iceberg.unclusterable(&long), None);
    assert!(Iceberg.orchestrated_ranges().is_empty());
    assert!(Iceberg.keeps_a_full_table_as_baseline());
    let no = [
        Iceberg.sorts_null_first_descending(),
        Iceberg.dedups_within_a_partition_only(),
        Iceberg.caps_partitions_per_table(),
        Iceberg.checked_list(&long).is_some(),
        Iceberg.asks_with_the_destination_credential(),
    ];
    assert_eq!(no, [false; 5]);
}
