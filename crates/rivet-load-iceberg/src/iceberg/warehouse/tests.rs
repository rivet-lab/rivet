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
    assert!(Iceberg.orchestrated_ranges(&long).is_empty());
    assert!(Iceberg.keeps_a_full_table_as_baseline());
    let no = [
        Iceberg.sorts_null_first_descending(),
        Iceberg.dedups_within_a_partition_only(),
        Iceberg.caps_partitions_per_table(),
        Iceberg.checked_list(&long).is_some(),
        Iceberg.null_list_refusal(&long).is_some(),
        Iceberg.asks_with_the_destination_credential(),
    ];
    assert_eq!(no, [false; 6]);
}

/// The files of an Iceberg table are known by their directory and their endings; a part or a stranger's file there is not one.
#[test]
fn the_files_of_a_table_are_known_by_place_and_ending() {
    for name in [
        "version-hint.text",
        "v1.metadata.json",
        "a-m0.avro",
        "a-dv0.puffin",
    ] {
        assert!(
            Iceberg.keeps_beside_the_parts(&format!("p/metadata/{name}"), "p"),
            "{name}"
        );
        assert!(
            Iceberg.keeps_beside_the_parts(&format!("metadata/{name}"), ""),
            "{name}"
        );
        assert!(
            !Iceberg.keeps_beside_the_parts(&format!("p/{name}"), "p"),
            "{name}"
        );
        assert!(
            !Iceberg.keeps_beside_the_parts(&format!("q/metadata/{name}"), "p"),
            "{name}"
        );
    }
    for name in ["part-000000.parquet", "other.text", "v1.json"] {
        assert!(
            !Iceberg.keeps_beside_the_parts(&format!("p/metadata/{name}"), "p"),
            "{name}"
        );
    }
}
