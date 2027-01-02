//! What each warehouse answers shared code, against values written here and not derived from the methods.

use crate::config::DestinationType::{self, Azure, Gcs, Local, S3};
use crate::config::load::LoadTargetKind::{self, Bigquery, Clickhouse, Iceberg, Snowflake};
use crate::load::plan::LoadMode;
use crate::load::target::Warehouse;
use crate::targets::WAREHOUSES;

/// The warehouses `holds` is true of.
fn where_it(holds: impl Fn(&dyn Warehouse) -> bool) -> Vec<LoadTargetKind> {
    let all = LoadTargetKind::ALL.into_iter();
    all.filter(|kind| holds((WAREHOUSES.of)(*kind))).collect()
}

/// Each yes-or-no answer, by the warehouses that say yes.
#[test]
fn each_answer_is_what_the_warehouse_can_do() {
    assert_eq!(where_it(|w| w.names_jobs()), [Bigquery, Clickhouse]);
    assert_eq!(where_it(|w| w.renames_lookalikes()), [Bigquery]);
    assert_eq!(where_it(|w| w.budgets_partitions()), [Bigquery]);
    assert_eq!(where_it(|w| w.renames_a_column()), [Bigquery, Clickhouse]);
    assert_eq!(where_it(|w| w.fills_an_added_column()), [Clickhouse]);
    let keeps = |mode| where_it(move |w| w.keeps_column_types(mode));
    assert_eq!(keeps(LoadMode::Full), [Bigquery]);
    for mode in [LoadMode::Incremental, LoadMode::Cdc] {
        assert_eq!(keeps(mode), [Bigquery, Clickhouse, Iceberg]);
    }
}

/// The stores each warehouse reads, and what its refusal calls them.
#[test]
fn each_warehouse_names_the_stores_it_reads() {
    let reads = |kind, dest: DestinationType| (WAREHOUSES.of)(kind).reads_from(dest);
    for (kind, stores, said) in [
        (Bigquery, vec![Gcs], "GCS only"),
        (Snowflake, vec![Gcs], "GCS only"),
        (Clickhouse, vec![S3, Gcs, Azure], "GCS only"),
        (
            Iceberg,
            vec![Local, S3, Gcs],
            "a local directory, S3 or GCS",
        ),
    ] {
        for dest in [Local, S3, Gcs, Azure, DestinationType::Stdout] {
            assert_eq!(
                reads(kind, dest),
                stores.contains(&dest),
                "{kind:?} {dest:?}"
            );
        }
        let told = (WAREHOUSES.of)(kind).readable_destinations();
        assert!(told.starts_with(said), "{kind:?}: {told}");
    }
}

/// The place a load writes to, as `rivet check` names it.
#[test]
fn each_warehouse_names_its_place() {
    let place = |kind, names: &[&str]| (WAREHOUSES.of)(kind).place(names);
    assert_eq!(place(Bigquery, &["p", "d"]), "BigQuery dataset `p:d`");
    assert_eq!(place(Snowflake, &["d", "s"]), "Snowflake schema `d.s`");
    assert_eq!(place(Clickhouse, &["d"]), "ClickHouse database `d`");
    assert_eq!(
        place(Iceberg, &[]),
        "Iceberg tables over the exported files"
    );
}

/// ClickHouse sees another type; the timestamps are one type to it.
#[test]
fn a_load_stops_at_a_retype_only_where_the_warehouse_type_changes() {
    const MICROS: &str = "Timestamp(Microsecond, None)";
    const NANOS: &str = "Timestamp(Nanosecond, None)";
    for (was, now, stops) in [
        ("Int32", "Int64", true),
        ("Int32", "Int32", false),
        (MICROS, NANOS, false),
        (MICROS, "Utf8", true),
        ("Utf8", MICROS, true),
    ] {
        let told = where_it(|w| w.stops_at_a_retype(was, now));
        let want: &[LoadTargetKind] = if stops { &[Clickhouse] } else { &[] };
        assert_eq!(told, want, "{was} to {now}");
    }
}

/// One server has one key however its address is written, and two servers have two.
#[test]
fn a_server_has_one_key_however_its_address_is_written() {
    let key_of = |kind, address| (WAREHOUSES.of)(kind).server_key(address);
    for (address, key) in [
        ("http://ch-a:8123", "ch-a"),
        ("https://CH-A.:8443/", "ch-a"),
        ("https://ch-a", "ch-a"),
        ("http://ch-a", "ch-a"),
        ("http://user:p%40ss@ch-a:8123/?database=x", "ch-a"),
        ("ch-a", "ch-a"),
        (" ch-a:8123 ", "ch-a"),
        ("http://ch-a:18123", "ch-a:18123"),
        ("ch-a:18123", "ch-a:18123"),
        ("http://[::1]:9000", "[::1]:9000"),
        ("http://ch_b:8123", "ch_b"),
        ("", ""),
        ("http://", ""),
    ] {
        assert_eq!(key_of(Clickhouse, address), key, "{address}");
    }
    for (address, key) in [
        ("MyOrg-Acct", "myorg-acct"),
        ("myorg-my_acct", "myorg-my-acct"),
        ("https://myorg-acct.snowflakecomputing.com", "myorg-acct"),
        ("xy12345.us-east-1", "xy12345.us-east-1"),
        ("not an account", ""),
    ] {
        assert_eq!(key_of(Snowflake, address), key, "{address}");
    }
    for kind in [Bigquery, Iceberg] {
        assert_eq!(key_of(kind, "project"), "", "a table's name holds it");
    }
}

/// Flags that name a warehouse whole draft its block and no other's; one missing flag, or none, drafts nothing.
#[test]
fn a_draft_needs_every_required_flag_of_its_warehouse() {
    use crate::targets::tests::{SNOWFLAKE_FLAGS, drafted};
    let sets: [(LoadTargetKind, &[(&str, &str)]); 3] = [
        (
            Bigquery,
            &[("--bigquery-project", "p"), ("--bigquery-dataset", "d")],
        ),
        (
            Clickhouse,
            &[("--clickhouse-url", "u"), ("--clickhouse-database", "d")],
        ),
        (Snowflake, &SNOWFLAKE_FLAGS),
    ];
    for (kind, flags) in sets {
        assert_eq!(drafted(flags).map(|(k, _)| k), Some(kind));
        for gap in 0..flags.len() {
            let mut some = flags.to_vec();
            let (left_out, _) = some.remove(gap);
            assert_eq!(drafted(&some), None, "{left_out}");
        }
    }
    assert_eq!(drafted(&[]), None);
}
