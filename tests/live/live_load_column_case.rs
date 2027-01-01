//! `rivet load` into an Iceberg table, whose readers match column names in any letter case, when the source changes the case of one.

use crate::common::*;
use rivet::config::SourceType;
use rivet_core::facade::types::target::ExportTarget;

/// `rivet` with `args` on the config of `rig` ends well.
fn cli_ok(rig: &Rig, args: &[&str]) {
    let out = rig.cli(args);
    assert!(out.status.success(), "{args:?}: {out:?}");
}

/// The source gives a column the same name in another letter case, before the load of the runs on both sides of it and after a load, and gives it back: every row keeps its value under the newest name, also once the table is compacted.
fn a_column_named_in_another_case_keeps_its_values(kind: SourceType, into: ExportTarget) {
    let into = WarehouseKind::from(into);
    into.needs_source::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to rename");
    };
    let (key, old, new) = match e.folds_upper() {
        true => ("ID", "T0", "t0"),
        false => ("id", "t0", "T0"),
    };
    for loaded in [false, true] {
        let Some(mut w) = Warehouse::of(into, "lettercase") else {
            return;
        };
        let (table, _guard) = e.table("lettercase");
        w.adopt(&table);
        e.exec(&format!("ALTER TABLE {table} ADD t0 VARCHAR(40)"));
        let fill = |column: &str, ids: std::ops::RangeInclusive<i64>| {
            e.insert(&table, ids.clone(), 10, Some(1));
            for id in ids {
                let column = e.quoted(column);
                e.exec(&format!(
                    "UPDATE {table} SET {column} = 'v{id}' WHERE id = {id}"
                ));
            }
        };
        let values = |n: i64| (1..=n).map(|id| (id, Some(format!("v{id}"))));
        let rig = w.shape(
            e.staged(e.rig(&table), "incremental", &["cursor_column: id"]),
            key,
        );
        fill(old, 1..=3);
        rig.run_ok();
        if loaded {
            w.load(&rig);
        }
        e.rename_column(&table, old, new);
        fill(new, 4..=5);
        rig.run_ok();
        w.load(&rig);
        let landed = |rig: &Rig, column: &str| w.landed_texts(rig, &table, key, column);
        assert_eq!(landed(&rig, new), values(5).collect::<Vec<_>>(), "renamed");
        e.rename_column(&table, new, old);
        fill(old, 6..=7);
        rig.run_ok();
        w.load(&rig);
        assert_eq!(landed(&rig, old), values(7).collect::<Vec<_>>(), "and back");
        cli_ok(&rig, &["compact"]);
        assert_eq!(
            landed(&rig, old),
            values(7).collect::<Vec<_>>(),
            "compacted"
        );
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_named_in_another_case_keeps_its_values_in_iceberg_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_named_in_another_case_keeps_its_values(SourceType::Postgres, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_named_in_another_case_keeps_its_values_in_iceberg_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_named_in_another_case_keeps_its_values(SourceType::Mysql, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_named_in_another_case_keeps_its_values_in_iceberg_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_named_in_another_case_keeps_its_values(SourceType::Mssql, ExportTarget::Iceberg)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_named_in_another_case_keeps_its_values_in_iceberg_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_named_in_another_case_keeps_its_values(SourceType::Oracle, ExportTarget::Iceberg)
}

// @generated end
