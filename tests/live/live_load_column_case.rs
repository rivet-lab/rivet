//! `rivet load` into an Iceberg table whose column gets another name: another letter case in the source, which its readers take for the same name, or a new name in the table itself.

use crate::common::*;
use rivet::config::SourceType;
use rivet_core::facade::types::target::ExportTarget;

/// `rivet` with `args` on the config of `rig` ends well.
pub(crate) fn cli_ok(rig: &Rig, args: &[&str]) {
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

/// A source that numbers no column stops a run that meets a name its older rows had, until it is accepted.
fn a_name_that_came_back_is_accepted(e: SqlEngine, rig: &Rig) {
    if !e.numbers_columns() {
        let said = rig.run_expect_fail();
        assert!(said.contains("[RIVET_RUN_COLUMN_REPLACED]"), "{said}");
        cli_ok(rig, &["state", "accept", "--export", rig.export_name()]);
    }
}

/// A column is renamed in the Iceberg table by another writer: a compaction before the next load, the load of a source that dropped its exported rows and took the new name too, and a compaction after it keep every value, and so does the name given back, which a source that numbers no column stops for once. A source that then has both names as two columns is refused twice, and the whole table delivered again under a new prefix has both.
fn a_column_renamed_in_the_table_keeps_its_values(kind: SourceType, into: ExportTarget) {
    let into = WarehouseKind::from(into);
    into.needs_source::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to rename");
    };
    let (key, old, new) = match e.folds_upper() {
        true => ("ID", "T0", "NOTE"),
        false => ("id", "t0", "note"),
    };
    for compacted in [false, true] {
        let Some(mut w) = Warehouse::of(into, "tablerename") else {
            return;
        };
        let (table, _guard) = e.table("tablerename");
        w.adopt(&table);
        e.exec(&format!("ALTER TABLE {table} ADD t0 VARCHAR(40)"));
        let mut rig = w.shape(
            e.staged(e.rig(&table), "incremental", &["cursor_column: id"]),
            key,
        );
        let add = |id: i64, column: &str| {
            e.insert(&table, id..=id, 10, Some(1));
            let column = e.quoted(column);
            e.exec(&format!(
                "UPDATE {table} SET {column} = 'v{id}' WHERE id = {id}"
            ));
        };
        let deliver = || {
            rig.run_ok();
            w.load(&rig);
        };
        let round = |id: i64, column: &str| {
            add(id, column);
            deliver();
        };
        let rename_in_source = |from: &str, to: &str| {
            e.exec(&format!("DELETE FROM {table}"));
            e.rename_column(&table, from, to);
        };
        let holds = |column: &str, n: i64, when: &str| {
            let want: Vec<_> = (1..=n).map(|id| (id, Some(format!("v{id}")))).collect();
            let landed = w.landed_texts(&rig, &table, key, column);
            assert_eq!(landed, want, "{when}, compacted first: {compacted}");
        };
        (1..=5).for_each(|id| round(id, old));
        Warehouse::rename_iceberg_column(&rig.out_dir(), old, new);
        holds(new, 5, "renamed");
        rename_in_source(old, new);
        if compacted {
            cli_ok(&rig, &["compact"]);
            holds(new, 5, "compacted under the new name");
        }
        round(6, new);
        holds(new, 6, "renamed in the source too");
        cli_ok(&rig, &["compact"]);
        holds(new, 6, "compacted");
        Warehouse::rename_iceberg_column(&rig.out_dir(), new, old);
        rename_in_source(new, old);
        add(7, old);
        a_name_that_came_back_is_accepted(e, &rig);
        deliver();
        holds(old, 7, "the name given back");

        e.exec(&format!("ALTER TABLE {table} ADD note VARCHAR(40)"));
        e.insert(&table, 8..=8, 10, Some(1));
        e.exec(&format!(
            "UPDATE {table} SET note = 'both', t0 = 'v' WHERE id = 8"
        ));
        a_name_that_came_back_is_accepted(e, &rig);
        rig.run_ok();
        let held = w.fingerprint(&rig, &table);
        let both = Refused::by_code("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", 5);
        rig.refuses_twice_then(&["load"], &w.load_envs(), both, vec![]);
        assert_eq!(w.fingerprint(&rig, &table), held, "no refused load writes");
        w.start_over(&mut rig, &table);
        cli_ok(&rig, &["state", "reset", "--export", rig.export_name()]);
        rig.run_ok();
        w.load(&rig);
        for (column, text) in [(old, [Some("v7"), Some("v")]), (new, [None, Some("both")])] {
            let want = [7, 8].into_iter().zip(text.map(|t| t.map(str::to_string)));
            let landed = w.landed_texts(&rig, &table, key, column);
            assert_eq!(landed, want.collect::<Vec<_>>(), "{column} delivered again");
        }
    }
}

/// The source gives a column a new name after a load: where its server numbers columns, two loads are refused and write nothing; the whole table delivered again after `rivet state reset` has every value under the new name.
fn a_column_renamed_in_the_source_is_delivered_again(kind: SourceType, into: ExportTarget) {
    let into = WarehouseKind::from(into);
    into.needs_source::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to rename");
    };
    let (key, old, new) = match e.folds_upper() {
        true => ("ID", "T0", "NOTE"),
        false => ("id", "t0", "note"),
    };
    let Some(mut w) = Warehouse::of(into, "sourcerename") else {
        return;
    };
    let (table, _guard) = e.table("sourcerename");
    w.adopt(&table);
    e.exec(&format!("ALTER TABLE {table} ADD t0 VARCHAR(40)"));
    let mut rig = w.shape(
        e.staged(e.rig(&table), "incremental", &["cursor_column: id"]),
        key,
    );
    let add = |id: i64, column: &str| {
        e.insert(&table, id..=id, 10, Some(1));
        let column = e.quoted(column);
        e.exec(&format!(
            "UPDATE {table} SET {column} = 'v{id}' WHERE id = {id}"
        ));
    };
    (1..=3).for_each(|id| add(id, old));
    rig.run_ok();
    w.load(&rig);
    e.rename_column(&table, old, new);
    add(4, new);
    let proven = e.numbers_columns();
    let told: &[&str] = if proven { &[] } else { &[new] };
    rig.rebuilt(|r| r.retyped(told));
    rig.run_ok();
    rig.rebuilt(|r| r.retyped(&[]));
    if proven {
        let held = w.fingerprint(&rig, &table);
        let renamed = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
        rig.refuses_twice_then(&["load"], &w.load_envs(), renamed, vec![]);
        assert_eq!(w.fingerprint(&rig, &table), held, "no refused load writes");
    }
    cli_ok(&rig, &["state", "reset", "--export", rig.export_name()]);
    rig.run_ok();
    w.load(&rig);
    let want: Vec<_> = (1..=4).map(|id| (id, Some(format!("v{id}")))).collect();
    assert_eq!(w.landed_texts(&rig, &table, key, new), want);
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

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_table_keeps_its_values_in_iceberg_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_renamed_in_the_table_keeps_its_values(SourceType::Postgres, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_table_keeps_its_values_in_iceberg_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_renamed_in_the_table_keeps_its_values(SourceType::Mysql, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_table_keeps_its_values_in_iceberg_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_renamed_in_the_table_keeps_its_values(SourceType::Mssql, ExportTarget::Iceberg)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_table_keeps_its_values_in_iceberg_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_renamed_in_the_table_keeps_its_values(SourceType::Oracle, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_source_is_delivered_again_in_iceberg_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_renamed_in_the_source_is_delivered_again(SourceType::Postgres, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_source_is_delivered_again_in_iceberg_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_renamed_in_the_source_is_delivered_again(SourceType::Mysql, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_source_is_delivered_again_in_iceberg_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_renamed_in_the_source_is_delivered_again(SourceType::Mssql, ExportTarget::Iceberg)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_renamed_in_the_source_is_delivered_again_in_iceberg_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_renamed_in_the_source_is_delivered_again(SourceType::Oracle, ExportTarget::Iceberg)
}

// @generated end
