//! An incremental export whose table had columns renamed, exchanged, replaced or added with a value between two runs, and what ClickHouse serves of the rows delivered before.

use crate::common::need::{DuckDb, needs_source};
use crate::common::*;
use crate::live_load_missing_part::Pipeline;
use crate::live_load_missing_table::{Feed, Served, run_beside};
use rivet::config::SourceType;

const REPLACED: Refused<'_> = Refused::by_code("RIVET_RUN_COLUMN_REPLACED", 4);

/// An export with the columns `a` and `b` beside the standard ones, its table, and the database it is loaded into.
struct Changing {
    s: Served,
    e: SqlEngine,
    table: String,
    db: String,
}

impl Changing {
    /// `served` with its two columns, read by the login of `url` when one is given.
    fn of(mut s: Served, url: impl FnOnce(SqlEngine, &str) -> Option<String>) -> Changing {
        let Feed::Batch(e, _) = &s.feed else {
            panic!("a batch export");
        };
        let (e, table) = (*e, s.table.clone());
        s.keep_staged_files();
        for column in ["a", "b"] {
            e.exec(&format!("ALTER TABLE {table} ADD {column} {}", e.int64()));
        }
        if let Some(url) = url(e, &table) {
            s.export_rig_mut().rebuilt(|r| r.source_url(&url));
        }
        let db = s.w.database().to_string();
        Changing { s, e, table, db }
    }

    /// `name` as the server and the warehouse hold it.
    fn name(&self, name: &str) -> String {
        match self.e.folds_upper() {
            true => name.to_uppercase(),
            false => name.to_string(),
        }
    }

    /// One more round of rows, whose column `same` holds the key and `minus` the key below zero.
    fn round(&mut self, same: &str, minus: &str) {
        self.s.add_a_round();
        let set = format!("SET {same} = id, {minus} = -id WHERE {same} IS NULL");
        self.e.exec(&format!("UPDATE {} {set}", self.table));
    }

    /// One more round of rows, whose column `same` holds the key.
    fn round_of(&mut self, same: &str) {
        self.s.add_a_round();
        let set = format!("SET {same} = id WHERE {same} IS NULL");
        self.e.exec(&format!("UPDATE {} {set}", self.table));
    }

    /// Reset the export, stop the run after its first page where the export reads by pages, and deliver every row with the run that goes on.
    fn resets_and_is_stopped_once(&mut self) {
        let rig = self.s.export_rig();
        let out = rig.cli(&["state", "reset", "--export", rig.export_name()]);
        assert!(out.status.success(), "state reset: {out:?}");
        run_beside(&self.s.files, rig, self.s.stoppable);
        self.delivers();
    }

    /// Run and load the export.
    fn delivers(&mut self) {
        self.s.export_rig().run_ok();
        self.s.w.load(self.s.export_rig());
        assert_eq!(self.s.served_by(&self.db), self.s.source_keys());
    }

    /// Two loaded rounds, `a` with the key and `b` with the key below zero.
    fn two_rounds(&mut self) {
        for _ in 0..2 {
            self.round("a", "b");
            self.delivers();
        }
        assert_eq!(self.others("a = id") + self.others("b = -id"), 0);
    }

    /// Give column `from` the name `to`.
    fn rename(&self, from: &str, to: &str) {
        let (from, to) = (self.name(from), self.name(to));
        self.e.rename_column(&self.table, &from, &to);
    }

    /// Add `column` to the table.
    fn add(&self, column: &str) {
        self.e
            .exec(&format!("ALTER TABLE {} ADD {column}", self.table));
    }

    /// Add a column whose default is the value `rule` says, and give it to the rows already there.
    fn add_with_a_default(&self, rule: &str) {
        let (name, value) = rule.split_once(" = ").expect("a rule");
        let values = match matches!(self.e, SqlEngine::Mssql) {
            true => " WITH VALUES",
            false => "",
        };
        self.add(&format!(
            "{name} {} DEFAULT {value}{values}",
            self.e.int64()
        ));
    }

    /// The run over a column renamed `from` `to` warns with both names and the way out, which is then walked.
    fn is_told_of_a_rename_and_resets(&mut self, from: &str, to: &str) {
        let (from, to) = (self.name(from), self.name(to));
        let rig = self.s.export_rig_mut();
        rig.rebuilt(|r| r.retyped(&[&to]));
        let said = rig.run_ok_capture();
        for told in [
            format!("column `{to}` stands where `{from}` stood"),
            format!(
                "rivet state reset -c <config> --export {}",
                rig.export_name()
            ),
        ] {
            assert!(said.contains(&told), "{told}: {said}");
        }
        rig.rebuilt(|r| r.retyped(&[]));
        let out = rig.cli(&["state", "reset", "--export", rig.export_name()]);
        assert!(out.status.success(), "state reset: {out:?}");
    }

    /// How many rows the warehouse serves that are not as `rule` says.
    fn others(&self, rule: &str) -> usize {
        let rule = self.name(rule);
        let sql = format!(
            "SELECT toString(countIf(NOT ifNull({rule}, 0))) AS n FROM {}.{}",
            self.db,
            self.s.landed()
        );
        let n = clickhouse_run_sql_json(&sql)[0]["n"]
            .as_str()
            .map(str::parse);
        n.expect("a count").expect("a number")
    }

    /// How many rows the warehouse serves without a value of `column`.
    fn nulls(&self, column: &str) -> usize {
        self.others(&format!("{column} IS NOT NULL"))
    }

    /// `check` and then `run` are refused twice; `rivet state accept` lets the export go on with the older rows as they are, and `rivet state reset` delivers every row under the names of now.
    fn stops_and_walks_out(&mut self, now: (&str, &str)) {
        let (same, minus) = now;
        self.round(same, minus);
        let rig = self.s.export_rig_mut();
        rig.refuses_twice_then(&["check"], &[], REPLACED, vec![]);
        rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            REPLACED,
            vec![
                Remedy::wrong("runs it once more", Then::Refuses(REPLACED), |r| {
                    r.run_expect_fail();
                }),
                Remedy::new("`rivet state reset", Then::DeliversTheSource, |r| {
                    let out = r.cli(&["state", "reset", "--export", r.export_name()]);
                    assert!(out.status.success(), "state reset: {out:?}");
                })
                .in_place(),
            ],
        );
        self.delivers();
        let (same, minus) = (format!("{same} = id"), format!("{minus} = -id"));
        assert_eq!(self.others(&same) + self.others(&minus), 0);
    }
}

/// Two columns exchange their names, and later one is dropped and added again: each stops the run before it reads, until the operator resets the export or, having filled the new column with the same values, accepts the older rows.
fn a_replaced_column_stops_the_export(served: Option<Served>) {
    let Some(s) = served else { return };
    let mut c = Changing::of(s, |_, _| None);
    c.two_rounds();
    c.rename("a", "z");
    c.rename("b", "a");
    c.rename("z", "b");
    c.stops_and_walks_out(("b", "a"));

    c.e.exec(&format!("ALTER TABLE {} DROP COLUMN b", c.table));
    c.add(&format!("b {}", c.e.int64()));
    c.round("b", "a");
    let rig = c.s.export_rig_mut();
    rig.refuses_twice_then(&["run"], &[], REPLACED, vec![]);
    let out = rig.cli(&["state", "accept", "--export", rig.export_name()]);
    assert!(out.status.success(), "state accept: {out:?}");
    for _ in 0..2 {
        c.delivers();
        assert_eq!(c.others("b = id") + c.others("a = -id"), 0);
        c.round("b", "a");
    }

    c.delivers();
    c.e.exec(&format!("ALTER TABLE {} DROP COLUMN a", c.table));
    c.round_of("b");
    c.delivers();
    c.add(&format!("a {}", c.e.int64()));
    c.round("b", "a");
    let rig = c.s.export_rig_mut();
    rig.refuses_twice_then(&["check"], &[], REPLACED, vec![]);
    rig.refuses_twice_then(&["run"], &[], REPLACED, vec![]);
    c.resets_and_is_stopped_once();
    assert_eq!(c.others("b = id"), 0);
    assert_eq!(c.others("a = -id"), c.nulls("a"));
}

/// A view is made anew with a column left out, with one put between the others, and, where the server tells a view from a table, with two in another order: the export goes on without a word, and its manifest names no renamed column.
fn a_view_made_anew_is_read_on(kind: SourceType) {
    let _source = needs_source::<DuckDb>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("an engine with views");
    };
    let (table, _guard) = e.range_table("anew");
    let select = |columns: &str| format!("SELECT {columns} FROM {table}");
    let view = e.view("anew", &select("id, ext_id, time_spent, label"));
    let rig = Pipeline::Incremental.stage(e, e.rig(view.name()));
    e.insert(&table, 1..=5, 30, Some(10));
    rig.run_ok();
    let orders = [
        Some("id, time_spent, label"),
        Some("id, updated_at, time_spent, label"),
        (!matches!(e, SqlEngine::Mysql)).then_some("id, label, updated_at, time_spent"),
    ];
    for (columns, first) in orders.into_iter().flatten().zip([6, 11, 16]) {
        view.made_anew(&select(columns));
        e.insert(&table, first..=first + 4, 30, Some(10));
        rig.run_ok();
    }
    for manifest in files_under(&rig.out_dir()) {
        if manifest.ends_with("manifest.json") {
            let text = std::fs::read_to_string(&manifest).expect("a manifest");
            assert!(!text.contains("renamed_columns"), "{text}");
        }
    }
}

/// A column of a partitioned export is replaced: every partition with new rows stops, and the one way out it names starts every partition over.
fn a_replaced_column_stops_a_partitioned_export(kind: SourceType) {
    let _source = needs_source::<DuckDb>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("an engine with columns");
    };
    let (table, _guard) = e.range_table("replparts");
    let add = format!("ALTER TABLE {table} ADD b {}", e.int64());
    e.exec(&add);
    let (day, dest) = (24 * 60, tempfile::tempdir().expect("a destination"));
    let (cursor, by) = match e.folds_upper() {
        true => ("ID", "SERVER_TIME"),
        false => ("id", "server_time"),
    };
    let lines = [
        format!("cursor_column: {cursor}"),
        format!("partition_by: {by}"),
    ];
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let mut rig = e
        .staged(e.rig(&table), "incremental", &lines)
        .dest_path(dest.path().join("{partition}"));
    let rows = |first: i64| {
        e.insert(&table, first..=first + 1, day + 30, Some(10));
        e.insert(&table, first + 2..=first + 3, 2 * day + 30, Some(10));
    };
    rows(1);
    rig.run_ok();
    e.exec(&format!("ALTER TABLE {table} DROP COLUMN b"));
    rows(5);
    rig.run_ok();
    e.exec(&add);
    rows(9);
    let name = rig.export_name().to_string();
    let way = format!("`rivet state reset -c <config> --export {name}`");
    let said = rig.run_expect_fail();
    assert!(!said.contains("state accept"), "{said}");
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        REPLACED,
        vec![
            Remedy::wrong("runs it once more", Then::Refuses(REPLACED), |r| {
                r.run_expect_fail();
            }),
            Remedy::new(&way, Then::DeliversTheSource, |r| {
                let out = r.cli(&["state", "reset", "--export", r.export_name()]);
                assert!(out.status.success(), "state reset: {out:?}");
                for old in std::fs::read_dir(dest.path()).expect("the partitions") {
                    std::fs::remove_dir_all(old.expect("a partition").path()).expect("removed");
                }
            })
            .in_place(),
        ],
    );
}

/// A column added with a default has the value in the rows delivered before; one renamed keeps its values under the new name where the server numbers columns, and is named with the old one in a warning, whose `state reset` brings them, where it does not.
fn a_changed_column_keeps_its_rows(served: Option<Served>) {
    let Some(s) = served else { return };
    let mut login = None;
    let mut c = Changing::of(s, |e, table| {
        let login = login.insert(e.second_login(table));
        login.may_read_kept_defaults();
        Some(login.url().to_string())
    });
    c.round("a", "b");
    c.delivers();
    for (loads, default) in [("one load", "d = 7"), ("two loads", "e = 8")] {
        c.add_with_a_default(default);
        c.round("a", "b");
        c.delivers();
        assert_eq!(c.others(default), 0, "a default added after {loads}");
    }

    c.rename("a", "c");
    c.round("c", "b");
    if !c.e.numbers_columns() {
        c.is_told_of_a_rename_and_resets("a", "c");
    }
    for _ in 0..2 {
        c.delivers();
        assert_eq!(c.others("c = id") + c.others("b = -id"), 0);
        assert_eq!(c.others("d = 7") + c.others("e = 8"), 0);
        c.round("c", "b");
    }
}

/// An `incremental` export.
fn a_replaced_column_stops_an_incremental_export(kind: SourceType) {
    a_replaced_column_stops_the_export(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export.
fn a_replaced_column_stops_a_keyset_export(kind: SourceType) {
    a_replaced_column_stops_the_export(Served::keyset_export(kind, "parallel: 1"));
}

/// An `incremental` export.
fn a_changed_column_keeps_the_rows_of_an_incremental_export(kind: SourceType) {
    a_changed_column_keeps_its_rows(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export.
fn a_changed_column_keeps_the_rows_of_a_keyset_export(kind: SourceType) {
    a_changed_column_keeps_its_rows(Served::keyset_export(kind, "parallel: 1"));
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_an_incremental_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_replaced_column_stops_an_incremental_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_an_incremental_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_replaced_column_stops_an_incremental_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_an_incremental_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_replaced_column_stops_an_incremental_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_an_incremental_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_replaced_column_stops_an_incremental_export(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_keyset_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_replaced_column_stops_a_keyset_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_keyset_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_replaced_column_stops_a_keyset_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_keyset_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_replaced_column_stops_a_keyset_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_keyset_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_replaced_column_stops_a_keyset_export(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_partitioned_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_replaced_column_stops_a_partitioned_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_partitioned_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_replaced_column_stops_a_partitioned_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_partitioned_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_replaced_column_stops_a_partitioned_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_replaced_column_stops_a_partitioned_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_replaced_column_stops_a_partitioned_export(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_view_made_anew_is_read_on_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_view_made_anew_is_read_on(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_view_made_anew_is_read_on_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_view_made_anew_is_read_on(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_view_made_anew_is_read_on_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_view_made_anew_is_read_on(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_view_made_anew_is_read_on_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_view_made_anew_is_read_on(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_an_incremental_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_column_keeps_the_rows_of_an_incremental_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_an_incremental_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_column_keeps_the_rows_of_an_incremental_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_an_incremental_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_column_keeps_the_rows_of_an_incremental_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_an_incremental_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_column_keeps_the_rows_of_an_incremental_export(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_a_keyset_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_column_keeps_the_rows_of_a_keyset_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_a_keyset_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_column_keeps_the_rows_of_a_keyset_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_a_keyset_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_column_keeps_the_rows_of_a_keyset_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_keeps_the_rows_of_a_keyset_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_column_keeps_the_rows_of_a_keyset_export(SourceType::Oracle)
}

// @generated end
