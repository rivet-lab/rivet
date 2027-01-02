//! An incremental export whose table had columns renamed, exchanged, replaced or added with a value between two runs, and what ClickHouse serves of the rows delivered before.

use crate::common::*;
use crate::live_load_missing_table::{Feed, Served};
use crate::live_run_changed_columns::run_beside;
use crate::live_state_reset_live_run::LeavesPagesBesideAReleasedClaim as _;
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

    /// `run` over a column renamed `from` `to` warns with both names and the way out, which is then walked.
    fn is_told_of_a_rename_and_resets(
        &mut self,
        (from, to): (&str, &str),
        run: impl FnOnce(&Self) -> String,
    ) {
        let (from, to) = (self.name(from), self.name(to));
        self.s.export_rig_mut().rebuilt(|r| r.retyped(&[&to]));
        let said = run(self);
        let rig = self.s.export_rig_mut();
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
        c.is_told_of_a_rename_and_resets(("a", "c"), |c| c.s.export_rig().run_ok_capture());
    }
    for _ in 0..2 {
        c.delivers();
        assert_eq!(c.others("c = id") + c.others("b = -id"), 0);
        assert_eq!(c.others("d = 7") + c.others("e = 8"), 0);
        c.round("c", "b");
    }
}

/// A column added with a default while a run reads has the value in the rows read before it, of that run and of earlier ones. One renamed stops the run where the server numbers columns, and the next run delivers it; elsewhere a warning names both, and its `state reset` brings the values.
fn a_column_changed_within_a_run_keeps_its_rows(served: Option<Served>) {
    let Some(s) = served else { return };
    let mut login = None;
    let mut c = Changing::of(s, |e, table| {
        let login = login.insert(e.second_login(table));
        login.may_read_kept_defaults();
        Some(login.url().to_string())
    });
    for _ in 0..2 {
        c.round("a", "b");
        c.delivers();
    }
    c.round("a", "b");
    let run = run_beside(&c.s, || c.add_with_a_default("d = 7"));
    assert_eq!(run.status.code(), Some(0), "the run that met it: {run:?}");
    c.s.w.load(c.s.export_rig());
    assert_eq!(c.others("d = 7"), 0, "the run that met it");
    c.round("a", "b");
    c.delivers();
    assert_eq!(c.others("d = 7"), 0, "the run after it");

    c.round("a", "b");
    if c.e.numbers_columns() {
        c.s.export_rig_mut()
            .rebuilt(|r| r.leaving_its_pages_beside_a_released_claim());
        assert_refused(&run_beside(&c.s, || c.rename("a", "c")), REPLACED);
    } else {
        c.is_told_of_a_rename_and_resets(("a", "c"), |c| {
            let run = run_beside(&c.s, || c.rename("a", "c"));
            assert_eq!(run.status.code(), Some(0), "the run that met it: {run:?}");
            String::from_utf8_lossy(&run.stderr).into_owned()
        });
    }
    for _ in 0..2 {
        c.delivers();
        assert_eq!(
            c.others("c = id") + c.others("b = -id") + c.others("d = 7"),
            0
        );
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
    a_column_changed_within_a_run_keeps_its_rows(Served::keyset_export(kind, "parallel: 1"));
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
