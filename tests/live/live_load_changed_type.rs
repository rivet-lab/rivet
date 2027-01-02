//! `rivet load` of runs that wrote one column under two types, waiting for one load or with a load between them.

use crate::common::*;
use crate::live_load_missing_part::into_a_new_prefix;
use crate::live_load_missing_table::{Feed, Files, Served, objects_of, run_beside};
use rivet::config::SourceType;
use rivet_core::facade::types::target::ExportTarget;
use std::cell::Cell;
use std::rc::Rc;

const CHANGED: Refused<'_> = Refused::by_code("RIVET_LOAD_COLUMN_TYPE_CHANGED", 5);

/// How the export under test delivers its whole table again.
pub(crate) struct Again {
    pub(crate) db: String,
    pub(crate) files: Files,
    pub(crate) resets: bool,
}

impl Again {
    /// One more run of the export.
    pub(crate) fn run(&self, rig: &Rig) {
        match self.resets {
            true => run_beside(&self.files, rig, false),
            false => rig.run_ok(),
        }
    }

    /// `rivet state reset` and a run that reads the whole table, where the export continues from a cursor.
    fn reset_and_run(&self, rig: &Rig) {
        if self.resets {
            let out = rig.cli(&["state", "reset", "--export", rig.export_name()]);
            assert!(out.status.success(), "state reset: {out:?}");
        }
        self.run(rig);
    }

    /// What the refusal names: its tables dropped, a new prefix, and the whole table run again; a stream without the declaration, which the baseline of two engines refuses.
    pub(crate) fn deliver(&self, rig: &mut Rig) {
        for object in objects_of(&self.db) {
            let name = object["name"].as_str().expect("a name");
            clickhouse_drop(&format!("{}.{name}", self.db));
        }
        self.files.borrow_mut().clear();
        into_a_new_prefix(rig);
        let undeclared = |r: Rig| match self.resets {
            true => r,
            false => r.declare_columns(""),
        };
        rig.rebuilt(|r| undeclared(r).retyped(&[]));
        self.reset_and_run(rig);
    }
}

/// The columns of bytes under test, as the warehouse names them: the last one is dropped and added again, which only a batch export is asked.
const BYTES: [&str; 3] = ["w0", "w1", "w2"];

/// The columns of bytes a change stream is asked.
const DECLARED: &[&str] = BYTES.split_at(2).0;

/// `db` serves every row of the source once, each of the `bytes` columns with one value and the integer `number` as the key.
fn serves_the_source(s: &mut Served, db: &str, (bytes, number): (&[&str], &str), when: &str) {
    assert_eq!(s.served_by(db), s.source_keys(), "{when}");
    let key = s.key_column();
    let spelled = |c: &str| match key {
        "ID" => c.to_uppercase(),
        _ => c.to_string(),
    };
    let values: Vec<String> = bytes
        .iter()
        .map(|c| format!("uniqExact({})", spelled(c)))
        .collect();
    let (values, number) = (values.join(", "), spelled(number));
    let said = clickhouse_run_sql_json(&format!(
        "SELECT toString(arrayMax([{values}])) AS texts, toString(countIf(toString({number}) != toString({key}))) AS off FROM {db}.{}",
        s.landed()
    ));
    let (texts, off) = (said[0]["texts"].as_str(), said[0]["off"].as_str());
    assert_eq!((texts, off), (Some("1"), Some("0")), "{when}");
}

/// A column of bytes becomes text, first between runs that wait for one load, then after a load: refused with the warehouse as it was, also after one more run and after the cursor is reset or the declared type taken back under the old prefix, until the tables are dropped and the whole table is delivered under a new prefix. An integer that becomes a wider one or text between two runs is the same value and loads, and so does a column put back under its type. `retype` changes the first columns of `bytes` and `number` up to the one it is given (`w2` is dropped, loaded without and added again), and `round` adds rows.
fn a_retyped_column_stops_the_load(
    mut s: Served,
    (bytes, number): (&[&str], &str),
    retype: impl Fn(&mut Served, usize),
    round: impl Fn(&mut Served),
) {
    let (db, envs) = (s.w.database().to_string(), s.w.load_envs());
    let again = Again {
        db: db.clone(),
        files: Rc::clone(&s.files),
        resets: matches!(s.feed, Feed::Batch(..)),
    };
    let sentence = match again.resets {
        true => "not one inside the old prefix, then run `rivet state reset -c <config>",
        false => "deliver the whole table again: give the export `cdc.initial: snapshot`",
    };
    s.keep_staged_files();
    round(&mut s);
    again.run(s.export_rig());
    for (step, column) in bytes.iter().enumerate() {
        retype(&mut s, step);
        round(&mut s);
        s.export_rig_mut().rebuilt(|r| r.retyped(&[*column]));
        again.run(s.export_rig());
        let held = objects_of(&db);
        assert_eq!(held.is_empty(), step == 0, "{held:?}");
        let under_the_old_prefix = match again.resets {
            true => "resets the cursor and keeps the prefix",
            false => "takes the declared type back and runs again",
        };
        let wrong = Remedy::wrong(under_the_old_prefix, Then::Refuses(CHANGED), |r| {
            if !again.resets {
                r.rebuilt(|r| r.declare_columns(""));
            }
            again.reset_and_run(r);
        });
        let rig = s.export_rig_mut();
        rig.refuses_twice_then(&["load"], &envs, CHANGED, vec![wrong]);
        if !again.resets {
            retype(&mut s, step);
            again.run(s.export_rig());
        }
        let remedies = vec![
            Remedy::wrong("runs the export again", Then::Refuses(CHANGED), |r| {
                again.run(r)
            }),
            Remedy::new(sentence, Then::DeliversTheSource, |r| {
                assert_eq!(objects_of(&db), held, "no refused load writes");
                again.deliver(r);
            })
            .in_place(),
        ];
        let rig = s.export_rig_mut();
        rig.refuses_twice_and_walks_out(&["load"], &envs, CHANGED, remedies);
        serves_the_source(&mut s, &db, (bytes, number), "the whole table again");
        round(&mut s);
        again.run(s.export_rig());
        s.w.load(s.export_rig());
        serves_the_source(&mut s, &db, (bytes, number), "the round after it");
    }
    again.deliver(s.export_rig_mut());
    retype(&mut s, bytes.len());
    round(&mut s);
    s.export_rig_mut().rebuilt(|r| r.retyped(&[number]));
    again.run(s.export_rig());
    s.w.load(s.export_rig());
    serves_the_source(
        &mut s,
        &db,
        (bytes, number),
        "an integer under both its types",
    );
}

/// An incremental export whose source column changes its type between its runs.
fn a_changed_column_type_stops_an_incremental_load(kind: SourceType) {
    let Some(s) = Served::incremental_export::<()>(kind) else {
        return;
    };
    let Feed::Batch(e, _) = s.feed else {
        panic!("a batch export");
    };
    let (table, (bytes, ab)) = (s.table.clone(), e.bytes());
    let add = |column: &str, of: &str| e.exec(&format!("ALTER TABLE {table} ADD {column} {of}"));
    for column in BYTES {
        add(column, bytes);
    }
    add("n", e.int32());
    let (texts, without) = (Cell::new(0), Cell::new((0, 0)));
    let fill = |columns: &[&str]| {
        let value = |i| if i < texts.get() { "'AB'" } else { ab };
        let sets = columns
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{c} = {}, ", value(i)));
        let sets: String = sets.collect();
        let (from, to) = without.get();
        let but = format!("WHERE id NOT BETWEEN {from} AND {to}");
        e.exec(&format!("UPDATE {table} SET {sets}n = id {but}"));
    };
    let put_back = |s: &mut Served, column: &str, of: &str| {
        e.exec(&format!("ALTER TABLE {table} DROP COLUMN {column}"));
        s.add_a_round();
        fill(DECLARED);
        run_beside(&s.files, s.export_rig(), false);
        s.w.load(s.export_rig());
        add(column, of);
    };
    let retype = |s: &mut Served, step: usize| {
        let Some(column) = BYTES.get(step) else {
            return e.widen_to_int64(&table, "n");
        };
        if step == DECLARED.len() {
            let from = s.source_keys().len() + 1;
            put_back(s, column, bytes);
            without.set((from, s.source_keys().len()));
            s.add_a_round();
            fill(&BYTES);
            run_beside(&s.files, s.export_rig(), false);
            s.w.load(s.export_rig());
            put_back(s, column, "VARCHAR(9)");
            without.set((0, 0));
            texts.set(step + 1);
            return fill(&BYTES);
        }
        e.exec(&format!("UPDATE {table} SET {column} = NULL"));
        e.retype(&table, column, "VARCHAR(9)");
        texts.set(step + 1);
        fill(&BYTES);
    };
    a_retyped_column_stops_the_load(s, (&BYTES, "n"), retype, |s| {
        s.add_a_round();
        fill(&BYTES);
    });
}

/// A change stream whose column is declared text between its runs.
fn a_changed_column_type_stops_a_stream_load(kind: SourceType) {
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to retype");
    };
    let (bytes, ab) = e.bytes();
    let more = |c: &&str| format!(", {c} {bytes} DEFAULT {ab}");
    let more: String = DECLARED.iter().map(more).collect();
    let Some(s) = Served::stream_export_beside::<()>(kind, &more) else {
        return;
    };
    let declared = ["w0", "w1", "v"].map(|c| match e.folds_upper() {
        true => format!("{}: text", c.to_uppercase()),
        false => format!("{c}: text"),
    });
    let retype = |s: &mut Served, step: usize| {
        let type_of = &declared[step];
        s.export_rig_mut().rebuilt(|r| r.declare_columns(type_of));
    };
    a_retyped_column_stops_the_load(s, (DECLARED, "v"), retype, Served::add_a_round);
}

/// The columns of [`SqlEngine::told_as_text`], as the warehouse names them.
fn told_columns(e: SqlEngine) -> Vec<String> {
    let named = |i| match e.folds_upper() {
        true => format!("T{i}"),
        false => format!("t{i}"),
    };
    (0..e.told_as_text().len()).map(named).collect()
}

/// Bytes, UUIDs, times and intervals of `kind` become text at the source, between two runs that wait for one load into `into` (the last of them alone first: a warehouse that refuses another one by itself would hide it) and after a load: refused with the warehouse as it was, whether or not it would take the text beside them, and the whole table delivered again reads as the source's text.
fn columns_turned_text_stop_the_load(kind: SourceType, into: ExportTarget) {
    let into = WarehouseKind::from(into);
    into.needs_source::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to retype");
    };
    let all = e.told_as_text();
    let told = told_columns(e);
    let key = if e.folds_upper() { "ID" } else { "id" };
    let (waits, holds) = ((false, "wrote column"), (true, "holds column"));
    for (from, (loaded, wrote)) in [(all.len() - 1, waits), (0, waits), (0, holds)] {
        let types = &all[from..];
        let columns = &told[..types.len()];
        let names: Vec<&str> = columns.iter().map(String::as_str).collect();
        let Some(mut w) = Warehouse::of(into, "turned") else {
            return;
        };
        let (table, _guard) = e.table("turned");
        w.adopt(&table);
        let fill = |ids: &str, value: &dyn Fn(usize) -> String| {
            let set: Vec<_> = (0..types.len())
                .map(|i| format!("t{i} = {}", value(i)))
                .collect();
            e.exec(&format!(
                "UPDATE {table} SET {} WHERE {ids}",
                set.join(", ")
            ));
        };
        for (i, (of, _, _)) in types.iter().enumerate() {
            e.exec(&format!("ALTER TABLE {table} ADD t{i} {of}"));
        }
        e.insert(&table, 1..=3, 10, Some(1));
        fill("id > 0", &|i| types[i].1.to_string());
        let mut rig = w.shape(
            e.staged(e.rig(&table), "incremental", &["cursor_column: id"]),
            key,
        );
        let envs = w.load_envs();
        rig.run_ok();
        if loaded {
            w.load(&rig);
        }
        fill("id > 0", &|_| "NULL".to_string());
        for i in 0..types.len() {
            e.retype(&table, &format!("t{i}"), "VARCHAR(40)");
        }
        e.insert(&table, 4..=5, 10, Some(2));
        fill("id > 0", &|i| format!("'{}'", types[i].2));
        rig.rebuilt(|r| r.retyped(&names));
        rig.run_ok();
        let held = w.fingerprint(&rig, &table);
        let said = rig.refuses_twice_then(&["load"], &envs, CHANGED, vec![]);
        for column in columns {
            let told = format!("{wrote} `{column}`");
            assert!(said.contains(&told), "{told}: {}", &*said);
        }
        assert_eq!(w.fingerprint(&rig, &table), held, "no refused load writes");

        w.start_over(&mut rig, &table);
        rig.rebuilt(|r| r.retyped(&[]));
        let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
        assert!(reset.status.success(), "state reset: {reset:?}");
        rig.run_ok();
        w.load(&rig);
        for (column, (_, _, text)) in columns.iter().zip(types) {
            let want: Vec<_> = (1..=5).map(|id| (id, Some(text.to_string()))).collect();
            assert_eq!(
                w.landed_texts(&rig, &table, key, column),
                want,
                "{column} of {kind:?} in {into:?}"
            );
        }
    }
}

/// A change stream of `kind` loaded bytes into `into` and then declares them text: the load is refused with the warehouse as it was, whether or not it would take the text beside them, and the whole table delivered again without the declaration holds the source.
fn bytes_declared_text_stop_the_stream_load(kind: SourceType, into: ExportTarget) {
    let into = WarehouseKind::from(into);
    into.needs_stream::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        panic!("{kind:?} has no column to retype");
    };
    let Some(mut w) = Warehouse::of(into, "turned_cdc") else {
        return;
    };
    let (bytes, ab) = e.bytes();
    let more = format!(", b {bytes} DEFAULT {ab}");
    let shape = |rig: Rig, pk: &str| w.shape(rig.cdc("initial: snapshot"), pk);
    let mut scn = CdcScenario::seeded_beside(kind, "turned_cdc", 3, &more, &shape);
    let (table, key) = (scn.landed(), scn.pk());
    w.adopt(&table);
    scn.settle();
    let envs = w.load_envs();
    scn.rig.run_ok();
    w.load(&scn.rig);
    let column = if e.folds_upper() { "B" } else { "b" };
    let declared = format!("{column}: text");
    scn.rig
        .rebuilt(|r| r.declare_columns(&declared).retyped(&["b"]));
    scn.insert(4);
    scn.settle();
    scn.rig.run_ok();
    let held = w.fingerprint(&scn.rig, &table);
    let said = scn
        .rig
        .refuses_twice_then(&["load"], &envs, CHANGED, vec![]);
    let told = format!("holds column `{column}`");
    assert!(said.contains(&told), "{told}: {}", &*said);
    assert_eq!(
        w.fingerprint(&scn.rig, &table),
        held,
        "no refused load writes"
    );

    w.start_over(&mut scn.rig, &table);
    scn.rig.rebuilt(|r| r.declare_columns("").retyped(&[]));
    for id in [5, 6] {
        scn.rig.run_ok();
        w.load(&scn.rig);
        let source = scn.id_v_pairs();
        assert_eq!(
            w.pairs(&scn.rig, &table, key, scn.value(), true, false),
            source,
            "{kind:?} into {into:?}"
        );
        scn.insert(id);
        scn.settle();
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_an_incremental_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_column_type_stops_an_incremental_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_an_incremental_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_column_type_stops_an_incremental_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_an_incremental_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_column_type_stops_an_incremental_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_an_incremental_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_column_type_stops_an_incremental_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_a_stream_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_column_type_stops_a_stream_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_a_stream_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_column_type_stops_a_stream_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_a_stream_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_column_type_stops_a_stream_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_column_type_stops_a_stream_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_column_type_stops_a_stream_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_clickhouse_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    columns_turned_text_stop_the_load(SourceType::Postgres, ExportTarget::ClickHouse)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_clickhouse_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    columns_turned_text_stop_the_load(SourceType::Mysql, ExportTarget::ClickHouse)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_clickhouse_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    columns_turned_text_stop_the_load(SourceType::Mssql, ExportTarget::ClickHouse)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_clickhouse_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    columns_turned_text_stop_the_load(SourceType::Oracle, ExportTarget::ClickHouse)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_bigquery_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    columns_turned_text_stop_the_load(SourceType::Postgres, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_bigquery_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    columns_turned_text_stop_the_load(SourceType::Mysql, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_bigquery_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    columns_turned_text_stop_the_load(SourceType::Mssql, ExportTarget::BigQuery)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_bigquery_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    columns_turned_text_stop_the_load(SourceType::Oracle, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_bigquery_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    bytes_declared_text_stop_the_stream_load(SourceType::Postgres, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_bigquery_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mysql, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_bigquery_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mssql, ExportTarget::BigQuery)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_bigquery_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    bytes_declared_text_stop_the_stream_load(SourceType::Oracle, ExportTarget::BigQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_snowflake_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    columns_turned_text_stop_the_load(SourceType::Postgres, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_snowflake_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    columns_turned_text_stop_the_load(SourceType::Mysql, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_snowflake_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    columns_turned_text_stop_the_load(SourceType::Mssql, ExportTarget::Snowflake)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_snowflake_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    columns_turned_text_stop_the_load(SourceType::Oracle, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_snowflake_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    bytes_declared_text_stop_the_stream_load(SourceType::Postgres, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_snowflake_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mysql, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_snowflake_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mssql, ExportTarget::Snowflake)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_iceberg_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    columns_turned_text_stop_the_load(SourceType::Postgres, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_iceberg_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    columns_turned_text_stop_the_load(SourceType::Mysql, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_iceberg_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    columns_turned_text_stop_the_load(SourceType::Mssql, ExportTarget::Iceberg)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn columns_turned_text_stop_a_load_into_iceberg_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    columns_turned_text_stop_the_load(SourceType::Oracle, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_iceberg_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    bytes_declared_text_stop_the_stream_load(SourceType::Postgres, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_iceberg_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mysql, ExportTarget::Iceberg)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_iceberg_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    bytes_declared_text_stop_the_stream_load(SourceType::Mssql, ExportTarget::Iceberg)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn bytes_declared_text_stop_a_stream_load_into_iceberg_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    bytes_declared_text_stop_the_stream_load(SourceType::Oracle, ExportTarget::Iceberg)
}

// @generated end
