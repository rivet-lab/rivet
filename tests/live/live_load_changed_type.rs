//! `rivet load` of runs that wrote one column under two types, waiting for one load or with a load between them.

use crate::common::*;
use crate::live_load_missing_part::into_a_new_prefix;
use crate::live_load_missing_table::{Feed, Files, Served, objects_of, run_beside};
use rivet::config::SourceType;
use std::cell::Cell;
use std::rc::Rc;

const CHANGED: Refused<'_> = Refused::by_code("RIVET_LOAD_COLUMN_TYPE_CHANGED", 5);

/// How the export under test delivers its whole table again.
struct Again {
    db: String,
    files: Files,
    resets: bool,
}

impl Again {
    /// One more run of the export.
    fn run(&self, rig: &Rig) {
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
    fn deliver(&self, rig: &mut Rig) {
        for object in objects_of(&self.db) {
            let name = object["name"].as_str().expect("a name");
            clickhouse_drop(&format!("{}.{name}", self.db));
        }
        self.files.borrow_mut().clear();
        into_a_new_prefix(rig);
        match self.resets {
            true => rig.rebuilt(|r| r.retyped(&[])),
            false => rig.rebuilt(|r| r.declare_columns("")),
        }
        self.reset_and_run(rig);
    }
}

/// The columns under test, as the warehouse names them: two of bytes and one integer.
const BYTES: [&str; 2] = ["w0", "w1"];

/// `db` serves every row of the source once, each column of bytes with one value and the integer `number` as the key.
fn serves_the_source(s: &mut Served, db: &str, number: &str, when: &str) {
    assert_eq!(s.served_by(db), s.source_keys(), "{when}");
    let key = s.key_column();
    let [a, b, number] = [BYTES[0], BYTES[1], number].map(|c| match key {
        "ID" => c.to_uppercase(),
        _ => c.to_string(),
    });
    let said = clickhouse_run_sql_json(&format!(
        "SELECT toString(uniqExact({a}, {b})) AS texts, toString(countIf(toString({number}) != toString({key}))) AS off FROM {db}.{}",
        s.landed()
    ));
    let (texts, off) = (said[0]["texts"].as_str(), said[0]["off"].as_str());
    assert_eq!((texts, off), (Some("1"), Some("0")), "{when}");
}

/// A column of bytes becomes text, first between runs that wait for one load, then after a load: refused with the warehouse as it was, also after one more run and after the cursor is reset or the declared type taken back under the old prefix, until the tables are dropped and the whole table is delivered under a new prefix. An integer that becomes a wider one or text between two runs is the same value and loads. `retype` changes the first columns of `[w0, w1, number]` up to the one it is given, and `round` adds rows.
fn a_retyped_column_stops_the_load(
    mut s: Served,
    number: &str,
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
    for (step, column) in BYTES.iter().enumerate() {
        retype(&mut s, step);
        round(&mut s);
        let retyped = match again.resets {
            true => vec![*column],
            false => BYTES[..=step].to_vec(),
        };
        s.export_rig_mut().rebuilt(|r| r.retyped(&retyped));
        again.run(s.export_rig());
        let held = objects_of(&db);
        assert_eq!(held.is_empty(), step == 0, "{held:?}");
        let mut remedies = vec![Remedy::wrong(
            "runs the export again",
            Then::Refuses(CHANGED),
            |r| again.run(r),
        )];
        remedies.push(match again.resets {
            true => Remedy::wrong(
                "resets the cursor and keeps the prefix",
                Then::Refuses(CHANGED),
                |r| again.reset_and_run(r),
            ),
            false => Remedy::wrong(
                "takes the declared type back and runs again",
                Then::Refuses(CHANGED),
                |r| {
                    r.rebuilt(|r| r.declare_columns(""));
                    again.run(r);
                },
            ),
        });
        remedies.push(
            Remedy::new(sentence, Then::DeliversTheSource, |r| {
                assert_eq!(objects_of(&db), held, "no refused load writes");
                again.deliver(r);
            })
            .in_place(),
        );
        let rig = s.export_rig_mut();
        rig.refuses_twice_and_walks_out(&["load"], &envs, CHANGED, remedies);
        serves_the_source(&mut s, &db, number, "the whole table again");
        round(&mut s);
        again.run(s.export_rig());
        s.w.load(s.export_rig());
        serves_the_source(&mut s, &db, number, "the round after it");
    }
    again.deliver(s.export_rig_mut());
    retype(&mut s, BYTES.len());
    round(&mut s);
    let retyped = match again.resets {
        true => vec![number],
        false => vec![BYTES[0], BYTES[1], number],
    };
    s.export_rig_mut().rebuilt(|r| r.retyped(&retyped));
    again.run(s.export_rig());
    s.w.load(s.export_rig());
    serves_the_source(&mut s, &db, number, "an integer under both its types");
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
    for (column, of) in [(BYTES[0], bytes), (BYTES[1], bytes), ("n", e.int32())] {
        e.exec(&format!("ALTER TABLE {table} ADD {column} {of}"));
    }
    let texts = Cell::new(0);
    let fill = || {
        let value = |i| if i < texts.get() { "'AB'" } else { ab };
        let (a, b) = (value(0), value(1));
        e.exec(&format!("UPDATE {table} SET w0 = {a}, w1 = {b}, n = id"));
    };
    let retype = |_: &mut Served, step: usize| {
        let Some(column) = BYTES.get(step) else {
            return e.widen_to_int64(&table, "n");
        };
        e.exec(&format!("UPDATE {table} SET {column} = NULL"));
        e.retype(&table, column, "VARCHAR(9)");
        texts.set(step + 1);
        fill();
    };
    a_retyped_column_stops_the_load(s, "n", retype, |s| {
        s.add_a_round();
        fill();
    });
}

/// A change stream whose column is declared text between its runs; MongoDB has one document column, which is text under every type it may declare, so its runs load together.
fn a_changed_column_type_stops_a_stream_load(kind: SourceType) {
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        return a_document_is_text_under_every_type(kind);
    };
    let (bytes, ab) = e.bytes();
    let more = BYTES.map(|c| format!(", {c} {bytes} DEFAULT {ab}"));
    let Some(s) = Served::stream_export_beside::<()>(kind, &more.concat()) else {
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
    a_retyped_column_stops_the_load(s, "v", retype, Served::add_a_round);
}

/// A MongoDB stream whose document is JSON in one run and declared text in the next loads both.
fn a_document_is_text_under_every_type(kind: SourceType) {
    let Some(mut s) = Served::stream_export::<()>(kind) else {
        return;
    };
    let db = s.w.database().to_string();
    for types in ["", "document: text"] {
        s.export_rig_mut().rebuilt(|r| r.declare_columns(types));
        s.export_a_round();
    }
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "a document and its text");
}

/// UUIDs and bytes one load wrote into `kind`, text in the next run: the load is refused with the table as it was, whether or not the warehouse would append text to them, and the whole table delivered again reads as the source's text.
fn a_loaded_column_turned_text_stops_the_load(kind: WarehouseKind) {
    const ID: &str = "12345678-1234-1234-1234-123456789012";
    let e = SqlEngine::Pg;
    kind.needs_source::<()>(SourceType::Postgres);
    let Some(mut w) = Warehouse::of(kind, "retyped_wh") else {
        return;
    };
    let (table, _guard) = e.table("retyped_wh");
    w.adopt(&table);
    e.exec(&format!(
        "ALTER TABLE {table} ADD u uuid DEFAULT '{ID}', ADD b bytea DEFAULT '\\x4142ff'"
    ));
    e.insert(&table, 1..=3, 10, Some(1));
    let mut rig = w.shape(
        e.rig(&table).restage("incremental", &["cursor_column: id"]),
        "id",
    );
    let envs = w.load_envs();
    rig.run_ok();
    w.load(&rig);
    for column in ["u", "b"] {
        e.exec(&format!("ALTER TABLE {table} ALTER {column} DROP DEFAULT"));
        e.retype(&table, column, &format!("text USING {column}::text"));
    }
    e.insert(&table, 4..=5, 10, Some(2));
    e.exec(&format!(
        "UPDATE {table} SET u = '{ID}', b = '\\x4142ff' WHERE id > 3"
    ));
    rig.rebuilt(|r| r.retyped(&["u", "b"]));
    rig.run_ok();
    let held = w.fingerprint(&rig, &table);
    let said = rig.refuses_twice_then(&["load"], &envs, CHANGED, vec![]);
    for told in [
        "column `u` loaded as uuid (uuid), now it is string (text)",
        "column `b` loaded as binary (bytea), now it is string (text)",
    ] {
        assert!(said.contains(told), "{told}: {}", &*said);
    }
    assert_eq!(w.fingerprint(&rig, &table), held, "no refused load writes");

    w.drop_table(&table);
    w.restage(&mut rig);
    rig.rebuilt(|r| r.retyped(&[]));
    let reset = rig.cli(&["state", "reset", "--export", &table]);
    assert!(reset.status.success());
    rig.run_ok();
    w.load(&rig);
    for (column, text) in [("u", ID), ("b", "\\x4142ff")] {
        let want: Vec<_> = (1..=5).map(|id| (id, Some(text.to_string()))).collect();
        assert_eq!(w.texts(&table, "id", column), want, "{column} in {kind:?}");
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn uuids_and_bytes_loaded_into_clickhouse_stop_a_load_of_their_text() {
    a_loaded_column_turned_text_stops_the_load(WarehouseKind::ClickHouse);
}

#[test]
#[ignore = "live: requires docker compose stand + BigQuery creds"]
fn uuids_and_bytes_loaded_into_bigquery_stop_a_load_of_their_text() {
    a_loaded_column_turned_text_stops_the_load(WarehouseKind::BigQuery);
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
fn a_changed_column_type_stops_a_stream_load_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_changed_column_type_stops_a_stream_load(SourceType::Mongo)
}

// @generated end
