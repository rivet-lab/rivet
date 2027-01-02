//! `rivet load` over a ClickHouse table whose column was renamed or dropped by hand after earlier loads filled it.

use crate::common::*;
use crate::live_load_changed_type::Again;
use crate::live_load_missing_table::{Feed, Served, objects_of};
use rivet::config::SourceType;
use std::rc::Rc;

const LOST: Refused<'_> = Refused::by_code("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", 5);

/// The column that is no key, as the warehouse names it.
fn value_column(s: &Served) -> &'static str {
    match &s.feed {
        Feed::Batch(e, _) if e.folds_upper() => "TIME_SPENT",
        Feed::Batch(..) => "time_spent",
        Feed::Resume(..) => "document",
        Feed::Stream(scn) if scn.pk() == "_id" => "document",
        Feed::Stream(scn) => scn.value(),
    }
}

/// How many rows `db` serves without a value of `column`.
fn nulls(s: &Served, db: &str, column: &str) -> usize {
    let sql = format!(
        "SELECT toString(countIf({column} IS NULL)) AS nulls FROM {db}.{}",
        s.landed()
    );
    let nulls = clickhouse_run_sql_json(&sql)[0]["nulls"]
        .as_str()
        .map(str::parse);
    nulls.expect("a count").expect("a number")
}

/// A column of the change log is renamed by hand, then dropped: two loads are refused with the warehouse as it was, one more run leaves the refusal, its name given back or the column added by hand with its values lets the load go on, and the whole table delivered again has every value. A column that is new in the source is added as before.
fn a_lost_column_stops_the_load(served: Option<Served>) {
    let Some(mut s) = served else { return };
    let db = s.w.database().to_string();
    let envs = s.w.load_envs();
    let column = value_column(&s);
    let again = Again {
        db: db.clone(),
        files: Rc::clone(&s.files),
        resets: !matches!(s.feed, Feed::Stream(..)),
    };
    s.keep_staged_files();
    for _ in 0..2 {
        s.add_a_round();
        again.run(s.export_rig());
        s.w.load(s.export_rig());
    }
    assert_eq!(s.served_by(&db), s.source_keys(), "two loaded rounds");
    assert_eq!(nulls(&s, &db, column), 0);
    let log = format!("{db}.{}__changes", s.landed());
    let alter = |what: &str| clickhouse_run_sql_json(&format!("ALTER TABLE {log} {what}"));
    let type_of = clickhouse_run_sql_json(&format!(
        "SELECT type FROM system.columns WHERE database = '{db}' AND table = '{}__changes' AND name = '{column}'",
        s.landed()
    ))[0]["type"]
        .as_str()
        .expect("a type")
        .to_string();

    alter(&format!("RENAME COLUMN {column} TO other"));
    s.add_a_round();
    again.run(s.export_rig());
    let held = objects_of(&db);
    let back = format!("RENAME COLUMN other TO {column}");
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        LOST,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(LOST), |r| {
                again.run(r)
            }),
            Remedy::new("give it its name back", Then::DeliversTheSource, |_| {
                assert_eq!(objects_of(&db), held, "no refused load writes");
                alter(&back);
            })
            .in_place(),
        ],
    );
    assert_eq!(s.served_by(&db), s.source_keys(), "the name given back");
    assert_eq!(nulls(&s, &db, column), 0, "every value is there");

    alter(&format!("RENAME COLUMN {column} TO kept"));
    s.add_a_round();
    again.run(s.export_rig());
    s.export_rig_mut().refuses_twice_then(
        &["load"],
        &envs,
        LOST,
        vec![
            Remedy::new("add it yourself", Then::DeliversTheSource, |_| {
                alter(&format!("ADD COLUMN {column} {type_of}"));
                let sync = "WHERE 1 SETTINGS mutations_sync = 2";
                alter(&format!("UPDATE {column} = kept {sync}"));
                alter("DROP COLUMN kept");
            })
            .in_place(),
        ],
    );
    assert_eq!(s.served_by(&db), s.source_keys(), "added by hand");
    assert_eq!(nulls(&s, &db, column), 0, "added by hand");

    alter(&format!("DROP COLUMN {column}"));
    s.add_a_round();
    again.run(s.export_rig());
    s.export_rig_mut().refuses_twice_then(
        &["load"],
        &envs,
        LOST,
        vec![
            Remedy::new(
                "deliver the whole table again",
                Then::DeliversTheSource,
                |r| {
                    again.deliver(r);
                },
            )
            .in_place(),
        ],
    );
    for when in ["the whole table again", "the round after it"] {
        assert_eq!(s.served_by(&db), s.source_keys(), "{when}");
        assert_eq!(nulls(&s, &db, column), 0, "{when}");
        s.add_a_round();
        again.run(s.export_rig());
        s.w.load(s.export_rig());
    }
}

/// An `incremental` export.
fn a_lost_column_stops_an_incremental_load(kind: SourceType) {
    a_lost_column_stops_the_load(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export.
fn a_lost_column_stops_a_keyset_load(kind: SourceType) {
    a_lost_column_stops_the_load(Served::keyset_export(kind, "parallel: 1"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_resume_load() {
    a_lost_column_stops_the_load(Served::resume_export::<()>());
}

/// A change stream with its baseline.
fn a_lost_column_stops_a_stream_load(kind: SourceType) {
    a_lost_column_stops_the_load(Served::stream_export::<()>(kind));
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_an_incremental_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_lost_column_stops_an_incremental_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_an_incremental_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_lost_column_stops_an_incremental_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_an_incremental_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_lost_column_stops_an_incremental_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_an_incremental_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_lost_column_stops_an_incremental_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_keyset_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_lost_column_stops_a_keyset_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_keyset_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_lost_column_stops_a_keyset_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_keyset_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_lost_column_stops_a_keyset_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_keyset_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_lost_column_stops_a_keyset_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_stream_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_lost_column_stops_a_stream_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_stream_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_lost_column_stops_a_stream_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_stream_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_lost_column_stops_a_stream_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_stream_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_lost_column_stops_a_stream_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lost_column_stops_a_stream_load_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_lost_column_stops_a_stream_load(SourceType::Mongo)
}

// @generated end
