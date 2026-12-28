//! `rivet load` into a `Replicated` ClickHouse database: both replicas serve the source, and a table that keeps its rows on one replica is refused with a remedy that delivers the source to both.

use crate::common::need::{ClickHouseReplica, needs};
use crate::common::*;
use crate::live_load_missing_part::{Pipeline, into_a_new_prefix};
use crate::live_load_missing_table::{Feed, Served, run_beside};
use rivet::config::SourceType;
use std::rc::Rc;

const CONFLICT: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);

/// An export whose `load:` names a database two replicas hold.
struct Replicated {
    s: Served,
    replica: String,
    db: String,
}

impl Replicated {
    /// `served` pointed at a database of its own on both replicas.
    fn of(served: Option<Served>) -> Option<Replicated> {
        let replica = needs::<ClickHouseReplica>().url();
        let mut s = served?;
        s.w = Warehouse::on_two_replicas("reptab", &replica);
        s.load_home();
        let db = s.w.database().to_string();
        Some(Replicated { s, replica, db })
    }

    /// Both replicas serve every row of the source.
    fn both_serve_the_source(&mut self, step: &str) {
        let source = self.s.source_keys();
        assert!(!source.is_empty(), "{step}: the source holds rows");
        assert_eq!(
            self.s.served_by(&self.db),
            source,
            "{step}: the loaded replica"
        );
        let at = |sql: &str| clickhouse_run_sql_json_at(&self.replica, sql);
        at(&format!("SYSTEM SYNC DATABASE REPLICA {}", self.db));
        for table in self.tables() {
            at(&format!("SYSTEM SYNC REPLICA {}.{table}", self.db));
        }
        assert_eq!(
            self.s.served_at(&self.replica, &self.db),
            source,
            "{step}: the other replica"
        );
    }

    /// The database's tables that copy their rows.
    fn tables(&self) -> Vec<String> {
        clickhouse_run_sql_json(&format!(
            "SELECT name FROM system.tables WHERE database = '{}' AND engine LIKE 'Replicated%'",
            self.db
        ))
        .iter()
        .map(|r| r["name"].as_str().expect("a name").to_string())
        .collect()
    }

    /// Put a table of the same rows that keeps them on one replica, as an earlier rivet created it, in the place of `table`.
    fn keep_on_one_replica(&self, table: &str) {
        let (db, name) = (&self.db, format!("{}.{table}", self.db));
        let made = &clickhouse_run_sql_json(&format!(
            "SELECT replaceOne(engine_full, 'Replicated', '') AS plain FROM system.tables \
             WHERE database = '{db}' AND name = '{table}'"
        ))[0]["plain"];
        let engine = made.as_str().expect("an engine");
        let (head, tail) = engine.split_once('(').expect("the engine's arguments");
        let (args, rest) = tail.split_once(')').expect("the engine's arguments");
        let version = match args.contains("__ver") {
            true => "(__ver)",
            false => "",
        };
        let made = format!("{db}.one_replica");
        clickhouse_create_table(&made, &format!("AS {name} ENGINE = {head}{version}{rest}"));
        for sql in [
            format!("ALTER TABLE {made} ATTACH PARTITION tuple() FROM {name}"),
            format!("EXCHANGE TABLES {made} AND {name}"),
        ] {
            clickhouse_run_sql_json(&sql);
        }
        clickhouse_drop(&made);
    }
}

/// Two rounds of an export into a replicated database are served by both replicas.
fn both_replicas_serve(served: Option<Served>) -> Option<Replicated> {
    let mut r = Replicated::of(served)?;
    r.s.two_rounds_loaded();
    r.both_serve_the_source("two rounds");
    Some(r)
}

/// A change log that keeps its rows on one replica is refused with nothing written, and the printed remedy delivers the source to both.
fn a_log_on_one_replica_is_walked_out(served: Option<Served>) {
    let Some(mut r) = Replicated::of(served) else {
        return;
    };
    r.s.two_rounds_loaded();
    let log = format!("{}__changes", r.s.landed());
    r.keep_on_one_replica(&log);
    r.s.export_a_round();
    let (db, view) = (r.db.clone(), r.s.landed());
    let held = || clickhouse_run_sql_json(&format!("SELECT count() AS n FROM {db}.{log}"));
    let before = held();
    let sentence = format!("Drop `{db}.{log}` and `{db}.{view}`, then start the log over");
    let resets = !matches!(r.s.feed, Feed::Stream(_));
    let (envs, files) = (r.s.w.load_envs(), Rc::clone(&r.s.files));
    r.s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        CONFLICT,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(CONFLICT), |rig| {
                assert_eq!(held(), before, "two refused loads write nothing");
                match resets {
                    true => run_beside(&files, rig, false),
                    false => rig.run_ok(),
                }
            }),
            Remedy::new(&sentence, Then::DeliversTheSource, |rig| {
                assert_eq!(held(), before, "no refused load writes");
                clickhouse_drop(&format!("{db}.{view}, {db}.{log}"));
                if resets {
                    let out = rig.cli(&["state", "reset", "--export", rig.export_name()]);
                    assert!(out.status.success(), "state reset: {out:?}");
                    run_beside(&files, rig, false);
                } else {
                    into_a_new_prefix(rig);
                    rig.run_ok();
                }
            })
            .in_place(),
        ],
    );
    r.both_serve_the_source("the remedy's load");
    r.s.export_a_round();
    r.s.w.load(r.s.export_rig());
    r.both_serve_the_source("the round after it");
}

/// A `full` export of `kind`.
fn full_export(kind: SourceType) -> Option<Served> {
    match LiveSource::of(kind) {
        LiveSource::Sql(_) => {
            Served::batch_export::<ClickHouseReplica>(kind, |e, rig| Pipeline::Full.stage(e, rig))
        }
        LiveSource::Mongo => Served::mongo_export::<ClickHouseReplica>("page_size: 10"),
    }
}

/// A `full` export whose target database has two replicas; a table that keeps its rows on one of them is replaced by the next load.
fn a_full_load_into_a_replicated_database(kind: SourceType) {
    let Some(mut r) = both_replicas_serve(full_export(kind)) else {
        return;
    };
    r.keep_on_one_replica(&r.s.table);
    r.s.export_a_round();
    r.s.w.load(r.s.export_rig());
    r.both_serve_the_source("the load over a table on one replica");
}

/// An incremental export whose target database has two replicas.
fn an_incremental_load_into_a_replicated_database(kind: SourceType) {
    both_replicas_serve(Served::incremental_export::<ClickHouseReplica>(kind));
}

/// A change stream whose target database has two replicas.
fn a_stream_load_into_a_replicated_database(kind: SourceType) {
    both_replicas_serve(Served::stream_export::<ClickHouseReplica>(kind));
}

/// An incremental export over a change log that keeps its rows on one replica.
fn an_incremental_load_over_a_log_on_one_replica(kind: SourceType) {
    a_log_on_one_replica_is_walked_out(Served::incremental_export::<ClickHouseReplica>(kind));
}

/// A change stream over a change log that keeps its rows on one replica.
fn a_stream_load_over_a_log_on_one_replica(kind: SourceType) {
    a_log_on_one_replica_is_walked_out(Served::stream_export::<ClickHouseReplica>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_into_a_replicated_database() {
    both_replicas_serve(Served::resume_export::<ClickHouseReplica>());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_over_a_log_on_one_replica() {
    a_log_on_one_replica_is_walked_out(Served::resume_export::<ClickHouseReplica>());
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_a_replicated_database_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_into_a_replicated_database(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_a_replicated_database_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_into_a_replicated_database(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_a_replicated_database_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_into_a_replicated_database(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_a_replicated_database_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_into_a_replicated_database(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_a_replicated_database_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_into_a_replicated_database(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_a_replicated_database_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_into_a_replicated_database(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_a_replicated_database_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_into_a_replicated_database(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_a_replicated_database_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_into_a_replicated_database(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_a_replicated_database_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_into_a_replicated_database(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_a_replicated_database_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_into_a_replicated_database(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_a_replicated_database_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_into_a_replicated_database(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_a_replicated_database_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_into_a_replicated_database(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_a_replicated_database_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_into_a_replicated_database(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_a_replicated_database_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_into_a_replicated_database(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_log_on_one_replica_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_a_log_on_one_replica(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_log_on_one_replica_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_a_log_on_one_replica(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_log_on_one_replica_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_a_log_on_one_replica(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_log_on_one_replica_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_a_log_on_one_replica(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_log_on_one_replica_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_over_a_log_on_one_replica(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_log_on_one_replica_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_over_a_log_on_one_replica(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_log_on_one_replica_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_over_a_log_on_one_replica(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_log_on_one_replica_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_over_a_log_on_one_replica(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_log_on_one_replica_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_over_a_log_on_one_replica(SourceType::Mongo)
}

// @generated end
