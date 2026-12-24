//! `rivet load` into a `Replicated` ClickHouse database: both replicas serve the source, and a table that keeps its rows on one replica is refused with a remedy that delivers the source to both.

use crate::common::need::ClickHouseReplica;
use crate::common::*;
use crate::live_load_missing_part::{Pipeline, into_a_new_prefix};
use crate::live_load_missing_table::{Feed, Served, run_beside};
use rivet::config::SourceType;
use std::rc::Rc;

const CONFLICT: Refused = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);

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
        for sql in [
            format!("CREATE TABLE {db}.one_replica AS {name} ENGINE = {head}{version}{rest}"),
            format!("INSERT INTO {db}.one_replica SELECT * FROM {name}"),
            format!("EXCHANGE TABLES {db}.one_replica AND {name}"),
            format!("DROP TABLE {db}.one_replica SYNC"),
        ] {
            clickhouse_run_sql_json(&sql);
        }
    }
}

/// Two rounds of an export into a replicated database are served by both replicas.
fn both_replicas_serve(served: Option<Served>) {
    let Some(mut r) = Replicated::of(served) else {
        return;
    };
    r.s.two_rounds_loaded();
    r.both_serve_the_source("two rounds");
}

/// A change log that keeps its rows on one replica is refused with nothing written, and the printed remedy delivers the source to both.
fn a_log_on_one_replica_is_walked_out(served: Option<Served>) {
    let Some(mut r) = Replicated::of(served) else {
        return;
    };
    r.s.two_rounds_loaded();
    let log = format!("{}__changes", r.s.table);
    r.keep_on_one_replica(&log);
    r.s.export_a_round();
    let (db, view) = (r.db.clone(), r.s.table.clone());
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
            Remedy::new(&sentence, Then::DeliversTheSource, |rig| {
                assert_eq!(held(), before, "no refused load writes");
                clickhouse_run_sql_json(&format!("DROP VIEW {db}.{view} SYNC"));
                clickhouse_run_sql_json(&format!("DROP TABLE {db}.{log} SYNC"));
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
    Served::batch_export(kind, |e, rig| Pipeline::Full.stage(e, rig))
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_full_postgres() {
    both_replicas_serve(full_export(SourceType::Postgres));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_full_mysql() {
    both_replicas_serve(full_export(SourceType::Mysql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_full_mssql() {
    both_replicas_serve(full_export(SourceType::Mssql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
#[cfg(feature = "oracle")]
fn both_replicas_serve_full_oracle() {
    both_replicas_serve(full_export(SourceType::Oracle));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_incremental_postgres() {
    both_replicas_serve(Served::incremental_export(SourceType::Postgres));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_incremental_mysql() {
    both_replicas_serve(Served::incremental_export(SourceType::Mysql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_incremental_mssql() {
    both_replicas_serve(Served::incremental_export(SourceType::Mssql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
#[cfg(feature = "oracle")]
fn both_replicas_serve_incremental_oracle() {
    both_replicas_serve(Served::incremental_export(SourceType::Oracle));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_stream_postgres() {
    both_replicas_serve(Served::stream_export(SourceType::Postgres));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_stream_mysql() {
    both_replicas_serve(Served::stream_export(SourceType::Mysql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_stream_mssql() {
    both_replicas_serve(Served::stream_export(SourceType::Mssql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_stream_mongo() {
    both_replicas_serve(Served::stream_export(SourceType::Mongo));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn both_replicas_serve_resume_mongo() {
    both_replicas_serve(Served::resume_export());
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_incremental_postgres() {
    a_log_on_one_replica_is_walked_out(Served::incremental_export(SourceType::Postgres));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_incremental_mysql() {
    a_log_on_one_replica_is_walked_out(Served::incremental_export(SourceType::Mysql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_incremental_mssql() {
    a_log_on_one_replica_is_walked_out(Served::incremental_export(SourceType::Mssql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
#[cfg(feature = "oracle")]
fn a_log_on_one_replica_is_walked_out_incremental_oracle() {
    a_log_on_one_replica_is_walked_out(Served::incremental_export(SourceType::Oracle));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_stream_postgres() {
    a_log_on_one_replica_is_walked_out(Served::stream_export(SourceType::Postgres));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_stream_mysql() {
    a_log_on_one_replica_is_walked_out(Served::stream_export(SourceType::Mysql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_stream_mssql() {
    a_log_on_one_replica_is_walked_out(Served::stream_export(SourceType::Mssql));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_stream_mongo() {
    a_log_on_one_replica_is_walked_out(Served::stream_export(SourceType::Mongo));
}

#[test]
#[ignore = "live: requires docker compose --profile replica (clickhouse :8123 and clickhouse-replica :8126)"]
fn a_log_on_one_replica_is_walked_out_resume_mongo() {
    a_log_on_one_replica_is_walked_out(Served::resume_export());
}
