//! `rivet load` of one state into two ClickHouse servers: each gets every run, and a server that holds an older copy of the table is refused until the ledger is told that the table moved.

use crate::common::need::{ClickHouseTz, needs};
use crate::common::*;
use crate::live_load_missing_part::Pipeline;
use crate::live_load_missing_table::{Feed, Served, run_beside};
use rivet::config::SourceType;
use rivet_load::facade::load::target::Warehouse as _;
use rivet_load_clickhouse::facade::clickhouse::ClickHouse;
use std::rc::Rc;

const NOT_RIVETS: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5);

/// An export and the two servers its state loads into, a database of one name on each.
struct TwoServers {
    s: Served,
    db: String,
    first: &'static str,
    second: String,
}

impl TwoServers {
    /// `served` with its database on the second server too, and its first export loaded into the first.
    fn of(served: Option<Served>) -> Option<TwoServers> {
        let second = needs::<ClickHouseTz>().url();
        let mut s = served?;
        s.w.also_at(&second);
        let mut two = TwoServers {
            db: s.w.database().to_string(),
            s,
            first: CLICKHOUSE_HTTP_URL.get(),
            second,
        };
        match two.s.feed {
            Feed::Stream(_) => two.s.export_rig().run_ok(),
            Feed::Batch(..) | Feed::Resume(..) => two.s.export_a_round(),
        }
        two.load_the_first("the first round");
        Some(two)
    }

    /// Point the export's `load:` at the server at `url`, the staged files kept for the other one.
    fn aim(&mut self, url: &str) {
        let line = self.s.w.clickhouse_load_line(url, self.s.key_column());
        self.s.export_rig_mut().replace_top_line("load:", &line);
    }

    /// Load into the server at `url`, which then serves the source.
    fn load_at(&mut self, url: &str, round: &str) {
        self.aim(url);
        self.s.w.load(self.s.export_rig());
        let served = self.s.served_at(url, &self.db);
        assert_eq!(served, self.s.source_keys(), "{round} at {url}");
    }

    /// How many loads `rivet state loads` lists under the server at `url`.
    fn loads_listed_at(&self, url: &str) -> usize {
        let server = ClickHouse.server_key(url);
        let out = self.s.export_rig().cli(&["state", "loads"]);
        assert!(out.status.success(), "state loads: {out:?}");
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|line| line.split_whitespace().any(|cell| cell == server))
            .count()
    }

    /// Load into the first server.
    fn load_the_first(&mut self, round: &str) {
        self.load_at(self.first, round);
    }

    /// Load into the second server.
    fn load_the_second(&mut self, round: &str) {
        self.load_at(&self.second.clone(), round);
    }
}

/// The second server joins at the second round, both serve the source after each, and `rivet state loads` lists every load under its server.
fn two_servers_get_every_run(served: Option<Served>) {
    let Some(mut two) = TwoServers::of(served) else {
        return;
    };
    for round in ["the second round", "the third round"] {
        two.s.export_a_round();
        two.load_the_first(round);
        two.load_the_second(round);
    }
    let listed = [two.first, &two.second].map(|url| two.loads_listed_at(url));
    assert_eq!(listed, [3, 2], "loads listed under each server");
}

/// The second server holds the table as of the first round while the first one has two: a load there is refused twice, another run changes nothing, and the table copied again with `rivet state move-target` delivers the source.
fn an_older_copy_is_walked_out(served: Option<Served>) {
    let Some(mut two) = TwoServers::of(served) else {
        return;
    };
    let (first, second, db) = (two.first, two.second.clone(), two.db.clone());
    clickhouse_copy_database(first, &second, &db);
    let older = two.s.served_at(&second, &db);
    two.s.export_a_round();
    two.load_the_first("the second round");
    two.s.export_a_round();
    two.aim(&second);
    let batch = !matches!(two.s.feed, Feed::Stream(_));
    let (envs, files) = (two.s.w.load_envs(), Rc::clone(&two.s.files));
    let walk = two.s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        NOT_RIVETS,
        vec![
            Remedy::wrong(
                "runs the export again",
                Then::Refuses(NOT_RIVETS),
                |rig| match batch {
                    true => run_beside(&files, rig, false),
                    false => rig.run_ok(),
                },
            ),
            Remedy::new(
                "run `rivet state move-target -c <config>",
                Then::DeliversTheSource,
                |rig| {
                    clickhouse_copy_database(first, &second, &db);
                    let out = rig.cli(&["state", "move-target", "--from", first, "--to", &second]);
                    assert!(out.status.success(), "state move-target: {out:?}");
                },
            )
            .in_place(),
        ],
    );
    assert!(
        walk.contains("on the server `"),
        "the refusal names it:\n{walk}"
    );
    let served = two.s.served_at(&second, &db);
    assert_eq!(served, two.s.source_keys(), "the remedy's load");
    assert!(served.len() > older.len(), "the copy was behind: {older:?}");
    two.s.export_a_round();
    two.load_the_second("the round after it");
}

/// A full export of `kind`.
fn full_export(kind: SourceType) -> Option<Served> {
    match LiveSource::of(kind) {
        LiveSource::Sql(_) => {
            Served::batch_export::<ClickHouseTz>(kind, |e, rig| Pipeline::Full.stage(e, rig))
        }
        LiveSource::Mongo => Served::mongo_export::<ClickHouseTz>("page_size: 10"),
    }
}

/// One state loads a full export into two servers.
fn a_full_load_into_two_servers(kind: SourceType) {
    two_servers_get_every_run(full_export(kind));
}

/// One state loads an incremental export into two servers.
fn an_incremental_load_into_two_servers(kind: SourceType) {
    two_servers_get_every_run(Served::incremental_export::<ClickHouseTz>(kind));
}

/// One state loads a change stream into two servers.
fn a_stream_load_into_two_servers(kind: SourceType) {
    two_servers_get_every_run(Served::stream_export::<ClickHouseTz>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_into_two_servers() {
    two_servers_get_every_run(Served::resume_export::<ClickHouseTz>());
}

/// The second server holds an older copy of the table of a full export.
fn a_full_load_over_an_older_copy_on_another_server(kind: SourceType) {
    an_older_copy_is_walked_out(full_export(kind));
}

/// The second server holds an older copy of the table of an incremental export.
fn an_incremental_load_over_an_older_copy_on_another_server(kind: SourceType) {
    an_older_copy_is_walked_out(Served::incremental_export::<ClickHouseTz>(kind));
}

/// The second server holds an older copy of the table of a change stream.
fn a_stream_load_over_an_older_copy_on_another_server(kind: SourceType) {
    an_older_copy_is_walked_out(Served::stream_export::<ClickHouseTz>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_over_an_older_copy_on_another_server() {
    an_older_copy_is_walked_out(Served::resume_export::<ClickHouseTz>());
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_two_servers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_into_two_servers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_two_servers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_into_two_servers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_two_servers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_into_two_servers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_two_servers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_into_two_servers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_into_two_servers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_into_two_servers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_two_servers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_into_two_servers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_two_servers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_into_two_servers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_two_servers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_into_two_servers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_two_servers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_into_two_servers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_two_servers_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_into_two_servers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_two_servers_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_into_two_servers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_two_servers_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_into_two_servers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_two_servers_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_into_two_servers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_two_servers_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_into_two_servers(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_older_copy_on_another_server_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_over_an_older_copy_on_another_server(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_older_copy_on_another_server_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_over_an_older_copy_on_another_server(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_older_copy_on_another_server_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_over_an_older_copy_on_another_server(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_older_copy_on_another_server_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_over_an_older_copy_on_another_server(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_over_an_older_copy_on_another_server_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_over_an_older_copy_on_another_server(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_copy_on_another_server_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_an_older_copy_on_another_server(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_copy_on_another_server_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_an_older_copy_on_another_server(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_copy_on_another_server_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_an_older_copy_on_another_server(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_copy_on_another_server_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_an_older_copy_on_another_server(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_copy_on_another_server_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_over_an_older_copy_on_another_server(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_copy_on_another_server_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_over_an_older_copy_on_another_server(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_copy_on_another_server_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_over_an_older_copy_on_another_server(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_copy_on_another_server_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_over_an_older_copy_on_another_server(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_copy_on_another_server_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_over_an_older_copy_on_another_server(SourceType::Mongo)
}

// @generated end
