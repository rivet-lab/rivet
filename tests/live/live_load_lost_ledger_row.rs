//! A load into ClickHouse whose rows landed and whose ledger row did not: the staged files stay, the next load is refused by that cause, and the printed remedy delivers the source.

use crate::common::need::{Needs, PostgresState};
use crate::common::*;
use crate::live_load_missing_part::Pipeline;
use crate::live_load_missing_table::{Feed, Served, run_beside};
use rivet::config::SourceType;
use std::rc::Rc;

const NOT_RIVETS: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5);

/// How many Parquet parts `s` has staged.
fn parts_staged(s: &Served) -> usize {
    let staged = s.export_rig().fake_gcs_destination_names();
    staged.iter().filter(|n| n.ends_with(".parquet")).count()
}

/// One load of `s` that exits 0 and whose ledger row fails, spawned beside the rig, whose oracle asks the ledger for that row; everything it said.
fn a_load_that_loses_its_row(s: &Served) -> String {
    let (rig, table) = (s.export_rig(), s.landed());
    let state = rig.state_db(&[]);
    state.lose_the_ledger_rows_of(&table);
    let cfg = rig.config_path();
    let out = rivet_command(
        &["load".as_ref(), "-c".as_ref(), cfg.as_os_str()],
        &s.w.load_envs(),
    )
    .output()
    .expect("spawn rivet load");
    state.keep_the_ledger_rows_of(&table);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "the load itself goes on:\n{said}");
    assert!(said.contains("load ledger write failed"), "{said}");
    said
}

/// The first load lands and its ledger row is lost: its files stay, a load of the next round is refused twice by that cause, and with the leftovers dropped both rounds are served.
fn a_lost_first_row_is_walked_out(served: Option<Served>) {
    let Some(mut s) = served else { return };
    match s.feed {
        Feed::Stream(_) => s.export_rig().run_ok(),
        Feed::Batch(..) | Feed::Resume(..) => s.export_a_round(),
    }
    let parts = parts_staged(&s);
    assert!(parts > 0, "the first run staged parts");
    let (db, name) = (s.w.database().to_string(), s.landed());
    let said = a_load_that_loses_its_row(&s);
    assert_eq!(s.served_by(&db), s.source_keys(), "the rows landed");
    assert_eq!(parts_staged(&s), parts, "the files stay:\n{said}");

    s.export_a_round();
    let is_view = clickhouse_run_sql_json(&format!(
        "SELECT name FROM system.tables WHERE database = '{db}' AND name = '{name}' \
         AND engine = 'View'"
    ))
    .len()
        == 1;
    let (sentence, leftovers) = match is_view {
        true => (
            "drop it, do not rename it, and then drop or rename its change log",
            format!("{db}.{name}, {db}.{name}__changes"),
        ),
        false => ("Drop or rename it", format!("{db}.{name}")),
    };
    let resets = !matches!(s.feed, Feed::Stream(_));
    let (envs, files) = (s.w.load_envs(), Rc::clone(&s.files));
    let walk = s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        NOT_RIVETS,
        vec![
            Remedy::wrong(
                "runs the export again",
                Then::Refuses(NOT_RIVETS),
                |rig| match resets {
                    true => run_beside(&files, rig, false),
                    false => rig.run_ok(),
                },
            ),
            Remedy::new(sentence, Then::DeliversTheSource, |_| {
                clickhouse_drop(&leftovers);
            })
            .in_place(),
        ],
    );
    assert!(
        walk.contains("is not recorded as finished"),
        "the refusal names its cause:\n{}",
        walk
    );
    assert_eq!(s.served_by(&db), s.source_keys(), "the remedy's load");
    assert_eq!(parts_staged(&s), 0, "a recorded load removes its files");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the round after it");
}

/// The second load lands and its ledger row is lost: its files stay, and the next load delivers them again, serving every row once.
fn a_lost_later_row_is_loaded_again(served: Option<Served>) {
    let Some(mut s) = served else { return };
    s.two_rounds_loaded();
    s.export_a_round();
    let parts = parts_staged(&s);
    let db = s.w.database().to_string();
    let said = a_load_that_loses_its_row(&s);
    assert_eq!(parts_staged(&s), parts, "the files stay:\n{said}");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "every row once");
    assert_eq!(parts_staged(&s), 0, "a recorded load removes its files");
}

/// The first load ever comes while a run of the export is between its manifest and its end, over `rounds` rounds of rows: it exits 0, and the next round loads too.
fn a_first_load_beside_an_ending_run(served: Option<Served>, rounds: usize) {
    let Some(mut s) = served else { return };
    match rounds {
        0 => s.export_rig().run_ok(),
        _ => (0..rounds).for_each(|_| s.export_a_round()),
    }
    let db = s.w.database().to_string();
    let (envs, is_held) = s
        .export_rig()
        .held_at("manifest_before_success_marker", 6000);
    let envs = envs.each_ref().map(|(name, value)| (*name, value.as_str()));
    let met = s
        .export_rig()
        .beside_a_live_run(&envs, is_held, |rig| s.w.load(rig));
    assert!(met.run.status.success(), "the held run: {:?}", met.run);
    assert_eq!(s.served_by(&db), s.source_keys(), "the first load");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the next load");
}

/// The first load's state session ends under its closing ledger row and the server takes the next session at once: the row is written, the files go, and the next round loads.
fn a_first_load_whose_state_session_ends(served: Option<Served>) {
    let Some(mut s) = served else { return };
    let state = ScratchStateSchema::new("closing_row");
    s.export_rig_mut().rebuilt(|r| r.on_state(state.url()));
    match s.feed {
        Feed::Stream(_) => s.export_rig().run_ok(),
        Feed::Batch(..) | Feed::Resume(..) => s.export_a_round(),
    }
    let db = s.w.database().to_string();
    state.end_the_session_that_closes_a_load();
    let said = s.w.load(s.export_rig());
    assert!(state.loads_closed() > 1, "recorded on a new session");
    assert!(!said.contains("load ledger write failed"), "{said}");
    assert_eq!(s.served_by(&db), s.source_keys(), "the first load");
    assert_eq!(parts_staged(&s), 0, "a recorded load removes its files");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the next load");
}

/// A lost first ledger row of a full export, and a first load that can record no run because the only one it reads has not ended. Fix cell of #2218.
fn a_full_load_whose_first_ledger_row_was_lost(kind: SourceType) {
    a_first_load_beside_an_ending_run(full_export::<()>(kind), 0);
    a_first_load_beside_an_ending_run(full_export::<()>(kind), 1);
    a_first_load_whose_state_session_ends(full_export::<PostgresState>(kind));
    a_lost_first_row_is_walked_out(full_export::<()>(kind));
}

/// A lost first ledger row of an incremental export, or of a session that ended under it. Fix cell of #2246.
fn an_incremental_load_whose_first_ledger_row_was_lost(kind: SourceType) {
    a_first_load_whose_state_session_ends(Served::incremental_export::<PostgresState>(kind));
    a_lost_first_row_is_walked_out(Served::incremental_export::<()>(kind));
}

/// A lost first ledger row of a `keyset_incremental` export.
fn a_keyset_incremental_load_whose_first_ledger_row_was_lost(kind: SourceType) {
    a_lost_first_row_is_walked_out(Served::keyset_export(kind, "parallel: 1"));
}

/// A lost first ledger row of a change stream, or of a session that ended under it. Fix cell of #2246.
fn a_stream_load_whose_first_ledger_row_was_lost(kind: SourceType) {
    a_first_load_whose_state_session_ends(Served::stream_export::<PostgresState>(kind));
    a_lost_first_row_is_walked_out(Served::stream_export::<()>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_whose_first_ledger_row_was_lost() {
    a_first_load_whose_state_session_ends(Served::resume_export::<PostgresState>());
    a_lost_first_row_is_walked_out(Served::resume_export::<()>());
}

/// A lost later ledger row of a full export.
fn a_full_load_whose_later_ledger_row_was_lost(kind: SourceType) {
    a_lost_later_row_is_loaded_again(full_export::<()>(kind));
}

/// A lost later ledger row of an incremental export.
fn an_incremental_load_whose_later_ledger_row_was_lost(kind: SourceType) {
    a_lost_later_row_is_loaded_again(Served::incremental_export::<()>(kind));
}

/// A lost later ledger row of a `keyset_incremental` export.
fn a_keyset_incremental_load_whose_later_ledger_row_was_lost(kind: SourceType) {
    a_lost_later_row_is_loaded_again(Served::keyset_export(kind, "parallel: 1"));
}

/// A lost later ledger row of a change stream.
fn a_stream_load_whose_later_ledger_row_was_lost(kind: SourceType) {
    a_lost_later_row_is_loaded_again(Served::stream_export::<()>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_whose_later_ledger_row_was_lost() {
    a_lost_later_row_is_loaded_again(Served::resume_export::<()>());
}

/// A full export of `kind`.
fn full_export<N: Needs>(kind: SourceType) -> Option<Served> {
    match LiveSource::of(kind) {
        LiveSource::Sql(_) => {
            Served::batch_export::<N>(kind, |e, rig| Pipeline::Full.stage(e, rig))
        }
        LiveSource::Mongo => Served::mongo_export::<N>("page_size: 10"),
    }
}

/// The connection to the PostgreSQL state is cut at each step of a load, the second time the load opens its store included: none exits 0, and the table another state's loads made keeps its rows.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_load_that_loses_its_state_writes_nothing() {
    let served = Served::batch_export::<PostgresState>(SourceType::Postgres, |e, rig| {
        Pipeline::Full.stage(e, rig)
    });
    let Some(mut s) = served else { return };
    s.export_a_round();
    s.w.load(s.export_rig());
    s.export_a_round();
    let held = || {
        clickhouse_run_sql_json(&format!(
            "SELECT * FROM {}.{} ORDER BY id",
            s.w.database(),
            s.landed()
        ))
    };
    let before = held();
    let db = ScratchStateDb::new("state_lost");
    let front = TcpForward::start(([127, 0, 0, 1], 5433).into());
    let url = front.respell(&db.url());
    let cfg = s.export_rig().config_path();
    let rivet = |verb: &str| {
        let envs = [&s.w.load_envs()[..], &[("RIVET_STATE_URL", url.as_str())]].concat();
        let args = [verb.as_ref(), "-c".as_ref(), cfg.as_os_str()];
        rivet_command(&args, &envs).output().expect("spawn rivet")
    };
    let run = rivet("run");
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let mut opened = std::collections::BTreeSet::new();
    for cut in (0..1600).step_by(80) {
        let so_far = front.accepted();
        front.cut_requests_after(front.sent_bytes() + cut);
        let out = rivet("load");
        front.heal();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "cut after {cut} bytes:\n{said}");
        assert_eq!(held(), before, "cut after {cut} bytes:\n{said}");
        opened.insert(front.accepted() - so_far);
    }
    assert!(
        opened.contains(&2),
        "no cut met the second open: {opened:?}"
    );
    let refused = rivet("load");
    let said = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(refused.status.code(), Some(5), "{said}");
    assert!(said.contains("RIVET_LOAD_TARGET_NOT_RIVETS"), "{said}");
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_first_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_whose_first_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_first_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_whose_first_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_first_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_whose_first_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_first_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_whose_first_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_first_ledger_row_was_lost_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_whose_first_ledger_row_was_lost(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_first_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_whose_first_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_first_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_whose_first_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_first_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_whose_first_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_first_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_whose_first_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_first_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_incremental_load_whose_first_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_first_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_incremental_load_whose_first_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_first_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_incremental_load_whose_first_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_first_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_incremental_load_whose_first_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_first_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_whose_first_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_first_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_whose_first_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_first_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_whose_first_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_first_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_whose_first_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_first_ledger_row_was_lost_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_whose_first_ledger_row_was_lost(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_later_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_full_load_whose_later_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_later_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_full_load_whose_later_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_later_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_full_load_whose_later_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_later_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_full_load_whose_later_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_full_load_whose_later_ledger_row_was_lost_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_full_load_whose_later_ledger_row_was_lost(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_later_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_whose_later_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_later_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_whose_later_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_later_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_whose_later_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_whose_later_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_whose_later_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_later_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_incremental_load_whose_later_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_later_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_incremental_load_whose_later_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_later_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_incremental_load_whose_later_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_whose_later_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_incremental_load_whose_later_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_later_ledger_row_was_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_whose_later_ledger_row_was_lost(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_later_ledger_row_was_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_whose_later_ledger_row_was_lost(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_later_ledger_row_was_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_whose_later_ledger_row_was_lost(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_later_ledger_row_was_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_whose_later_ledger_row_was_lost(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_whose_later_ledger_row_was_lost_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_whose_later_ledger_row_was_lost(SourceType::Mongo)
}

// @generated end
