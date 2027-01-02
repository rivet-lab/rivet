//! An export whose source columns change while a run reads them, or between two runs that wait for one load.

use crate::common::*;
use crate::live_load_missing_table::{Feed, Served};
use crate::live_sabotage::stopped_mid_run;
use crate::live_state_reset_live_run::LeavesPagesBesideAReleasedClaim as _;
use rivet::config::SourceType;

const RETYPED: Refused<'_> = Refused::by_code("RIVET_RUN_COLUMN_TYPE_CHANGED", 4);
/// The last key of the first page a second run reads.
const FIRST_PAGE: i64 = 11;

/// A `keyset_incremental` export of `kind` whose first row is loaded and whose next round waits at the source.
fn with_a_round_to_read(kind: SourceType) -> Option<(Served, SqlEngine)> {
    let mut s = Served::keyset_export(kind, "parallel: 1")?;
    s.keep_staged_files();
    s.add_a_round();
    s.export_rig().run_ok();
    s.w.load(s.export_rig());
    let Feed::Batch(e, _) = s.feed else {
        panic!("a batch export");
    };
    s.add_a_round();
    Some((s, e))
}

/// Run the export with the statements `change` made at its source once its first page is read.
fn run_over(s: &Served, e: SqlEngine, change: &[String]) -> std::process::Output {
    run_beside(s, || change.iter().for_each(|sql| e.exec(sql)))
}

/// Run the export and `alter` its source once its first page is read.
pub(crate) fn run_beside(s: &Served, alter: impl Fn()) -> std::process::Output {
    let rig = s.export_rig();
    let (envs, is_held) = rig.held_at("after_keyset_page:0", 4000);
    let envs = envs.each_ref().map(|(name, value)| (*name, value.as_str()));
    rig.beside_a_live_run(&envs, is_held, |_: &Rig| alter()).run
}

/// `column` as the catalog of `e`, and so the warehouse, spells it.
fn landed(e: SqlEngine, column: &str) -> String {
    match e.folds_upper() {
        true => column.to_uppercase(),
        false => column.to_string(),
    }
}

/// The warehouse holds every key of the source once, `column` NULL up to the key `since` and seven times the key after it.
fn serves_sevens(s: &mut Served, e: SqlEngine, column: &str, since: i64, when: &str) {
    let (key, db) = (s.key_column(), s.w.database().to_string());
    assert_eq!(s.served_by(&db), s.source_keys(), "{when}");
    let column = landed(e, column);
    let told = clickhouse_run_sql_json(&format!(
        "SELECT toString(countIf(({column} IS NULL) != ({key} <= {since}))) AS nulls, toString(countIf({column} != {key} * 7)) AS other FROM {db}.{}",
        s.landed()
    ));
    let (nulls, other) = (told[0]["nulls"].as_str(), told[0]["other"].as_str());
    assert_eq!((nulls, other), (Some("0"), Some("0")), "{when}: `{column}`");
}

/// A column added while a run reads, and filled in the rows of its later pages, is loaded with them and with the next round.
fn a_column_added_while_a_run_reads_is_loaded(kind: SourceType) {
    let Some((mut s, e)) = with_a_round_to_read(kind) else {
        return;
    };
    let table = s.table.clone();
    let fill = format!("UPDATE {table} SET c2 = id * 7 WHERE id > {FIRST_PAGE}");
    let (type_, place) = (e.int64(), e.standing_after("id"));
    let add = format!("ALTER TABLE {table} ADD c2 {type_}{place}");
    let run = run_over(&s, e, &[add, fill.clone()]);
    assert_eq!(run.status.code(), Some(0), "the run that met it: {run:?}");
    s.w.load(s.export_rig());
    serves_sevens(&mut s, e, "c2", FIRST_PAGE, "the run that met it");
    s.add_a_round();
    e.exec(&fill);
    s.export_rig().run_ok();
    s.w.load(s.export_rig());
    serves_sevens(&mut s, e, "c2", FIRST_PAGE, "the round after it");
}

/// A column dropped while a run reads is told by that run, and loaded with the values its first pages read.
fn a_column_dropped_while_a_run_reads_is_told(kind: SourceType) {
    let Some((mut s, e)) = with_a_round_to_read(kind) else {
        return;
    };
    let table = s.table.clone();
    e.exec(&format!("ALTER TABLE {table} ADD c2 {}", e.int64()));
    e.exec(&format!("UPDATE {table} SET c2 = id * 7 WHERE id > 1"));
    let run = run_over(&s, e, &[format!("ALTER TABLE {table} DROP COLUMN c2")]);
    let said = String::from_utf8_lossy(&run.stderr).into_owned();
    assert_eq!(run.status.code(), Some(0), "{said}");
    let gone = format!("removed: {}", landed(e, "c2"));
    assert!(said.contains(&gone), "the run must say `{gone}`:\n{said}");
    s.w.load(s.export_rig());
    let (db, table, c2) = (s.w.database().to_string(), s.landed(), landed(e, "c2"));
    assert_eq!(s.served_by(&db), s.source_keys());
    let key = s.key_column();
    let held = clickhouse_run_sql_json(&format!(
        "SELECT toString(countIf({c2} = {key} * 7)) AS sevens, toString(countIf({c2} IS NOT NULL)) AS held FROM {db}.{table}"
    ));
    let (sevens, held) = (held[0]["sevens"].as_str(), held[0]["held"].as_str());
    assert_eq!((sevens, held), (Some("10"), Some("10")), "the first page's");
}

/// Give the table of `s` a column `c2` of times; the statements that make it a column of sevens.
fn a_time_column_to_retype(s: &Served, e: SqlEngine) -> [String; 3] {
    let table = &s.table;
    let noon = e.timestamp_literal("2026-01-02 12:00:00.000001");
    e.exec(&format!("ALTER TABLE {table} ADD c2 {}", e.timestamp()));
    e.exec(&format!("UPDATE {table} SET c2 = {noon} WHERE id > 1"));
    [
        format!("ALTER TABLE {table} DROP COLUMN c2"),
        format!("ALTER TABLE {table} ADD c2 {}", e.int64()),
        format!("UPDATE {table} SET c2 = id * 7 WHERE id > 1"),
    ]
}

/// A column one run reads as a time and as a number stops that run; the next run delivers the rows under the type the column has then.
fn a_column_retyped_while_a_run_reads_stops_it(kind: SourceType) {
    let Some((mut s, e)) = with_a_round_to_read(kind) else {
        return;
    };
    let change = a_time_column_to_retype(&s, e);
    s.export_rig_mut()
        .rebuilt(|r| r.leaving_its_pages_beside_a_released_claim());
    assert_refused(&run_over(&s, e, &change), RETYPED);
    s.export_rig().run_ok();
    s.w.load(s.export_rig());
    serves_sevens(&mut s, e, "c2", 1, "the run after the stopped one");
}

/// By range on one connection, two chunks of the twenty rows.
const BY_RANGE: &[&str] = &["chunk_column: id", "parallel: 1"];
/// By key with two workers, each range of the key a unit of its own.
const BY_KEY: &[&str] = &["chunk_by_key: id", "parallel: 2"];

/// A checkpointed export of `kind` cut as `cut` says, none of its twenty rows read.
fn in_chunks(kind: SourceType, cut: &[&str]) -> Option<(Served, SqlEngine)> {
    let chunks = [cut, &["chunk_size: 10", "chunk_checkpoint: true"]].concat();
    let staged = |e: SqlEngine, rig| e.staged(rig, "chunked", &chunks);
    let mut s = Served::batch_export::<()>(kind, staged)?;
    let Feed::Batch(e, _) = s.feed else {
        panic!("a batch export");
    };
    s.add_a_round();
    Some((s, e))
}

/// A column retyped after a run died stops the `--resume` of that run; the next run delivers the rows under the new type.
fn a_column_retyped_after_a_crash_stops_the_resumed_run(kind: SourceType) {
    let (chunk, range) = (
        "after_chunk_complete:0",
        "keyset_parallel_range_committed:0",
    );
    resumed_over_a_retyped_column(kind, BY_RANGE, chunk, &[Leftover::ResumePoint]);
    let unfinished = [Leftover::ResumePoint, Leftover::ChangedFile];
    resumed_over_a_retyped_column(kind, BY_KEY, range, &unfinished);
}

/// An export cut as `cut` says dies at `point`, its column is retyped, and `--resume` stops, leaving `also`: a part a second worker had not recorded is written again.
fn resumed_over_a_retyped_column(kind: SourceType, cut: &[&str], point: &str, also: &[Leftover]) {
    let Some((mut s, e)) = in_chunks(kind, cut) else {
        return;
    };
    let change = a_time_column_to_retype(&s, e);
    s.export_rig_mut().rebuilt(|r| stopped_mid_run(r, also));
    let rig = s.export_rig();
    let died = rig.run_with_env("RIVET_TEST_PANIC_AT", point);
    let code = died.status.code();
    assert!(matches!(code, Some(101 | 70)), "the run must die: {died:?}");
    for sql in &change {
        e.exec(sql);
    }
    assert_refused(&rig.run_args(&["--resume"]), RETYPED);
    rig.run_ok();
    s.w.load(s.export_rig());
    serves_sevens(&mut s, e, "c2", 1, "the run after the stopped one");
}

/// A column retyped after a run ended stops `repair --execute` of that run and leaves that run as it was; the next run delivers the rows under the new type.
fn a_column_retyped_after_a_run_stops_its_repair(kind: SourceType) {
    let Some((mut s, e)) = in_chunks(kind, BY_RANGE) else {
        return;
    };
    let change = a_time_column_to_retype(&s, e);
    let moved = |from: i64, to: i64| {
        e.exec(&format!(
            "UPDATE {} SET id = {to} WHERE id = {from}",
            s.table
        ))
    };
    moved(15, 25);
    s.export_rig().run_ok();
    moved(25, 15);
    for sql in &change {
        e.exec(sql);
    }
    let rig = s.export_rig();
    let repair = ["repair", "--export", rig.export_name(), "--execute"];
    for _again in ["the first", "the run still owes the chunk"] {
        assert_refused(&rig.cli(&repair), RETYPED);
    }
    rig.run_ok();
    s.w.load(s.export_rig());
    serves_sevens(&mut s, e, "c2", 1, "the run after the refused repair");
}

/// A column dropped at the source after a run read it, before the load of that run and of the next one, is loaded with its values.
fn a_column_only_an_older_waiting_run_read_is_loaded(kind: SourceType) {
    let Some((mut s, e)) = with_a_round_to_read(kind) else {
        return;
    };
    let table = s.table.clone();
    e.exec(&format!("ALTER TABLE {table} ADD c2 {}", e.int64()));
    e.exec(&format!("UPDATE {table} SET c2 = id * 7 WHERE id > 1"));
    s.export_rig().run_ok();
    e.exec(&format!("ALTER TABLE {table} DROP COLUMN c2"));
    s.add_a_round();
    s.export_rig().run_ok();
    s.w.load(s.export_rig());
    let (db, table, c2) = (s.w.database().to_string(), s.landed(), landed(e, "c2"));
    assert_eq!(s.served_by(&db), s.source_keys());
    let key = s.key_column();
    let held = clickhouse_run_sql_json(&format!(
        "SELECT toString(count()) AS rows FROM {db}.{table} WHERE {c2} = {key} * 7 AND {key} BETWEEN 2 AND 21"
    ));
    assert_eq!(
        held[0]["rows"].as_str(),
        Some("20"),
        "the older run's values"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_reads_stops_it_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_retyped_while_a_run_reads_stops_it(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_reads_stops_it_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_retyped_while_a_run_reads_stops_it(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_reads_stops_it_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_retyped_while_a_run_reads_stops_it(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_while_a_run_reads_stops_it_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_retyped_while_a_run_reads_stops_it(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_crash_stops_the_resumed_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_retyped_after_a_crash_stops_the_resumed_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_crash_stops_the_resumed_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_retyped_after_a_crash_stops_the_resumed_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_crash_stops_the_resumed_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_retyped_after_a_crash_stops_the_resumed_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_crash_stops_the_resumed_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_retyped_after_a_crash_stops_the_resumed_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_run_stops_its_repair_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_retyped_after_a_run_stops_its_repair(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_run_stops_its_repair_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_retyped_after_a_run_stops_its_repair(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_run_stops_its_repair_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_retyped_after_a_run_stops_its_repair(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_retyped_after_a_run_stops_its_repair_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_retyped_after_a_run_stops_its_repair(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_while_a_run_reads_is_loaded_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_added_while_a_run_reads_is_loaded(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_while_a_run_reads_is_loaded_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_added_while_a_run_reads_is_loaded(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_while_a_run_reads_is_loaded_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_added_while_a_run_reads_is_loaded(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_added_while_a_run_reads_is_loaded_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_added_while_a_run_reads_is_loaded(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_while_a_run_reads_is_told_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_dropped_while_a_run_reads_is_told(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_while_a_run_reads_is_told_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_dropped_while_a_run_reads_is_told(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_while_a_run_reads_is_told_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_dropped_while_a_run_reads_is_told(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_dropped_while_a_run_reads_is_told_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_dropped_while_a_run_reads_is_told(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_only_an_older_waiting_run_read_is_loaded_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_column_only_an_older_waiting_run_read_is_loaded(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_only_an_older_waiting_run_read_is_loaded_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_column_only_an_older_waiting_run_read_is_loaded(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_only_an_older_waiting_run_read_is_loaded_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_column_only_an_older_waiting_run_read_is_loaded(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_column_only_an_older_waiting_run_read_is_loaded_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_column_only_an_older_waiting_run_read_is_loaded(SourceType::Oracle)
}

// @generated end
