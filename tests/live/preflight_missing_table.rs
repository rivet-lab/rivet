//! Pre-flight must catch a query against a non-existent table at `check` time with the
//! refusal every path shares, `RIVET_SOURCE_TABLE_NOT_FOUND` (exit 1), instead of passing
//! with exit 0 and only failing at run time. SQLSTATE 42P01 (PG) / error 1146 (MySQL) /
//! 208 (MSSQL) / ORA-00942 (Oracle) is permanent and author-fixable; operational errors
//! stay fail-soft (covered by the existing valid-config live tests).
//!
//! Run: `docker compose up -d postgres mysql mssql oracle && \
//!       cargo test --test preflight_missing_table -- --ignored`

use crate::common::need::{Mssql, Mysql, Oracle, Postgres, needs};
use crate::common::*;

fn check_rejects_missing_table(base: Rig) {
    let rig = base
        .export_named("probe")
        .query("SELECT * FROM definitely_not_a_real_table_xyzzy")
        .with_format("csv");
    let out = rig
        .run_after(&["check"], &[], Pairing::SameRefusal)
        .preflight;
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_check_rejects_missing_table() {
    let _pg = needs::<Postgres>();
    check_rejects_missing_table(Rig::pg_batch("probe"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_check_rejects_missing_table() {
    let _mysql = needs::<Mysql>();
    check_rejects_missing_table(Rig::mysql_batch("probe"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_check_rejects_missing_table() {
    let _mssql = needs::<Mssql>();
    check_rejects_missing_table(Rig::mssql_batch("probe"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_check_rejects_missing_table() {
    let _oracle = needs::<Oracle>();
    check_rejects_missing_table(Rig::oracle_batch("probe"));
}

/// A keyset (`chunk_by_key`) or auto-keyed chunked export over a table the engine does not hold: `check`, `run`, `reconcile`, `repair` and `state accept` all refuse as `RIVET_SOURCE_TABLE_NOT_FOUND`.
fn keyed_export_on_a_missing_table(base: Rig, key_line: Option<&str>) {
    let absent = unique_name("kmt_absent");
    let mut rig = base.repoint(&absent).export_named(&absent).mode("chunked");
    if let Some(line) = key_line {
        rig = rig.export_line(line);
    }
    let rig = rig.with_format("csv");
    let said = rig.run_after(&["check"], &[], Pairing::SameRefusal);
    let want = Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1);
    assert_refused(&said.preflight, want);
    assert_refused(&said.run, want);
    for command in [
        &["reconcile", "--export"][..],
        &["repair", "--export"],
        &["state", "accept", "--export"],
    ] {
        let mut argv = command.to_vec();
        argv.push(&absent);
        assert_refused(&rig.cli(&argv), want);
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_keyset_on_a_missing_table_is_not_found_for_check_and_run() {
    let _pg = needs::<Postgres>();
    keyed_export_on_a_missing_table(Rig::pg_batch("kmt"), Some("chunk_by_key: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_keyset_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mysql = needs::<Mysql>();
    keyed_export_on_a_missing_table(Rig::mysql_batch("kmt"), Some("chunk_by_key: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_keyset_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mssql = needs::<Mssql>();
    keyed_export_on_a_missing_table(Rig::mssql_batch("kmt"), Some("chunk_by_key: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_keyset_on_a_missing_table_is_not_found_for_check_and_run() {
    let _oracle = needs::<Oracle>();
    keyed_export_on_a_missing_table(Rig::oracle_batch("kmt"), Some("chunk_by_key: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_chunked_without_a_key_on_a_missing_table_is_not_found_for_check_and_run() {
    let _pg = needs::<Postgres>();
    keyed_export_on_a_missing_table(Rig::pg_batch("kmt"), None);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_chunked_without_a_key_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mysql = needs::<Mysql>();
    keyed_export_on_a_missing_table(Rig::mysql_batch("kmt"), None);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_chunked_without_a_key_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mssql = needs::<Mssql>();
    keyed_export_on_a_missing_table(Rig::mssql_batch("kmt"), None);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_chunked_without_a_key_on_a_missing_table_is_not_found_for_check_and_run() {
    let _oracle = needs::<Oracle>();
    keyed_export_on_a_missing_table(Rig::oracle_batch("kmt"), None);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_chunk_column_on_a_missing_table_is_not_found_for_check_and_run() {
    let _pg = needs::<Postgres>();
    keyed_export_on_a_missing_table(Rig::pg_batch("kmt"), Some("chunk_column: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_chunk_column_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mysql = needs::<Mysql>();
    keyed_export_on_a_missing_table(Rig::mysql_batch("kmt"), Some("chunk_column: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_chunk_column_on_a_missing_table_is_not_found_for_check_and_run() {
    let _mssql = needs::<Mssql>();
    keyed_export_on_a_missing_table(Rig::mssql_batch("kmt"), Some("chunk_column: id"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_chunk_column_on_a_missing_table_is_not_found_for_check_and_run() {
    let _oracle = needs::<Oracle>();
    keyed_export_on_a_missing_table(Rig::oracle_batch("kmt"), Some("chunk_column: id"));
}

/// A table the search_path reaches but the catalog probe's `public.` lookup does not still plans on its explicit `chunk_column:` and delivers.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_chunk_column_on_a_table_the_search_path_reaches_is_delivered() {
    let _pg = needs::<Postgres>();
    let table = unique_name("kmt_sp").to_lowercase();
    let schema = ScratchSchema::new("kmt_sch");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {s}.{table} (id INT NOT NULL, v TEXT); \
             INSERT INTO {s}.{table} VALUES (1,'a'),(2,'b'),(3,'c')",
            s = schema.name
        ))
        .unwrap();
    let rig = Rig::pg_batch(&table)
        .source_url(&schema.url())
        .mode("chunked")
        .export_line("chunk_column: id")
        .with_format("csv");
    let check = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&check.stderr).into_owned();
    assert_eq!(check.status.code(), Some(0), "check:\n{said}");
    assert!(!said.contains("RIVET_SOURCE_TABLE_NOT_FOUND"), "{said}");
    rig.run_ok();
}

/// A keyset export over a table the search_path reaches but the catalog probe misses is refused as unreadable with the qualify remedy by check, run, plan and reconcile, never as a missing table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_keyset_on_a_table_the_search_path_reaches_is_not_called_missing() {
    let _pg = needs::<Postgres>();
    let table = unique_name("kmt_spk").to_lowercase();
    let schema = ScratchSchema::new("kmt_sch");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {s}.{table} (id INT PRIMARY KEY, v TEXT); \
             INSERT INTO {s}.{table} VALUES (1,'a')",
            s = schema.name
        ))
        .unwrap();
    let rig = Rig::pg_batch(&table)
        .source_url(&schema.url())
        .mode("chunked")
        .export_line("chunk_by_key: id")
        .with_format("csv");
    let name = rig.export_name().to_string();
    let want = Refused::by_code("RIVET_PLAN_SOURCE_UNREADABLE", 1);
    for command in [
        &["check", "--export"][..],
        &["run", "--export"],
        &["plan", "--export"],
        &["reconcile", "--export"],
    ] {
        let mut argv = command.to_vec();
        argv.push(&name);
        let out = rig.cli(&argv);
        assert_refused(&out, want);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            said.contains("Qualify the table as `schema.table`"),
            "{said}"
        );
        assert!(!said.contains("does not exist"), "{said}");
    }
}
