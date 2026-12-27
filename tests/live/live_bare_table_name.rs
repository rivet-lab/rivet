//! A `table:` written without a schema: what the planner reads of the catalog is of the relation the login's own `SELECT` reads, not of a same-named one in `public` or `dbo`.
//!
//! Oracles: the refusal codes of the real binary, and the ids and decimals re-read from the parts.

use crate::common::*;
use crate::live_init_delta::rivet_ok_in;
use crate::live_mode_transition::delivered_ids;
use arrow::datatypes::DataType;
use rivet::config::SourceType;

const KEY_UNUSABLE: Refused<'_> = Refused::by_code("RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1);
const CURSOR_NULLABLE: Refused<'_> = Refused::by_code("RIVET_PLAN_CURSOR_NULLABLE", 5);
const NO_DATABASE: Refused<'_> = Refused::by_code("RIVET_CONFIG_SOURCE_URL_INVALID", 1);

const KEYSET: (&str, &[&str]) = ("chunked", &["chunk_by_key: id", "chunk_size: 4"]);
const AUTO_KEY: (&str, &[&str]) = ("chunked", &["chunk_size: 4"]);
const CURSOR: (&str, &[&str]) = ("incremental", &["cursor_column: ext_id"]);

/// A rig on `table` read through `url` in the mode and with the export lines of `shape`.
fn read_as(e: SqlEngine, table: &str, url: &str, shape: (&str, &[&str])) -> Rig {
    e.staged(e.rig(table), shape.0, shape.1).source_url(url)
}

/// `check` and `run` both refuse by `want`, and nothing is written.
fn refused(rig: &Rig, want: Refused<'_>) {
    assert_refused(&rig.cli(&["check"]), want);
    assert_refused(&rig.run(), want);
    assert!(files_with_extension(&rig.out_dir(), "parquet").is_empty());
}

/// The run delivers exactly `ids`.
fn delivers(e: SqlEngine, rig: &Rig, ids: std::ops::RangeInclusive<i64>) {
    rig.run_ok();
    assert_eq!(delivered_ids(e, &rig.out_dir()), ids.collect::<Vec<_>>());
}

/// The decimal places the parts of `rig` give the column `amount`.
fn amount_scales(rig: &Rig) -> Vec<Option<i8>> {
    let scale = |ty: &DataType| {
        let DataType::Decimal128(_, scale) = ty else {
            return None;
        };
        Some(*scale)
    };
    read_all_parts(&rig.out_dir())
        .iter()
        .map(|batch| {
            let schema = batch.schema();
            let mut fields = schema.fields().iter();
            fields
                .find(|f| f.name().eq_ignore_ascii_case("amount"))
                .and_then(|f| scale(f.data_type()))
        })
        .collect()
}

/// The stand's schema holds a keyed table and the login's own schema one of the same name whose key repeats: the export is judged by the second, which it reads.
fn a_bare_table_name_is_planned_as_the_login_reads_it(kind: SourceType) {
    let e = sql(kind);
    e.alive();
    let (table, _guard) = e.table("bare_name");
    e.insert(&table, 1..=10, 180, Some(10));
    let login = e.second_login(&table);
    let Some(own) = login.table_in_its_own_schema(e.int64(), 1..=7) else {
        return a_url_without_a_database_reads_a_qualified_table(e, &table);
    };
    own.create_again(e.int64(), false);
    own.copy(1..=7);
    own.copy(1..=7);
    refused(&read_as(e, &table, login.url(), KEYSET), KEY_UNUSABLE);
    refused(&read_as(e, &table, login.url(), AUTO_KEY), KEY_UNUSABLE);
    refused(&read_as(e, &table, login.url(), CURSOR), CURSOR_NULLABLE);

    e.exec(&format!(
        "ALTER TABLE {table} ADD amount {}",
        e.decimal(10, 0)
    ));
    own.add_amount(&e.decimal(18, 4), "1.2345");
    let full = read_as(e, &table, login.url(), ("full", &[]));
    full.run_ok();
    let scales = amount_scales(&full);
    assert!(
        !scales.is_empty() && scales.iter().all(|s| *s == Some(4)),
        "{scales:?}"
    );

    e.exec(&format!("ALTER TABLE {table} DROP COLUMN amount"));
    own.create_again(e.int64(), true);
    own.copy(1..=7);
    e.drop_table(&table);
    delivers(e, &read_as(e, &table, login.url(), KEYSET), 1..=7);
    delivers(e, &read_as(e, &table, login.url(), AUTO_KEY), 1..=7);
}

/// A URL that names no database exports `rivet.<table>` in chunks, and refuses the bare name by code.
fn a_url_without_a_database_reads_a_qualified_table(e: SqlEngine, table: &str) {
    let (server, database) = e.url().rsplit_once('/').expect("a database path");
    let qualified = format!("{database}.{table}");
    for shape in [KEYSET, AUTO_KEY] {
        delivers(e, &read_as(e, &qualified, server, shape), 1..=10);
        refused(&read_as(e, table, server, shape), NO_DATABASE);
    }
}

/// `rivet init` writes a config that reads the `public` table it was asked for, though the login finds one of its own schema first; PostgreSQL only, the other engines write no name that a second schema could take.
#[test]
#[ignore = "live: requires docker compose stand"]
fn init_writes_a_config_that_reads_the_table_it_was_asked_for() {
    let e = SqlEngine::Pg;
    e.alive();
    let (table, _guard) = e.table("bare_init");
    e.insert(&table, 1..=10, 180, Some(10));
    let login = e.second_login(&table);
    let _own = login
        .table_in_its_own_schema(e.int64(), 1..=7)
        .expect("PostgreSQL has a schema per login");
    let envs = [("DATABASE_URL", login.url())];
    let public = format!("public.{table}");
    for asked in [["--table", &public], ["--include", &table]] {
        for mode in ["full", "incremental", "chunked"] {
            let dir = tempfile::tempdir().expect("config dir");
            let rivet = |args: &[&str]| rivet_ok_in(dir.path(), args, &envs);
            let init = ["init", "--source-env", "DATABASE_URL", "--mode", mode];
            rivet(&[&init[..], &asked, &["-o", "rivet.yaml"]].concat());
            rivet(&["run", "-c", "rivet.yaml"]);
            let out = dir.path().join("output").join(&table);
            assert_eq!(delivered_ids(e, &out), (1..=10).collect::<Vec<_>>());
        }
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bare_table_name_is_planned_as_the_login_reads_it_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_bare_table_name_is_planned_as_the_login_reads_it(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bare_table_name_is_planned_as_the_login_reads_it_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_bare_table_name_is_planned_as_the_login_reads_it(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bare_table_name_is_planned_as_the_login_reads_it_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_bare_table_name_is_planned_as_the_login_reads_it(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_bare_table_name_is_planned_as_the_login_reads_it_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_bare_table_name_is_planned_as_the_login_reads_it(SourceType::Oracle)
}

// @generated end
