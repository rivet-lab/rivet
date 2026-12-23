//! A baseline leg and the change stream of one table deliver one spelling: a server-text column declared `text` is refused on the pending baseline, and what the stream already carried stays as it was.
//!
//! ```text
//! cargo nextest run --test live_suite --run-ignored only -E 'test(/^live_value_refusal_text_remedy_cdc::/)'
//! ```

use crate::check_override_wire_cdc::a_refused_baseline_may_leave_its_schema_and_checkpoint;
use crate::common::need::*;
use crate::common::*;
use crate::live_pg_server_text::PG_TYPED_TEXT;
use std::collections::BTreeSet;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

const SERVER_TEXT: &[(&str, &str, &str)] = &[
    ("date", "DATE", "'2024-03-15'"),
    ("time", "TIME", "'10:11:12.5'"),
    ("timestamp", "TIMESTAMP", "'2024-03-15 10:11:12.5'"),
    ("timestamptz", "TIMESTAMPTZ", "'2024-03-15 10:11:12.5+00'"),
    ("int4_array", "INTEGER[]", "'{1,2}'"),
];

const UUID_TEXT: &str = "550e8400-e29b-41d4-a716-446655440000";

const UUIDS: &[&str] = &[
    "'550e8400-e29b-41d4-a716-446655440000'",
    "'123e4567-e89b-12d3-a456-426614174000'",
];

const NUMERIC_ARRAYS: &[&str] = &["ARRAY[1.5,2.25]", "ARRAY[100.125,0]"];

const TYPED_REFUSED: &[(&str, &str, &str, &str)] = &[
    (
        "bytea",
        "BYTEA",
        "'\\x68656c6c6f'",
        "bytea (read as binary)",
    ),
    ("real", "REAL", "0.1", "float4 (read as float32)"),
    (
        "double",
        "DOUBLE PRECISION",
        "0.1",
        "float8 (read as float64)",
    ),
];

fn declared_text(rig: Rig) -> Rig {
    rig.export_line("columns:").export_line("  v: \"text\"")
}

fn scenario(label: &str, ddl: &str, shape: impl FnOnce(Rig) -> Rig) -> CdcScenario {
    CdcScenario::pg_with(label, &format!("id BIGINT PRIMARY KEY, v {ddl}"), |r, _| {
        shape(r.cdc_line("initial: snapshot"))
    })
}

fn put(scn: &mut CdcScenario, literal: &str) {
    let t = scn.table.clone();
    scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
    scn.settle();
}

fn source_client() -> postgres::Client {
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).unwrap();
    c.batch_execute("SET TimeZone = 'UTC'").unwrap();
    c
}

fn parquet_column_values(rig: &Rig, column: &str) -> BTreeSet<String> {
    dir_parquet_display(&rig.out_dir(), column)
        .into_iter()
        .flatten()
        .collect()
}

fn both_check_spellings_accept(rig: &Rig, name: &str) {
    for args in [
        &["check", "--export", name][..],
        &["check", "--export", name, "--type-report"][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
}

fn both_check_spellings_refuse(rig: &Rig, name: &str) {
    assert_refused(&rig.cli(&["check", "--export", name]), WIRE);
    assert_refused(
        &rig.cli(&["check", "--export", name, "--type-report"]),
        WIRE,
    );
}

/// Every parquet part under `out`, at any depth.
fn parts_under(out: &std::path::Path) -> usize {
    if !out.exists() {
        return 0;
    }
    files_under(out)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .count()
}

/// The run and both `check` spellings refuse `rig`'s export by `WIRE`; returns the run's stderr.
fn refused_alike(rig: &Rig, name: &str) -> String {
    assert_eq!(
        parts_under(&rig.out_dir()),
        0,
        "a refused baseline starts without a part"
    );
    let run = rig.run_args(&["--export", name]);
    assert_refused(&run, WIRE);
    assert_refused(&rig.cli(&["check", "--export", name]), WIRE);
    assert_refused(
        &rig.cli(&["check", "--export", name, "--type-report"]),
        WIRE,
    );
    assert_eq!(
        parts_under(&rig.out_dir()),
        0,
        "a refused baseline delivered a part"
    );
    String::from_utf8_lossy(&run.stderr).into_owned()
}

/// Runs `case` over every item and fails once at the end, naming each item whose assertions failed.
fn every_case<I>(items: &[I], name: impl Fn(&I) -> String, case: impl Fn(&I)) {
    let failed: Vec<String> = items
        .iter()
        .filter_map(|i| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| case(i)))
                .err()
                .map(|p| {
                    let said = p
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    format!("{}: {said}", name(i))
                })
        })
        .collect();
    assert!(
        failed.is_empty(),
        "{} of {} cases failed:\n{}",
        failed.len(),
        items.len(),
        failed.join("\n")
    );
}

/// The `pg_type` name a refusal gives the column `label` stands for.
fn native_type(label: &str) -> &str {
    match label {
        "int4_array" => "_int4",
        other => other,
    }
}

fn remove_declaration(rig: &mut Rig) {
    rig.replace_export_line("columns:", "");
    rig.replace_export_line("  v:", "");
}

fn delivers_every_source_row(scn: &CdcScenario, label: &str) {
    let source: i64 = source_client()
        .query_one(&format!("SELECT count(*) FROM {}", scn.table), &[])
        .unwrap()
        .get(0);
    assert_eq!(
        i64::try_from(parquet_column_values(&scn.rig, "id").len()).unwrap(),
        source,
        "{label}: the remedy delivers every source row"
    );
}

/// A stream-only export declared `text` over a server-text column is refused by the run, both `check` spellings and `doctor`, and its remedy delivers the row.
fn stream_only_declared_text_is_refused_and_remedied(label: &str, ddl: &str, literal: &str) {
    let mut scn = CdcScenario::pg_with(
        &format!("vrt_cdc_only_{label}"),
        &format!("id BIGINT PRIMARY KEY, v {ddl}"),
        |r, _| declared_text(r),
    );
    put(&mut scn, literal);
    let name = scn.rig.export_name().to_string();
    let said = refused_alike(&scn.rig, &name);
    assert!(
        said.contains(&format!(
            "column 'v' is declared text over a `{}` column, which a batch export delivers as the server's own text while the change stream renders the same cell in its own form",
            native_type(label)
        )),
        "{label}: {said}"
    );
    assert!(
        said.contains("no row was delivered. Remove `v` from `columns:`"),
        "{label}: {said}"
    );
    assert_refused(&scn.rig.cli(&["doctor"]), WIRE);
    remove_declaration(&mut scn.rig);
    both_check_spellings_accept(&scn.rig, &name);
    let doctor = scn.rig.cli(&["doctor"]);
    assert!(
        doctor.status.success(),
        "{label}: {}",
        String::from_utf8_lossy(&doctor.stderr)
    );
    scn.rig.run_ok();
    delivers_every_source_row(&scn, label);
}

/// A typed column the stream spells otherwise, declared `text`, is refused on a pending baseline by `check`, `check --type-report`, `doctor` and the run, which delivers no part.
fn typed_columns_the_stream_spells_otherwise_are_refused_on_the_baseline() {
    every_case(
        TYPED_REFUSED,
        |c| c.0.to_string(),
        |(label, ddl, literal, read)| {
            let mut scn = scenario(&format!("vrt_cdc_typ_{label}"), ddl, declared_text);
            put(&mut scn, literal);
            let name = scn.rig.export_name().to_string();
            scn.rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
            let check = scn.rig.cli(&["check", "--export", &name]);
            assert_refused(&check, WIRE);
            let said = String::from_utf8_lossy(&check.stderr).into_owned();
            assert!(
            said.contains(&format!(
                "column `v` is {read} and `columns:` declares it string — Postgres does not convert that pair, and writing it as NULL would lose every value. Remove the override, or CAST the column to the declared type in the export's `query:` (a `mode: cdc` export has no `query:`: remove the override)."
            )),
            "{label}: {said}"
        );
            assert_refused(&scn.rig.cli(&["doctor"]), WIRE);
            refused_alike(&scn.rig, &name);
        },
    );
}

fn source_text_of_every_value(table: &str) -> BTreeSet<String> {
    source_client()
        .query_one(
            &format!("SELECT array_agg(DISTINCT v::text) FROM {table}"),
            &[],
        )
        .unwrap()
        .get::<_, Vec<String>>(0)
        .into_iter()
        .collect()
}

/// `values` declared `text` over `ddl` are delivered as the server's own text, over `rounds` runs that each insert every value; the first run is the baseline leg when `snapshot`.
fn declared_text_is_the_servers_text(
    (label, ddl, values): (&str, &str, &[&str]),
    snapshot: bool,
    rounds: usize,
) {
    let mut scn = CdcScenario::pg_with(
        &format!("vrt_cdc_s_{label}"),
        &format!("id BIGINT PRIMARY KEY, v {ddl}"),
        |r, _| {
            let r = declared_text(r);
            if snapshot {
                r.cdc_line("initial: snapshot")
            } else {
                r
            }
        },
    );
    let t = scn.table.clone();
    for round in 0..rounds {
        for (i, lit) in values.iter().enumerate() {
            scn.sql(&format!(
                "INSERT INTO {t} (id, v) VALUES ({}, {lit})",
                round * values.len() + i + 1
            ));
        }
        scn.rig.run_ok();
    }
    delivers_every_source_row(&scn, label);
    let source = source_text_of_every_value(&t);
    if label == "uuid" {
        assert!(
            source.contains(UUID_TEXT),
            "the server's own text of the uuid is {UUID_TEXT}: {source:?}"
        );
    }
    assert_eq!(
        parquet_column_values(&scn.rig, "v"),
        source,
        "{label}: one spelling per value, the server's own text"
    );
}

/// A stream-only export declares `text` over columns the server renders alike on both legs.
fn stream_only_text_is_the_servers_text() {
    every_case(
        &[
            ("uuid", "UUID", &UUIDS[..1]),
            ("numeric", "NUMERIC(10,2)", &["12.50"][..]),
            ("varchar", "VARCHAR(20)", &["'abc'"][..]),
            ("numeric_array", "NUMERIC(10,2)[]", &NUMERIC_ARRAYS[..1]),
        ],
        |c| c.0.to_string(),
        |c| declared_text_is_the_servers_text(*c, false, 1),
    );
}

/// A baseline leg and the stream deliver one spelling of each value declared `text`.
fn both_legs_deliver_one_spelling() {
    source_client()
        .batch_execute(
            "DO $$ BEGIN CREATE DOMAIN rivet_posint AS int CHECK (VALUE > 0); EXCEPTION WHEN duplicate_object THEN NULL; END $$",
        )
        .unwrap();
    let mut cases: Vec<(&str, &str, &[&str])> = vec![
        ("uuid", "UUID", UUIDS),
        ("numeric_array", "NUMERIC(10,2)[]", NUMERIC_ARRAYS),
    ];
    cases.extend(PG_TYPED_TEXT.iter().copied());
    every_case(
        &cases,
        |c| c.0.to_string(),
        |c| declared_text_is_the_servers_text(*c, true, 2),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_pending_baseline_declared_text_over_a_column_the_stream_spells_otherwise_is_refused_and_its_remedy_delivers_postgres()
 {
    let _postgres_cdc = needs::<PostgresCdc>();
    every_case(
        SERVER_TEXT,
        |c| c.0.to_string(),
        |(label, ddl, literal)| {
            let mut scn = scenario(&format!("vrt_cdc_{label}"), ddl, declared_text);
            put(&mut scn, literal);
            let name = scn.rig.export_name().to_string();
            scn.rig = a_refused_baseline_may_leave_its_schema_and_checkpoint(scn.rig);
            let said = refused_alike(&scn.rig, &name);
            assert!(
            said.contains(&format!(
                "column 'v' is declared text over a `{}` column, which the baseline leg would deliver as the server's own text while the change stream renders the same cell in its own form",
                native_type(label)
            )),
            "{label}: {said}"
        );
            assert!(
                said.contains("no row was delivered. Remove `v` from `columns:`"),
                "{label}: {said}"
            );
            remove_declaration(&mut scn.rig);
            scn.rig.run_ok();
            let source: i64 = source_client()
                .query_one(&format!("SELECT count(*) FROM {}", scn.table), &[])
                .unwrap()
                .get(0);
            assert_eq!(
                i64::try_from(parquet_column_values(&scn.rig, "id").len()).unwrap(),
                source,
                "{label}: the remedy delivers every source row"
            );
        },
    );
    typed_columns_the_stream_spells_otherwise_are_refused_on_the_baseline();
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_done_baseline_and_a_stream_only_export_declared_text_are_refused_as_a_pending_baseline_is_postgres()
 {
    let _postgres_cdc = needs::<PostgresCdc>();
    let mut scn = scenario("vrt_cdc_done", "DATE", |r| r);
    put(&mut scn, "'2024-03-15'");
    scn.rig.run_ok();
    let want: String = source_client()
        .query_one(&format!("SELECT v::text FROM {}", scn.table), &[])
        .unwrap()
        .get(0);
    assert_eq!(parquet_column_values(&scn.rig, "v"), BTreeSet::from([want]));
    let name = scn.rig.export_name().to_string();
    scn.rig.amend_export_lines(&["columns:", "  v: \"text\""]);
    both_check_spellings_refuse(&scn.rig, &name);
    assert_refused(&scn.rig.run_args(&["--export", &name]), WIRE);
    remove_declaration(&mut scn.rig);
    both_check_spellings_accept(&scn.rig, &name);
    scn.rig.run_ok();
    every_case(
        SERVER_TEXT,
        |c| c.0.to_string(),
        |(label, ddl, literal)| {
            stream_only_declared_text_is_refused_and_remedied(label, ddl, literal)
        },
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_declared_text_over_a_column_the_stream_spells_alike_is_delivered_in_one_spelling_on_every_leg_postgres()
 {
    let _postgres_cdc = needs::<PostgresCdc>();
    every_case(
        &[
            ("numeric", "NUMERIC(10,2)", "12.50"),
            ("varchar", "VARCHAR(20)", "'abc'"),
        ],
        |c| c.0.to_string(),
        |(label, ddl, literal)| {
            let mut scn = scenario(&format!("vrt_cdc_n_{label}"), ddl, declared_text);
            put(&mut scn, literal);
            let name = scn.rig.export_name().to_string();
            both_check_spellings_accept(&scn.rig, &name);
            scn.rig.run_ok();
            let want: String = source_client()
                .query_one(&format!("SELECT v::text FROM {}", scn.table), &[])
                .unwrap()
                .get(0);
            assert_eq!(
                parquet_column_values(&scn.rig, "v"),
                BTreeSet::from([want]),
                "{label}: the declared text is the server's text"
            );
        },
    );
    stream_only_text_is_the_servers_text();
    both_legs_deliver_one_spelling();
}
