//! A column declared `text` over a CDC export is delivered in one spelling by the baseline leg and the change stream, and that spelling is the server's own text of the value.
//!
//! ```text
//! cargo nextest run --test live_suite --run-ignored only -E 'test(/^live_cdc_text_override_one_spelling::/)'
//! ```

use crate::check_override_wire_cdc::a_refused_baseline_may_leave_its_schema_and_checkpoint;
use crate::common::*;
use std::collections::BTreeSet;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

const UUID_TEXT: &str = "550e8400-e29b-41d4-a716-446655440000";

const PG_STREAM_REFUSED: &[(&str, &str, &str)] = &[
    ("date", "DATE", "'1999-01-02'"),
    ("time", "TIME", "'10:11:12.5'"),
    ("timestamp", "TIMESTAMP", "'2024-03-15 10:11:12.5'"),
    ("timestamptz", "TIMESTAMPTZ", "'2024-03-15 10:11:12.5+00'"),
];

const PG_STREAM_ADMITTED: &[(&str, &str, &str)] = &[
    ("numeric", "NUMERIC(10,2)", "12.50"),
    ("varchar", "VARCHAR(20)", "'abc'"),
    ("numeric_array", "NUMERIC(10,2)[]", "ARRAY[1.5,2.25]"),
];

/// `check`, `check --type-report` and `doctor` pass over `rig`'s export.
fn admitted_alike(rig: &Rig, name: &str) {
    for args in [
        vec!["check", "--export", name],
        vec!["check", "--export", name, "--type-report"],
        vec!["doctor"],
    ] {
        let out = rig.cli(&args);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

fn declared_text(rig: Rig) -> Rig {
    rig.export_line("columns:").export_line("  v: \"text\"")
}

fn pg_oracle() -> postgres::Client {
    let mut c = postgres::Client::connect(POSTGRES_CDC_URL, postgres::NoTls).unwrap();
    c.batch_execute("SET TimeZone = 'UTC'").unwrap();
    c
}

fn distinct_ids(rig: &Rig) -> usize {
    dir_parquet_display(&rig.out_dir(), "id")
        .into_iter()
        .collect::<BTreeSet<_>>()
        .len()
}

fn source_rows(table: &str) -> usize {
    let n: i64 = pg_oracle()
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .unwrap()
        .get(0);
    n as usize
}

fn delivered(rig: &Rig) -> BTreeSet<String> {
    dir_parquet_display(&rig.out_dir(), "v")
        .into_iter()
        .flatten()
        .collect()
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_stream_only_text_uuid_is_the_servers_own_text_postgres() {
    let mut scn = CdcScenario::pg_with("cts_only_uuid", "id BIGINT PRIMARY KEY, v UUID", |r, _| {
        declared_text(r)
    });
    let t = scn.table.clone();
    scn.sql(&format!(
        "INSERT INTO {t} (id, v) VALUES (1, '{UUID_TEXT}')"
    ));
    scn.rig.run_ok();
    assert_eq!(
        distinct_ids(&scn.rig),
        source_rows(&t),
        "the stream delivers the row"
    );
    let want: String = pg_oracle()
        .query_one(&format!("SELECT v::text FROM {t}"), &[])
        .unwrap()
        .get(0);
    assert_eq!(want, UUID_TEXT);
    assert_eq!(delivered(&scn.rig), BTreeSet::from([want]));
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_stream_only_text_over_a_server_text_column_is_refused_as_the_baseline_refuses_it_postgres() {
    for (label, ddl, literal) in PG_STREAM_REFUSED {
        let mut scn = CdcScenario::pg_with(
            &format!("cts_ref_{label}"),
            &format!("id BIGINT PRIMARY KEY, v {ddl}"),
            |r, _| declared_text(r),
        );
        let t = scn.table.clone();
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
        let name = scn.rig.export_name().to_string();
        let run = scn.rig.run_args(&["--export", &name]);
        assert_refused(&run, WIRE);
        let said = String::from_utf8_lossy(&run.stderr).into_owned();
        assert!(
            said.contains(&format!(
                "column 'v' is declared text over a `{label}` column, which a batch export delivers as the server's own text while the change stream renders the same cell in its own form"
            )),
            "{label}: {said}"
        );
        assert!(
            said.contains("no row was delivered. Remove `v` from `columns:`"),
            "{label}: {said}"
        );
        assert_refused(&scn.rig.cli(&["check", "--export", &name]), WIRE);
        assert_refused(
            &scn.rig.cli(&["check", "--export", &name, "--type-report"]),
            WIRE,
        );
        assert_refused(&scn.rig.cli(&["doctor"]), WIRE);
        assert_eq!(
            files_with_extension(&scn.rig.out_dir(), "parquet").len(),
            0,
            "{label}: a refused stream delivered a part"
        );
        scn.rig.replace_export_line("columns:", "");
        scn.rig.replace_export_line("  v:", "");
        admitted_alike(&scn.rig, &name);
        scn.rig.run_ok();
        assert_eq!(
            distinct_ids(&scn.rig),
            1,
            "{label}: the remedy delivers the row"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_stream_only_text_over_a_column_the_server_does_not_render_is_admitted_as_it_was_postgres() {
    for (label, ddl, literal) in PG_STREAM_ADMITTED {
        let mut scn = CdcScenario::pg_with(
            &format!("cts_adm_{label}"),
            &format!("id BIGINT PRIMARY KEY, v {ddl}"),
            |r, _| declared_text(r),
        );
        let t = scn.table.clone();
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
        scn.rig.run_ok();
        assert_eq!(distinct_ids(&scn.rig), source_rows(&t), "{label}");
        let want: String = pg_oracle()
            .query_one(&format!("SELECT v::text FROM {t}"), &[])
            .unwrap()
            .get(0);
        assert_eq!(delivered(&scn.rig), BTreeSet::from([want]), "{label}");
    }
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_baseline_and_a_stream_deliver_one_spelling_of_a_text_uuid_postgres() {
    let mut scn = CdcScenario::pg_with("cts_both_uuid", "id BIGINT PRIMARY KEY, v UUID", |r, _| {
        declared_text(r.cdc_line("initial: snapshot"))
    });
    let t = scn.table.clone();
    scn.sql(&format!(
        "INSERT INTO {t} (id, v) VALUES (1, '550e8400-e29b-41d4-a716-446655440000')"
    ));
    scn.rig.run_ok();
    scn.sql(&format!(
        "INSERT INTO {t} (id, v) VALUES (2, '123e4567-e89b-12d3-a456-426614174000')"
    ));
    scn.rig.run_ok();
    assert_eq!(
        distinct_ids(&scn.rig),
        source_rows(&t),
        "the baseline and the stream deliver both rows"
    );
    let want: BTreeSet<String> = pg_oracle()
        .query_one(&format!("SELECT array_agg(DISTINCT v::text) FROM {t}"), &[])
        .unwrap()
        .get::<_, Vec<String>>(0)
        .into_iter()
        .collect();
    assert_eq!(
        delivered(&scn.rig),
        want,
        "one spelling per value across both legs"
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_baseline_and_a_stream_deliver_one_spelling_of_a_text_numeric_array_postgres() {
    let mut scn = CdcScenario::pg_with(
        "cts_both_numarr",
        "id BIGINT PRIMARY KEY, v NUMERIC(10,2)[]",
        |r, _| declared_text(r.cdc_line("initial: snapshot")),
    );
    let t = scn.table.clone();
    scn.sql(&format!(
        "INSERT INTO {t} (id, v) VALUES (1, ARRAY[1.5,2.25])"
    ));
    scn.rig.run_ok();
    scn.sql(&format!(
        "INSERT INTO {t} (id, v) VALUES (2, ARRAY[100.125,0])"
    ));
    scn.rig.run_ok();
    assert_eq!(distinct_ids(&scn.rig), source_rows(&t));
    let want: BTreeSet<String> = pg_oracle()
        .query_one(&format!("SELECT array_agg(DISTINCT v::text) FROM {t}"), &[])
        .unwrap()
        .get::<_, Vec<String>>(0)
        .into_iter()
        .collect();
    assert_eq!(
        delivered(&scn.rig),
        want,
        "one spelling per value across both legs"
    );
}

const PG_TYPED_TEXT: &[(&str, &str, &[&str])] = &[
    ("boolean", "BOOLEAN", &["true", "false"]),
    ("smallint", "SMALLINT", &["-32768", "0", "32767"]),
    ("integer", "INTEGER", &["-2147483648", "0", "2147483647"]),
    (
        "bigint",
        "BIGINT",
        &["-9223372036854775808", "0", "9223372036854775807"],
    ),
    ("oid", "OID", &["0", "4294967295"]),
    ("rivet_posint", "rivet_posint", &["1", "2147483647"]),
];

const PG_TYPED_TEXT_REFUSED: &[(&str, &str, &str, &str)] = &[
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

/// Declared `text` over each admitted typed column on a CDC export with a baseline: both legs deliver every value as the server's own text.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_baseline_and_a_stream_deliver_one_spelling_of_a_text_over_a_typed_column_postgres() {
    pg_oracle()
        .batch_execute(
            "DO $$ BEGIN CREATE DOMAIN rivet_posint AS int CHECK (VALUE > 0); EXCEPTION WHEN duplicate_object THEN NULL; END $$",
        )
        .unwrap();
    for (label, ddl, values) in PG_TYPED_TEXT {
        let mut scn = CdcScenario::pg_with(
            &format!("cts_typ_{label}"),
            &format!("id BIGINT PRIMARY KEY, v {ddl}"),
            |r, _| declared_text(r.cdc_line("initial: snapshot")),
        );
        let t = scn.table.clone();
        for round in 0..2 {
            for (i, lit) in values.iter().enumerate() {
                scn.sql(&format!(
                    "INSERT INTO {t} (id, v) VALUES ({}, {lit})",
                    round * values.len() + i + 1
                ));
            }
            scn.rig.run_ok();
        }
        let want: BTreeSet<String> = pg_oracle()
            .query_one(&format!("SELECT array_agg(DISTINCT v::text) FROM {t}"), &[])
            .unwrap()
            .get::<_, Vec<String>>(0)
            .into_iter()
            .collect();
        assert_eq!(
            distinct_ids(&scn.rig),
            source_rows(&t),
            "{label}: the stream delivers every row"
        );
        assert_eq!(
            delivered(&scn.rig),
            want,
            "{label}: one spelling per value across both legs"
        );
    }
}

/// A typed column declared `text` on a batch export delivers the server's own text of every value.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_batch_export_declared_text_over_a_typed_column_is_delivered_as_the_servers_text_postgres() {
    require_alive(LiveService::Postgres);
    for (label, ddl, values) in PG_TYPED_TEXT
        .iter()
        .filter(|(l, _, _)| *l != "rivet_posint")
    {
        let table = unique_name("cts_batch");
        let mut c = pg_connect();
        c.batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v {ddl})"
        ))
        .unwrap();
        let _guard = PgTable::adopt(table.clone());
        for (i, lit) in values.iter().enumerate() {
            c.batch_execute(&format!(
                "INSERT INTO {table} (id, v) VALUES ({}, {lit})",
                i + 1
            ))
            .unwrap();
        }
        let rig = Rig::pg_batch(&table).export_line("columns: {v: text}");
        rig.run_ok();
        let want: BTreeSet<String> = c
            .query_one(
                &format!("SELECT array_agg(DISTINCT v::text) FROM {table}"),
                &[],
            )
            .unwrap()
            .get::<_, Vec<String>>(0)
            .into_iter()
            .collect();
        let got: BTreeSet<String> = dir_parquet_display(&rig.out_dir(), "v")
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(got, want, "{label}: the server's own text");
    }
}

/// Declared `text` over a typed column the stream spells otherwise is refused on the baseline by `check`, `check --type-report`, `doctor` and the run of the export, which delivers no part.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_declared_text_over_a_typed_column_the_stream_spells_otherwise_is_refused_on_the_baseline_postgres()
 {
    for (label, ddl, literal, read) in PG_TYPED_TEXT_REFUSED {
        let mut scn = CdcScenario::pg_with(
            &format!("cts_ref_typ_{label}"),
            &format!("id BIGINT PRIMARY KEY, v {ddl}"),
            |r, _| declared_text(r.cdc_line("initial: snapshot")),
        );
        let t = scn.table.clone();
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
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
        assert_refused(
            &scn.rig.cli(&["check", "--export", &name, "--type-report"]),
            WIRE,
        );
        assert_refused(&scn.rig.cli(&["doctor"]), WIRE);
        assert_refused(&scn.rig.run_args(&["--export", &name]), WIRE);
        let parts = files_under(&scn.rig.out_dir())
            .into_iter()
            .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
            .count();
        assert_eq!(parts, 0, "{label}: a refused baseline delivered a part");
    }
}
