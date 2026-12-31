//! A json override over a column whose delivered text can be JSON stays delivered on a stream-only export, as it was before the override table graded the CDC stream.

use crate::common::need::*;
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

type Typed = (&'static str, &'static str, &'static str);

/// `check` and the run of a stream-only export declared `json` over one inserted value, with the column's delivered text.
fn stream_json(
    make: &impl Fn(&str, &str) -> CdcScenario,
    tag: &str,
    (ty, literal): (&str, &str),
    column: &str,
    qualified: &impl Fn(&str) -> String,
) -> (std::process::Output, std::process::Output, Vec<String>) {
    let mut scn = make(tag, ty);
    scn.rig.run_ok();
    let t = qualified(&scn.table);
    scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
    scn.settle();
    scn.rig
        .amend_export_lines(&["columns:", &format!("  {column}: \"json\"")]);
    let rig = readback_only(scn.rig);
    let checked = rig.cli(&["check"]);
    let ran = rig.run();
    let got = dir_parquet_display(&rig.out_dir(), column)
        .into_iter()
        .flatten()
        .collect();
    (checked, ran, got)
}

/// What a stream-only export declared `json` over each `(type, literal, want)` delivered, against the text it should hold.
fn a_json_override_over_json_text_is_delivered_on_the_stream(
    eng: &str,
    make: impl Fn(&str, &str) -> CdcScenario,
    column: &str,
    qualified: impl Fn(&str) -> String,
    types: &[Typed],
) {
    let mut bad = Vec::new();
    for (i, (ty, literal, want)) in types.iter().enumerate() {
        let (checked, ran, got) =
            stream_json(&make, &format!("s{i}"), (ty, literal), column, &qualified);
        let said = String::from_utf8_lossy(&ran.stderr).replace('\n', " ");
        eprintln!(
            "STREAMJSON {eng} | {ty} | check {:?} run {:?} | {got:?} | {said}",
            checked.status.code(),
            ran.status.code()
        );
        let delivered = checked.status.success()
            && ran.status.success()
            && got == [want.to_string()]
            && serde_json::from_str::<serde_json::Value>(want).is_ok();
        if !delivered {
            bad.push(format!(
                "{ty}: check {:?} run {:?} delivered {got:?}, want [{want:?}]: {said}",
                checked.status.code(),
                ran.status.code(),
            ));
        }
    }
    assert_eq!(bad, Vec::<String>::new(), "{eng}");
}

fn postgres_scenario(tag: &str, ty: &str) -> CdcScenario {
    CdcScenario::pg_with(
        &format!("cdcd_{tag}_pg"),
        &format!("id BIGINT PRIMARY KEY, v {ty}"),
        |r, _| r,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_json_text_is_delivered_on_the_stream_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_json_override_over_json_text_is_delivered_on_the_stream(
        "postgres",
        postgres_scenario,
        "v",
        str::to_string,
        &[
            ("INT", "7", "7"),
            ("BIGINT", "7", "7"),
            ("BOOLEAN", "true", "true"),
            ("REAL", "1.5", "1.5"),
            ("DOUBLE PRECISION", "1.5", "1.5"),
            ("NUMERIC(10,2)", "12.50", "12.50"),
        ],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_array_under_a_json_override_is_refused_at_run_on_the_stream_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    for (ty, literal) in [("INT[]", "'{1,2}'"), ("MONEY[]", "'{}'")] {
        let (checked, ran, got) = stream_json(
            &postgres_scenario,
            "arr",
            (ty, literal),
            "v",
            &str::to_string,
        );
        let said = String::from_utf8_lossy(&ran.stderr).replace('\n', " ");
        eprintln!(
            "STREAMJSON postgres | {ty} | check {:?} run {:?} | {got:?} | {said}",
            checked.status.code(),
            ran.status.code()
        );
        assert_eq!(checked.status.code(), Some(1), "{ty}: {said}");
        assert_eq!(ran.status.code(), Some(1), "{ty}: {said}");
        assert!(got.is_empty(), "{ty}: {got:?}");
        assert!(
            said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
                && said.contains("its text is never JSON"),
            "{ty}: {said}"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_json_text_is_delivered_on_the_stream_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_json_override_over_json_text_is_delivered_on_the_stream(
        "mssql",
        |tag, ty| {
            CdcScenario::mssql_with(
                &format!("cdcd_{tag}_ms"),
                &format!("id BIGINT PRIMARY KEY, v {ty}"),
                |r, t| r.repoint(&format!("dbo.{t}")),
            )
        },
        "v",
        |t| format!("dbo.{t}"),
        &[
            ("INT", "7", "7"),
            ("BIGINT", "7", "7"),
            ("BIT", "1", "true"),
            ("NUMERIC(10,2)", "12.50", "12.50"),
            ("MONEY", "12.5", "12.5000"),
            ("FLOAT", "1.5", "1.5"),
        ],
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_json_text_is_delivered_on_the_stream_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_json_override_over_json_text_is_delivered_on_the_stream(
        "oracle",
        |tag, ty| {
            CdcScenario::oracle_cols_with(
                &format!("cdcd_{tag}_or"),
                &format!("id NUMBER(18) PRIMARY KEY, v {ty}"),
                |r, _| r,
            )
        },
        "V",
        str::to_string,
        &[
            ("NUMBER(18)", "7", "7"),
            ("NUMBER(10,2)", "12.50", "12.5"),
            ("BINARY_DOUBLE", "1.5", "1.5"),
        ],
    );
}
