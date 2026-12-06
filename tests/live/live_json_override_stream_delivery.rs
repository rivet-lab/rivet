//! A json override over an integer, boolean, float or numeric column on a stream-only export is the batch table's verdict: refused before any row where the batch refuses the pair, delivered where it reads it.

use crate::common::*;
use crate::live_int_to_float_override::readback_only;

type Typed = (&'static str, &'static str, Option<&'static str>);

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

/// What a stream-only export declared `json` over each `(type, literal, want)` did: delivered `want`, or refused by the batch table's code at `check` and at the run with no row when `want` is `None`.
fn a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream(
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
        let checked_said = String::from_utf8_lossy(&checked.stderr).replace('\n', " ");
        eprintln!(
            "STREAMJSON {eng} | {ty} | check {:?} run {:?} | {got:?} | {said}",
            checked.status.code(),
            ran.status.code()
        );
        let ok = match want {
            Some(want) => {
                checked.status.success()
                    && ran.status.success()
                    && got == [want.to_string()]
                    && serde_json::from_str::<serde_json::Value>(want).is_ok()
            }
            None => {
                checked.status.code() == Some(1)
                    && ran.status.code() == Some(1)
                    && got.is_empty()
                    && said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
                    && checked_said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH")
            }
        };
        if !ok {
            bad.push(format!(
                "{ty}: check {:?} run {:?} delivered {got:?}, want {want:?}: {said}",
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
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream_postgres() {
    a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream(
        "postgres",
        postgres_scenario,
        "v",
        str::to_string,
        &[
            ("INT", "7", None),
            ("BIGINT", "7", None),
            ("BOOLEAN", "true", None),
            ("REAL", "1.5", None),
            ("DOUBLE PRECISION", "1.5", None),
            ("NUMERIC(10,2)", "12.50", Some("12.50")),
        ],
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn an_array_under_a_json_override_is_refused_by_type_on_the_stream_postgres() {
    let (checked, ran, got) = stream_json(
        &postgres_scenario,
        "arr",
        ("INT[]", "'{1,2}'"),
        "v",
        &str::to_string,
    );
    let said = String::from_utf8_lossy(&ran.stderr).replace('\n', " ");
    eprintln!(
        "STREAMJSON postgres | INT[] | check {:?} run {:?} | {got:?} | {said}",
        checked.status.code(),
        ran.status.code()
    );
    assert_eq!(checked.status.code(), Some(1), "{said}");
    assert_eq!(ran.status.code(), Some(1), "{said}");
    assert!(got.is_empty(), "{got:?}");
    assert!(
        said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH"),
        "{said}"
    );
}

#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream(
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
            ("INT", "7", None),
            ("BIGINT", "7", None),
            ("BIT", "1", None),
            ("NUMERIC(10,2)", "12.50", None),
            ("MONEY", "12.5", None),
            ("FLOAT", "1.5", None),
        ],
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    a_json_override_over_json_text_is_the_batch_tables_verdict_on_the_stream(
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
            ("NUMBER(18)", "7", Some("7")),
            ("NUMBER(10,2)", "12.50", Some("12.5")),
            ("BINARY_DOUBLE", "1.5", Some("1.5")),
        ],
    );
}
