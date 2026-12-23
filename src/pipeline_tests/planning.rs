//! Planning graded over the engines that answer it: unreachable sources, the stream verdict and the missing-relation coder.

use crate::config::Config;
use crate::pipeline::planning::test_support::{
    dated, declare, declared_text_leg, mssql_baseline_text_refusal, named_leg, one_export_config,
    warnings_of,
};
use crate::pipeline::planning::{
    PlanFlags, Probe, missing_relation_of, plan_and_admit, plan_run, stream_verdicts,
};
use std::path::Path;

/// The coder every `build_plan` caller maps through names a relation the server says is missing, and passes any other error as it is.
#[test]
fn the_plan_coder_names_a_missing_relation_and_keeps_any_other_error() {
    use crate::connect::postgres::wire_recorder::{Answer, answering_server};
    let missing = || {
        let (url, _queries) = answering_server(Answer::Error("42P01"));
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        anyhow::Error::new(client.query("SELECT 1", &[]).unwrap_err())
    };
    let export = crate::config::sample_export("orders");
    let coded = missing_relation_of(&export)(missing());
    assert_eq!(
        crate::error::code_of(&coded).map(|c| c.id),
        Some("RIVET_SOURCE_TABLE_NOT_FOUND")
    );
    let other = missing_relation_of(&export)(test_anyhow!("connection reset by peer"));
    assert_eq!(crate::error::code_of(&other), None);
}

/// A source that cannot connect stops a `columns_from: grants` plan, refuses an export whose `columns:` it could not admit, and lets an export with no override go on.
#[test]
fn an_unreachable_source_refuses_an_unadmitted_override_and_not_a_plain_plan() {
    let dir = Path::new(".");
    let grants = one_export_config("mysql", ", columns_from: grants").unwrap();
    let err = plan_run(
        crate::engines::ENGINES,
        &grants,
        dir,
        None,
        None,
        PlanFlags::default(),
        false,
    )
    .err()
    .expect("a grants plan needs its catalog");
    assert!(format!("{err:#}").contains("127.0.0.1"), "{err:#}");
    let plain = one_export_config("mysql", "").unwrap();
    let planned = plan_run(
        crate::engines::ENGINES,
        &plain,
        dir,
        None,
        None,
        PlanFlags::default(),
        false,
    )
    .unwrap();
    assert_eq!(planned.len(), 1);
    assert_eq!(planned[0].0, "e");
    assert!(planned[0].1.is_ok());
    let mut over = plain.clone();
    over.exports[0].columns = [("id".to_string(), "int64".to_string())].into();
    let mut planned = plan_run(
        crate::engines::ENGINES,
        &over,
        dir,
        None,
        None,
        PlanFlags::default(),
        false,
    )
    .unwrap();
    let err = planned
        .remove(0)
        .1
        .err()
        .expect("an override is not a pass");
    crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
    assert!(format!("{err:#}").contains("127.0.0.1"), "{err:#}");
}

/// The library seam `plan_and_admit` (not the `check`, `doctor` or `run` commands) raises the connect refusal for an unreachable baseline leg with an override, and the guard's warning beside it does not call the leg admitted.
#[test]
fn an_unreachable_postgres_baseline_leg_warns_unchecked_and_plan_and_admit_refuses_the_connect() {
    crate::test_stub::warn_log::install_warn_capture();
    let (config, leg) = declared_text_leg("agree_unreachable").unwrap();
    let mut src = crate::engines::ENGINES
        .create_source(&config.source)
        .map_err(|e| format!("{e:#}"));
    assert!(src.is_err(), "the fixture source must be unreachable");
    let err = plan_and_admit(
        Probe {
            engines: crate::engines::ENGINES,
            src: &mut src,
        },
        None,
        &config,
        &leg,
        Path::new("."),
        PlanFlags::default(),
        None,
    )
    .err()
    .expect("an override on an unreachable source is not a pass");
    crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
    assert!(format!("{err:#}").contains("was not admitted"), "{err:#}");
    let said = warnings_of("agree_unreachable");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("the connect failed"), "{said:?}");
    assert!(said[0].contains("did not run"), "{said:?}");
    assert!(!said[0].contains("admitted"), "{said:?}");
}

/// An unreachable PostgreSQL baseline leg declaring only a non-text override is still refused as not admitted, and draws no text-check warning.
#[test]
fn an_unreachable_postgres_baseline_leg_with_an_int_override_is_refused_without_a_warning() {
    crate::test_stub::warn_log::install_warn_capture();
    let mut config = one_export_config("postgres", "").unwrap();
    config.exports[0].columns = [("id".to_string(), "int64".to_string())].into();
    let leg = named_leg(&config, "agree_int_only");
    let mut src = crate::engines::ENGINES
        .create_source(&config.source)
        .map_err(|e| format!("{e:#}"));
    assert!(src.is_err(), "the fixture source must be unreachable");
    let err = plan_and_admit(
        Probe {
            engines: crate::engines::ENGINES,
            src: &mut src,
        },
        None,
        &config,
        &leg,
        Path::new("."),
        PlanFlags::default(),
        None,
    )
    .err()
    .expect("an override on an unreachable source is not a pass");
    crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
    assert!(format!("{err:#}").contains("was not admitted"), "{err:#}");
    let said = warnings_of("agree_int_only");
    assert!(said.is_empty(), "{said:?}");
}

/// The stream verdict reaches every CDC export whatever baseline legs it has pending, a table of a multi-table export with its baseline done included, and no batch export.
#[test]
fn the_stream_verdict_reaches_every_cdc_export_and_no_batch_export() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let config = Config::from_yaml(&format!(
        "source: {{ type: postgres, url: \"postgres://u:p@127.0.0.1:1/db\" }}\n\
         exports:\n\
         \x20 - name: multi\n    tables: [a, b]\n    mode: cdc\n    format: parquet\n\
         \x20   cdc: {{ initial: snapshot, checkpoint: ./c.ckpt }}\n\
         \x20   columns: {{ v: text }}\n\
         \x20   destination: {{ type: local, path: {out:?} }}\n\
         \x20 - name: single\n    table: t\n    mode: cdc\n    format: parquet\n\
         \x20   cdc: {{ slot: s, checkpoint: ./d.ckpt }}\n\
         \x20   destination: {{ type: local, path: {out:?} }}\n\
         \x20 - name: batch\n    table: t\n    mode: full\n    format: parquet\n\
         \x20   destination: {{ type: local, path: {out:?} }}\n"
    ))
    .unwrap();
    let marker = out.join("a/snapshot/_SUCCESS");
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    std::fs::write(&marker, b"").unwrap();
    let pending: Vec<String> = crate::pipeline::cdc_job::pending_snapshot_legs(
        crate::engines::ENGINES,
        &config,
        &config.exports[0],
    )
    .unwrap()
    .into_iter()
    .map(|l| l.snapshot_label.unwrap())
    .collect();
    assert_eq!(pending, ["b"], "a's baseline is done, b's is pending");
    let seen = std::cell::RefCell::new(Vec::new());
    let verdicts = stream_verdicts(&config, |export, overrides| {
        seen.borrow_mut()
            .push((export.name.clone(), overrides.len()));
        match export.name.as_str() {
            "multi" => Err(crate::error::coded(
                crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                "a.v is refused".to_string(),
            )),
            _ => Ok(()),
        }
    });
    assert_eq!(
        *seen.borrow(),
        [("multi".to_string(), 1), ("single".to_string(), 0)]
    );
    let names: Vec<_> = verdicts
        .iter()
        .map(|(n, v)| (n.as_str(), v.is_ok()))
        .collect();
    assert_eq!(names, [("multi", false), ("single", true)]);
}

/// `check` and `doctor` ask a stream-only CDC export the prerequisites `run` asks; a source that asks none adds no verdict.
#[test]
fn a_stream_only_cdc_export_is_asked_the_runs_prerequisites() {
    let cdc_config = |source_type: &str| {
        let url = if source_type == "mongo" {
            "mongodb://u:p@127.0.0.1:1/db?serverSelectionTimeoutMS=100".to_string()
        } else {
            format!("{source_type}://u:p@127.0.0.1:1/db")
        };
        Config::from_yaml(&format!(
            "source: {{ type: {source_type}, url: \"{url}\" }}\n\
             exports:\n  - name: e\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: {{ checkpoint: ./t.ckpt, capture_instance: dbo_t }}\n\
             \x20   destination: {{ type: local, path: ./out }}\n"
        ))
        .expect("the fixture config loads")
    };
    let plan = |config: &Config, baseline: bool| {
        plan_run(
            crate::engines::ENGINES,
            config,
            Path::new("."),
            None,
            None,
            PlanFlags::default(),
            baseline,
        )
        .expect("the selection resolves")
    };
    for source_type in ["postgres", "mysql", "mssql"] {
        let config = cdc_config(source_type);
        let asked = plan(&config, true);
        assert_eq!(asked.len(), 1, "{source_type}: {}", asked.len());
        assert_eq!(asked[0].0, "e");
        let said = format!(
            "{:#}",
            asked[0]
                .1
                .as_ref()
                .err()
                .expect("the source is unreachable")
        );
        assert!(said.contains("127.0.0.1"), "{source_type}: {said}");
        assert!(
            plan(&config, false).is_empty(),
            "{source_type}: plan reads no CDC export"
        );
    }
    assert!(plan(&cdc_config("mongo"), true).is_empty());
}

/// A SQL Server CDC baseline leg that declares text over a date-time is refused by code naming the column and the type, for every date-time spelling the catalog returns.
#[test]
fn a_cdc_baseline_leg_declaring_text_over_a_sql_server_date_time_is_refused() {
    use crate::config::SourceType::Mssql;
    use crate::types::RivetType;
    for (native, said) in [
        ("datetime2", "`datetime2`"),
        ("datetimeoffsetn", "`datetimeoffset`"),
        ("datetimen", "`datetime or smalldatetime`"),
        ("datetime", "`datetime`"),
        ("datetime4", "`smalldatetime`"),
    ] {
        for text in [RivetType::Text, RivetType::String] {
            let err = mssql_baseline_text_refusal(
                Some("parent"),
                crate::engines::of(Mssql).types(),
                &[dated(native)],
                &declare(text),
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
            let said_all = format!("{err:#}");
            assert!(
                said_all.contains(&format!(
                    "export 'parent': column 'v' is declared text over a {said} column"
                )),
                "{native}: {said_all}"
            );
            let want = match native {
                "datetime2" => Some("declare `v: timestamp` instead"),
                "datetimeoffsetn" => Some("declare `v: timestamp_tz` instead"),
                _ => None,
            };
            assert!(
                said_all.contains("Remove `v` from `columns:`"),
                "{native}: {said_all}"
            );
            assert_eq!(
                said_all.contains("1677-09-21..2262-04-11"),
                want.is_some(),
                "{native}: {said_all}"
            );
            if let Some(want) = want {
                assert!(said_all.contains(want), "{native}: {said_all}");
            }
        }
    }
}
