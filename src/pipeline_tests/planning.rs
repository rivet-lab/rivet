//! Planning graded over the engines that answer it: unreachable sources, the stream verdict and the missing-relation coder.

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::planning::test_support::{
    baseline_text_guard, dated, declare, declared_text_leg, named_leg, one_export_config,
    stream_leg, warnings_of,
};
use crate::pipeline::planning::{
    PlanFlags, Probe, missing_relation_of, plan_and_admit, plan_run, stream_verdicts,
};
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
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
    use crate::types::RivetType;
    for (native, said) in [
        ("datetime2", "`datetime2`"),
        ("datetimeoffsetn", "`datetimeoffset`"),
        ("datetimen", "`datetime or smalldatetime`"),
        ("datetime", "`datetime`"),
        ("datetime4", "`smalldatetime`"),
    ] {
        for text in [RivetType::Text, RivetType::String] {
            let config = one_export_config("mssql", "").unwrap();
            let mut plan = crate::plan::test_support::test_plan();
            plan.column_overrides = declare(text);
            let err = run(&config, &named_leg(&config, "parent"), &plan, |_| {
                Ok(Box::new(probing(vec![dated(native)])))
            })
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

/// A source that answers the column probe with the mappings it was given.
fn probing(mappings: Vec<crate::types::TypeMapping>) -> ScriptedSource {
    ScriptedSource::over(ScriptedCatalog::default().mapping(mappings)).exports_nothing()
}

fn declared_text_plan(column: &str) -> ResolvedRunPlan {
    let mut plan = crate::plan::test_support::test_plan();
    plan.column_overrides = [(column.to_string(), crate::types::RivetType::String)].into();
    plan
}

fn connect_to(
    native: &str,
    rivet_type: crate::types::RivetType,
) -> impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>> + '_ {
    move |_| {
        let column = crate::types::SourceColumn::simple("d", native, true);
        let mapping = crate::types::TypeMapping::from_source(&column, rivet_type);
        Ok(Box::new(probing(vec![mapping])))
    }
}

/// A CDC baseline leg declaring text over a PostgreSQL date is refused by code with the column, the native type and the remedy.
#[test]
fn a_baseline_leg_declaring_text_over_a_postgres_date_is_refused_with_the_remedy() {
    let config = one_export_config("postgres", "").unwrap();
    let err = baseline_text_guard(
        crate::engines::ENGINES,
        &config,
        &stream_leg(&config),
        &declared_text_plan("d"),
        None,
        connect_to("date", crate::types::RivetType::Date),
    )
    .expect_err("a server-rendered date declared text");
    assert_eq!(
        crate::error::code_of(&err).map(|c| c.id),
        Some(crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
    );
    let text = format!("{err:#}");
    assert!(
        text.contains("export 'parent': column 'd' is declared text over a `date` column"),
        "{text}"
    );
    assert!(
        text.contains("no row was delivered. Remove `d` from `columns:`"),
        "{text}"
    );
}

fn run(
    config: &Config,
    export: &ExportConfig,
    plan: &ResolvedRunPlan,
    connect: impl FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>,
) -> Result<()> {
    baseline_text_guard(crate::engines::ENGINES, config, export, plan, None, connect)
}

/// A source whose catalog describe fails with a connection string in the error.
fn describe_fails() -> ScriptedSource {
    ScriptedSource::over(
        ScriptedCatalog::default()
            .mapping_fails("describe refused at postgres://u:describe_pw@127.0.0.1:1/db"),
    )
    .exports_nothing()
}

/// A one-shot source connector the test hands the guard in place of the real connect.
type ConnectFn = Box<dyn FnOnce(&crate::config::SourceConfig) -> Result<Box<dyn Source>>>;

/// A connector that always fails with a password-bearing URL in its message.
fn unreachable(_: &crate::config::SourceConfig) -> Result<Box<dyn Source>> {
    test_bail!("connect refused at postgres://u:connect_pw@127.0.0.1:1/db")
}

/// A baseline leg whose source cannot be reached is not refused by the text guard and draws one warning naming the export, the step, the masked cause and that the check did not run, without claiming admission.
#[test]
fn an_unreachable_source_leaves_the_text_guard_with_one_masked_warning() {
    crate::test_stub::warn_log::install_warn_capture();
    let pg = one_export_config("postgres", "").unwrap();
    let leg = named_leg(&pg, "warn_connect");
    assert!(run(&pg, &leg, &declared_text_plan("d"), unreachable).is_ok());
    let said = warnings_of("warn_connect");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("the check of its `columns:` text declarations against the source did not run, the connect failed: connect refused at"),
        "{said:?}"
    );
    assert!(!said[0].contains("admitted"), "{said:?}");
    assert!(!said[0].contains("connect_pw"), "{said:?}");
}

/// A catalog describe that fails is not refused by the text guard and draws one warning naming the describe step and masking the cause.
#[test]
fn a_failed_describe_leaves_the_text_guard_with_one_masked_warning() {
    crate::test_stub::warn_log::install_warn_capture();
    let pg = one_export_config("postgres", "").unwrap();
    let leg = named_leg(&pg, "warn_describe");
    let admitted = run(&pg, &leg, &declared_text_plan("d"), |_| {
        Ok(Box::new(describe_fails()))
    });
    assert!(admitted.is_ok());
    let said = warnings_of("warn_describe");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("did not run, the describe failed: describe refused at"),
        "{said:?}"
    );
    assert!(!said[0].contains("describe_pw"), "{said:?}");
}

/// The connection the caller already holds answers the check, so no second connection is opened, and a failure on it warns the same way.
#[test]
fn the_callers_probe_answers_the_check_without_a_second_connection() {
    crate::test_stub::warn_log::install_warn_capture();
    let pg = one_export_config("postgres", "").unwrap();
    let column = crate::types::SourceColumn::simple("d", "date", true);
    let mapping = crate::types::TypeMapping::from_source(&column, crate::types::RivetType::Date);
    let mut probe = probing(vec![mapping]);
    let err = baseline_text_guard(
        crate::engines::ENGINES,
        &pg,
        &named_leg(&pg, "probe_refuses"),
        &declared_text_plan("d"),
        Some(&mut probe),
        |_| panic!("a held probe must not open a second connection"),
    )
    .expect_err("a date declared text, read on the held probe");
    assert!(format!("{err:#}").contains("export 'probe_refuses': column 'd'"));
    let admitted = baseline_text_guard(
        crate::engines::ENGINES,
        &pg,
        &named_leg(&pg, "probe_warns"),
        &declared_text_plan("d"),
        Some(&mut describe_fails()),
        |_| panic!("a held probe must not open a second connection"),
    );
    assert!(admitted.is_ok());
    let said = warnings_of("probe_warns");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("the describe failed"), "{said:?}");
}

/// A scripted source whose describe returns one nullable `date` column named `d`.
fn date_probe() -> ScriptedSource {
    let column = crate::types::SourceColumn::simple("d", "date", true);
    probing(vec![crate::types::TypeMapping::from_source(
        &column,
        crate::types::RivetType::Date,
    )])
}

/// The caller's probe reaches the text guard through the batch plan: a date declared text is refused on it, with no second connection to fall back on.
#[test]
fn the_batch_plan_hands_its_probe_to_the_text_guard() {
    let (config, leg) = declared_text_leg("planned_probe").unwrap();
    let mut src: std::result::Result<Box<dyn Source>, String> = Ok(Box::new(date_probe()));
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
    .expect("a date declared text, read on the probe the plan holds");
    crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
    assert!(
        format!("{err:#}").contains("export 'planned_probe': column 'd'"),
        "{err:#}"
    );
}

/// Where the check has nothing to read or no text to check, or reads and finds nothing, an unreachable source and a clean read stay silent.
#[test]
fn the_inputs_next_to_an_unchecked_leg_stay_silent() {
    crate::test_stub::warn_log::install_warn_capture();
    let pg = one_export_config("postgres", "").unwrap();
    let mysql = one_export_config("mysql", "").unwrap();
    let mut int_only = crate::plan::test_support::test_plan();
    int_only.column_overrides = [("d".to_string(), crate::types::RivetType::Int64)].into();
    let cases: [(&str, &Config, ExportConfig, ResolvedRunPlan); 6] = [
        (
            "silent_no_parent",
            &pg,
            pg.exports[0].clone(),
            declared_text_plan("d"),
        ),
        (
            "silent_no_declaration",
            &pg,
            named_leg(&pg, "silent_no_declaration"),
            crate::plan::test_support::test_plan(),
        ),
        (
            "silent_not_postgres",
            &mysql,
            named_leg(&mysql, "silent_not_postgres"),
            declared_text_plan("d"),
        ),
        (
            "silent_clean_read",
            &pg,
            named_leg(&pg, "silent_clean_read"),
            declared_text_plan("other"),
        ),
        (
            "silent_int_only",
            &pg,
            named_leg(&pg, "silent_int_only"),
            int_only,
        ),
        (
            "silent_text_over_text",
            &pg,
            named_leg(&pg, "silent_text_over_text"),
            declared_text_plan("d"),
        ),
    ];
    for (name, config, export, plan) in cases {
        let connect: ConnectFn = if name == "silent_clean_read" {
            Box::new(|_| Ok(Box::new(probing(Vec::new()))))
        } else if name == "silent_text_over_text" {
            Box::new(|_| {
                let column = crate::types::SourceColumn::simple("d", "text", true);
                let mapping = crate::types::TypeMapping::from_source(
                    &column,
                    crate::types::RivetType::String,
                );
                Ok(Box::new(probing(vec![mapping])))
            })
        } else {
            Box::new(move |_| test_bail!("connect refused for {name}"))
        };
        assert!(run(config, &export, &plan, connect).is_ok(), "{name}");
        let said = crate::test_stub::warn_log::captured_warnings_mentioning(name);
        assert!(said.is_empty(), "{name}: {said:?}");
    }
}

/// The same declaration is admitted where the leg is not a baseline, nothing is declared, the source is not PostgreSQL, the column is not server-rendered text or the source cannot be reached.
#[test]
fn the_inputs_next_to_a_refused_baseline_declaration_are_admitted() {
    let date = || connect_to("date", crate::types::RivetType::Date);
    let pg = one_export_config("postgres", "").unwrap();
    assert!(
        run(&pg, &pg.exports[0], &declared_text_plan("d"), date()).is_ok(),
        "no snapshot parent"
    );
    assert!(
        run(
            &pg,
            &stream_leg(&pg),
            &crate::plan::test_support::test_plan(),
            date(),
        )
        .is_ok(),
        "no declared column"
    );
    assert!(
        run(
            &pg,
            &stream_leg(&pg),
            &declared_text_plan("d"),
            connect_to("int4", crate::types::RivetType::Int32),
        )
        .is_ok(),
        "a column the server does not render as text"
    );
    assert!(
        run(&pg, &stream_leg(&pg), &declared_text_plan("other"), date()).is_ok(),
        "a declaration over another column"
    );
    assert!(
        run(&pg, &stream_leg(&pg), &declared_text_plan("d"), |_| {
            test_bail!("unreachable")
        })
        .is_ok(),
        "an unreachable source"
    );
    let mysql = one_export_config("mysql", "").unwrap();
    assert!(
        run(
            &mysql,
            &stream_leg(&mysql),
            &declared_text_plan("d"),
            date(),
        )
        .is_ok(),
        "a source that is not PostgreSQL"
    );
}

/// Every neighbour of that refusal is admitted: a batch export, text over a text column, a nanosecond declaration, no declaration and an engine whose legs write one spelling.
#[test]
fn a_cdc_baseline_text_refusal_admits_its_neighbours() {
    use crate::types::{ColumnOverrides, RivetType, TimeUnit};
    let text = || declare(RivetType::Text);
    let nanos = RivetType::Timestamp {
        unit: TimeUnit::Nanosecond,
        timezone: None,
    };
    let dt = || vec![dated("datetime2")];
    let admit = |source_type: &str, leg: bool, detected: Vec<crate::types::TypeMapping>, o| {
        let config = one_export_config(source_type, "").unwrap();
        let export = if leg {
            stream_leg(&config)
        } else {
            config.exports[0].clone()
        };
        let mut plan = crate::plan::test_support::test_plan();
        plan.column_overrides = o;
        run(&config, &export, &plan, |_| Ok(Box::new(probing(detected)))).is_ok()
    };
    assert!(admit("mssql", false, dt(), text()), "batch export");
    assert!(admit("mssql", true, dt(), declare(nanos)), "timestamp_ns");
    assert!(
        admit("mssql", true, dt(), ColumnOverrides::new()),
        "no declaration"
    );
    let nvarchar = crate::types::TypeMapping::from_source(
        &crate::types::SourceColumn::simple("v", "nvarchar", true),
        RivetType::String,
    );
    assert!(
        admit("mssql", true, vec![nvarchar], text()),
        "nvarchar text"
    );
    for other in ["mysql", "oracle"] {
        assert!(admit(other, true, dt(), text()), "{other}");
    }
    assert!(
        admit("mssql", true, Vec::new(), text()),
        "no catalog column"
    );
    assert!(!admit("mssql", true, dt(), text()), "the refused pair");
}

/// A source that counts the catalog reads it answers.
fn counting(
    reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    mappings: Vec<crate::types::TypeMapping>,
) -> ScriptedSource {
    ScriptedSource::over(ScriptedCatalog::default().mapping_with(move |_, _| {
        reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(mappings.clone())
    }))
    .exports_nothing()
}

/// The guard reads the catalog only for a baseline leg that declares text on an engine whose legs can differ, refuses on what it read, and admits with no catalog to read.
#[test]
fn the_cdc_baseline_guard_reads_the_catalog_only_where_it_can_refuse() {
    use crate::types::RivetType;
    let mssql = one_export_config("mssql", "").unwrap();
    let mysql = one_export_config("mysql", "").unwrap();
    assert_eq!(mssql.source.source_type, crate::config::SourceType::Mssql);
    let mut leg = mssql.exports[0].clone();
    leg.snapshot_parent = Some("parent".into());
    let mut plan = crate::plan::test_support::test_plan();
    plan.column_overrides = declare(RivetType::Text);
    let run = |config: &Config, export: &ExportConfig, plan: &ResolvedRunPlan| {
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut src = counting(std::sync::Arc::clone(&reads), vec![dated("datetime2")]);
        let out = baseline_text_guard(
            crate::engines::ENGINES,
            config,
            export,
            plan,
            Some(&mut src),
            |_| panic!("a held probe must not open a second connection"),
        );
        (out, reads.load(std::sync::atomic::Ordering::SeqCst))
    };
    let (out, reads) = run(&mssql, &leg, &plan);
    crate::error::assert_coded(&out.unwrap_err(), "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
    assert_eq!(reads, 1);
    let (out, reads) = run(&mssql, &mssql.exports[0], &plan);
    assert!(out.is_ok() && reads == 0, "a batch export reads nothing");
    for other in [&mysql, &one_export_config("oracle", "").unwrap()] {
        let (out, reads) = run(other, &leg, &plan);
        assert!(out.is_ok() && reads == 0, "another source reads nothing");
    }
    let mut bare = plan.clone();
    bare.column_overrides.clear();
    let (out, reads) = run(&mssql, &leg, &bare);
    assert!(out.is_ok() && reads == 0, "no override reads nothing");
    assert!(
        baseline_text_guard(
            crate::engines::ENGINES,
            &mssql,
            &leg,
            &plan,
            None,
            unreachable
        )
        .is_ok(),
        "no catalog admits"
    );
}

/// A SQL Server baseline leg whose catalog cannot be reached, for want of a connection or a describe, is not refused and draws one masked warning saying the check did not run.
#[test]
fn an_unreadable_sql_server_baseline_leg_warns_unchecked() {
    use crate::types::RivetType;
    crate::test_stub::warn_log::install_warn_capture();
    let mssql = one_export_config("mssql", "").unwrap();
    let mut plan = crate::plan::test_support::test_plan();
    plan.column_overrides = declare(RivetType::Text);
    let leg = named_leg(&mssql, "mssql_no_probe");
    assert!(
        baseline_text_guard(
            crate::engines::ENGINES,
            &mssql,
            &leg,
            &plan,
            None,
            unreachable
        )
        .is_ok()
    );
    let said = warnings_of("mssql_no_probe");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("did not run, the connect failed"),
        "{said:?}"
    );
    let leg = named_leg(&mssql, "mssql_describe_fails");
    let mut held = describe_fails();
    assert!(
        baseline_text_guard(
            crate::engines::ENGINES,
            &mssql,
            &leg,
            &plan,
            Some(&mut held),
            |_| panic!("a held probe must not open a second connection")
        )
        .is_ok()
    );
    let said = warnings_of("mssql_describe_fails");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("did not run, the describe failed"),
        "{said:?}"
    );
    assert!(!said[0].contains("describe_pw"), "{said:?}");
}

/// A SQL Server baseline leg with no text declaration opens no connection and warns of nothing; one with it reads the catalog on a connection of its own and refuses a date-time declared text.
#[test]
fn a_sql_server_baseline_leg_connects_only_to_check_a_text_declaration() {
    use crate::types::{RivetType, TimeUnit};
    crate::test_stub::warn_log::install_warn_capture();
    let mssql = one_export_config("mssql", "").unwrap();
    let mut plan = crate::plan::test_support::test_plan();
    plan.column_overrides = declare(RivetType::Timestamp {
        unit: TimeUnit::Nanosecond,
        timezone: None,
    });
    let leg = named_leg(&mssql, "mssql_nanos_only");
    assert!(
        baseline_text_guard(
            crate::engines::ENGINES,
            &mssql,
            &leg,
            &plan,
            None,
            |_| panic!("no text declaration opens no connection")
        )
        .is_ok()
    );
    assert!(warnings_of("mssql_nanos_only").is_empty());
    plan.column_overrides = declare(RivetType::Text);
    let err = baseline_text_guard(
        crate::engines::ENGINES,
        &mssql,
        &named_leg(&mssql, "mssql_reconnects"),
        &plan,
        None,
        |_| Ok(Box::new(probing(vec![dated("datetime2")]))),
    )
    .expect_err("a datetime2 declared text, read on a connection of the guard's own");
    crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
}

/// The verdict of planning an incremental export of `source_type` whose cursor `k` is detected as `detected` and declared `declared`.
fn cursor_verdict(
    source_type: &str,
    detected: crate::types::RivetType,
    column: &str,
    declared: &str,
) -> Result<()> {
    let mut config = one_export_config(source_type, "").unwrap();
    config.exports[0].mode = crate::config::ExportMode::Incremental;
    config.exports[0].cursor_column = Some("k".into());
    config.exports[0].columns = [(column.to_string(), declared.to_string())].into();
    let mapping = crate::types::TypeMapping::from_source(
        &crate::types::SourceColumn::simple("k", "native", true),
        detected,
    );
    let catalog = ScriptedCatalog::default()
        .mapping(vec![mapping])
        .nullable(false);
    let probe = ScriptedSource::over(catalog)
        .exports_nothing()
        .typed(crate::engines::of(config.source.source_type).types());
    let mut src: std::result::Result<Box<dyn Source>, String> = Ok(Box::new(probe));
    plan_and_admit(
        Probe {
            engines: crate::engines::ENGINES,
            src: &mut src,
        },
        None,
        &config,
        &config.exports[0],
        Path::new("."),
        PlanFlags::default(),
        None,
    )
    .map(drop)
}

/// A cursor column declared text over a PostgreSQL date is refused by code with the export, the column, the native type and the remedy.
#[test]
fn a_cursor_declared_text_over_a_postgres_date_is_refused_with_the_remedy() {
    let err = cursor_verdict("postgres", crate::types::RivetType::Date, "k", "string")
        .expect_err("a server-rendered date declared text");
    assert_eq!(
        crate::error::code_of(&err).map(|c| c.id),
        Some(crate::error::codes::PLAN_CURSOR_TYPE_UNSUPPORTED.id)
    );
    let text = format!("{err:#}");
    assert!(
        text.contains("export 'e': cursor_column 'k' is declared text over a `native` column"),
        "{text}"
    );
    assert!(text.contains("Remove `k` from `columns:`"), "{text}");
}

/// The inputs next to the refused declaration are admitted: another engine, a column that is not server-rendered text, a declaration that is not text and a column nothing declares.
#[test]
fn the_inputs_next_to_a_refused_cursor_declaration_are_admitted() {
    use crate::types::RivetType;
    for other in ["mysql", "mssql", "oracle"] {
        cursor_verdict(other, RivetType::Date, "k", "string")
            .unwrap_or_else(|e| panic!("{other}: {e:#}"));
    }
    cursor_verdict("postgres", RivetType::Int64, "k", "string").expect("an integer cursor");
    cursor_verdict("postgres", RivetType::Date, "k", "date")
        .expect("a declaration that is not text");
    cursor_verdict("postgres", RivetType::Date, "other", "string")
        .expect("a column nothing declares");
}
