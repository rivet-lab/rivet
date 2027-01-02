//! Planning graded over the engines that answer it: unreachable sources, the stream verdict and the missing-relation coder.

use crate::config::Config;
use crate::error::Result;
use crate::pipeline::planning::test_support::{named_leg, one_export_config};
use crate::pipeline::planning::{
    PlanFlags, Probe, missing_relation_of, plan_and_admit, plan_run, stream_verdicts,
};
use crate::source::Source;
use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};

/// The coder every `build_plan` caller maps through names a relation the server says is missing, and passes any other error as it is.
#[test]
fn the_plan_coder_names_a_missing_relation_and_keeps_any_other_error() {
    use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
    let missing = || {
        let (url, _queries) = answering_server(Answer::Error("42P01"));
        let mut client =
            rivet_source_pg::facade::connect::postgres::connect_client(&url, None).unwrap();
        anyhow::Error::uncoded_of(
            &crate::config::dial::postgres::POSTGRES,
            client.query("SELECT 1", &[]).unwrap_err(),
        )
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
    let grants = one_export_config("mysql", ", columns_from: grants").unwrap();
    let err = plan_run(
        crate::targets::ASSEMBLY,
        &grants,
        "rivet.yaml",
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
        crate::targets::ASSEMBLY,
        &plain,
        "rivet.yaml",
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
        crate::targets::ASSEMBLY,
        &over,
        "rivet.yaml",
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

/// An unreachable PostgreSQL baseline leg with an override is refused as not admitted.
#[test]
fn an_unreachable_postgres_baseline_leg_with_an_override_is_refused_as_not_admitted() {
    let mut config = one_export_config("postgres", "").unwrap();
    config.exports[0].columns = [("id".to_string(), "string".to_string())].into();
    let leg = named_leg(&config, "agree_int_only");
    let mut src = crate::engines::ENGINES.create_source(&config.source);
    assert!(src.is_err(), "the fixture source must be unreachable");
    let err = plan_and_admit(
        Probe {
            engines: crate::engines::ENGINES,
            warehouses: crate::targets::WAREHOUSES,
            src: &mut src,
            cut_chunks: true,
        },
        None,
        &config,
        &leg,
        "rivet.yaml",
        PlanFlags::default(),
        None,
    )
    .err()
    .expect("an override on an unreachable source is not a pass");
    crate::error::assert_coded(&err, "RIVET_SOURCE_CONNECT_FAILED", 2);
    assert!(format!("{err:#}").contains("was not admitted"), "{err:#}");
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
    let pending: Vec<String> = crate::pipeline::cdc_admission::pending_legs(
        crate::pipeline::cdc_admission::Stream::alone(
            crate::targets::ASSEMBLY,
            &config,
            &config.exports[0],
            "rivet.yaml",
        ),
        None,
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

/// `check` and `doctor` ask a stream-only CDC export the prerequisites `run` asks.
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
            crate::targets::ASSEMBLY,
            config,
            "rivet.yaml",
            None,
            None,
            PlanFlags::default(),
            baseline,
        )
        .expect("the selection resolves")
    };
    for source_type in ["postgres", "mysql", "mssql", "mongo"] {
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
}

/// The verdict of planning an incremental export of `source_type` whose columns `k`, the cursor, and `other` are detected as `detected`, and `column` is declared `declared`.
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
    let types = crate::engines::of(config.source.source_type).types();
    let mut natives = types.native_types().into_iter();
    let dated = natives
        .find(|n| n.starts_with("date"))
        .expect("a date type");
    let mapping = |name: &str| {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple(name, &dated, true),
            detected.clone(),
        )
    };
    let catalog = ScriptedCatalog::default()
        .mapping(vec![mapping("k"), mapping("other")])
        .nullable(false);
    admitted(&config, catalog)
}

/// The verdict of admitting the first export of `config` over a source whose catalog is `catalog`.
fn admitted(config: &Config, catalog: ScriptedCatalog) -> Result<()> {
    let probe = ScriptedSource::over(catalog)
        .exports_nothing()
        .typed(crate::engines::of(config.source.source_type).types());
    let mut src: std::result::Result<Box<dyn Source>, anyhow::Error> = Ok(Box::new(probe));
    plan_and_admit(
        Probe {
            engines: crate::engines::ENGINES,
            warehouses: crate::targets::WAREHOUSES,
            src: &mut src,
            cut_chunks: true,
        },
        None,
        config,
        &config.exports[0],
        "rivet.yaml",
        PlanFlags::default(),
        None,
    )
    .map(drop)
}

/// The verdict of admitting a full export of one integer column, shaped by `shape`.
fn full_verdict(shape: impl FnOnce(&mut crate::config::ExportConfig)) -> Result<()> {
    let mut config = one_export_config("postgres", "").unwrap();
    shape(&mut config.exports[0]);
    let mapping = crate::types::TypeMapping::from_source(
        &crate::types::SourceColumn::simple("k", "native", true),
        crate::types::RivetType::Int64,
    );
    admitted(&config, ScriptedCatalog::default().mapping(vec![mapping]))
}

/// A `{partition}` path is refused by code without `partition_by:` and admitted with it.
#[test]
fn a_partition_token_is_admitted_only_with_partition_by() {
    let to = |partition_by: Option<&str>| {
        full_verdict(|e| {
            e.destination.path = Some("./out/{partition}".into());
            e.partition_by = partition_by.map(str::to_string);
        })
    };
    crate::error::assert_coded(
        &to(None).unwrap_err(),
        "RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED",
        1,
    );
    to(Some("k")).expect("a partitioned export expands the token");
}

/// A batch export over a prefix that holds a change stream's manifest is not admitted; one over a batch manifest is.
#[test]
fn a_prefix_of_a_change_stream_is_not_admitted_for_a_batch_export() {
    let over = |mode: &str| {
        let dir = tempfile::tempdir().unwrap();
        let manifest = format!("{{\"mode\": \"{mode}\", \"run_id\": \"r\"}}");
        std::fs::write(dir.path().join("manifest.json"), manifest).unwrap();
        full_verdict(|e| e.destination.path = Some(dir.path().display().to_string()))
    };
    crate::error::assert_coded(
        &over("cdc").unwrap_err(),
        "RIVET_DEST_PREFIX_MODE_MISMATCH",
        5,
    );
    over("batch").expect("a prefix of batch runs");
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
        text.contains("export 'e': cursor_column 'k' is declared text over a `date` column"),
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
