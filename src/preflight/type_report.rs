//! `rivet check --type-report` — tabular and JSON output.

pub use rivet_load::facade::type_report::{
    ExportTypeReport, TypeReportRow, print_table, report_from_mappings,
};

pub use crate::plan::type_probe::OnUnresolvedCapture;

use crate::access::RunSessions;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::plan::type_probe::{
    CapturedUnit, ReadAs, ReportUnit, SourceReach, capture_load_units, is_stream, on_source,
    probe_mappings, refuse_override_wire_mismatch_on, resolved_units, unit_overrides,
};
use crate::source::engine_interface::SourceLink;
use crate::types::{ColumnOverrides, policy::TypePolicy, target::ExportTarget};

/// Refuses an export whose `columns:` overrides the run's converter refuses on the first row of a unit, on a connection it opens.
pub(crate) fn refuse_override_wire_mismatch(
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    config_dir: &std::path::Path,
    params: Option<&std::collections::BTreeMap<String, String>>,
    sessions: &RunSessions,
) -> Result<()> {
    if column_overrides.is_empty() {
        return Ok(());
    }
    let url = config.source.resolve_url()?;
    let url = url.expose();
    let tls = config.source.tls.as_ref();
    let reach = SourceReach {
        sessions,
        link: SourceLink {
            url,
            tls,
            kept: sessions,
        },
    };
    on_source(reach, config, |src| {
        refuse_override_wire_mismatch_on(src, config, export, column_overrides, config_dir, params)
    })
}

/// Where a report is being collected FROM, and on whose behalf.
pub struct ReportContext<'a> {
    pub target: Option<ExportTarget>,
    pub config_dir: &'a std::path::Path,
    pub params: Option<&'a std::collections::BTreeMap<String, String>>,
    pub on_unresolved: OnUnresolvedCapture,
    pub sessions: &'a RunSessions,
}

/// Collect type mappings for one export from a live connection.
pub fn collect_reports(
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    policy: &TypePolicy,
    ctx: ReportContext<'_>,
) -> Result<Vec<ExportTypeReport>> {
    let ReportContext {
        target,
        config_dir,
        params,
        on_unresolved,
        sessions,
    } = ctx;
    let url = config.source.resolve_url()?;
    let url = url.expose();
    let tls = config.source.tls.as_ref();
    let reach = SourceReach {
        sessions,
        link: SourceLink {
            url,
            tls,
            kept: sessions,
        },
    };
    let units = resolved_units(reach, config, export, config_dir, params, on_unresolved)?;
    on_source(reach, config, |src| {
        reports_through(src, export, units, column_overrides, policy, target)
    })
}

/// The reports of `units` read through `src`; a stream unit whose table the change stream cannot capture is refused before its probe.
fn reports_through(
    src: &mut dyn crate::source::Source,
    export: &ExportConfig,
    units: Vec<ReportUnit>,
    column_overrides: &ColumnOverrides,
    policy: &TypePolicy,
    target: Option<ExportTarget>,
) -> Result<Vec<ExportTypeReport>> {
    let stream = is_stream(export);
    units
        .into_iter()
        .map(|unit| {
            let overrides = unit_overrides(export, unit.table.as_deref(), column_overrides);
            refuse_unstreamable_unit(src, stream, &unit)?;
            let mappings = probe_mappings(src, ReadAs::of(export), &unit.query, &overrides)?;
            Ok(report_from_mappings(
                export,
                unit.table,
                mappings,
                &overrides,
                policy,
                target,
                &[],
            ))
        })
        .collect()
}

/// A CDC unit whose table the source's change stream cannot capture whole is refused as the run refuses it.
fn refuse_unstreamable_unit(
    src: &mut dyn crate::source::Source,
    stream: bool,
    unit: &ReportUnit,
) -> Result<()> {
    match unit.relation.as_deref() {
        Some(relation) if stream => {
            src.refuse_unstreamable(crate::sql::TableName::written(relation))
        }
        _ => Ok(()),
    }
}

/// What a run would record now for the load of `export`, read from the source; nothing without a `load:` block.
pub(crate) fn load_units(
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    config_dir: &std::path::Path,
    params: Option<&std::collections::BTreeMap<String, String>>,
    sessions: &RunSessions,
) -> Result<Vec<CapturedUnit>> {
    if config.load.is_none() {
        return Ok(Vec::new());
    }
    capture_load_units(
        sessions,
        config,
        export,
        column_overrides,
        config_dir,
        params,
    )
}

/// The load planner's verdict on a config over the column reports of its exports, passed in from above.
pub(crate) type AdmitLoad = fn(
    &Config,
    &crate::config::load::LoadSection,
    Vec<ExportTypeReport>,
    &crate::plan::load_settings::RecordedKeys,
) -> Result<()>;

/// Refuses what `rivet load` would refuse once a run recorded `captured`: a partition, cluster or key column the warehouse does not take.
pub(crate) fn refuse_unloadable_shape(
    config: &Config,
    captured: Vec<(&ExportConfig, Vec<CapturedUnit>)>,
    admit_load: AdmitLoad,
) -> Result<()> {
    let Some(load) = &config.load else {
        return Ok(());
    };
    if seeded!("check-leaves-the-load-shape-unasked", true, false) {
        return Ok(());
    }
    let target = ExportTarget::parse(load.target.name());
    let mut keys = crate::plan::load_settings::RecordedKeys::new();
    let mut reports = Vec::new();
    for (export, units) in captured {
        if seeded!("load-key-check-skips-cdc", is_stream(export), false) {
            continue;
        }
        for unit in units {
            if let Some(pk) = unit.primary_key {
                keys.insert((export.name.clone(), unit.table.clone()), pk);
            }
            let declared =
                crate::config::declared_types(export, &config.exports, unit.table.as_deref())?;
            reports.push(report_from_mappings(
                export,
                unit.table,
                unit.mappings,
                &declared,
                &TypePolicy::warn_only(),
                target,
                &unit.finer_than_microsecond,
            ));
        }
    }
    admit_load(config, load, reports, &keys)
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::plan::type_probe::report_units;
    use crate::preflight::type_report;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::engine_interface::SourceLink;

    /// The per-table partition of one table of a stream is held to that table's own columns, in every warehouse, by the code and the words of the load.
    #[test]
    fn check_refuses_the_shape_one_table_of_a_stream_cannot_load_with() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let unit = |table: &str, stamp: RivetType| crate::plan::type_probe::CapturedUnit {
            table: Some(table.into()),
            mappings: vec![
                TypeMapping::from_source(
                    &SourceColumn::simple("id", "bigint", false),
                    RivetType::Int64,
                ),
                TypeMapping::from_source(&SourceColumn::simple("made", "x", false), stamp),
            ],
            primary_key: Some(vec!["id".into()]),
            finer_than_microsecond: Vec::new(),
        };
        let asked = |target: &str, second: RivetType| {
            let config = cfg_from(&format!(
                "source: {{ type: postgres, url: \"postgresql://u@127.0.0.1:1/d\" }}\nexports:\n  - name: s\n    tables: [a, b]\n    mode: cdc\n    format: parquet\n    cdc: {{ checkpoint: ./c.ckpt, initial: snapshot }}\n    destination: {{ type: gcs, bucket: b, prefix: p/ }}\n    load: {{ tables: {{ b: {{ partition: {{ column: made, granularity: day }} }} }} }}\nload: {{ {target} }}\n"
            ));
            let units = vec![unit("a", RivetType::Text), unit("b", second)];
            type_report::refuse_unloadable_shape(
                &config,
                vec![(&config.exports[0], units)],
                crate::targets::admit_load_shape,
            )
        };
        for target in [
            "target: bigquery, project: p, dataset: d",
            "target: snowflake, account: a, user: u, private_key_path: /k.p8, storage_integration: i, database: d, schema: s, warehouse: w",
            "target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P",
        ] {
            asked(target, RivetType::Date).unwrap_or_else(|e| panic!("{target}: {e:#}"));
            let refused = asked(target, RivetType::Text).expect_err(target);
            crate::error::assert_coded(&refused, "RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED", 1);
            let said = format!("{refused:#}");
            assert!(said.contains("cannot partition on `made`"), "{said}");
        }
    }

    /// A column no Arrow type carries is refused on the batch probe and kept as it is on the stream probe.
    #[test]
    fn the_probe_refuses_an_unmapped_column_for_batch_and_not_for_a_stream() {
        use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};
        let unmapped = || {
            ScriptedSource::over(ScriptedCatalog::default().mapping(vec![
                TypeMapping::from_source(
                    &SourceColumn::simple("net", "cidr", true),
                    RivetType::Unsupported {
                        native_type: "cidr".into(),
                        reason: "no arrow type".into(),
                    },
                ),
            ]))
            .exports_nothing()
        };
        let overrides = ColumnOverrides::new();
        let batch = type_report::probe_mappings(
            &mut unmapped(),
            ReadAs::Derived,
            &crate::sql::Statement::in_test("q"),
            &overrides,
        )
        .unwrap();
        assert_eq!(batch[0].refusal.as_deref(), Some("no arrow type"));
        let stream = type_report::probe_mappings(
            &mut unmapped(),
            ReadAs::Stream,
            &crate::sql::Statement::in_test("q"),
            &overrides,
        )
        .unwrap();
        assert_eq!(stream[0].refusal, None);
    }

    /// A CDC unit asks the source whether its change stream captures the table; a batch unit never does.
    #[test]
    fn only_a_stream_unit_is_asked_whether_the_source_captures_its_table() {
        use crate::types::ColumnOverrides;
        let refuses = || {
            ScriptedSource::default()
                .exports_nothing()
                .unstreamable_with(|table| test_bail!("{table} is not capturable"))
        };
        let units = |relation: Option<&str>| {
            vec![type_report::ReportUnit {
                table: None,
                query: crate::sql::Statement::in_test("q"),
                relation: relation.map(str::to_string),
            }]
        };
        let config = cfg_from(OVERRIDE_PROBE_CFG);
        let read = |export: &ExportConfig, relation: Option<&str>| {
            type_report::reports_through(
                &mut refuses(),
                export,
                units(relation),
                &ColumnOverrides::new(),
                &crate::types::policy::TypePolicy::default(),
                None,
            )
            .map(|reports| reports.len())
        };
        let (batch, stream) = (&config.exports[0], &config.exports[1]);
        let err = read(stream, Some("T")).unwrap_err();
        assert!(err.to_string().contains("T is not capturable"), "{err}");
        assert_eq!(read(batch, Some("T")).unwrap(), 1);
        assert_eq!(read(stream, None).unwrap(), 1);
    }

    /// The stream probe sends an integer override over a numeric column to the batch table, which refuses it; a text override passes.
    #[test]
    fn the_stream_probe_refuses_an_integer_override_over_a_numeric_by_the_batch_table() {
        use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};
        let table = || {
            ScriptedSource::over(ScriptedCatalog::default().mapping_with(|_, overrides| {
                if !overrides.is_empty() {
                    crate::rivet_bail!(
                        crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                        "the batch table refuses this pair"
                    );
                }
                Ok(vec![TypeMapping::from_source(
                    &SourceColumn::simple("v", "numeric(10,2)", true),
                    RivetType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                )])
            }))
            .exports_nothing()
        };
        let declared = |t| ColumnOverrides::from([("v".to_string(), t)]);
        let err = type_report::probe_mappings(
            &mut table(),
            ReadAs::Stream,
            &crate::sql::Statement::in_test("q"),
            &declared(RivetType::Int64),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        type_report::probe_mappings(
            &mut table(),
            ReadAs::Stream,
            &crate::sql::Statement::in_test("q"),
            &declared(RivetType::String),
        )
        .expect("a string override is not the batch table's pair");
    }

    use crate::config::{Config, ExportConfig};
    use crate::error::Result;
    use crate::plan::type_probe::{
        CapturedUnit, OnUnresolvedCapture, ReadAs, SourceReach, probe_mappings,
        refuse_override_wire_mismatch_on, resolved_units, unit_overrides,
    };
    use crate::preflight::type_report::{
        ReportContext, collect_reports, load_units, refuse_override_wire_mismatch,
    };
    use crate::types::narrowing::{downgrade_narrowing_overrides, override_narrows};
    use crate::types::policy::TypePolicy;
    use crate::types::{ColumnOverrides, RivetType, TypeFidelity};

    fn mapping(column: &str, native: &str, t: RivetType) -> crate::types::TypeMapping {
        crate::types::TypeMapping {
            column_name: column.into(),
            source_native_type: native.into(),
            rivet_type: t,
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: vec![],
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }
    }

    /// Both directions of the re-probe guard, and the downgrade itself.
    #[test]
    fn narrowing_downgrade_reprobes_only_when_overrides_exist() {
        let source = || {
            vec![
                mapping("price", "numeric(10,2)", dec(10, 2)),
                mapping("id", "int8", RivetType::Int64),
            ]
        };

        let mut untouched = source();
        let probed = std::cell::Cell::new(false);
        downgrade_narrowing_overrides(
            &mut untouched,
            &ColumnOverrides::new(),
            || {
                probed.set(true);
                Ok(source())
            },
            || Ok(Vec::new()),
        )
        .unwrap();
        assert!(
            !probed.get(),
            "no `columns:` overrides ⇒ no second type probe — the round-trip is \
             per REPORT, and a multiplex export has one per captured table"
        );
        assert!(
            untouched.iter().all(|m| m.fidelity == TypeFidelity::Exact),
            "nothing to downgrade without an override"
        );

        let mut overrides = ColumnOverrides::new();
        overrides.insert("price".into(), dec(20, 0));
        overrides.insert("id".into(), RivetType::Int64);
        let mut mapped = vec![
            mapping("price", "numeric(10,2)", dec(20, 0)),
            mapping("id", "int8", RivetType::Int64),
        ];
        let probed = std::cell::Cell::new(false);
        downgrade_narrowing_overrides(
            &mut mapped,
            &overrides,
            || {
                probed.set(true);
                Ok(source())
            },
            || Ok(Vec::new()),
        )
        .unwrap();
        assert!(
            probed.get(),
            "an override present ⇒ the source IS re-probed"
        );
        assert_eq!(
            mapped[0].fidelity,
            TypeFidelity::Lossy,
            "decimal(20,0) over numeric(10,2) drops two fractional digits at run \
             — reporting it `exact` is the check↔run gap #32 closed"
        );
        assert!(
            mapped[0].warnings.iter().any(|w| w.contains("scale")),
            "the downgrade must say WHY: {:?}",
            mapped[0].warnings
        );
        assert_eq!(
            mapped[1].fidelity,
            TypeFidelity::Exact,
            "a non-narrowing override is not downgraded — the rule is narrowing, \
             not overridden-at-all"
        );
    }

    /// A `float8` override reads `lossy` over a source decimal of precision above 15 and stays `exact` over a decimal that fits and over an integer.
    #[test]
    fn a_float8_override_over_a_wide_decimal_is_reported_lossy() {
        let source = vec![
            mapping("cash", "money", dec(19, 4)),
            mapping("cents", "numeric(10,2)", dec(10, 2)),
            mapping("id", "int8", RivetType::Int64),
            mapping("exact15", "numeric(15,0)", dec(15, 0)),
        ];
        let mut overrides = ColumnOverrides::new();
        for c in ["cash", "cents", "id", "exact15"] {
            overrides.insert(c.into(), RivetType::Float64);
        }
        let mut mapped = ["cash", "cents", "id", "exact15"]
            .map(|c| mapping(c, "float8", RivetType::Float64))
            .to_vec();
        downgrade_narrowing_overrides(&mut mapped, &overrides, || Ok(source), || Ok(Vec::new()))
            .unwrap();
        let verdicts: Vec<_> = mapped.iter().map(|m| m.fidelity).collect();
        assert_eq!(
            verdicts,
            vec![
                TypeFidelity::Lossy,
                TypeFidelity::Exact,
                TypeFidelity::Exact,
                TypeFidelity::Exact
            ]
        );
        assert!(
            mapped[0]
                .warnings
                .iter()
                .any(|w| w.contains("RIVET_SOURCE_VALUE_UNREPRESENTABLE")),
            "{:?}",
            mapped[0].warnings
        );
    }

    fn cfg_from(yaml: &str) -> Config {
        Config::from_yaml(yaml).unwrap()
    }

    const OVERRIDE_PROBE_CFG: &str = r#"
source:
  type: postgres
  url: "postgresql://rivet:rivet@127.0.0.1:1/none"
exports:
  - name: batch
    query: "SELECT 1 AS a"
    mode: full
    format: parquet
    columns:
      a: "string"
    destination:
      type: local
      path: /tmp/x
  - name: stream
    tables: [orders]
    mode: cdc
    format: parquet
    columns:
      a: "string"
    cdc:
      checkpoint: ./cdc.ckpt
    destination:
      type: local
      path: /tmp/x
"#;

    fn probe(config: &Config, export: &ExportConfig, overrides: &ColumnOverrides) -> Result<()> {
        refuse_override_wire_mismatch(
            config,
            export,
            overrides,
            std::path::Path::new("."),
            None,
            &crate::engines::sessions(),
        )
    }

    #[test]
    fn only_a_cdc_export_is_typed_by_the_stream_builder() {
        let config = cfg_from(OVERRIDE_PROBE_CFG);
        assert!(!type_report::is_stream(&config.exports[0]));
        assert!(type_report::is_stream(&config.exports[1]));
    }

    /// An incremental export with a load reads the source for its load keys, so an unreachable source refuses it.
    #[test]
    fn the_load_key_check_of_an_incremental_load_reads_the_source() {
        let config = cfg_from(
            "source:\n  type: postgres\n  url: \"postgresql://u:p@127.0.0.1:1/db\"\n  tuning: { max_retries: 0 }\nexports:\n  - name: orders\n    table: orders\n    mode: incremental\n    cursor_column: id\n    format: parquet\n    destination: { type: gcs, bucket: b, prefix: p/ }\nload: { target: bigquery, project: p, dataset: d }\n",
        );
        let got = load_units(
            &config,
            &config.exports[0],
            &ColumnOverrides::new(),
            std::path::Path::new("."),
            None,
            &crate::engines::sessions(),
        );
        assert!(got.is_err(), "an unreachable source admits no load key");
    }

    /// A report whose source cannot be reached is the error of the connect, never an empty report.
    #[test]
    fn a_report_of_an_unreachable_source_is_refused_not_empty() {
        let config = cfg_from(OVERRIDE_PROBE_CFG);
        let sessions = crate::engines::sessions();
        let ctx = || ReportContext {
            target: None,
            config_dir: std::path::Path::new("."),
            params: None,
            on_unresolved: OnUnresolvedCapture::Fail,
            sessions: &sessions,
        };
        let overrides = ColumnOverrides::new();
        let policy = TypePolicy::default();
        let got = collect_reports(&config, &config.exports[0], &overrides, &policy, ctx());
        assert!(got.is_err(), "an unreachable source reports nothing");
    }

    #[test]
    fn the_override_probe_connects_for_every_export_with_overrides_cdc_included() {
        let config = cfg_from(OVERRIDE_PROBE_CFG);
        let with =
            crate::plan::parse_column_overrides_pub(&config.exports[0].columns, "batch").unwrap();
        assert!(!with.is_empty());
        assert!(
            probe(&config, &config.exports[0], &with).is_err(),
            "a batch export with overrides opens the source, which is unreachable here"
        );
        assert!(
            probe(&config, &config.exports[0], &ColumnOverrides::new()).is_ok(),
            "no override, nothing to read"
        );
        assert!(
            probe(&config, &config.exports[1], &with).is_err(),
            "a CDC export with overrides opens the source too, so the stream builder grades its pairs"
        );
    }

    /// The probe on a held connection returns the refusal the source gives and nothing else.
    #[test]
    fn the_override_probe_on_a_held_connection_returns_the_sources_refusal() {
        let source = |refuses: bool| {
            ScriptedSource::over(ScriptedCatalog::default().mapping_with(
                move |_, _| match refuses {
                    true => Err(crate::error::coded(
                        crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                        "pg: column `a` is declared string",
                    )),
                    false => Ok(vec![]),
                },
            ))
            .exports_nothing()
        };
        let config = cfg_from(OVERRIDE_PROBE_CFG);
        let with =
            crate::plan::parse_column_overrides_pub(&config.exports[0].columns, "batch").unwrap();
        let on = |src: &mut ScriptedSource, overrides: &ColumnOverrides| {
            refuse_override_wire_mismatch_on(
                src,
                &config,
                &config.exports[0],
                overrides,
                std::path::Path::new("."),
                None,
            )
        };
        let refused = on(&mut source(true), &with).unwrap_err();
        assert_eq!(
            crate::error::code_of(&refused).map(|c| c.id),
            Some(crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id),
            "{refused:#}"
        );
        assert!(on(&mut source(false), &with).is_ok());
        assert!(on(&mut source(true), &ColumnOverrides::new()).is_ok());
    }

    /// A multiplex `tables:` CDC export must resolve ONE unit per captured table.
    #[test]
    fn every_narrowing_site_keys_on_the_bare_table_name() {
        let overrides: crate::types::ColumnOverrides = [
            ("orders.amount".to_string(), crate::types::RivetType::Int64),
            ("note".to_string(), crate::types::RivetType::Int64),
        ]
        .into_iter()
        .collect();

        let unit = "public.orders";
        let from_capture = crate::types::overrides_for_unit(&overrides, Some(unit));
        let from_resolver = crate::types::overrides_for_unit(&overrides, Some(unit));

        assert_eq!(
            from_capture.len(),
            from_resolver.len(),
            "the capture and the resolver must narrow a schema-qualified unit the same way"
        );
        assert!(
            from_resolver.contains_key("amount"),
            "the qualified override `orders.amount` must reach a `public.orders` unit — \
             dropping it types the warehouse column from the raw catalog while the \
             Parquet already holds the overridden type; got {from_resolver:?}"
        );
        assert!(
            from_resolver.contains_key("note"),
            "a bare key still applies to every table: {from_resolver:?}"
        );
        assert!(
            !crate::types::overrides_for_table(&overrides, unit).contains_key("amount"),
            "guard the guard: passing the QUALIFIED name really does drop the override, \
             so this test is not vacuous"
        );
    }

    /// The SINGLE-table arm of the same rule.
    #[test]
    fn a_qualified_override_reaches_a_single_table_export_the_way_the_run_applies_it() {
        let config = cfg_from(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    table: public.orders
    mode: full
    format: parquet
    columns:
      orders.amount: "decimal(20,4)"
      note: "text"
    destination:
      type: local
      path: /tmp/x
"#,
        );
        let export = &config.exports[0];
        let all = crate::plan::parse_column_overrides_pub(&export.columns, &export.name)
            .expect("the fixture's `columns:` must parse");
        assert!(
            all.contains_key("orders.amount"),
            "fixture is inert: the qualified key must survive parsing, else this              test cannot distinguish narrowing from an empty map — got {all:?}"
        );

        let narrowed = unit_overrides(export, None, &all);

        assert!(
            narrowed.contains_key("amount"),
            "a qualified override on this export's OWN table must apply: `run`              writes the overridden type (plan::build narrows the same way), so a              resolver that drops it types the warehouse column from the raw              catalog and the load disagrees with the Parquet; got {narrowed:?}"
        );
        assert!(
            narrowed.contains_key("note"),
            "a bare key still applies: {narrowed:?}"
        );
        assert!(
            !all.contains_key("amount"),
            "the raw map is keyed `orders.amount`, so a BARE `amount` lookup — the              only lookup the drivers make — misses it: {all:?}"
        );
    }

    #[test]
    fn report_units_yields_one_unit_per_multiplex_table() {
        let config = cfg_from(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: cdc
    tables: [orders, customers, line_items]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: ./cdc.ckpt
    destination:
      type: local
      path: /tmp/x
"#,
        );
        let units = report_units(&config.exports[0], std::path::Path::new("."), None).unwrap();
        assert_eq!(
            units,
            vec![
                (
                    Some("orders".into()),
                    crate::sql::Statement::in_test("SELECT * FROM orders")
                ),
                (
                    Some("customers".into()),
                    crate::sql::Statement::in_test("SELECT * FROM customers")
                ),
                (
                    Some("line_items".into()),
                    crate::sql::Statement::in_test("SELECT * FROM line_items")
                ),
            ],
            "each captured table is its own resolver unit, probed the way the \
             capture probes it"
        );
    }

    /// The other side of the same branch: a single-table export is ONE unit whose `table` is `None`.
    #[test]
    fn report_units_leaves_a_single_table_export_as_one_unnamed_unit() {
        let config = cfg_from(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: orders
    table: public.orders
    mode: full
    format: parquet
    destination:
      type: local
      path: /tmp/x
"#,
        );
        let units = report_units(&config.exports[0], std::path::Path::new("."), None).unwrap();
        assert_eq!(
            units,
            vec![(
                None,
                crate::sql::Statement::in_test("SELECT * FROM public.orders")
            )],
            "a `table:` export resolves its own query, unnamed — the export is the unit"
        );
    }

    fn dec(precision: u8, scale: i8) -> RivetType {
        RivetType::Decimal { precision, scale }
    }

    #[test]
    fn narrows_flags_scale_reduction_as_lossy() {
        let reason =
            override_narrows(&dec(10, 2), &dec(20, 0), false).expect("scale drop is lossy");
        assert!(
            reason.contains("scale"),
            "reason should name scale: {reason}"
        );
        assert!(
            reason.contains("lossy"),
            "reason should say lossy: {reason}"
        );
    }

    #[test]
    fn narrows_none_when_scale_preserved() {
        assert!(override_narrows(&dec(10, 2), &dec(20, 2), false).is_none());
        assert!(override_narrows(&dec(10, 2), &dec(10, 2), false).is_none());
    }

    #[test]
    fn narrows_flags_integer_digit_reduction_at_a_wider_scale_as_lossy() {
        let reason = override_narrows(&dec(10, 2), &dec(10, 5), false)
            .expect("5 integer digits cannot hold 8");
        assert!(reason.contains("integer-digit"), "{reason}");
    }

    #[test]
    fn narrows_none_when_integer_digits_are_kept_at_a_wider_scale() {
        assert!(override_narrows(&dec(5, 2), &dec(6, 3), false).is_none());
    }

    #[test]
    fn a_date_override_over_a_finer_time_column_is_lossy() {
        use crate::types::TimeUnit::Nanosecond;
        let reason = override_narrows(&timestamp(Nanosecond, false), &RivetType::Date, true)
            .expect("date keeps no fraction digits");
        assert!(reason.contains("lossy"), "{reason}");
        assert!(override_narrows(&timestamp(Nanosecond, false), &RivetType::Date, false).is_none());
    }

    #[test]
    fn narrows_none_when_scale_widened() {
        assert!(override_narrows(&dec(10, 2), &dec(12, 4), false).is_none());
    }

    #[test]
    fn narrows_flags_integer_digit_reduction_as_lossy() {
        let reason =
            override_narrows(&dec(20, 0), &dec(10, 0), false).expect("integer-digit drop is lossy");
        assert!(
            reason.contains("integer-digit") && reason.contains("lossy"),
            "reason: {reason}"
        );
    }

    #[test]
    fn narrows_flags_a_decimal_float8_override_past_fifteen_digits_as_lossy() {
        for (p, s) in [(19, 4), (38, 0), (16, 0), (20, 6)] {
            let reason = override_narrows(&dec(p, s), &RivetType::Float64, false)
                .unwrap_or_else(|| panic!("decimal({p},{s}) into float8 is lossy"));
            assert!(
                reason.contains("lossy") && reason.contains("RIVET_SOURCE_VALUE_UNREPRESENTABLE"),
                "reason: {reason}"
            );
        }
        for (p, s) in [(15, 2), (10, 4), (9, 0), (1, 0)] {
            assert!(override_narrows(&dec(p, s), &RivetType::Float64, false).is_none());
        }
        assert!(override_narrows(&RivetType::Int64, &RivetType::Float64, false).is_none());
        assert!(override_narrows(&RivetType::Float64, &RivetType::Float64, false).is_none());
        assert!(override_narrows(&dec(38, 0), &RivetType::String, false).is_none());
    }

    #[test]
    fn narrows_none_for_non_decimal_overrides() {
        assert!(override_narrows(&RivetType::Int32, &RivetType::Int64, false).is_none());
        assert!(override_narrows(&RivetType::Int64, &RivetType::String, false).is_none());
    }

    fn keyed_cfg(mode: &str, load: bool, pk: &str) -> Config {
        let load = if load {
            format!(
                "load: {{ target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P{pk} }}\n"
            )
        } else {
            String::new()
        };
        let cursor = match mode {
            "incremental" => "    cursor_column: VER\n",
            "cdc" => "    cdc: { checkpoint: ./cdc.ckpt }\n",
            _ => "",
        };
        let source = if mode == "cdc" {
            "type: mssql\n  url: \"mssql://u:p@127.0.0.1:1/x\""
        } else {
            "type: oracle\n  url: \"oracle://u:p@127.0.0.1:1/x\""
        };
        cfg_from(&format!(
            "source:\n  {source}\n{load}exports:\n  - name: e\n    table: T\n    mode: {mode}\n{cursor}    format: parquet\n    destination:\n      type: s3\n      bucket: b\n      prefix: p/\n      region: us-east-1\n"
        ))
    }

    fn unit(
        native: &str,
        rivet: crate::types::RivetType,
        pk: Option<&[&str]>,
        finer: &[&str],
    ) -> CapturedUnit {
        let col = |name: &str| {
            crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple(name, native, false),
                rivet.clone(),
            )
        };
        CapturedUnit {
            table: None,
            mappings: vec![col("VER"), col("TS")],
            primary_key: pk.map(|p| p.iter().map(|s| s.to_string()).collect()),
            finer_than_microsecond: finer.iter().map(|s| s.to_string()).collect(),
        }
    }

    const INEXACT: &str = "RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT";

    /// The code `check` refuses the one unit of `config` with.
    fn refused_code(config: &Config, unit: CapturedUnit) -> Option<&'static str> {
        type_report::refuse_unloadable_shape(
            config,
            vec![(&config.exports[0], vec![unit])],
            crate::targets::admit_load_shape,
        )
        .err()
        .map(|e| crate::error::error_code(&e).unwrap_or("uncoded"))
    }

    /// A key finer than a microsecond is refused for an incremental or cdc export that has a load block, and for no other.
    #[test]
    fn key_admission_reads_only_an_incremental_or_cdc_export_with_a_load() {
        let micros = crate::types::RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        for (mode, load, want) in [
            ("incremental", true, Some(INEXACT)),
            ("incremental", false, None),
            ("cdc", true, Some(INEXACT)),
            ("cdc", false, None),
            ("full", true, None),
            ("full", false, None),
        ] {
            let c = keyed_cfg(mode, load, "");
            let key = unit("datetime2", micros.clone(), Some(&["TS"]), &["TS"]);
            assert_eq!(refused_code(&c, key), want, "{mode} load={load}");
        }
    }

    /// A captured unit whose cursor lands as text is refused by code; a numeric landing is not.
    #[test]
    fn a_captured_cursor_that_lands_as_text_is_refused_and_a_number_is_not() {
        let c = keyed_cfg("incremental", true, ", pk: [TS]");
        let text = unit("NUMBER", crate::types::RivetType::String, None, &[]);
        assert_eq!(refused_code(&c, text), Some(INEXACT));
        let number = unit("NUMBER", crate::types::RivetType::Int64, None, &[]);
        assert_eq!(refused_code(&c, number), None);
    }

    /// A key declared finer than a microsecond is refused whether `pk:` names it, leaves it to the recorded key, or the unit has none.
    #[test]
    fn a_captured_key_finer_than_a_microsecond_is_refused_by_the_key_the_load_uses() {
        let micros = crate::types::RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let finer = |pk: Option<&[&str]>| unit("datetime2", micros.clone(), pk, &["TS"]);
        let refused = |load_pk: &str, u: CapturedUnit| {
            let c = keyed_cfg("incremental", true, load_pk);
            refused_code(&c, u)
        };
        assert_eq!(refused(", pk: [TS]", finer(None)), Some(INEXACT));
        assert_eq!(refused("", finer(Some(&["TS"]))), Some(INEXACT));
        assert_eq!(
            refused("", finer(None)),
            None,
            "no key recorded, none to collapse"
        );
        assert_eq!(refused(", pk: none", finer(Some(&["TS"]))), None);
        assert_eq!(refused(", pk: [VER]", finer(Some(&["TS"]))), None);
    }

    const DEAD_MYSQL: &str = "mysql://u:p@127.0.0.1:1/app";
    const DEAD_ORACLE: &str = "oracle://u:p@127.0.0.1:1/app";

    /// A multiplexed `mode: cdc` export of `engine` with an optional `columns_from: grants`.
    fn multiplex_cfg(engine: &str, url: &str, grants: bool) -> Config {
        let policy = if grants {
            "  columns_from: grants\n"
        } else {
            ""
        };
        cfg_from(&format!(
            "source:\n  type: {engine}\n  url: \"{url}\"\n{policy}exports:\n  - name: cdc\n    \
             tables: [orders, customers]\n    mode: cdc\n    format: parquet\n    \
             cdc: {{ checkpoint: ./cdc.ckpt }}\n    destination: {{ type: local, path: /tmp/x }}\n"
        ))
    }

    type UnitRow = (Option<String>, String, Option<String>);

    fn units_of(config: &Config, url: &str) -> Result<Vec<UnitRow>> {
        let reach = SourceReach {
            sessions: &crate::engines::sessions(),
            link: SourceLink::alone(url, None),
        };
        let units = resolved_units(
            reach,
            config,
            &config.exports[0],
            std::path::Path::new("."),
            None,
            OnUnresolvedCapture::Degrade,
        )?;
        Ok(units
            .into_iter()
            .map(|u| (u.table, u.query.to_string(), u.relation))
            .collect())
    }

    /// Each multiplexed table is one unit probed by `SELECT *`, its relation the table itself.
    #[test]
    fn the_resolved_units_of_a_multiplexed_export_are_its_tables() {
        let config = multiplex_cfg("postgres", "postgresql://h/d", false);
        let units = units_of(&config, "postgresql://h/d").unwrap();
        let unit = |t: &str| {
            (
                Some(t.to_string()),
                format!("SELECT * FROM {t}"),
                Some(t.to_string()),
            )
        };
        assert_eq!(units, vec![unit("orders"), unit("customers")]);
    }

    /// Under `columns_from: grants` the unit queries come from the server's grants, so a source that cannot be read stops the report.
    #[test]
    fn a_grants_report_reads_the_grants_from_the_source_and_stops_when_it_cannot() {
        for (engine, url) in [("mysql", DEAD_MYSQL), ("oracle", DEAD_ORACLE)] {
            let config = multiplex_cfg(engine, url, true);
            let err = units_of(&config, url)
                .err()
                .unwrap_or_else(|| panic!("{engine}: units resolved without a source"));
            assert!(!format!("{err:#}").is_empty(), "{engine}");
            let off = units_of(&multiplex_cfg(engine, url, false), url).unwrap();
            assert_eq!(off.len(), 2, "{engine}: no policy, no source read");
        }
    }

    /// Under `columns_from: grants` a batch `query:` names no table, so no grants are read for it; a batch `table:` has its grants read.
    #[test]
    fn a_grants_report_of_a_query_reads_no_grants_and_one_of_a_table_does() {
        let units = |read: &str| {
            let config = cfg_from(&format!(
                "source:\n  type: mysql\n  url: \"{DEAD_MYSQL}\"\n  columns_from: grants\nexports:\n  \
                 - name: x\n    {read}\n    mode: full\n    format: parquet\n    \
                 destination: {{ type: local, path: /tmp/x }}\n"
            ));
            units_of(&config, DEAD_MYSQL)
        };
        let query = units("query: \"SELECT id FROM t\"").unwrap();
        assert_eq!(query, vec![(None, "SELECT id FROM t".to_string(), None)]);
        units("table: t").expect_err("the grants of a table are read from the source");
    }

    /// Each engine reads the grants of a report from its own server.
    #[test]
    fn the_grants_of_a_report_are_read_by_the_engine_that_enforces_them() {
        let tables = vec!["orders".to_string()];
        let read = |t: SourceType, url: &str| {
            crate::engines::of(t).readable_columns(SourceLink::alone(url, None), &tables)
        };
        read(SourceType::Mysql, DEAD_MYSQL).expect_err("mysql reads its server");
        #[cfg(feature = "oracle")]
        read(SourceType::Oracle, DEAD_ORACLE).expect_err("oracle reads its server");
        read(SourceType::Postgres, "postgresql://u:p@127.0.0.1:1/app")
            .expect_err("postgres reads its server");
        read(SourceType::Mssql, "sqlserver://u:p@127.0.0.1:1/app")
            .expect_err("mssql reads its server");
        read(
            SourceType::Mongo,
            "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300",
        )
        .expect_err("mongo reads its server");
    }

    /// A source whose result columns are the given `(name, native type, default type)` and whose describe names the ones typed finer than a microsecond.
    struct Described;

    impl Described {
        fn of(
            columns: &[(&'static str, &'static str, RivetType)],
            finer: &[&str],
        ) -> ScriptedSource {
            Self::with(columns, ScriptedCatalog::default().finer_in_query(finer))
        }

        /// The same source, whose describe is refused.
        fn failing(
            columns: &[(&'static str, &'static str, RivetType)],
            finer: &[&str],
        ) -> ScriptedSource {
            Self::with(
                columns,
                ScriptedCatalog::default()
                    .finer_in_query(finer)
                    .finer_in_query_fails("describe refused"),
            )
        }

        fn with(
            columns: &[(&'static str, &'static str, RivetType)],
            catalog: ScriptedCatalog,
        ) -> ScriptedSource {
            let columns = columns.to_vec();
            ScriptedSource::over(catalog.mapping_with(move |_, overrides| {
                Ok(columns
                    .iter()
                    .map(|(name, native, default)| {
                        crate::types::TypeMapping::from_source(
                            &crate::types::SourceColumn::simple(*name, *native, true),
                            overrides
                                .get(*name)
                                .cloned()
                                .unwrap_or_else(|| default.clone()),
                        )
                    })
                    .collect())
            }))
            .exports_nothing()
        }
    }

    fn timestamp(unit: crate::types::TimeUnit, tz: bool) -> RivetType {
        RivetType::Timestamp {
            unit,
            timezone: tz.then(|| "UTC".into()),
        }
    }

    /// A time override that keeps fewer fraction digits than its result column holds reads `lossy` on the batch and the stream probe, decided per result column of the query: an alias is lossy, a CAST to a coarser type is not.
    #[test]
    fn a_time_override_narrowing_a_result_column_is_lossy_on_batch_and_stream() {
        use crate::types::TimeUnit::{Microsecond, Millisecond, Nanosecond};
        let ns = || timestamp(Nanosecond, false);
        let verdict = |source: &mut ScriptedSource, stream: bool, ov: &[(&str, RivetType)]| {
            let overrides: ColumnOverrides =
                ov.iter().map(|(c, t)| (c.to_string(), t.clone())).collect();
            {
                let read = if stream {
                    ReadAs::Stream
                } else {
                    ReadAs::Derived
                };
                probe_mappings(
                    source,
                    read,
                    &crate::sql::Statement::in_test("q"),
                    &overrides,
                )
            }
            .unwrap()
            .into_iter()
            .map(|m| (m.column_name, m.fidelity, m.warnings))
            .collect::<Vec<_>>()
        };
        for stream in [false, true] {
            let mut aliased = Described::of(&[("x", "datetime2", ns())], &["x"]);
            let got = verdict(
                &mut aliased,
                stream,
                &[("x", timestamp(Microsecond, false))],
            );
            assert_eq!(got[0].1, TypeFidelity::Lossy, "alias, stream={stream}");
            assert_eq!(
                got[0].2.len(),
                1,
                "one warning, stream={stream}: {:?}",
                got[0].2
            );

            let mut cast =
                Described::of(&[("d7", "datetime2", timestamp(Millisecond, false))], &[]);
            let got = verdict(&mut cast, stream, &[("d7", timestamp(Microsecond, false))]);
            assert_eq!(got[0].1, TypeFidelity::Exact, "cast, stream={stream}");
            assert!(got[0].2.is_empty(), "{:?}", got[0].2);

            let mut zoned = Described::of(
                &[("z", "datetimeoffset", timestamp(Nanosecond, true))],
                &["z"],
            );
            let got = verdict(&mut zoned, stream, &[("z", timestamp(Microsecond, true))]);
            assert_eq!(got[0].1, TypeFidelity::Lossy, "tz, stream={stream}");

            let mut kept = Described::of(
                &[
                    ("a", "datetime2", ns()),
                    ("b", "datetime2", ns()),
                    ("c", "datetime2", ns()),
                ],
                &["a", "b"],
            );
            let got = verdict(
                &mut kept,
                stream,
                &[
                    ("a", timestamp(Nanosecond, false)),
                    ("b", RivetType::String),
                    ("c", timestamp(Microsecond, false)),
                ],
            );
            assert_eq!(
                got.iter().map(|g| g.1).collect::<Vec<_>>(),
                vec![TypeFidelity::Exact; 3],
                "a nanosecond override, a text override and a column the source holds at microseconds are not narrowed, stream={stream}"
            );
        }
    }

    /// The reason a narrowing time override carries is pinned, and names a remedy that works on each engine that can hold such a column.
    #[test]
    fn a_narrowing_time_override_names_its_cause_and_a_remedy_that_works() {
        use crate::types::TimeUnit::{Microsecond, Nanosecond};
        let reason = override_narrows(
            &timestamp(Nanosecond, false),
            &timestamp(Microsecond, false),
            true,
        )
        .expect("narrowing");
        assert_eq!(
            reason,
            "the source column holds more than 6 fraction digits of a second and this override keeps 6 \
             — the finer digits are truncated at run; this is lossy, not exact. To keep them, declare \
             `timestamp_ns` / `timestamp_tz_ns`, or `time_ns` for a SQL Server `time(7)`"
        );
        for kept in [
            timestamp(Nanosecond, false),
            RivetType::String,
            RivetType::Int64,
        ] {
            assert_eq!(
                override_narrows(&timestamp(Nanosecond, false), &kept, true),
                None
            );
        }
        assert_eq!(
            override_narrows(
                &timestamp(Nanosecond, false),
                &timestamp(Microsecond, false),
                false
            ),
            None
        );
    }

    /// The describe is read once, and only when an override over a time column keeps fewer than nine digits; a describe that fails grades the column lossy with its cause, never exact in silence.
    #[test]
    fn the_describe_is_read_only_for_a_time_override_and_its_failure_grades_lossy() {
        use crate::types::TimeUnit::{Microsecond, Nanosecond};
        let ns = || timestamp(Nanosecond, false);
        let probe = |source: &mut ScriptedSource, ov: &[(&str, RivetType)]| {
            let overrides: ColumnOverrides =
                ov.iter().map(|(c, t)| (c.to_string(), t.clone())).collect();
            probe_mappings(
                source,
                ReadAs::Derived,
                &crate::sql::Statement::in_test("q"),
                &overrides,
            )
            .unwrap()
        };
        let mut asked = Described::failing(&[("d", "datetime2", ns())], &["d"]);
        for ov in [("d", RivetType::String), ("d", ns())] {
            let got = probe(&mut asked, &[ov]);
            assert!(got[0].warnings.is_empty(), "{:?}", got[0].warnings);
            assert_eq!(got[0].fidelity, TypeFidelity::Exact);
        }
        assert_eq!(
            asked.catalog.finer_in_query_reads, 0,
            "no truncating override, no describe"
        );
        let mut dated = Described::of(&[("t", "date", RivetType::Date)], &[]);
        let got = probe(&mut dated, &[("t", RivetType::Date)]);
        assert!(got[0].warnings.is_empty(), "{:?}", got[0].warnings);
        assert_eq!(
            dated.catalog.finer_in_query_reads, 0,
            "a date over a date column asks nothing"
        );

        let mut two = Described::failing(
            &[("d", "datetime2", ns()), ("e", "datetime2", ns())],
            &["d", "e"],
        );
        let got = probe(
            &mut two,
            &[("d", timestamp(Microsecond, false)), ("e", ns())],
        );
        assert_eq!(
            two.catalog.finer_in_query_reads, 1,
            "one describe for the whole query"
        );
        assert_eq!(got[0].fidelity, TypeFidelity::Lossy);
        assert_eq!(got[0].warnings.len(), 1, "{:?}", got[0].warnings);
        assert!(got[0].warnings[0].contains("describe refused"));
        assert!(
            got[0].warnings[0].contains("To keep every digit, declare `timestamp_ns`"),
            "{:?}",
            got[0].warnings
        );
        assert_eq!(got[1].fidelity, TypeFidelity::Exact);
        assert!(got[1].warnings.is_empty(), "{:?}", got[1].warnings);

        let mut stream = Described::failing(&[("d", "datetime2", ns())], &["d"]);
        let overrides: ColumnOverrides = [("d".to_string(), timestamp(Microsecond, false))]
            .into_iter()
            .collect();
        let got = probe_mappings(
            &mut stream,
            ReadAs::Stream,
            &crate::sql::Statement::in_test("q"),
            &overrides,
        )
        .unwrap();
        assert_eq!(got[0].fidelity, TypeFidelity::Lossy, "stream");
        assert!(
            got[0].warnings[0].contains("To keep every digit, declare `timestamp_ns`"),
            "{:?}",
            got[0].warnings
        );
    }

    /// A column the run does not override keeps its own grade whatever the describe says about it, and a column the override names but the source holds coarser than a microsecond is read from the describe once.
    #[test]
    fn a_column_without_an_override_is_never_graded_by_the_describe() {
        use crate::types::TimeUnit::{Microsecond, Nanosecond};
        let mut source = Described::of(
            &[
                ("kept", "datetime2", timestamp(Microsecond, false)),
                ("cut", "datetime2", timestamp(Nanosecond, false)),
            ],
            &["kept", "cut"],
        );
        let overrides: ColumnOverrides = [("cut".to_string(), timestamp(Microsecond, false))]
            .into_iter()
            .collect();
        let got = probe_mappings(
            &mut source,
            ReadAs::Derived,
            &crate::sql::Statement::in_test("q"),
            &overrides,
        )
        .unwrap();
        assert_eq!(got[0].fidelity, TypeFidelity::Exact, "{:?}", got[0]);
        assert!(got[0].warnings.is_empty(), "{:?}", got[0].warnings);
        assert_eq!(got[1].fidelity, TypeFidelity::Lossy);
        assert_eq!(source.catalog.finer_in_query_reads, 1);
    }
}
