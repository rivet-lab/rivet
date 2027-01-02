//! The preflight diagnosis of `rivet check` and `rivet plan`: the engine's facts about each export, judged by the shared verdict.

use crate::config::{Config, ExportConfig, SourceConfig};
use crate::error::Result;
use crate::plan::analysis;
use crate::plan::build::question_limits;
use crate::plan::diagnostic::ExportDiagnostic;
use crate::plan::type_probe;
use crate::source::engine_interface::{
    EngineInterface, Engines, KeptConnections, NothingKept, SourceLink,
};
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The diagnostic of a single export.
pub fn get_export_diagnostic(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
) -> Result<ExportDiagnostic> {
    on_probe(engines, config, &NothingKept, |_, _, mut probe| {
        diagnose(probe.as_mut(), &config.source, export)
    })
}

/// The diagnostics of the `exports` `rivet check` describes over the connections `kept`, their change streams' tables vetted after them.
pub fn diagnose_exports(
    engines: Engines,
    config: &Config,
    exports: &[&ExportConfig],
    kept: &dyn KeptConnections,
) -> Result<Vec<ExportDiagnostic>> {
    on_probe(engines, config, kept, |engine, source, probe| {
        diagnosed_then_vetted(engine, (source, &config.source), exports, probe)
    })
}

/// What `read` returns from the open probe of the source `config` names.
fn on_probe<T>(
    engines: Engines,
    config: &Config,
    kept: &dyn KeptConnections,
    read: impl FnOnce(&dyn EngineInterface, ProbedSource<'_>, Box<dyn ExportProbe + '_>) -> Result<T>,
) -> Result<T> {
    let url = config.source.resolve_url()?;
    crate::source::warn_if_tls_disabled(&config.source);
    let engine = (engines.of)(config.source.source_type);
    let source = ProbedSource {
        link: SourceLink {
            url: url.expose(),
            tls: config.source.tls.as_ref(),
            kept,
        },
        mongo: config.source.mongo.as_ref(),
        grants: config.source.columns_from_grants(),
    };
    read(engine, source, engine.open_export_probe(source)?)
}

/// The diagnostic of one export: the engine's facts, judged by the shared verdict.
fn diagnose(
    probe: &mut dyn ExportProbe,
    config: &SourceConfig,
    export: &ExportConfig,
) -> Result<ExportDiagnostic> {
    let limits = question_limits(config, export);
    Ok(analysis::assemble_diagnostic(
        export,
        probe.facts(export, limits)?,
    ))
}

/// The tables the `mode: cdc` exports of `exports` capture, in order; a batch export names none.
fn cdc_tables_of(exports: &[&ExportConfig]) -> Vec<String> {
    exports
        .iter()
        .filter(|e| type_probe::is_stream(e))
        .flat_map(|e| crate::config::cdc_captured_tables(e))
        .collect()
}

/// One diagnostic per export unless one refuses; then `engine`'s refusal of a table their change streams cannot capture, so a refusal of the diagnosis comes first.
fn diagnosed_then_vetted(
    engine: &dyn EngineInterface,
    (source, config): (ProbedSource<'_>, &SourceConfig),
    exports: &[&ExportConfig],
    mut probe: Box<dyn ExportProbe + '_>,
) -> Result<Vec<ExportDiagnostic>> {
    let diagnosed = exports
        .iter()
        .map(|e| diagnose(probe.as_mut(), config, e))
        .collect::<Result<Vec<_>>>()?;
    if let Some(src) = probe.into_source() {
        source.link.kept.give(src);
    }
    engine.refuse_uncapturable_cdc_tables(source.link, &cdc_tables_of(exports))?;
    Ok(diagnosed)
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig, ExportMode, SourceConfig, SourceType};
    use crate::error::Result;
    use crate::plan::preflight::{
        cdc_tables_of, diagnose_exports, diagnosed_then_vetted, get_export_diagnostic,
    };
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::source::engine_interface::KeptConnections;
    use crate::source::engine_interface::NothingKept;
    use crate::source::engine_interface::SourceLink;
    use crate::source::engine_interface::{Engines, KeepsOne, ReadsNothing};
    use crate::source::preflight::{ExportProbe, ProbeFacts, ProbedSource, Reading};
    use crate::tuning::StatementLimits;

    /// A probe that answers a million rows for each export, or refuses every one by code.
    struct ScriptedProbe {
        refuses: bool,
    }

    /// A PostgreSQL source that limits a statement to seven seconds.
    fn limited() -> SourceConfig {
        serde_yaml_ng::from_str("{type: postgres, url: x, tuning: {statement_timeout_s: 7}}")
            .unwrap()
    }

    impl ExportProbe for ScriptedProbe {
        fn facts(&mut self, _export: &ExportConfig, limits: StatementLimits) -> Result<ProbeFacts> {
            assert_eq!(limits.question_timeout_s, 7, "the export's own limit");
            if self.refuses {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_COLUMNS_UNREADABLE,
                    "nothing readable"
                );
            }
            Ok(ProbeFacts {
                reading: Reading::ByMode,
                auto_pk: None,
                row_estimate: Some(1_000_000),
                avg_row_bytes: None,
                range_min: None,
                range_max: None,
                scan_type: None,
                plan_uses_index: false,
                catalog_index: None,
                db_max_connections: None,
            })
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            Some(Box::new(ScriptedSource::default().context("probe")))
        }
    }

    const SOURCE: ProbedSource<'static> = ProbedSource {
        link: SourceLink {
            url: "",
            tls: None,
            kept: &NothingKept,
        },
        mongo: None,
        grants: false,
    };

    fn batch() -> ExportConfig {
        ExportConfig {
            table: Some("orders".to_string()),
            ..crate::config::sample_export("orders")
        }
    }

    fn stream() -> ExportConfig {
        ExportConfig {
            mode: ExportMode::Cdc,
            ..batch()
        }
    }

    /// The tables the CDC vetting reads are those of the `mode: cdc` exports only, and a batch export names none.
    #[test]
    fn the_cdc_table_vetting_names_the_tables_of_the_stream_exports_only() {
        let (batch, stream) = (batch(), stream());
        assert!(cdc_tables_of(&[]).is_empty());
        assert!(cdc_tables_of(&[&batch]).is_empty());
        assert_eq!(cdc_tables_of(&[&batch, &stream]), ["orders"]);
    }

    /// `check` vets the exports it diagnosed once no diagnosis refused, and a refusal of the diagnosis comes first.
    #[test]
    fn check_vets_the_cdc_tables_after_the_diagnosis_and_not_before_it() {
        let engine = ReadsNothing(crate::types::UnreadTypes(SourceType::Oracle));
        let stream = stream();
        let run = |refuses| {
            diagnosed_then_vetted(
                &engine,
                (SOURCE, &limited()),
                &[&stream],
                Box::new(ScriptedProbe { refuses }),
            )
            .err()
            .expect("the diagnosis or the vetting refuses")
        };
        crate::error::assert_coded(&run(true), "RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
        assert!(format!("{:#}", run(false)).contains("the test engine reads nothing"));
    }

    /// The connection of the probe is handed on once every export is diagnosed.
    #[test]
    fn the_connection_of_the_diagnosis_is_handed_on() {
        let engine = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));
        let kept = KeepsOne::default();
        let mut source = SOURCE;
        source.link.kept = &kept;
        let probe = Box::new(ScriptedProbe { refuses: false });
        diagnosed_then_vetted(&engine, (source, &limited()), &[&batch()], probe).unwrap();
        let told = kept.take().and_then(|mut src| src.server_context());
        assert_eq!(told.as_deref(), Some("probe"));
    }

    /// Both entry points open the probe of the engine the config names, so its refusal reaches the caller.
    #[test]
    fn a_probe_that_does_not_open_refuses_the_diagnosis() {
        let engines = Engines {
            of: |_| &ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres)),
            all: || &[],
        };
        let config = Config::from_yaml(
            "source: {type: postgres, url: \"postgresql://u@127.0.0.1:1/db\"}\nexports:\n  - {name: orders, table: orders, format: parquet, destination: {type: local, path: ./out}}\n",
        )
        .unwrap();
        let export = &config.exports[0];
        let refusals = [
            diagnose_exports(engines, &config, &[export], &NothingKept).err(),
            get_export_diagnostic(engines, &config, export).err(),
        ];
        for refusal in refusals {
            let said = format!("{:#}", refusal.expect("the probe refuses to open"));
            assert!(said.contains("the test engine reads nothing"), "{said}");
        }
    }

    /// Every export gets the diagnostic of its own facts, in order.
    #[test]
    fn each_export_is_diagnosed_from_the_facts_of_the_probe() {
        let engine = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));
        let (a, mut b) = (batch(), batch());
        b.name = "second".to_string();
        let probe = Box::new(ScriptedProbe { refuses: false });
        let got = diagnosed_then_vetted(&engine, (SOURCE, &limited()), &[&a, &b], probe).unwrap();
        let named: Vec<_> = got
            .iter()
            .map(|d| (d.export_name.as_str(), d.row_estimate))
            .collect();
        assert_eq!(
            named,
            [("orders", Some(1_000_000)), ("second", Some(1_000_000))]
        );
    }
}
