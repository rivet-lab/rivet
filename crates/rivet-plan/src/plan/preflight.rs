//! The preflight diagnosis of `rivet check` and `rivet plan`: the engine's facts about each export, judged by the shared verdict.

use super::diagnostic::ExportDiagnostic;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source::engine_interface::{EngineInterface, Engines};
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The diagnostic of a single export.
pub fn get_export_diagnostic(
    engines: Engines,
    config: &Config,
    export: &ExportConfig,
) -> Result<ExportDiagnostic> {
    on_probe(engines, config, |_, _, mut probe| {
        diagnose(probe.as_mut(), export)
    })
}

/// The diagnostics of the `exports` `rivet check` describes, their change streams' tables vetted after them.
pub fn diagnose_exports(
    engines: Engines,
    config: &Config,
    exports: &[&ExportConfig],
) -> Result<Vec<ExportDiagnostic>> {
    refuse_hidden_columns(engines, config, exports)?;
    on_probe(engines, config, |engine, source, probe| {
        diagnosed_then_vetted(engine, source, exports, probe)
    })
}

/// Refuse, as the plan of a run does, a batch export that reads a column hidden from the account under `columns_from: grants`.
fn refuse_hidden_columns(
    engines: Engines,
    config: &Config,
    exports: &[&ExportConfig],
) -> Result<()> {
    let source = &config.source;
    let mut batch = exports
        .iter()
        .filter(|e| source.columns_from_grants() && !super::type_probe::is_stream(e))
        .peekable();
    if batch.peek().is_none() {
        return Ok(());
    }
    let mut src = super::build::connect_source(engines.of, source)?;
    batch.try_for_each(|export| {
        super::build::project_table_read(Some(src.as_mut()), engines.of, source, export).map(drop)
    })
}

/// What `read` returns from the open probe of the source `config` names.
fn on_probe<T>(
    engines: Engines,
    config: &Config,
    read: impl FnOnce(&dyn EngineInterface, ProbedSource<'_>, Box<dyn ExportProbe + '_>) -> Result<T>,
) -> Result<T> {
    let url = config.source.resolve_url()?;
    crate::source::warn_if_tls_disabled(&config.source);
    let engine = (engines.of)(config.source.source_type);
    let source = ProbedSource {
        url: url.expose(),
        tls: config.source.tls.as_ref(),
        mongo: config.source.mongo.as_ref(),
        grants: config.source.columns_from_grants(),
    };
    read(engine, source, engine.open_export_probe(source)?)
}

/// The diagnostic of one export: the engine's facts, judged by the shared verdict.
fn diagnose(probe: &mut dyn ExportProbe, export: &ExportConfig) -> Result<ExportDiagnostic> {
    Ok(super::analysis::assemble_diagnostic(
        export,
        probe.facts(export)?,
    ))
}

/// The tables the `mode: cdc` exports of `exports` capture, in order; a batch export names none.
fn cdc_tables_of(exports: &[&ExportConfig]) -> Vec<String> {
    exports
        .iter()
        .filter(|e| super::type_probe::is_stream(e))
        .flat_map(|e| crate::config::cdc_captured_tables(e))
        .collect()
}

/// One diagnostic per export unless one refuses; then `engine`'s refusal of a table their change streams cannot capture, so a refusal of the diagnosis comes first.
fn diagnosed_then_vetted(
    engine: &dyn EngineInterface,
    source: ProbedSource<'_>,
    exports: &[&ExportConfig],
    mut probe: Box<dyn ExportProbe + '_>,
) -> Result<Vec<ExportDiagnostic>> {
    let diagnosed = exports
        .iter()
        .map(|e| diagnose(probe.as_mut(), e))
        .collect::<Result<Vec<_>>>()?;
    drop(probe);
    engine.refuse_uncapturable_cdc_tables(source.url, source.tls, &cdc_tables_of(exports))?;
    Ok(diagnosed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ExportMode, SourceType};
    use crate::source::engine_interface::ReadsNothing;
    use crate::source::preflight::{ProbeFacts, Reading};

    /// A probe that answers a million rows for each export, or refuses every one by code.
    struct ScriptedProbe {
        refuses: bool,
    }

    impl ExportProbe for ScriptedProbe {
        fn facts(&mut self, _export: &ExportConfig) -> Result<ProbeFacts> {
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
    }

    const SOURCE: ProbedSource<'static> = ProbedSource {
        url: "",
        tls: None,
        mongo: None,
        grants: false,
    };

    const READS_NOTHING: Engines = Engines {
        of: |_| &ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres)),
        all: || &[],
    };

    /// A config of one batch export from PostgreSQL.
    fn config_over_postgres() -> Config {
        Config::from_yaml(
            "source: {type: postgres, url: \"postgresql://u@127.0.0.1:1/db\"}\nexports:\n  - {name: orders, table: orders, format: parquet, destination: {type: local, path: ./out}}\n",
        )
        .unwrap()
    }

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

    /// The check for hidden columns opens the source for a batch export under `columns_from: grants`, and for nothing else.
    #[test]
    fn the_hidden_column_check_reads_only_for_a_batch_export_under_grants() {
        let mut config = config_over_postgres();
        let mut reads = |columns_from, export: &ExportConfig| {
            config.source.columns_from = columns_from;
            refuse_hidden_columns(READS_NOTHING, &config, &[export]).is_err()
        };
        let grants = Some(crate::config::ColumnsFrom::Grants);
        assert!(reads(grants, &batch()));
        assert!(!reads(grants, &stream()));
        assert!(!reads(None, &batch()));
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
                SOURCE,
                &[&stream],
                Box::new(ScriptedProbe { refuses }),
            )
            .err()
            .expect("the diagnosis or the vetting refuses")
        };
        crate::error::assert_coded(&run(true), "RIVET_SOURCE_COLUMNS_UNREADABLE", 1);
        assert!(format!("{:#}", run(false)).contains("the test engine reads nothing"));
    }

    /// Both entry points open the probe of the engine the config names, so its refusal reaches the caller.
    #[test]
    fn a_probe_that_does_not_open_refuses_the_diagnosis() {
        let (engines, config) = (READS_NOTHING, config_over_postgres());
        let export = &config.exports[0];
        let refusals = [
            diagnose_exports(engines, &config, &[export]).err(),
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
        let got = diagnosed_then_vetted(&engine, SOURCE, &[&a, &b], probe).unwrap();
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
