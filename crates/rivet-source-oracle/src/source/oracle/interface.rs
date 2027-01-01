//! The Oracle answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, ensure_checkpoint_anchor,
    resumes_from, spill_dir_unless_off, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, NoKeyTypes, RecordedKeyTypes, SourceLink,
    UnresolvedCapture,
};
use crate::source::oracle;
use crate::source::oracle::cdc;
use crate::source::oracle::cdc::root::ORACLE_CDC_HINT;
use crate::source::oracle::column_grants;
use crate::source::oracle::init;
use crate::source::oracle::preflight;
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The Oracle engine, as the shared source code asks it.
pub struct OracleEngine;

impl EngineInterface for OracleEngine {
    fn source_type(&self) -> SourceType {
        SourceType::Oracle
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &OracleEngine
    }

    fn init(&self) -> crate::source::init::InitEngine {
        init::answers()
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(oracle::OracleSource::connect_with_tls(url, tls)?))
    }

    fn server_stats(
        &self,
        source: SourceLink<'_>,
    ) -> Result<Box<dyn crate::source::server_stats::ServerStats>> {
        Ok(Box::new(
            crate::source::oracle::server_stats::OracleStats::open(source)?,
        ))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        column_grants::BOUNDARY
    }

    fn resolve_column_grants(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        column_grants::resolve_grants(source, tables, declared)
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        _columns_from_grants: bool,
    ) -> Result<()> {
        let SourceLink { url, tls, .. } = source;
        cdc::open_check::refuse_unmet_prerequisites(url, tls, tables)
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(
            SourceType::Oracle,
            anchor.checkpoint,
            anchor.prior,
            |ckpt| {
                cdc::open_check::pin_checkpoint_at_current(
                    anchor.source.url,
                    anchor.source.tls,
                    ckpt,
                )
            },
        )
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        at.checkpoint.map_or(Ok(()), |ckpt| {
            match resumes_from(SourceType::Oracle, ckpt, at.prior)? {
                Some(pos) => cdc::open_check::refuse_a_lost_position(
                    at.source.url,
                    at.source.tls,
                    &pos,
                    ckpt,
                ),
                None => Ok(()),
            }
        })
    }

    fn logged_alters(
        &self,
        at: &CdcAnchor<'_>,
        table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        crate::source::oracle::cdc::ddl_log::logged_alters(at, table)
    }

    fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> Result<()> {
        Ok(())
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &cdc::cell::CELL_RULES
    }

    fn open_change_stream(
        &self,
        source: SourceLink<'_>,
        cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let url = source.url;
        let opts = &cfg.opts;
        if let Some(p) = cfg.checkpoint.as_deref() {
            Position::load(p)?;
        }
        Ok(Box::new(
            cdc::OracleChangeStream::open(
                url,
                cfg.tls.as_ref(),
                cfg.checkpoint.as_deref(),
                &opts.configured_tables,
                opts.resolved_grants.clone(),
            )
            .map(|s| {
                s.reading_declared_text(&opts.declared_text)
                    .spilling_to(spill_dir_unless_off(
                        cfg.checkpoint.as_deref(),
                        &cfg.config_dir,
                    ))
            })
            .map_err(|e| with_setup_hint(e, ORACLE_CDC_HINT))?,
        ))
    }
    fn refuse_unloadable_checkpoint_keys(
        &self,
        _checkpoint: Option<&str>,
        _config_dir: &Path,
        _collection: &str,
    ) -> Result<()> {
        Ok(())
    }

    fn cdc_baseline_reads(
        &self,
        _source: SourceLink<'_>,
        _export: &str,
        _tables: &[String],
        _capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        Ok(HashMap::new())
    }

    fn cdc_slots(&self) -> Option<&'static dyn CdcSlots> {
        None
    }

    fn cdc_keyed_tables(&self, _config: &Config, _export: &ExportConfig) -> Vec<String> {
        Vec::new()
    }
    fn recorded_cdc_key_types(
        &self,
        _checkpoint: Option<&Path>,
        _keyed: &[String],
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        Ok(Box::new(NoKeyTypes))
    }

    fn collection_incarnation(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _collection: &str,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>> {
        preflight::open(source)
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        cdc::tables::refuse_uncapturable_tables(source, tables)
    }

    fn readable_columns(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>> {
        oracle::OracleSource::asked(source, |src| {
            crate::source::column_grants::readable_through_source(src, tables)
        })
    }

    fn capture_instance_relation(
        &self,
        _source: SourceLink<'_>,
        _capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        None
    }
}

#[cfg(test)]
mod capture_vetting_tests {
    use crate::source::engine_interface::EngineInterface;
    use crate::source::engine_interface::SourceLink;
    use crate::source::oracle::interface::OracleEngine;

    /// No captured table reads no catalog; one captured table connects.
    #[test]
    fn the_catalog_is_read_only_when_a_table_is_captured() {
        let vet = |tables: &[String]| {
            OracleEngine.refuse_uncapturable_cdc_tables(
                SourceLink::alone("oracle://u:p@127.0.0.1:1/XE", None),
                tables,
            )
        };
        vet(&[]).expect("no captured table reads no catalog");
        let err = vet(&["orders".to_string()]).expect_err("a captured table connects");
        assert!(
            format!("{err:#}").to_lowercase().contains("oracle"),
            "{err:#}"
        );
    }
}

#[cfg(test)]
mod load_probe_tests {
    use crate::source::engine_interface::EngineInterface;
    use crate::source::engine_interface::SourceLink;
    use crate::source::oracle::interface::OracleEngine;

    /// A source that cannot be reached refuses the grants read and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            OracleEngine
                .readable_columns(
                    SourceLink::alone("oracle://u:p@127.0.0.1:1/app", None),
                    &["t".to_string()]
                )
                .is_err()
        );
        assert!(
            OracleEngine
                .capture_instance_relation(
                    SourceLink::alone("oracle://u:p@127.0.0.1:1/app", None),
                    "ci"
                )
                .is_none()
        );
    }

    /// Doctor's source check fails on a server that does not answer.
    #[test]
    fn a_dead_server_fails_the_source_check() {
        use crate::source::preflight::EngineDoctor;
        let asked = OracleEngine.check_source_auth("oracle://u:p@127.0.0.1:1/app", None, None);
        assert!(asked.is_err());
    }

    /// Oracle names no column in a denial, so none is taken from the text.
    #[test]
    fn a_denial_names_no_column() {
        let denied = test_anyhow!("oracle: ORA-01031: insufficient privileges on \"T\".\"C\"");
        assert_eq!(OracleEngine.column_denied_by_server(&denied), None);
    }
}
