//! The Oracle answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::{
    CdcConfig, CdcEngineOpts, ChangeStream, DrainMode, ORACLE_CDC_HINT, PeekBound, Position,
    ensure_checkpoint_anchor, opts_of_another_engine, with_setup_hint,
};
use crate::source::engine_interface::{CdcAnchor, ColumnGrants, EngineInterface};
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

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(super::OracleSource::connect_with_tls(url, tls)?))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        super::column_grants::BOUNDARY
    }

    fn resolve_column_grants(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        super::column_grants::resolve_grants(url, tls, tables, declared)
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        _columns_from_grants: bool,
    ) -> Result<()> {
        super::cdc::refuse_unmet_prerequisites(url, tls, tables)
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(
            SourceType::Oracle,
            anchor.checkpoint,
            anchor.prior,
            |ckpt| super::cdc::pin_checkpoint_at_current(anchor.url, anchor.tls, ckpt),
        )
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        match &cfg.engine {
            CdcEngineOpts::Oracle {
                configured_tables,
                resolved_grants,
            } => {
                if let Some(p) = cfg.checkpoint.as_deref() {
                    Position::load(p)?;
                }
                Ok(Box::new(
                    super::cdc::OracleChangeStream::open(
                        url,
                        cfg.tls.as_ref(),
                        cfg.checkpoint.as_deref(),
                        configured_tables,
                        resolved_grants.clone(),
                    )
                    .map_err(|e| with_setup_hint(e, ORACLE_CDC_HINT))?,
                ))
            }
            other @ (CdcEngineOpts::Mysql { .. }
            | CdcEngineOpts::Postgres { .. }
            | CdcEngineOpts::Mssql { .. }
            | CdcEngineOpts::Mongo { .. }) => {
                Err(opts_of_another_engine(SourceType::Oracle, other))
            }
        }
    }
    fn refuse_unloadable_checkpoint_keys(
        &self,
        _checkpoint: Option<&str>,
        _config_dir: &Path,
        _collection: &str,
    ) -> Result<()> {
        Ok(())
    }

    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>> {
        super::preflight::open(source)
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        super::cdc::refuse_uncapturable_tables(url, tls, tables)
    }
}

#[cfg(test)]
mod capture_vetting_tests {
    use super::*;

    /// No captured table reads no catalog; one captured table connects.
    #[test]
    fn the_catalog_is_read_only_when_a_table_is_captured() {
        let vet = |tables: &[String]| {
            OracleEngine.refuse_uncapturable_cdc_tables("oracle://u:p@127.0.0.1:1/XE", None, tables)
        };
        vet(&[]).expect("no captured table reads no catalog");
        let err = vet(&["orders".to_string()]).expect_err("a captured table connects");
        assert!(
            format!("{err:#}").to_lowercase().contains("oracle"),
            "{err:#}"
        );
    }
}
