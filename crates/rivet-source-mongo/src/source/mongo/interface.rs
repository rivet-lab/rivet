//! The MongoDB answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::{
    CdcConfig, CdcEngineOpts, ChangeStream, DrainMode, MONGO_CDC_HINT, PeekBound, Position,
    ensure_checkpoint_anchor, opts_of_another_engine, resolve_checkpoint, with_setup_hint,
};
use crate::source::engine_interface::{CdcAnchor, ColumnGrants, EngineInterface};
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The MongoDB engine, as the shared source code asks it.
pub struct MongoEngine;

impl EngineInterface for MongoEngine {
    fn source_type(&self) -> SourceType {
        SourceType::Mongo
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &MongoEngine
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(super::MongoSource::connect(url, tls, mongo)?))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        super::column_grants::BOUNDARY
    }

    fn resolve_column_grants(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        _declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        super::column_grants::resolve_for_tables(url, tls, tables).map(std::sync::Arc::new)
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
        columns_from_grants: bool,
    ) -> Result<()> {
        if columns_from_grants {
            super::column_grants::resolve_for_tables(url, tls, tables).map(|_| ())
        } else {
            Ok(())
        }
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mongo, anchor.checkpoint, anchor.prior, |ckpt| {
            super::cdc::pin_checkpoint_at_current(anchor.url, anchor.tls, ckpt)
        })
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        match &cfg.engine {
            CdcEngineOpts::Mongo {
                canonical,
                configured_tables,
                keyed_tables,
                resolved_grants,
            } => {
                if let Some(p) = cfg.checkpoint.as_deref() {
                    Position::load(std::path::Path::new(p))?;
                }
                Ok(Box::new(
                    super::cdc::MongoChangeStream::open(
                        url,
                        cfg.tls.as_ref(),
                        cfg.checkpoint.as_deref(),
                        *canonical,
                        cfg.drain,
                        configured_tables,
                        keyed_tables,
                        resolved_grants.as_deref(),
                    )
                    .map_err(|e| {
                        if super::cdc::error_names_its_own_cause(&e) {
                            e
                        } else {
                            with_setup_hint(e, MONGO_CDC_HINT)
                        }
                    })?,
                ))
            }
            other @ (CdcEngineOpts::Mysql { .. }
            | CdcEngineOpts::Postgres { .. }
            | CdcEngineOpts::Mssql { .. }
            | CdcEngineOpts::Oracle { .. }) => {
                Err(opts_of_another_engine(SourceType::Mongo, other))
            }
        }
    }
    fn refuse_unloadable_checkpoint_keys(
        &self,
        checkpoint: Option<&str>,
        config_dir: &Path,
        collection: &str,
    ) -> Result<()> {
        let checkpoint = checkpoint.map(|raw| resolve_checkpoint(raw, config_dir));
        super::id_types::persisted(checkpoint.as_deref())?.refuse_if_mixed(collection)
    }

    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>> {
        Ok(super::preflight::open(source))
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _tables: &[String],
    ) -> Result<()> {
        Ok(())
    }
}
