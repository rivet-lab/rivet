//! The SQL Server answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, MSSQL_CDC_HINT, PeekBound, Position,
    ensure_checkpoint_anchor, resumes_from, spill_dir_for, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, ColumnGrants, EngineInterface, KeyRange, NoKeyTypes, RecordedKeyTypes, SlotMove,
    no_key_ranges,
};
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The SQL Server engine, as the shared source code asks it.
pub struct MssqlEngine;

impl EngineInterface for MssqlEngine {
    fn source_type(&self) -> SourceType {
        SourceType::Mssql
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &MssqlEngine
    }

    fn init(&self) -> crate::source::init::InitEngine {
        super::init::answers()
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(super::MssqlSource::connect_with_tls(url, tls)?))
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
        capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        super::column_grants::resolve_grants(url, tls, tables, capture_instance, declared)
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
        capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()> {
        match capture_instance {
            Some(ci) => {
                super::cdc::refuse_unmet_prerequisites(url, ci, tables, tls, columns_from_grants)
            }
            None => Ok(()),
        }
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mssql, anchor.checkpoint, anchor.prior, |ckpt| {
            super::cdc::pin_checkpoint_at_max_lsn(
                anchor.url,
                anchor.capture_instance.unwrap_or_default(),
                ckpt,
                anchor.tls,
            )
        })
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        let (Some(ckpt), Some(ci)) = (at.checkpoint, at.capture_instance) else {
            return Ok(());
        };
        let position = resumes_from(SourceType::Mssql, ckpt, at.prior)?;
        let resume =
            super::cdc::resume_from_checkpoint(position.as_ref(), &ckpt.display().to_string())?;
        super::cdc::refuse_a_lost_position(at.url, ci, resume, at.tls)
    }

    fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> Result<()> {
        Ok(())
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &CellRules::AS_READ
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let opts = &cfg.opts;
        let ci = opts.capture_instance.as_deref().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_MODE_SETTING_INVALID,
                "sqlserver cdc requires a capture instance: set `cdc.capture_instance:` on the \
                 export (or `--capture-instance` with `rivet cdc`), e.g. dbo_orders",
            )
        })?;
        let resume = match cfg.checkpoint.as_deref() {
            Some(p) => super::cdc::resume_from_checkpoint(
                Position::load(p)?.as_ref(),
                &p.display().to_string(),
            )?,
            None => super::cdc::resume_from_checkpoint(None, "")?,
        };
        Ok(Box::new(
            super::cdc::MssqlChangeStream::from_url(
                url,
                ci,
                resume,
                cfg.tls.as_ref(),
                peek,
                cfg.drain,
                &opts.configured_tables,
                spill_dir_for(cfg.checkpoint.as_deref(), &cfg.config_dir),
                opts.resolved_grants.clone(),
            )
            .map(|s| s.reading_declared_text(opts.declared_text.clone()))
            .map_err(|e| with_setup_hint(e, MSSQL_CDC_HINT))?,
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
        url: &str,
        tls: Option<&TlsConfig>,
        export: &str,
        tables: &[String],
        capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        match capture_instance {
            Some(ci) => super::cdc::capture_instance_reads(url, tls, export, tables, ci),
            None => Ok(HashMap::new()),
        }
    }

    fn cdc_slot_exists(&self, _url: &str, _slot: &str, _tls: Option<&TlsConfig>) -> Result<bool> {
        Ok(false)
    }

    fn cdc_slot_follows_names(
        &self,
        _url: &str,
        _slot: &str,
        _tls: Option<&TlsConfig>,
    ) -> Result<bool> {
        Ok(false)
    }

    fn drop_cdc_slot(&self, _url: &str, _slot: &str, _tls: Option<&TlsConfig>) -> Result<()> {
        Ok(())
    }

    fn move_cdc_slot(&self, _at: &CdcAnchor<'_>) -> Result<SlotMove> {
        Ok(SlotMove::NoSlot)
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

    fn split_key_ranges(
        &self,
        _url: &str,
        _source: &SourceConfig,
        _collection: &str,
        _incarnation: Option<&str>,
        _parallel: usize,
    ) -> Result<Vec<Box<dyn KeyRange>>> {
        Err(no_key_ranges(SourceType::Mssql))
    }

    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>> {
        super::preflight::open(source)
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _tables: &[String],
    ) -> Result<()> {
        Ok(())
    }

    fn readable_columns(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>> {
        let mut src = super::MssqlSource::connect_with_tls(url, tls)?;
        crate::source::column_grants::readable_through_source(&mut src, tables)
    }

    fn capture_instance_relation(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        capture_instance: &str,
    ) -> Option<Result<Option<String>>> {
        Some(
            super::cdc::source_object_of_capture_instance(url, capture_instance, tls)
                .map(|object| object.map(|(schema, table)| format!("{schema}.{table}"))),
        )
    }
}

#[cfg(test)]
mod load_probe_tests {
    use super::*;

    /// A source that cannot be reached refuses the grants read and the capture-instance lookup.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            MssqlEngine
                .readable_columns("sqlserver://u:p@127.0.0.1:1/app", None, &["t".to_string()])
                .is_err()
        );
        assert!(matches!(
            MssqlEngine.capture_instance_relation("sqlserver://u:p@127.0.0.1:1/app", None, "dbo_t"),
            Some(Err(_))
        ));
    }
}
