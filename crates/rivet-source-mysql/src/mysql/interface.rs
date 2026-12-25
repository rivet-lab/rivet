//! The MySQL answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, MYSQL_CDC_HINT, PeekBound, Position,
    ensure_checkpoint_anchor, resumes_from, spill_dir_unless_off, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, ColumnGrants, EngineInterface, KeyRange, NoKeyTypes, RecordedKeyTypes, SlotMove,
    no_key_ranges,
};
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The MySQL engine, as the shared source code asks it.
pub struct MysqlEngine;

impl EngineInterface for MysqlEngine {
    fn source_type(&self) -> SourceType {
        SourceType::Mysql
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &MysqlEngine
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
        Ok(Box::new(super::MysqlSource::connect_with_tls(url, tls)?))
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
        super::cdc::MysqlChangeStream::resolve_grants(url, tls, tables, declared)
    }

    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String> {
        super::column_grants::denied_by_server(err)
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
        super::cdc::MysqlChangeStream::refuse_unmet_prerequisites(
            url,
            tls,
            tables,
            columns_from_grants,
        )
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mysql, anchor.checkpoint, anchor.prior, |ckpt| {
            super::cdc::MysqlChangeStream::pin_checkpoint_at_current(anchor.url, ckpt, anchor.tls)
        })
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        at.checkpoint.map_or(Ok(()), |ckpt| {
            match resumes_from(SourceType::Mysql, ckpt, at.prior)? {
                Some(pos) => super::cdc::MysqlChangeStream::refuse_a_lost_position(
                    at.url, at.tls, &pos, ckpt,
                ),
                None => Ok(()),
            }
        })
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<()> {
        at.checkpoint.map_or(Ok(()), |ckpt| {
            super::cdc::MysqlChangeStream::refuse_a_removed_capture(at.url, at.tls, ckpt, at.tables)
        })
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &super::cdc::CELL_RULES
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let opts = &cfg.opts;
        if let Some(p) = cfg.checkpoint.as_deref() {
            let pos = Position::load(std::path::Path::new(p))?;
            super::cdc::MysqlChangeStream::resume_from_checkpoint(
                pos.as_ref(),
                &p.display().to_string(),
            )?;
        }
        Ok(Box::new(
            super::cdc::MysqlChangeStream::open_or_resume(
                url,
                opts.server_id,
                cfg.checkpoint.as_deref(),
                cfg.drain,
                cfg.tls.as_ref(),
                opts.configured_tables.clone(),
                opts.resolved_grants.clone(),
                spill_dir_unless_off(cfg.checkpoint.as_deref(), &cfg.config_dir),
            )
            .map_err(|e| with_setup_hint(e, MYSQL_CDC_HINT))?,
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
        _export: &str,
        tables: &[String],
        _capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        super::cdc::MysqlChangeStream::baseline_reads(url, tls, tables)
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
        Err(no_key_ranges(SourceType::Mysql))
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
        super::cdc::MysqlChangeStream::readable_columns_at(url, tls, tables)
    }

    fn capture_instance_relation(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _capture_instance: &str,
    ) -> Option<Result<Option<String>>> {
        None
    }
}

#[cfg(test)]
mod load_probe_tests {
    use super::*;

    /// A source that cannot be reached refuses the grants read and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            MysqlEngine
                .readable_columns("mysql://u:p@127.0.0.1:1/app", None, &["t".to_string()])
                .is_err()
        );
        assert!(
            MysqlEngine
                .capture_instance_relation("mysql://u:p@127.0.0.1:1/app", None, "ci")
                .is_none()
        );
    }
}
