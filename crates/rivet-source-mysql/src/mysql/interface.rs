//! The MySQL answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::answer::{Answer, Evidence, Question, Refusal};
use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::mysql::cdc;
use crate::mysql::cdc::session::MYSQL_CDC_HINT;
use crate::mysql::column_grants;
use crate::mysql::init;
use crate::mysql::preflight;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::checkpoint_identity::OF_THE_POSITION;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, ensure_checkpoint_anchor,
    resumes_from, spill_dir_unless_off, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, NoKeyTypes, RecordedKeyTypes, SourceLink,
    UnresolvedCapture,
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
        init::answers()
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(crate::mysql::MysqlSource::connect_with_tls(
            url, tls,
        )?))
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
        cdc::account_grants::resolve_grants(source, tables, declared)
    }

    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String> {
        column_grants::denied_by_server(err)
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        drain: DrainMode,
        _capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()> {
        crate::mysql::cdc_server::refuse_unmet_prerequisites(
            source,
            tables,
            drain,
            columns_from_grants,
        )
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mysql, anchor.checkpoint, anchor.prior, |ckpt| {
            cdc::MysqlChangeStream::pin_checkpoint_at_current(anchor.source, ckpt)
        })
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        at.checkpoint.map_or(Ok(()), |ckpt| {
            match resumes_from(SourceType::Mysql, ckpt, at.prior)? {
                Some(pos) => cdc::MysqlChangeStream::refuse_a_lost_position(at.source, &pos, ckpt),
                None => crate::mysql::cdc_server::refuse_an_unknown_start(at.source),
            }
        })
    }

    fn logged_alters(
        &self,
        at: &CdcAnchor<'_>,
        table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        crate::mysql::column_alters::logged(at, table)
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<Answer<(), Refusal>> {
        let Some(ckpt) = at.checkpoint else {
            let asked = Evidence::Asked(Question::CdcPrerequisites, &[]);
            return Ok(Answer::proven((), asked));
        };
        let (url, tls) = (at.source.url, at.source.tls);
        let said = cdc::MysqlChangeStream::refuse_a_removed_capture(url, tls, ckpt, at.tables);
        Answer::of_check(said, &OF_THE_POSITION)
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &cdc::cells::CELL_RULES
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
            let pos = Position::load(std::path::Path::new(p))?;
            cdc::MysqlChangeStream::resume_from_checkpoint(pos.as_ref(), &p.display().to_string())?;
        }
        Ok(Box::new(
            cdc::MysqlChangeStream::open_or_resume(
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
        source: SourceLink<'_>,
        _export: &str,
        tables: &[String],
        _capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        let SourceLink { url, tls, .. } = source;
        crate::mysql::cdc_names::baseline_reads(url, tls, tables)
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
        _source: SourceLink<'_>,
        _tables: &[String],
    ) -> Result<()> {
        Ok(())
    }

    fn readable_columns(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>> {
        cdc::account_grants::readable_columns_at(source, tables)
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
mod load_probe_tests {
    use crate::mysql::interface::MysqlEngine;
    use crate::source::engine_interface::EngineInterface;
    use crate::source::engine_interface::SourceLink;

    /// A source that cannot be reached refuses the grants read and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            MysqlEngine
                .readable_columns(
                    SourceLink::alone("mysql://u:p@127.0.0.1:1/app", None),
                    &["t".to_string()]
                )
                .is_err()
        );
        assert!(
            MysqlEngine
                .capture_instance_relation(
                    SourceLink::alone("mysql://u:p@127.0.0.1:1/app", None),
                    "ci"
                )
                .is_none()
        );
    }
}
