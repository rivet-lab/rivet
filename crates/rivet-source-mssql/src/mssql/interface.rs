//! The SQL Server answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::mssql::cdc;
use crate::mssql::cdc::MSSQL_CDC_HINT;
use crate::mssql::column_grants;
use crate::mssql::init;
use crate::mssql::preflight;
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
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The refusal of a change stream that names no capture instance.
fn no_capture_instance() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_MODE_SETTING_INVALID,
        "sqlserver cdc requires a capture instance: set `cdc.capture_instance:` on the \
         export (or `--capture-instance` with `rivet cdc`), e.g. dbo_orders",
    )
}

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
        init::answers()
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(crate::mssql::MssqlSource::connect_with_tls(
            url, tls,
        )?))
    }

    fn server_stats(
        &self,
        source: SourceLink<'_>,
    ) -> Result<Box<dyn crate::source::server_stats::ServerStats>> {
        Ok(Box::new(crate::mssql::server_stats::MssqlStats::open(
            source,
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
        capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        column_grants::resolve_grants(source, tables, capture_instance, declared)
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        _drain: DrainMode,
        capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()> {
        match capture_instance {
            Some(ci) => cdc::refuse_unmet_prerequisites(source, ci, tables, columns_from_grants),
            None => seeded!(
                "mssql-check-passes-no-capture-instance",
                Ok(()),
                Err(no_capture_instance())
            ),
        }
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mssql, anchor.checkpoint, anchor.prior, |ckpt| {
            cdc::pin_checkpoint_at_max_lsn(
                anchor.source,
                anchor.capture_instance.unwrap_or_default(),
                ckpt,
            )
        })
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        let (Some(ckpt), Some(ci)) = (at.checkpoint, at.capture_instance) else {
            return Ok(());
        };
        let position = resumes_from(SourceType::Mssql, ckpt, at.prior)?;
        let resume = cdc::resume_from_checkpoint(position.as_ref(), &ckpt.display().to_string())?;
        cdc::refuse_a_lost_position(at.source, ci, resume)
    }

    fn logged_alters(
        &self,
        _at: &CdcAnchor<'_>,
        _table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        Ok(Vec::new())
    }

    fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> Result<()> {
        Ok(())
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &CellRules::AS_READ
    }

    fn open_change_stream(
        &self,
        source: SourceLink<'_>,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let opts = &cfg.opts;
        let ci = (opts.capture_instance.as_deref()).ok_or_else(no_capture_instance)?;
        let resume = match cfg.checkpoint.as_deref() {
            Some(p) => {
                cdc::resume_from_checkpoint(Position::load(p)?.as_ref(), &p.display().to_string())?
            }
            None => cdc::resume_from_checkpoint(None, "")?,
        };
        Ok(Box::new(
            cdc::MssqlChangeStream::from_url(
                source,
                ci,
                resume,
                peek,
                cfg.drain,
                &opts.configured_tables,
                spill_dir_unless_off(cfg.checkpoint.as_deref(), &cfg.config_dir),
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
        source: SourceLink<'_>,
        export: &str,
        tables: &[String],
        capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        match capture_instance {
            Some(ci) => cdc::capture_instance_reads(source, export, tables, ci),
            None => Ok(HashMap::new()),
        }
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
        let mut src = crate::mssql::MssqlSource::lent(source)?;
        let readable = crate::source::column_grants::readable_through_source(&mut src, tables)?;
        src.leave(source);
        Ok(readable)
    }

    fn capture_instance_relation(
        &self,
        source: SourceLink<'_>,
        capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        Some(cdc::emitted_relation(
            capture_instance,
            cdc::source_object_of(source, capture_instance),
        ))
    }
}

#[cfg(test)]
mod admission_tests {
    use crate::mssql::interface::MssqlEngine;
    use crate::source::cdc::DrainMode;
    use crate::source::engine_interface::{EngineInterface, NothingKept, SourceLink};

    /// A stream of no capture instance is refused before the server is asked.
    #[test]
    fn a_stream_of_no_capture_instance_is_refused_by_code() {
        let source = SourceLink {
            url: "sqlserver://sa@127.0.0.1:1/x",
            tls: None,
            kept: &NothingKept,
        };
        let refused = MssqlEngine
            .refuse_unmet_cdc_prerequisites(source, &[], DrainMode::Continuous, None, false)
            .unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
    }
}

#[cfg(test)]
mod load_probe_tests {
    use crate::mssql::interface::MssqlEngine;
    use crate::source::engine_interface::EngineInterface;
    use crate::source::engine_interface::SourceLink;

    /// A source that cannot be reached refuses the grants read and the capture-instance lookup.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            MssqlEngine
                .readable_columns(
                    SourceLink::alone("sqlserver://u:p@127.0.0.1:1/app", None),
                    &["t".to_string()]
                )
                .is_err()
        );
        let relation = MssqlEngine.capture_instance_relation(
            SourceLink::alone("sqlserver://u:p@127.0.0.1:1/app", None),
            "dbo_t",
        );
        let why = relation.unwrap().err().unwrap().why;
        assert!(why.starts_with("could not read cdc.change_tables"), "{why}");
    }
}
