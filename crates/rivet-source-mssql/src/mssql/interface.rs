//! The SQL Server answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::load::{KeyedTable, keyed_tables};
use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::mssql::cdc;
use crate::mssql::cdc::MSSQL_CDC_HINT;
use crate::mssql::column_grants;
use crate::mssql::init;
use crate::mssql::preflight;
use crate::mssql::variant_key::{VariantKeys, without_record};
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, ensure_checkpoint_anchor,
    resumes_from, spill_dir_unless_off, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, RecordedKeyTypes, SourceLink,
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
        let (mut variants, mut pinned) = (true, false);
        ensure_checkpoint_anchor(SourceType::Mssql, anchor.checkpoint, anchor.prior, |ckpt| {
            let ci = anchor.capture_instance.unwrap_or_default();
            variants = cdc::pin_checkpoint_at_max_lsn(anchor.source, ci, ckpt)?;
            pinned = true;
            Ok(())
        })?;
        if !variants {
            return Ok(());
        }
        match (anchor.keys_owed, anchor.checkpoint, anchor.capture_instance) {
            ([keyed, ..], Some(ckpt), _) => cdc::record_variant_keys(anchor.source, keyed, ckpt),
            ([], Some(ckpt), Some(ci)) if pinned => {
                cdc::record_held_types(anchor.source, (ci, anchor.tables), ckpt)
            }
            ([..], ..) => Ok(()),
        }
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
        let checkpoint = cfg.checkpoint.as_deref();
        let resumed = checkpoint.map(Position::load).transpose()?.flatten();
        let named = checkpoint.map_or_else(String::new, |p| p.display().to_string());
        let resume = cdc::resume_from_checkpoint(resumed.as_ref(), &named)?;
        let starts = checkpoint.is_some() && resumed.is_none();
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
            .and_then(|s| s.telling_keys_apart(&opts.keyed_tables, resumed.as_ref(), starts))
            .map_err(|e| with_setup_hint(e, MSSQL_CDC_HINT))?,
        ))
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

    fn cdc_keyed_tables(&self, config: &Config, export: &ExportConfig) -> Vec<KeyedTable> {
        keyed_tables(config, export)
    }
    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[KeyedTable],
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let position = checkpoint.map(Position::load).transpose()?.flatten();
        Ok(Box::new(KnownVariantKeys {
            recorded: VariantKeys::of(position.as_ref()),
            starts: checkpoint.is_some() && position.is_none(),
            keyed: keyed.first().cloned(),
        }))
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

/// What a checkpoint records of the `sql_variant` keys of a stream, whether the stream has yet to start, and its table when a load merges it by key columns.
struct KnownVariantKeys {
    recorded: VariantKeys,
    starts: bool,
    keyed: Option<KeyedTable>,
}

impl RecordedKeyTypes for KnownVariantKeys {
    fn refuse_mixed_on_source(self: Box<Self>, source: SourceLink<'_>) -> Result<()> {
        match self.keyed {
            Some(keyed) if !self.starts && !self.recorded.is_typed() => {
                cdc::refuse_untold_keys(source, &keyed, self.recorded)
            }
            Some(_) | None => Ok(()),
        }
    }

    fn as_recorded_anew(
        self: Box<Self>,
        source: SourceLink<'_>,
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let Some(keyed) = &self.keyed else {
            return Ok(self);
        };
        let recorded = cdc::variant_keys_now(source, keyed)?;
        Ok(Box::new(Self { recorded, ..*self }))
    }

    fn typed_read(&self, _table: &str, select: &str) -> Option<crate::sql::Statement> {
        self.recorded.typed_read(select)
    }

    fn label_keys(&self, _table: &str, columns: &mut [crate::types::TypeMapping]) {
        self.recorded.label_untold(columns);
    }

    fn row_position(&self, checkpoint: &Position) -> String {
        without_record(checkpoint.json()).to_string()
    }
}

#[cfg(test)]
mod admission_tests {
    use crate::config::load::KeyedTable;
    use crate::mssql::interface::MssqlEngine;
    use crate::source::cdc::{DrainMode, Position};
    use crate::source::engine_interface::{EngineInterface, NothingKept, SourceLink};

    /// The server is asked for a second key type only by a stream that goes on without its key types recorded.
    #[test]
    fn a_stream_that_starts_or_tells_its_key_types_apart_asks_for_no_second_one() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("ck");
        let keyed = [KeyedTable {
            name: "dbo.t".into(),
            written: None,
            capture_instance: Some("dbo_t".into()),
        }];
        let ask = |checkpoint: Option<&std::path::Path>| {
            let source = SourceLink::alone("sqlserver://sa@127.0.0.1:1/x", None);
            MssqlEngine
                .recorded_cdc_key_types(checkpoint, &keyed)
                .unwrap()
                .refuse_mixed_on_source(source)
        };
        let save = |json| Position::new(json).save(&checkpoint).unwrap();
        ask(Some(&checkpoint)).unwrap();
        ask(None).unwrap_err();
        save(serde_json::json!({"lsn": "00", "variant_key_types": {"k": "k_type"}}));
        ask(Some(&checkpoint)).unwrap();
        save(serde_json::json!({"lsn": "00"}));
        ask(Some(&checkpoint)).unwrap_err();
    }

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
