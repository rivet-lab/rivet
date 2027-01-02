//! A PostgreSQL test engine that connects to a scripted source and refuses no stream.

use crate::config::{MongoConfig, SourceType, TlsConfig};
use crate::source::catalog::scripted::ScriptedSource;
use crate::source::cdc::{CdcConfig, ChangeStream, DrainMode, PeekBound, ReadableColumns};
use crate::source::engine_interface::{
    CdcAnchor, ColumnGrants, EngineInterface, ReadsNothing, SourceLink, UnresolvedCapture,
};
use crate::source::preflight::{ExportProbe, ProbedSource};
use std::collections::HashMap;
use std::path::Path;

const NOTHING: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));

/// The engine whose every connect takes the source its function makes.
pub(crate) struct Connecting(pub(crate) fn() -> ScriptedSource);

impl EngineInterface for Connecting {
    fn source_type(&self) -> SourceType {
        SourceType::Postgres
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &crate::types::UnreadTypes(SourceType::Postgres)
    }

    fn init(&self) -> crate::source::init::InitEngine {
        NOTHING.init()
    }

    fn connect(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> crate::error::Result<Box<dyn crate::source::Source>> {
        Ok(Box::new((self.0)()))
    }

    fn server_stats(
        &self,
        source: SourceLink<'_>,
    ) -> crate::error::Result<Box<dyn crate::source::server_stats::ServerStats>> {
        NOTHING.server_stats(source)
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        NOTHING.columns_from_grants_boundary()
    }

    fn resolve_column_grants(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        capture_instance: Option<&str>,
    ) -> crate::error::Result<ColumnGrants> {
        NOTHING.resolve_column_grants(source, tables, declared, capture_instance)
    }

    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String> {
        NOTHING.column_denied_by_server(err)
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        _source: SourceLink<'_>,
        _tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        _columns_from_grants: bool,
    ) -> crate::error::Result<()> {
        Ok(())
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> crate::error::Result<()> {
        NOTHING.ensure_cdc_anchor(anchor)
    }

    fn refuse_a_lost_cdc_position(&self, _at: &CdcAnchor<'_>) -> crate::error::Result<()> {
        Ok(())
    }

    fn logged_alters(
        &self,
        at: &CdcAnchor<'_>,
        table: crate::sql::TableName<'_>,
    ) -> crate::error::Result<Vec<crate::source::catalog::ColumnAlter>> {
        NOTHING.logged_alters(at, table)
    }

    fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> crate::error::Result<()> {
        Ok(())
    }

    fn cdc_cell_rules(&self) -> &'static crate::source::cdc::value::CellRules {
        NOTHING.cdc_cell_rules()
    }

    fn open_change_stream(
        &self,
        source: SourceLink<'_>,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> crate::error::Result<Box<dyn ChangeStream>> {
        NOTHING.open_change_stream(source, cfg, peek)
    }

    fn refuse_unloadable_checkpoint_keys(
        &self,
        checkpoint: Option<&str>,
        config_dir: &Path,
        collection: &str,
    ) -> crate::error::Result<()> {
        NOTHING.refuse_unloadable_checkpoint_keys(checkpoint, config_dir, collection)
    }

    fn cdc_baseline_reads(
        &self,
        _source: SourceLink<'_>,
        _export: &str,
        _tables: &[String],
        _capture_instance: Option<&str>,
    ) -> crate::error::Result<HashMap<String, String>> {
        Ok(HashMap::new())
    }

    fn cdc_slots(&self) -> Option<&'static dyn crate::source::engine_interface::CdcSlots> {
        NOTHING.cdc_slots()
    }

    fn cdc_keyed_tables(
        &self,
        config: &crate::config::Config,
        export: &crate::config::ExportConfig,
    ) -> Vec<String> {
        NOTHING.cdc_keyed_tables(config, export)
    }

    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[String],
    ) -> crate::error::Result<Box<dyn crate::source::engine_interface::RecordedKeyTypes>> {
        NOTHING.recorded_cdc_key_types(checkpoint, keyed)
    }

    fn collection_incarnation(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        collection: &str,
    ) -> crate::error::Result<Option<String>> {
        NOTHING.collection_incarnation(url, tls, collection)
    }

    fn open_export_probe<'a>(
        &self,
        source: ProbedSource<'a>,
    ) -> crate::error::Result<Box<dyn ExportProbe + 'a>> {
        NOTHING.open_export_probe(source)
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> crate::error::Result<()> {
        NOTHING.refuse_uncapturable_cdc_tables(source, tables)
    }

    fn readable_columns(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> crate::error::Result<HashMap<String, ReadableColumns>> {
        NOTHING.readable_columns(source, tables)
    }

    fn capture_instance_relation(
        &self,
        source: SourceLink<'_>,
        capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        NOTHING.capture_instance_relation(source, capture_instance)
    }
}
