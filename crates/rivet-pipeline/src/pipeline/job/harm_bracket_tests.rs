//! The run-window bracket over an engine whose temp-file counter grows.

use crate::config::{MongoConfig, SourceType, TlsConfig};
use crate::pipeline::run::{HarmWindow, RunHarmBracket};
use crate::source::cdc::{CdcConfig, ChangeStream, DrainMode, PeekBound, ReadableColumns};
use crate::source::engine_interface::{
    CdcAnchor, ColumnGrants, EngineInterface, Engines, ReadsNothing, UnresolvedCapture,
};
use crate::source::preflight::{ExportProbe, ProbedSource};
use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};

static TEMP_FILES: AtomicI64 = AtomicI64::new(0);

const NOTHING: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));

/// A PostgreSQL engine whose every connect reports 500 more temp files than the one before.
struct Spilling;

impl EngineInterface for Spilling {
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
        let files = TEMP_FILES.fetch_add(500, Ordering::SeqCst);
        Ok(Box::new(
            crate::source::catalog::scripted::ScriptedSource::default()
                .harm_with(move || Some(vec![("pg_temp_files".to_string(), files)])),
        ))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        NOTHING.columns_from_grants_boundary()
    }

    fn resolve_column_grants(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        capture_instance: Option<&str>,
    ) -> crate::error::Result<ColumnGrants> {
        NOTHING.resolve_column_grants(url, tls, tables, declared, capture_instance)
    }

    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String> {
        NOTHING.column_denied_by_server(err)
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        drain: DrainMode,
        capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> crate::error::Result<()> {
        NOTHING.refuse_unmet_cdc_prerequisites(
            url,
            tls,
            tables,
            drain,
            capture_instance,
            columns_from_grants,
        )
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> crate::error::Result<()> {
        NOTHING.ensure_cdc_anchor(anchor)
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> crate::error::Result<()> {
        NOTHING.refuse_a_lost_cdc_position(at)
    }

    fn logged_alters(
        &self,
        at: &CdcAnchor<'_>,
        table: crate::sql::TableName<'_>,
    ) -> crate::error::Result<Vec<crate::source::catalog::ColumnAlter>> {
        NOTHING.logged_alters(at, table)
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> crate::error::Result<()> {
        NOTHING.refuse_a_removed_cdc_table(at)
    }

    fn cdc_cell_rules(&self) -> &'static crate::source::cdc::value::CellRules {
        NOTHING.cdc_cell_rules()
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> crate::error::Result<Box<dyn ChangeStream>> {
        NOTHING.open_change_stream(url, cfg, peek)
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
        url: &str,
        tls: Option<&TlsConfig>,
        export: &str,
        tables: &[String],
        capture_instance: Option<&str>,
    ) -> crate::error::Result<HashMap<String, String>> {
        NOTHING.cdc_baseline_reads(url, tls, export, tables, capture_instance)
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

    fn split_key_ranges(
        &self,
        url: &str,
        source: &crate::config::SourceConfig,
        collection: &str,
        incarnation: Option<&str>,
        parallel: usize,
    ) -> crate::error::Result<Vec<Box<dyn crate::source::engine_interface::KeyRange>>> {
        NOTHING.split_key_ranges(url, source, collection, incarnation, parallel)
    }

    fn open_export_probe<'a>(
        &self,
        source: ProbedSource<'a>,
    ) -> crate::error::Result<Box<dyn ExportProbe + 'a>> {
        NOTHING.open_export_probe(source)
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> crate::error::Result<()> {
        NOTHING.refuse_uncapturable_cdc_tables(url, tls, tables)
    }

    fn readable_columns(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> crate::error::Result<HashMap<String, ReadableColumns>> {
        NOTHING.readable_columns(url, tls, tables)
    }

    fn capture_instance_relation(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        NOTHING.capture_instance_relation(url, tls, capture_instance)
    }
}

/// The bracket reads the source before and after the window and WARNs the spills between them.
#[test]
fn closing_the_bracket_warns_the_spills_of_its_window() {
    install_warn_capture();
    let engines = Engines {
        of: |_| &Spilling,
        all: || &[&Spilling],
    };
    let config = crate::config::Config::from_yaml(
        "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
         exports:\n\
         \x20 - name: e\n    table: t\n    mode: full\n    format: parquet\n\
         \x20   destination: { type: local, path: ./out }\n",
    )
    .expect("the fixture config loads");
    let (bracket, _) = RunHarmBracket::open(engines, &config.source);
    bracket.close_and_warn(HarmWindow::Pool {
        exports: 4242,
        slots: 7,
    });
    let said = captured_warnings_mentioning("4242 exports");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("500 temp-file spills"), "{said:?}");
}
