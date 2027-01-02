//! The PostgreSQL answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, PriorRun, spill_dir_unless_off,
    with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, NoKeyTypes, RecordedKeyTypes, SlotPosition,
    SourceLink, UnresolvedCapture,
};
use crate::source::postgres;
use crate::source::postgres::cdc;
use crate::source::postgres::cdc::PG_CDC_HINT;
use crate::source::postgres::cdc::checkpoint::Confirmed;
use crate::source::postgres::column_grants;
use crate::source::postgres::init;
use crate::source::postgres::pgoutput_stream;
use crate::source::postgres::preflight;
use crate::source::postgres::slots;
use crate::source::preflight::{ExportProbe, ProbedSource};

/// The PostgreSQL engine, as the shared source code asks it.
pub struct PostgresEngine;

/// The slot and publication a stream reads through.
pub(super) fn slot_of<'a>(at: &CdcAnchor<'a>) -> pgoutput_stream::SlotRef<'a> {
    pgoutput_stream::SlotRef {
        slot: at.slot,
        publication: at.publication.unwrap_or(at.slot),
        tables: at.tables,
        export_args: at.export_args,
    }
}

impl EngineInterface for PostgresEngine {
    fn source_type(&self) -> SourceType {
        SourceType::Postgres
    }

    fn types(&self) -> &dyn crate::types::EngineTypes {
        &PostgresEngine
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
        Ok(Box::new(postgres::PostgresSource::connect_with_tls(
            url, tls,
        )?))
    }

    fn server_stats(
        &self,
        source: SourceLink<'_>,
    ) -> Result<Box<dyn crate::source::server_stats::ServerStats>> {
        Ok(Box::new(
            crate::source::postgres::server_stats::PgStats::open(source)?,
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
        cdc::PgChangeStream::refuse_unmet_prerequisites(source, tables, drain, columns_from_grants)
    }

    fn cdc_asked_alone(&self, source: SourceLink<'_>, streams: &[CdcAnchor<'_>]) -> Vec<usize> {
        let streams: Vec<_> = streams.iter().map(slot_of).collect();
        cdc::slot::asked_alone(source, &streams)
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        let mut stream = cdc::PgChangeStream::open(
            anchor.source.url,
            slot_of(anchor),
            anchor.prior,
            anchor.source.tls,
            PeekBound::Unbounded,
            DrainMode::Continuous,
            &[],
            None,
            Confirmed::from(anchor),
            None,
        )?;
        if seeded!(
            "pg-changes-before-the-baseline-replayed",
            false,
            anchor.anew
        ) {
            cdc::window::skip_to_now(&mut stream, anchor.position)?;
        }
        Ok(())
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        cdc::checkpoint::refuse_a_lost_position(
            at.source,
            slot_of(at),
            at.prior,
            Confirmed::from(at),
        )
    }

    fn logged_alters(
        &self,
        _at: &CdcAnchor<'_>,
        _table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        Ok(Vec::new())
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<()> {
        cdc::slot::refuse_an_unpublished_table(at.source, slot_of(at))
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &cdc::cell::CELL_RULES
    }

    fn open_change_stream(
        &self,
        source: SourceLink<'_>,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let url = source.url;
        let opts = &cfg.opts;
        let prior = prior_run(cfg)?;
        Ok(Box::new(
            cdc::PgChangeStream::open(
                url,
                pgoutput_stream::SlotRef {
                    slot: &opts.slot,
                    publication: opts.publication.as_deref().unwrap_or(&opts.slot),
                    tables: &opts.configured_tables,
                    export_args: opts.export_args.as_deref(),
                },
                prior,
                cfg.tls.as_ref(),
                peek,
                cfg.drain,
                &opts.configured_tables,
                spill_dir_unless_off(cfg.checkpoint.as_deref(), &cfg.config_dir).as_deref(),
                Confirmed {
                    checkpoint: cfg.checkpoint.as_deref(),
                    position: opts
                        .position
                        .as_ref()
                        .map(|p| -> &dyn SlotPosition { &*p.0 }),
                },
                opts.resolved_grants.clone(),
            )
            .map(|s| {
                s.reading_declared_text(opts.declared_text.clone())
                    .recording_in(opts.position.clone())
            })
            .map_err(|e| with_setup_hint(e, PG_CDC_HINT))?,
        ))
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
        Some(&slots::PgSlots)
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
        postgres::PostgresSource::asked(source, |client| {
            column_grants::readable_columns_of(client, tables)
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

/// What a PostgreSQL stream finds already recorded for this run: a checkpoint or not.
fn prior_run(cfg: &CdcConfig) -> Result<PriorRun> {
    let checkpoint = match cfg.checkpoint.as_deref() {
        Some(p) => Position::load(p)?.is_some(),
        None => false,
    };
    Ok(PriorRun {
        checkpoint,
        snapshot: false,
    })
}

#[cfg(test)]
mod load_probe_tests {
    use crate::source::engine_interface::EngineInterface;
    use crate::source::engine_interface::SourceLink;
    use crate::source::postgres::interface::PostgresEngine;

    /// A source that cannot be reached refuses the grants read and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        assert!(
            PostgresEngine
                .readable_columns(
                    SourceLink::alone("postgresql://u:p@127.0.0.1:1/app", None),
                    &["t".to_string()]
                )
                .is_err()
        );
        assert!(
            PostgresEngine
                .capture_instance_relation(
                    SourceLink::alone("postgresql://u:p@127.0.0.1:1/app", None),
                    "ci"
                )
                .is_none()
        );
    }
}
