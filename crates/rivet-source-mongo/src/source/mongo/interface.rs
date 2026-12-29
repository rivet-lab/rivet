//! The MongoDB answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, ensure_checkpoint_anchor,
    resolve_checkpoint, resumes_from, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, KeyRange, RecordedKeyTypes, SourceLink,
    UnresolvedCapture,
};
use crate::source::mongo;
use crate::source::mongo::cdc;
use crate::source::mongo::cdc::MONGO_CDC_HINT;
use crate::source::mongo::column_grants;
use crate::source::mongo::id_types;
use crate::source::mongo::init;
use crate::source::mongo::preflight;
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

    fn init(&self) -> crate::source::init::InitEngine {
        init::answers()
    }

    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(mongo::MongoSource::connect(url, tls, mongo)?))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        column_grants::BOUNDARY
    }

    fn resolve_column_grants(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        _declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        let SourceLink { url, tls, .. } = source;
        column_grants::resolve_for_tables(url, tls, tables).map(std::sync::Arc::new)
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()> {
        let SourceLink { url, tls, .. } = source;
        crate::source::mongo::cdc::refuse_an_unreadable_log(url, tls)?;
        if columns_from_grants {
            column_grants::resolve_for_tables(url, tls, tables).map(|_| ())
        } else {
            Ok(())
        }
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        ensure_checkpoint_anchor(SourceType::Mongo, anchor.checkpoint, anchor.prior, |ckpt| {
            cdc::pin_checkpoint_at_current(anchor.source.url, anchor.source.tls, ckpt)
        })
    }

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        let resumed = at
            .checkpoint
            .map(|ckpt| resumes_from(SourceType::Mongo, ckpt, at.prior))
            .transpose()?
            .flatten();
        cdc::refuse_absent_captures(at.source.url, at.source.tls, at.tables, resumed.as_ref())
    }

    fn logged_alters(
        &self,
        _at: &CdcAnchor<'_>,
        _table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        Ok(Vec::new())
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<()> {
        let position = at.checkpoint.map(Position::load).transpose()?.flatten();
        position.map_or(Ok(()), |position| {
            cdc::refuse_a_removed_capture(at.source.url, at.source.tls, &position, at.tables)
        })
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &CellRules::AS_READ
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
            Position::load(std::path::Path::new(p))?;
        }
        Ok(Box::new(
            cdc::MongoChangeStream::open(
                url,
                cfg.tls.as_ref(),
                cfg.checkpoint.as_deref(),
                opts.canonical_json,
                cfg.drain,
                &opts.configured_tables,
                &opts.keyed_tables,
                opts.resolved_grants.as_deref(),
            )
            .map_err(|e| {
                if cdc::error_names_its_own_cause(&e) {
                    e
                } else {
                    with_setup_hint(e, MONGO_CDC_HINT)
                }
            })?,
        ))
    }
    fn refuse_unloadable_checkpoint_keys(
        &self,
        checkpoint: Option<&str>,
        config_dir: &Path,
        collection: &str,
    ) -> Result<()> {
        let checkpoint = checkpoint.map(|raw| resolve_checkpoint(raw, config_dir));
        id_types::persisted(checkpoint.as_deref())?.refuse_if_mixed(collection)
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
        None
    }

    fn cdc_keyed_tables(&self, config: &Config, export: &ExportConfig) -> Vec<String> {
        id_types::keyed_tables(config, export)
    }

    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[String],
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let known = id_types::persisted(checkpoint)?;
        keyed
            .iter()
            .try_for_each(|collection| known.refuse_if_mixed(collection))?;
        Ok(Box::new(KnownIdTypes {
            known,
            keyed: keyed.to_vec(),
        }))
    }

    fn collection_incarnation(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        collection: &str,
    ) -> Result<Option<String>> {
        mongo::MongoSession::connect(url, tls)?.collection_incarnation(collection)
    }

    fn split_key_ranges(
        &self,
        url: &str,
        source: &SourceConfig,
        collection: &str,
        incarnation: Option<&str>,
        parallel: usize,
    ) -> Result<Vec<Box<dyn KeyRange>>> {
        let mut probe =
            mongo::MongoSource::connect(url, source.tls.as_ref(), source.mongo.as_ref())?;
        if let Some(incarnation) = incarnation {
            probe.pin_incarnation(collection, incarnation);
        }
        probe.confirm_collection(collection)?;
        let ranges = probe.sample_id_ranges(collection, parallel)?;
        let pinned = probe.pinned();
        Ok(ranges
            .into_iter()
            .map(|(lo, hi)| -> Box<dyn KeyRange> {
                Box::new(IdRange {
                    lo,
                    hi,
                    pinned: pinned.clone(),
                    tls: source.tls.clone(),
                    mongo: source.mongo.clone(),
                })
            })
            .collect())
    }

    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>> {
        Ok(preflight::open(source))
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
        crate::source::mongo::column_grants::resolve_for_tables(url, tls, tables)
    }

    fn capture_instance_relation(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        None
    }
}

/// The `_id` types a checkpoint records for the keyed collections of a run.
struct KnownIdTypes {
    known: id_types::IdTypes,
    keyed: Vec<String>,
}

impl RecordedKeyTypes for KnownIdTypes {
    fn refuse_mixed_on_source(self: Box<Self>, url: &str, tls: Option<&TlsConfig>) -> Result<()> {
        let session = mongo::MongoSession::connect(url, tls)?;
        id_types::guard_keyed(self.known, &self.keyed, |c| {
            id_types::id_span_on(&session, c)
        })
        .map(|_| ())
    }
}

/// One `_id` range of a parallel read and the collection pins of the run that sampled it.
struct IdRange {
    lo: mongodb::bson::Bson,
    hi: mongodb::bson::Bson,
    pinned: HashMap<String, Vec<u8>>,
    tls: Option<TlsConfig>,
    mongo: Option<MongoConfig>,
}

impl KeyRange for IdRange {
    fn open(self: Box<Self>, url: &str) -> Result<Box<dyn Source>> {
        let src = mongo::MongoSource::connect(url, self.tls.as_ref(), self.mongo.as_ref())?
            .with_id_range(self.lo, self.hi);
        Ok(Box::new(seeded!(
            "mongo-parallel-worker-pins-its-own-uuid",
            src,
            src.with_pinned(self.pinned)
        )))
    }
}

#[cfg(test)]
mod load_probe_tests {
    use super::*;

    /// A MongoDB source that cannot be reached refuses the grants read and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        MongoEngine
            .readable_columns(
                "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300",
                None,
                &["t".to_string()],
            )
            .expect_err("the grants are read from the server");
        assert!(
            MongoEngine
                .capture_instance_relation(
                    "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300",
                    None,
                    "ci"
                )
                .is_none()
        );
    }
}
