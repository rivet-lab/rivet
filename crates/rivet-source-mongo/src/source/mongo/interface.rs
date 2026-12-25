//! The MongoDB answers to the engine interface.

use std::collections::HashMap;
use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::ReadableColumns;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, MONGO_CDC_HINT, PeekBound, Position,
    ensure_checkpoint_anchor, resolve_checkpoint, resumes_from, with_setup_hint,
};
use crate::source::engine_interface::{
    CdcAnchor, ColumnGrants, EngineInterface, KeyRange, RecordedKeyTypes, SlotMove,
};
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
        super::init::answers()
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
        super::cdc::refuse_a_standalone(url, tls)?;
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

    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()> {
        at.checkpoint.map_or(Ok(()), |ckpt| {
            resumes_from(SourceType::Mongo, ckpt, at.prior).map(drop)
        })
    }

    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<()> {
        let position = at.checkpoint.map(Position::load).transpose()?.flatten();
        position.map_or(Ok(()), |position| {
            super::cdc::refuse_a_removed_capture(at.url, at.tls, &position, at.tables)
        })
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &CellRules::AS_READ
    }

    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        let opts = &cfg.opts;
        if let Some(p) = cfg.checkpoint.as_deref() {
            Position::load(std::path::Path::new(p))?;
        }
        Ok(Box::new(
            super::cdc::MongoChangeStream::open(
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
                if super::cdc::error_names_its_own_cause(&e) {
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
        super::id_types::persisted(checkpoint.as_deref())?.refuse_if_mixed(collection)
    }

    fn cdc_baseline_reads(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _export: &str,
        _tables: &[String],
        _capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        Ok(HashMap::new())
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

    fn cdc_keyed_tables(&self, config: &Config, export: &ExportConfig) -> Vec<String> {
        super::id_types::keyed_tables(config, export)
    }

    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[String],
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let known = super::id_types::persisted(checkpoint)?;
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
        super::MongoSession::connect(url, tls)?.collection_incarnation(collection)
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
            super::MongoSource::connect(url, source.tls.as_ref(), source.mongo.as_ref())?;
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

    fn readable_columns(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>> {
        Ok(HashMap::new())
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

/// The `_id` types a checkpoint records for the keyed collections of a run.
struct KnownIdTypes {
    known: super::id_types::IdTypes,
    keyed: Vec<String>,
}

impl RecordedKeyTypes for KnownIdTypes {
    fn refuse_mixed_on_source(self: Box<Self>, url: &str, tls: Option<&TlsConfig>) -> Result<()> {
        let session = super::MongoSession::connect(url, tls)?;
        super::id_types::guard_keyed(self.known, &self.keyed, |c| {
            super::id_types::id_span_on(&session, c)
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
        let src = super::MongoSource::connect(url, self.tls.as_ref(), self.mongo.as_ref())?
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

    /// A MongoDB source reads no grants and names no capture-instance relation.
    #[test]
    fn the_load_probe_answers_of_this_engine() {
        let readable = MongoEngine
            .readable_columns(
                "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300",
                None,
                &["t".to_string()],
            )
            .expect("a MongoDB source reads no grants");
        assert!(readable.is_empty(), "{readable:?}");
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
