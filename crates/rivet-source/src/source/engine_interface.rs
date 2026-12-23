//! The engine interface: every question shared source code asks of one engine, answered once per engine by a type in that engine's module.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::config::{MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, PriorRun, ReadableColumns,
};
use crate::source::preflight::{ExportProbe, ProbedSource};
use crate::types::EngineTypes;
#[cfg(any(test, feature = "testkit"))]
use crate::types::UnreadTypes;

/// The readable columns of each table a `columns_from: grants` read returns.
pub type ColumnGrants = Arc<HashMap<String, ReadableColumns>>;

/// The engine assembly the bin hands to shared code as a value (ADR-0044 rule 7).
#[derive(Debug, Clone, Copy)]
pub struct Engines {
    /// The engine that answers for a `SourceType`.
    pub of: fn(SourceType) -> &'static dyn EngineInterface,
    /// Every engine, in `SourceType::ALL` order.
    pub all: fn() -> &'static [&'static dyn EngineInterface],
}

impl Engines {
    /// A reader of the source `config` names, its URL resolved.
    pub fn create_source(&self, config: &crate::config::SourceConfig) -> Result<Box<dyn Source>> {
        crate::source::create_source((self.of)(config.source_type), config)
    }

    /// The engines that judge a column denial for `config`, when its `columns_from: grants` policy is on.
    pub fn grants_of(
        &self,
        config: &crate::config::SourceConfig,
    ) -> Option<&'static [&'static dyn EngineInterface]> {
        config.columns_from_grants().then(self.all)
    }
}

/// What one engine answers for the shared source code; the engine assembly hands it out by `SourceType`.
pub trait EngineInterface: Sync {
    /// The engine this interface answers for.
    fn source_type(&self) -> SourceType;

    /// What this engine knows about its own column types, as the override table asks it.
    fn types(&self) -> &dyn EngineTypes;

    /// A reader connected to a source of this engine at a resolved `url`.
    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>>;

    /// What `columns_from: grants` guarantees on this engine, said at `rivet check` and at the start of a change-stream run.
    fn columns_from_grants_boundary(&self) -> &'static str;

    /// The account's readable columns of each table, read once from the engine that enforces `columns_from: grants`.
    fn resolve_column_grants(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        capture_instance: Option<&str>,
    ) -> Result<ColumnGrants>;

    /// The server's text when `err` is this engine's typed "not yours to read" verdict.
    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String>;

    /// Refuse a source the capture open would refuse, before the anchor or any snapshot part is written.
    fn refuse_unmet_cdc_prerequisites(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
        drain: DrainMode,
        capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()>;

    /// Ensure the change stream's resume anchor exists.
    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()>;

    /// This engine's change stream for `cfg` at the resolved `url`, after the shared open checks passed.
    fn open_change_stream(
        &self,
        url: &str,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>>;

    /// Refuse a keyed CDC load of `collection` whose checkpoint (`cdc.checkpoint:` as written, read beside `config_dir`) records keys this engine cannot dedup as one.
    fn refuse_unloadable_checkpoint_keys(
        &self,
        checkpoint: Option<&str>,
        config_dir: &Path,
        collection: &str,
    ) -> Result<()>;

    /// This engine's preflight probe of `source`, for `rivet check` and `rivet plan`.
    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>>;

    /// Refuse, by the code `run` raises, a table of a change stream this engine's log cannot deliver; an engine that finds out at the open answers `Ok`.
    fn refuse_uncapturable_cdc_tables(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> Result<()>;
}

/// Where a change stream's resume anchor is ensured: the source, the slot or capture instance, the checkpoint file and the prior-run evidence.
pub struct CdcAnchor<'a> {
    pub url: &'a str,
    pub slot: &'a str,
    pub capture_instance: Option<&'a str>,
    pub checkpoint: Option<&'a Path>,
    pub tls: Option<&'a TlsConfig>,
    pub prior: PriorRun,
}

/// An engine that answers only its identity: every read refuses and no error is a denial, for shared tests that need an interface but read nothing.
#[cfg(any(test, feature = "testkit"))]
pub struct ReadsNothing(pub UnreadTypes);

#[cfg(any(test, feature = "testkit"))]
impl EngineInterface for ReadsNothing {
    fn source_type(&self) -> SourceType {
        self.0.0
    }

    fn types(&self) -> &dyn EngineTypes {
        &self.0
    }

    fn connect(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Err(anyhow::Error::new(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        ""
    }

    fn resolve_column_grants(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _tables: &[String],
        _declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        Err(anyhow::Error::new(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        _columns_from_grants: bool,
    ) -> Result<()> {
        Err(anyhow::Error::new(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn ensure_cdc_anchor(&self, _anchor: &CdcAnchor<'_>) -> Result<()> {
        Err(anyhow::Error::new(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn open_change_stream(
        &self,
        _url: &str,
        _cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        Err(anyhow::Error::new(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn refuse_unloadable_checkpoint_keys(
        &self,
        _checkpoint: Option<&str>,
        _config_dir: &Path,
        _collection: &str,
    ) -> Result<()> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn open_export_probe<'a>(
        &self,
        _source: ProbedSource<'a>,
    ) -> Result<Box<dyn ExportProbe + 'a>> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn refuse_uncapturable_cdc_tables(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        Err(test_anyhow!("the test engine reads nothing"))
    }
}
