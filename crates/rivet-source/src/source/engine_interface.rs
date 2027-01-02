//! The engine interface: every question shared source code asks of one engine, answered once per engine by a type in that engine's module.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::cdc::value::CellRules;
use crate::source::cdc::{
    CdcConfig, ChangeStream, DrainMode, PeekBound, Position, PriorRun, ReadableColumns,
};
use crate::source::init::InitEngine;
use crate::source::preflight::{ExportProbe, ProbedSource};
use crate::source::server_stats::ServerStats;
#[cfg(any(test, feature = "testkit"))]
use crate::types::UnreadTypes;
use crate::types::{EngineTypes, TypeMapping};

/// The readable columns of each table a `columns_from: grants` read returns.
pub type ColumnGrants = Arc<HashMap<String, ReadableColumns>>;

/// The connections a run keeps to its one source, lent to whoever asks it something.
pub trait KeptConnections: Sync {
    /// A kept connection that still answers; the asker opens one of its own on `None`.
    fn take(&self) -> Option<Box<dyn Source>>;

    /// Keep `src`, which answered everything it was asked, for the next question of the run.
    fn give(&self, src: Box<dyn Source>);

    /// The asker reads now, maybe for hours, and asks nothing more: what no other export waits for is closed.
    fn asked_all(&self);
}

/// What a question asked outside a run finds: no connection is kept.
#[derive(Debug, Clone, Copy)]
pub struct NothingKept;

impl KeptConnections for NothingKept {
    fn take(&self) -> Option<Box<dyn Source>> {
        None
    }

    fn give(&self, src: Box<dyn Source>) {
        drop(src);
    }

    fn asked_all(&self) {}
}

/// A test's keeper of the last connection handed back.
#[cfg(any(test, feature = "testkit"))]
#[derive(Default)]
pub struct KeepsOne(std::sync::Mutex<Option<Box<dyn Source>>>);

#[cfg(any(test, feature = "testkit"))]
impl KeptConnections for KeepsOne {
    fn take(&self) -> Option<Box<dyn Source>> {
        self.0.lock().ok()?.take()
    }

    fn give(&self, src: Box<dyn Source>) {
        if let Ok(mut kept) = self.0.lock() {
            *kept = Some(src);
        }
    }

    fn asked_all(&self) {
        drop(self.take());
    }
}

/// The source a question is asked of: its resolved address and the connections the run keeps to it.
#[derive(Clone, Copy)]
pub struct SourceLink<'a> {
    pub url: &'a str,
    pub tls: Option<&'a TlsConfig>,
    pub kept: &'a dyn KeptConnections,
}

impl<'a> SourceLink<'a> {
    /// The source at the resolved `url`, asked outside a run.
    pub fn alone(url: &'a str, tls: Option<&'a TlsConfig>) -> Self {
        let kept = &NothingKept;
        Self { url, tls, kept }
    }

    /// A connection of the engine source `S` that is kept to this source.
    pub fn kept_as<S: Source>(&self) -> Option<S> {
        let kept: Box<dyn std::any::Any> = self.kept.take()?;
        kept.downcast::<S>().ok().map(|src| *src)
    }
}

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

    /// What `rivet init` reads from this engine's catalog and writes in a config for it.
    fn init(&self) -> InitEngine;

    /// A reader connected to a source of this engine at a resolved `url`.
    fn connect(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>>;

    /// A session that answers what an operator asks the server at `source`; it only reads.
    fn server_stats(&self, source: SourceLink<'_>) -> Result<Box<dyn ServerStats>>;

    /// What `columns_from: grants` guarantees on this engine, said at `rivet check` and at the start of a change-stream run.
    fn columns_from_grants_boundary(&self) -> &'static str;

    /// The account's readable columns of each table, read once from the engine that enforces `columns_from: grants`.
    fn resolve_column_grants(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        declared: &HashMap<String, Vec<String>>,
        capture_instance: Option<&str>,
    ) -> Result<ColumnGrants>;

    /// The server's text when `err` is this engine's typed "not yours to read" verdict.
    fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String>;

    /// Refuse a source the capture open would refuse, before the anchor or any snapshot part is written.
    fn refuse_unmet_cdc_prerequisites(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
        drain: DrainMode,
        capture_instance: Option<&str>,
        columns_from_grants: bool,
    ) -> Result<()>;

    /// Ensure the change stream's resume anchor exists.
    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()>;

    /// Refuse a stream that cannot go on from the position its last run left, by the code `run` raises; creates and writes nothing.
    fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> Result<()>;

    /// What the statements logged after the checkpoint of `at` made of the columns of `table`, in their order; empty for an engine whose catalog numbers its columns or that alters none.
    fn logged_alters(
        &self,
        at: &CdcAnchor<'_>,
        table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>>;

    /// Refuse a stream whose unread log or publication tells that a captured table was removed, by the code the run raises; `Ok` where the position or the catalog tells it. Writes nothing.
    fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> Result<()>;

    /// What this engine's change stream does to a captured cell before it is built.
    fn cdc_cell_rules(&self) -> &'static CellRules;

    /// This engine's change stream for `cfg` read from `source`, after the shared open checks passed.
    fn open_change_stream(
        &self,
        source: SourceLink<'_>,
        cfg: &CdcConfig,
        peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>>;

    /// The relation each captured table's baseline snapshot reads, by table; a table the map leaves out reads its own name.
    fn cdc_baseline_reads(
        &self,
        source: SourceLink<'_>,
        export: &str,
        tables: &[String],
        capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>>;

    /// The resume slots this engine keeps on its server, `None` for one that keeps none.
    fn cdc_slots(&self) -> Option<&'static dyn CdcSlots>;

    /// The captured tables of `export` whose change keys this engine guards against mixed key types.
    fn cdc_keyed_tables(&self, config: &Config, export: &ExportConfig) -> Vec<String>;

    /// The key types the `checkpoint` file records for the `keyed` tables.
    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[String],
    ) -> Result<Box<dyn RecordedKeyTypes>>;

    /// The incarnation the source at the resolved `url` lists now for `collection`; `None` on an engine that records none.
    fn collection_incarnation(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        collection: &str,
    ) -> Result<Option<String>>;

    /// This engine's preflight probe of `source`, for `rivet check` and `rivet plan`.
    fn open_export_probe<'a>(&self, source: ProbedSource<'a>) -> Result<Box<dyn ExportProbe + 'a>>;

    /// Refuse, by the code `run` raises, a table of a change stream this engine's log cannot deliver; an engine that finds out at the open answers `Ok`.
    fn refuse_uncapturable_cdc_tables(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<()>;

    /// The readable columns of each named table, as this engine's own catalog answers them for a type report.
    fn readable_columns(
        &self,
        source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>>;

    /// The `schema.table` a change-capture instance emits, or why it is not known; `None` when this engine names no capture instance.
    fn capture_instance_relation(
        &self,
        source: SourceLink<'_>,
        capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>>;
}

/// Why the relation a capture instance emits is not known, and what an operator does about it.
#[derive(Debug)]
pub struct UnresolvedCapture {
    pub why: String,
    pub remedy: &'static str,
}

/// The key types a checkpoint records for the keyed tables of a CDC run, before the source is read.
pub trait RecordedKeyTypes {
    /// Refuse when the source at the resolved `url` already holds a second key type in a keyed table whose rows do not carry the type.
    fn refuse_mixed_on_source(self: Box<Self>, url: &str, tls: Option<&TlsConfig>) -> Result<()>;

    /// The key types a stream that starts over at the resolved `url` records: these with those the source holds now.
    fn as_recorded_anew(
        self: Box<Self>,
        url: &str,
        tls: Option<&TlsConfig>,
    ) -> Result<Box<dyn RecordedKeyTypes>>;

    /// What reads `table` as `select` does and with the type of each key; `None` for a table whose rows do not carry it.
    fn typed_read(&self, table: &str, select: &str) -> Option<crate::sql::Statement>;

    /// Name the key columns among `columns`, those of `table`, by every type the stream delivered so far, whatever the table holds now.
    fn label_keys(&self, table: &str, columns: &mut [TypeMapping]);

    /// The position the baseline rows of a stream anchored at `checkpoint` carry, without the key types recorded beside it.
    fn row_position(&self, checkpoint: &Position) -> String;
}

/// The recorded key types of an engine that guards none: nothing to refuse.
pub struct NoKeyTypes;

impl RecordedKeyTypes for NoKeyTypes {
    fn refuse_mixed_on_source(self: Box<Self>, _url: &str, _tls: Option<&TlsConfig>) -> Result<()> {
        Ok(())
    }

    fn as_recorded_anew(
        self: Box<Self>,
        _url: &str,
        _tls: Option<&TlsConfig>,
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        Ok(self)
    }

    fn typed_read(&self, _table: &str, _select: &str) -> Option<crate::sql::Statement> {
        None
    }

    fn label_keys(&self, _table: &str, _columns: &mut [TypeMapping]) {}

    fn row_position(&self, checkpoint: &Position) -> String {
        checkpoint.json().to_string()
    }
}

/// The last position rivet confirmed on a stream's slot, kept beside the export's checkpoint and read where that file holds none.
pub trait SlotPosition {
    /// The positions rivet recorded, in no order, the furthest being the last; empty when none is recorded or the stream starts anew.
    fn confirmed(&self) -> Result<Vec<Position>>;

    /// Record `position`, asked before the slot is moved to it.
    fn record(&self, position: &Position) -> Result<()>;
}

impl<T: SlotPosition + ?Sized> SlotPosition for std::sync::Mutex<T> {
    fn confirmed(&self) -> Result<Vec<Position>> {
        self.lock().unwrap_or_else(|p| p.into_inner()).confirmed()
    }

    fn record(&self, position: &Position) -> Result<()> {
        self.lock()
            .unwrap_or_else(|p| p.into_inner())
            .record(position)
    }
}

/// The [`SlotPosition`] an open stream keeps for as long as it reads.
#[derive(Clone)]
pub struct KeptSlotPosition(pub std::sync::Arc<dyn SlotPosition + Send + Sync>);

impl std::fmt::Debug for KeptSlotPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeptSlotPosition")
    }
}

/// Where a change stream's resume anchor is ensured: the source, the slot or capture instance, the checkpoint file and the prior-run evidence.
pub struct CdcAnchor<'a> {
    pub source: SourceLink<'a>,
    pub slot: &'a str,
    /// The PostgreSQL publication the slot is read through; `None` is the slot's name.
    pub publication: Option<&'a str>,
    /// The tables the stream captures.
    pub tables: &'a [String],
    pub capture_instance: Option<&'a str>,
    pub checkpoint: Option<&'a Path>,
    /// What rivet confirmed on the slot before; `None` when no state is kept.
    pub position: Option<&'a dyn SlotPosition>,
    pub prior: PriorRun,
    /// The tables whose change keys are guarded and whose baseline is owed: the key types each holds now are recorded with the anchor.
    pub keys_owed: &'a [String],
    /// The stream starts over and reads every table whole after this anchor, so what a kept slot still holds is older than those rows.
    pub anew: bool,
    /// See [`crate::source::cdc::CdcOpts::export_args`].
    pub export_args: Option<&'a str>,
}

/// The resume slots an engine keeps on its server: what a stream asks of them and the statements an operator runs on them.
pub trait CdcSlots: Sync {
    /// Whether `slot` exists.
    fn exists(&self, url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<bool>;

    /// What the stream of `slot` reads once another table stands under a captured name.
    fn over_a_replaced_table(
        &self,
        url: &str,
        slot: &str,
        tls: Option<&TlsConfig>,
    ) -> Result<ReplacedTable>;

    /// Drop `slot`.
    fn drop_slot(&self, url: &str, slot: &str, tls: Option<&TlsConfig>) -> Result<()>;

    /// The statement that drops `slot` by hand.
    fn drop_statement(&self, slot: &str) -> String;

    /// The output plugin a new slot gets.
    fn new_plugin(&self) -> &'static str;

    /// Move the stream's slot to [`CdcSlots::new_plugin`], at the position it holds.
    fn move_to_new_plugin(&self, at: &CdcAnchor<'_>) -> Result<SlotMove>;
}

/// What a slot's stream reads once another table stands under a captured name.
#[derive(Debug, PartialEq, Eq)]
pub enum ReplacedTable {
    /// The new table, by its name; `skip_old` is the statement that moves the slot past the changes of the old one.
    ReadsOn { skip_old: String },
    /// Neither table, for the reason `why`: the slot is made again.
    Unread { why: String },
}

/// What [`CdcSlots::move_to_new_plugin`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotMove {
    /// The slot already has the plugin a new slot gets.
    Already,
    Moved,
}

/// The slots of [`ReadsNothing`]: every read refuses, a replaced table reads on, and a statement names what it is for.
#[cfg(any(test, feature = "testkit"))]
struct UnreadSlots;

#[cfg(any(test, feature = "testkit"))]
impl CdcSlots for UnreadSlots {
    fn exists(&self, _url: &str, _slot: &str, _tls: Option<&TlsConfig>) -> Result<bool> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn over_a_replaced_table(
        &self,
        _url: &str,
        slot: &str,
        _tls: Option<&TlsConfig>,
    ) -> Result<ReplacedTable> {
        let skip_old = format!("SKIP OLD CHANGES OF {slot}");
        Ok(ReplacedTable::ReadsOn { skip_old })
    }

    fn drop_slot(&self, _url: &str, _slot: &str, _tls: Option<&TlsConfig>) -> Result<()> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn drop_statement(&self, slot: &str) -> String {
        format!("DROP SLOT {slot}")
    }

    fn new_plugin(&self) -> &'static str {
        "new"
    }

    fn move_to_new_plugin(&self, _at: &CdcAnchor<'_>) -> Result<SlotMove> {
        Err(test_anyhow!("the test engine reads nothing"))
    }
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

    fn init(&self) -> InitEngine {
        InitEngine {
            introspect_table: |req| {
                let _ = req.cdc;
                Err(test_anyhow!("the test engine reads nothing"))
            },
            scan: |req, _| {
                let _ = req.cdc;
                Err(test_anyhow!("the test engine reads nothing"))
            },
            schema_scope: |_, _| Ok("test schema".to_string()),
            table_scope: crate::source::init::quoted_schema_table,
            header_names_schema: true,
            relation_names_schema: true,
            path_names_schema: false,
            unquoted: crate::source::init::Unquoted::FoldsUpper,
            cdc_baseline: crate::source::init::CdcBaseline::Snapshot,
            cdc_stream: crate::source::init::CdcStream::LogMiner,
            full_reads_table: false,
            table_only: false,
            standby_drains_unbounded: false,
            wide_rows_one_worker: false,
        }
    }

    fn server_stats(&self, _source: SourceLink<'_>) -> Result<Box<dyn ServerStats>> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn connect(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<Box<dyn Source>> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn columns_from_grants_boundary(&self) -> &'static str {
        ""
    }

    fn resolve_column_grants(
        &self,
        _source: SourceLink<'_>,
        _tables: &[String],
        _declared: &HashMap<String, Vec<String>>,
        _capture_instance: Option<&str>,
    ) -> Result<ColumnGrants> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
        None
    }

    fn refuse_unmet_cdc_prerequisites(
        &self,
        _source: SourceLink<'_>,
        _tables: &[String],
        _drain: DrainMode,
        _capture_instance: Option<&str>,
        _columns_from_grants: bool,
    ) -> Result<()> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
        Err(anyhow::Error::uncoded(std::io::Error::other(format!(
            "the test engine reads nothing, keys owed: {:?}, anew: {}",
            anchor.keys_owed, anchor.anew
        ))))
    }

    fn refuse_a_lost_cdc_position(&self, _at: &CdcAnchor<'_>) -> Result<()> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn logged_alters(
        &self,
        _at: &CdcAnchor<'_>,
        _table: crate::sql::TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
        Ok(Vec::new())
    }

    fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> Result<()> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn cdc_cell_rules(&self) -> &'static CellRules {
        &CellRules::AS_READ
    }

    fn open_change_stream(
        &self,
        _source: SourceLink<'_>,
        _cfg: &CdcConfig,
        _peek: PeekBound,
    ) -> Result<Box<dyn ChangeStream>> {
        Err(anyhow::Error::uncoded(std::io::Error::other(
            "the test engine reads nothing",
        )))
    }

    fn cdc_baseline_reads(
        &self,
        _source: SourceLink<'_>,
        _export: &str,
        _tables: &[String],
        _capture_instance: Option<&str>,
    ) -> Result<HashMap<String, String>> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn cdc_slots(&self) -> Option<&'static dyn CdcSlots> {
        use crate::config::capability::EngineCapabilities as _;
        let slots: &'static dyn CdcSlots = &UnreadSlots;
        self.0.0.pins_log_for_reader().then_some(slots)
    }

    /// The captured tables of an engine whose collections are told apart by their incarnation; no other guards its keys.
    fn cdc_keyed_tables(&self, _config: &Config, export: &ExportConfig) -> Vec<String> {
        use crate::config::capability::{EngineCapabilities as _, ProgressIdentity};
        match self.0.0.progress_identity() {
            ProgressIdentity::Incarnation => crate::config::cdc_captured_tables(export),
            ProgressIdentity::Name | ProgressIdentity::Schema => Vec::new(),
        }
    }

    /// The `keyed` tables the `checkpoint` file names in quotes are typed.
    fn recorded_cdc_key_types(
        &self,
        checkpoint: Option<&Path>,
        keyed: &[String],
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let held = checkpoint.and_then(|p| std::fs::read_to_string(p).ok());
        let held = held.unwrap_or_default();
        Ok(Box::new(NamedKeyTypes {
            held,
            keyed: keyed.to_vec(),
        }))
    }

    fn collection_incarnation(
        &self,
        _url: &str,
        _tls: Option<&TlsConfig>,
        _collection: &str,
    ) -> Result<Option<String>> {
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
        _source: SourceLink<'_>,
        tables: &[String],
    ) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn readable_columns(
        &self,
        _source: SourceLink<'_>,
        _tables: &[String],
    ) -> Result<HashMap<String, ReadableColumns>> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    fn capture_instance_relation(
        &self,
        _source: SourceLink<'_>,
        _capture_instance: &str,
    ) -> Option<std::result::Result<String, UnresolvedCapture>> {
        None
    }
}

/// The key types of the test engine: a table whose name stands in quotes in `held` is typed.
#[cfg(any(test, feature = "testkit"))]
struct NamedKeyTypes {
    held: String,
    keyed: Vec<String>,
}

#[cfg(any(test, feature = "testkit"))]
impl RecordedKeyTypes for NamedKeyTypes {
    fn refuse_mixed_on_source(self: Box<Self>, _url: &str, _tls: Option<&TlsConfig>) -> Result<()> {
        Err(test_anyhow!("the test engine reads nothing"))
    }

    /// Every `keyed` table is typed from now on.
    fn as_recorded_anew(
        self: Box<Self>,
        _url: &str,
        _tls: Option<&TlsConfig>,
    ) -> Result<Box<dyn RecordedKeyTypes>> {
        let held = format!("{} {:?}", self.held, self.keyed);
        Ok(Box::new(Self { held, ..*self }))
    }

    fn typed_read(&self, table: &str, select: &str) -> Option<crate::sql::Statement> {
        let typed = self.held.contains(&format!("{table:?}"));
        typed.then(|| crate::sql::Statement::in_test(format!("{select} WITH THE TYPE OF ITS KEY")))
    }

    /// A table whose name stands in quotes after `of many:` in `held` delivered its first column in many types.
    fn label_keys(&self, table: &str, columns: &mut [TypeMapping]) {
        let many = self.held.split_once("of many:").map(|(_, of)| of);
        if many.is_some_and(|of| of.contains(&format!("{table:?}")))
            && let Some(key) = columns.first_mut()
        {
            key.source_native_type = crate::types::KEY_OF_MANY_TYPES.to_string();
        }
    }

    fn row_position(&self, checkpoint: &Position) -> String {
        checkpoint.json().to_string()
    }
}

#[cfg(test)]
mod reads_nothing_tests {
    use crate::config::SourceType;
    use crate::source::Source;
    use crate::source::engine_interface::KeepsOne;
    use crate::source::engine_interface::KeptConnections;
    use crate::source::engine_interface::SourceLink;
    use crate::source::engine_interface::{EngineInterface, ReadsNothing};

    /// A link lends the connection kept to it as the engine's own source.
    #[test]
    fn a_link_lends_its_kept_connection_once() {
        use crate::source::catalog::scripted::ScriptedSource;
        let kept = KeepsOne::default();
        kept.give(Box::new(ScriptedSource::default().context("kept")));
        let (url, tls) = ("postgresql://u@127.0.0.1:1/app", None);
        let link = SourceLink {
            url,
            tls,
            kept: &kept,
        };
        let lent = link.kept_as::<ScriptedSource>();
        let told = lent.and_then(|mut src| src.server_context());
        assert_eq!(told.as_deref(), Some("kept"));
        assert!(link.kept_as::<ScriptedSource>().is_none());
    }

    /// The test engine refuses a grants read and names no capture-instance relation.
    #[test]
    fn the_test_engine_answers_the_load_probe_with_nothing() {
        let engine = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));
        assert!(
            engine
                .readable_columns(
                    SourceLink::alone("postgresql://u@127.0.0.1:1/app", None),
                    &["t".to_string()]
                )
                .is_err()
        );
        assert!(
            engine
                .capture_instance_relation(
                    SourceLink::alone("postgresql://u@127.0.0.1:1/app", None),
                    "ci"
                )
                .is_none()
        );
    }
}
