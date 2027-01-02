//! What `rivet init` reads from and writes for each engine, answered once per engine by [`EngineInterface::init`](super::engine_interface::EngineInterface::init).

use crate::config::TlsConfig;
use crate::error::Result;

pub(crate) mod density;
mod table;

pub use table::*;

/// One `--table` request as an engine's introspection reads it.
pub struct TableRequest<'a> {
    /// The `--tls` posture the connection takes.
    pub tls: Option<&'a TlsConfig>,
    /// The source URL.
    pub url: &'a str,
    /// `--table` as typed.
    pub table: &'a str,
    /// `--schema` as typed.
    pub schema_flag: Option<&'a str>,
    /// The effective schema.
    pub schema: Option<&'a str>,
    /// The table name without its schema.
    pub name: &'a str,
    /// Whether the scaffold asks what CDC can mine.
    pub cdc: bool,
}

/// One whole-schema scan request as an engine's catalog listing reads it.
pub struct ScanRequest<'a> {
    /// The `--tls` posture the connection takes.
    pub tls: Option<&'a TlsConfig>,
    /// The source URL.
    pub url: &'a str,
    /// `--schema` as typed.
    pub schema: Option<&'a str>,
    /// The `--include` / `--exclude` globs.
    pub filter: &'a TableFilter,
    /// Whether the scaffold asks what CDC can mine.
    pub cdc: bool,
}

/// How a name written unquoted resolves in the engine's catalog.
#[derive(Clone, Copy)]
pub enum Unquoted {
    /// Folds to lower case, and only a simple identifier stays itself (PostgreSQL).
    FoldsLower,
    /// Folds to upper case (Oracle).
    FoldsUpper,
    /// Resolves as written.
    AsWritten,
}

/// Where a multi-table CDC stream takes its baseline from.
#[derive(Clone, Copy)]
pub enum CdcBaseline {
    /// The batch exports as paged recipes.
    Recipes,
    /// The batch exports as paged recipes when every table is in `public`.
    RecipesInPublic,
    /// A snapshot of its own.
    Snapshot,
}

/// The stream object a scaffolded CDC export names, with the source prerequisite it states.
#[derive(Clone, Copy)]
pub enum CdcStream {
    /// A binlog replica `server_id`.
    ServerId,
    /// A logical replication slot.
    Slot,
    /// A CDC capture instance.
    CaptureInstance,
    /// LogMiner over supplemental logging.
    LogMiner,
    /// A change stream, which needs no named object.
    ChangeStream,
}

/// The per-engine answers `rivet init` reads: the introspection adapter and the scaffold facts.
#[derive(Clone, Copy)]
pub struct InitEngine {
    /// Reads one `--table`.
    pub introspect_table: fn(&TableRequest<'_>) -> Result<TableInfo>,
    /// Reads every table of a schema scan, collecting the tables whose types could not be read.
    pub scan: fn(&ScanRequest<'_>, &mut Vec<String>) -> Result<Vec<TableInfo>>,
    /// The namespace a schema scan reports, from the URL and `--schema`.
    pub schema_scope: fn(&str, Option<&str>) -> Result<String>,
    /// The scope a single-table discovery reports.
    pub table_scope: fn(&TableInfo) -> String,
    /// The scaffold header names a table outside `public` with its schema.
    pub header_names_schema: bool,
    /// An export addresses a table outside `public` with its schema.
    pub relation_names_schema: bool,
    /// An export path segment of a table outside `public` carries its schema.
    pub path_names_schema: bool,
    /// How an unquoted name resolves.
    pub unquoted: Unquoted,
    /// Where a multi-table CDC stream takes its baseline from.
    pub cdc_baseline: CdcBaseline,
    /// The stream object a CDC export names.
    pub cdc_stream: CdcStream,
    /// A `full` export reads through the `table:` form when the name allows it.
    pub full_reads_table: bool,
    /// `table:` is the only export form.
    pub table_only: bool,
    /// A bounded CDC drain is refused on a standby, so the scaffold drains unbounded there.
    pub standby_drains_unbounded: bool,
    /// Wide rows are read by one worker.
    pub wide_rows_one_worker: bool,
}

/// `table "<schema>"."<table>"`, the discovery scope of one table on an engine that quotes with double quotes.
pub fn quoted_schema_table(info: &TableInfo) -> String {
    format!("table \"{}\".\"{}\"", info.schema, info.table)
}
