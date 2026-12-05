pub(crate) mod batch_controller;
pub(crate) mod cdc;
pub(crate) mod column_grants;
pub(crate) mod json_text;
pub(crate) mod keyset_key;
pub mod mongo;
pub mod mssql;
pub mod mysql;
#[cfg(feature = "oracle")]
pub mod oracle;
pub(crate) mod pg_numeric_wire;
pub mod postgres;
pub(crate) mod query;
#[cfg(test)]
mod statement_truth;
pub(crate) mod value_checksum;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::config::SourceConfig;
use crate::error::Result;
use crate::plan::IncrementalCursorPlan;
use crate::tuning::SourceTuning;
use crate::types::{ColumnOverrides, CursorState, TypeMapping};

pub(crate) use crate::connect::{
    TlsRequiredError, UnreachableTarget, describe_connect_error, is_tls_handshake_failure,
    require_tls_or_loopback, require_url_has_host,
};
pub use crate::error::{StatementDurationTimeout, TlsHandshakeFailed};

/// Summary of a source table relevant to chunked-mode planning.
#[derive(Debug, Clone, Default)]
pub struct TableIntrospection {
    /// Name of the single integer-family PK column, if present and safe to range-chunk.
    pub single_int_pk: Option<String>,
    /// Single-column, NOT NULL, **unique** index columns of the table, PK first then the rest by name (OPT-4).
    pub keyset_keys: Vec<String>,
    /// Unique single-column candidates the delivered type rules out, each with its cause.
    pub refused_keyset_keys: Vec<(String, &'static str)>,
    /// Columns the catalog declares wider than the type the driver delivers.
    pub declared_wider: Vec<(String, keyset_key::Wider)>,
    /// Best-effort row count: PG `reltuples`, MySQL `TABLE_ROWS`.
    pub row_estimate: i64,
    /// Heap-size-per-row in bytes.
    pub avg_row_bytes: Option<i64>,
    /// Names of the table's integer-family columns (PG `int2`/`int4`/`int8`, MySQL `tinyint`…`bigint`, MSSQL `tinyint`/`smallint`/`int`/`bigint`).
    pub int_columns: Vec<String>,
    /// The primary key's columns in key order; filled only when a composite `chunk_by_key` is checked.
    pub primary_key: Vec<String>,
    /// Columns whose type a composite keyset cursor reads; filled only when a composite `chunk_by_key` is checked.
    pub tuple_cursor_columns: Vec<String>,
}

impl TableIntrospection {
    /// The auto-selected keyset key: the primary key's column, else the first usable single-column unique NOT NULL key by name.
    pub fn auto_keyset_key(&self) -> Option<&str> {
        self.keyset_keys.first().map(String::as_str)
    }

    /// Whether `col` is a usable keyset key (single-column, unique, NOT NULL, index-backed).
    pub fn is_usable_keyset_key(&self, col: &str) -> bool {
        self.keyset_keys.iter().any(|k| k == col)
    }

    /// Keep the keyset candidates whose delivered type the cursor advances, recording the cause for each one dropped.
    pub fn admit_keyset_keys(
        &mut self,
        source: crate::config::SourceType,
        mappings: &[TypeMapping],
    ) {
        for key in std::mem::take(&mut self.keyset_keys) {
            match self.keyset_key_refusal(source, mappings, keyset_key::KeyShape::Single, &key) {
                None => self.keyset_keys.push(key),
                Some(cause) => self.refused_keyset_keys.push((key, cause)),
            }
        }
    }

    /// The cause `column`, as the export delivers it, cannot key a keyset seek; `None` when it can.
    fn keyset_key_refusal(
        &self,
        source: crate::config::SourceType,
        mappings: &[TypeMapping],
        shape: keyset_key::KeyShape,
        column: &str,
    ) -> Option<&'static str> {
        keyset_key::column_refusal(
            source,
            mappings,
            seeded!(
                "keyset-key-composite-ignores-the-catalog-fact",
                match shape {
                    keyset_key::KeyShape::Single => &self.declared_wider[..],
                    keyset_key::KeyShape::Composite => &[],
                },
                &self.declared_wider[..]
            ),
            shape,
            column,
        )
    }

    /// The refusal cause recorded for `column`, if `admit_keyset_keys` dropped it.
    pub fn refused_keyset_key(&self, column: &str) -> Option<&'static str> {
        self.refused_keyset_keys
            .iter()
            .find(|(c, _)| c.eq_ignore_ascii_case(column))
            .map(|(_, cause)| *cause)
    }

    /// Whether `key` is the table's primary key in order with every column of a type the tuple cursor reads.
    pub fn is_usable_composite_key(&self, key: &[String]) -> bool {
        key.len() == self.primary_key.len()
            && key
                .iter()
                .zip(&self.primary_key)
                .all(|(k, pk)| k.eq_ignore_ascii_case(pk))
            && key.iter().all(|k| {
                self.tuple_cursor_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(k))
            })
    }

    /// Whether `col` is a known integer-family column.
    pub fn is_integer_column(&self, col: &str) -> bool {
        self.int_columns.iter().any(|c| c.eq_ignore_ascii_case(col))
    }
}

impl TableIntrospection {
    /// Fill the primary key and the tuple-cursor-readable columns of `base` a composite `chunk_by_key` is checked against.
    pub fn read_composite_key(
        &mut self,
        source: crate::config::SourceType,
        src: &mut dyn Source,
        table: &str,
        base: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<()> {
        self.primary_key = src.primary_key(table)?.unwrap_or_default();
        let mappings = src.type_mappings(base, column_overrides)?;
        self.tuple_cursor_columns = mappings
            .iter()
            .filter(|m| m.arrow_type.as_ref().is_some_and(is_tuple_cursor_type))
            .filter(|m| {
                self.keyset_key_refusal(
                    source,
                    &mappings,
                    keyset_key::KeyShape::Composite,
                    &m.column_name,
                )
                .is_none()
            })
            .map(|m| m.column_name.clone())
            .collect();
        Ok(())
    }
}

/// Whether a composite keyset cursor reads and re-binds a value of this type exactly on every engine.
fn is_tuple_cursor_type(t: &arrow::datatypes::DataType) -> bool {
    matches!(
        t,
        arrow::datatypes::DataType::Int16
            | arrow::datatypes::DataType::Int32
            | arrow::datatypes::DataType::Int64
            | arrow::datatypes::DataType::UInt64
            | arrow::datatypes::DataType::Utf8
            | arrow::datatypes::DataType::Date32
            | arrow::datatypes::DataType::FixedSizeBinary(16)
            | arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)
    )
}

/// Receives schema and batches from a source, one at a time.
pub trait BatchSink {
    fn on_schema(&mut self, schema: SchemaRef) -> Result<()>;
    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()>;
    /// A source whose key type is richer than its output column can express reports its own keyset high-water mark here, as a lossless, engine-decodable token.
    fn set_source_cursor(&mut self, _token: String) {}
    /// Reports `n` cells of `column` the source wrote as NULL because the target type cannot hold them.
    fn note_nulled(&mut self, _column: &str, _n: u64) {}
}

/// Read-only inputs for a single export call.
pub struct ExportRequest<'a> {
    /// Already-materialized SQL (after `resolve_query`).
    pub query: &'a str,
    /// The *unwrapped* base query to resolve catalog-dependent type hints from (PostgreSQL `NUMERIC` precision/scale, which the wire protocol omits.
    pub catalog_hint_query: Option<&'a str>,
    pub incremental: Option<&'a IncrementalCursorPlan>,
    pub cursor: Option<&'a CursorState>,
    pub tuning: &'a SourceTuning,
    /// Per-column type declarations from `rivet.yaml` (`exports[].columns:`).
    pub column_overrides: &'a ColumnOverrides,
    /// Keyset (seek) pagination page size (OPT-4).
    pub page_limit: Option<usize>,
    /// The bare source relation this export reads, when it is a `table:` shortcut (`SELECT * FROM <ident>`).
    pub base_relation: Option<&'a str>,
    /// INCLUSIVE upper bound on the keyset key for a parallel keyset worker's range.
    pub upper_bound: Option<&'a str>,
    /// The composite keyset key's columns after `incremental.primary_column`; empty for a single key.
    pub key_rest: &'a [String],
    /// A parallel range worker's page: its composite floor and ceiling may name only the leading key columns.
    pub key_range: bool,
}

impl<'a> ExportRequest<'a> {
    /// A request whose `query` is already the **unwrapped base** form, so catalog type hints resolve directly from it.
    pub fn unwrapped(
        query: &'a str,
        tuning: &'a SourceTuning,
        column_overrides: &'a ColumnOverrides,
    ) -> Self {
        Self {
            query,
            catalog_hint_query: None,
            incremental: None,
            cursor: None,
            tuning,
            column_overrides,
            page_limit: None,
            base_relation: crate::sql::strip_select_star_from(query),
            upper_bound: None,
            key_rest: &[],
            key_range: false,
        }
    }

    /// A request whose `query` is a `SELECT … FROM (<base>) …` **wrapper** that hides the source table (chunked / time-window).
    pub fn wrapped(
        query: &'a str,
        base: &'a str,
        tuning: &'a SourceTuning,
        column_overrides: &'a ColumnOverrides,
    ) -> Self {
        Self {
            query,
            catalog_hint_query: Some(base),
            incremental: None,
            cursor: None,
            tuning,
            column_overrides,
            page_limit: None,
            base_relation: crate::sql::strip_select_star_from(base),
            upper_bound: None,
            key_rest: &[],
            key_range: false,
        }
    }

    /// Resolve catalog type hints from `query` when given.
    pub fn with_catalog_hint_query(mut self, query: Option<&'a str>) -> Self {
        if let Some(q) = query {
            self.catalog_hint_query = Some(q);
        }
        self
    }

    /// Attach the incremental cursor plan (the driver builds the `WHERE cursor > ?
    pub fn with_incremental(mut self, plan: Option<&'a IncrementalCursorPlan>) -> Self {
        self.incremental = plan;
        self
    }

    /// Attach the last committed cursor value the next run resumes after.
    pub fn with_cursor(mut self, cursor: Option<&'a CursorState>) -> Self {
        self.cursor = cursor;
        self
    }

    /// Set the keyset (seek) page size — one bounded `… WHERE key > cursor ORDER BY key LIMIT n` page instead of the unbounded query.
    pub fn with_page_limit(mut self, page_limit: usize) -> Self {
        self.page_limit = Some(page_limit);
        self
    }

    /// Set the INCLUSIVE upper bound on the keyset key — a parallel keyset worker's `(cursor, upper]` range.
    pub fn with_upper_bound(mut self, upper: Option<&'a str>) -> Self {
        self.upper_bound = upper;
        self
    }

    /// Page a composite keyset key: the columns after the lead.
    pub fn with_key_rest(mut self, key_rest: &'a [String]) -> Self {
        self.key_rest = key_rest;
        self
    }

    /// Mark a parallel range worker's page, whose composite floor and ceiling may name only the lead.
    pub fn with_key_range(mut self, key_range: bool) -> Self {
        self.key_range = key_range;
        self
    }
}

/// The harm-counter key PostgreSQL reports `pg_stat_database.temp_bytes` under.
pub(crate) const PG_TEMP_BYTES_KEY: &str = "pg_temp_bytes";

pub trait Source: Send {
    /// The engine this source reads, which the override table is keyed by; `None` for a source that is no engine.
    fn source_type(&self) -> Option<crate::config::SourceType> {
        None
    }

    /// Execute `request.query` and stream batches into `sink`.
    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()>;

    /// Read `collection` only as the incarnation a stored cursor was written against.
    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn query_scalar(&mut self, sql: &str) -> Result<Option<String>>;

    /// [`Source::query_scalar`] cancelled after `statement_timeout_s` seconds (0 = no limit) with the engine's typed statement-timeout error.
    fn query_scalar_within(
        &mut self,
        sql: &str,
        _statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.query_scalar(sql)
    }

    /// Whether the logical replication slot `slot` exists on the server this connection reads; only PostgreSQL has slots.
    fn replication_slot_exists(&mut self, _slot: &str) -> Result<bool> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "replication slots are not supported for this source"
        )
    }

    /// The chunk planner's catalog probe of `qualified_table`, on this connection.
    fn introspect_for_chunking(&mut self, _qualified_table: &str) -> Result<TableIntrospection> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "chunked mode is not supported for this source"
        )
    }

    /// Refuse a table this source's change stream cannot capture whole; the default captures every table.
    fn refuse_unstreamable(&mut self, _table: &str) -> Result<()> {
        Ok(())
    }

    /// The columns of `table` this account may read and the `SELECT` naming only them; `None` without column grants.
    fn readable_columns(&mut self, _table: &str) -> Result<Option<cdc::ReadableColumns>> {
        Ok(None)
    }

    /// Return `TypeMapping` for every column in `query` without fetching rows.
    fn type_mappings(
        &mut self,
        query: &str,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>>;

    /// Whether `column` of `query` may hold NULL as the server describes the statement; `None` when it does not say.
    fn column_nullable(&mut self, _query: &str, _column: &str) -> Result<Option<bool>> {
        Ok(None)
    }

    /// Sample the monotonic FOREIGN-pressure counter for the OPT-2 concurrency governor.
    fn sample_governor_pressure(&mut self) -> Option<u64> {
        None
    }

    /// The Tier-2 source-harm counter snapshot (locks, rows read, buffer misses, temp spills) the pipeline deltas around a run window and stores in `export_harm`.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        None
    }

    /// A best-effort JSON snapshot of the source SERVER's forensic context.
    fn server_context(&mut self) -> Option<String> {
        None
    }

    /// The `datetime2` / `datetimeoffset` / `TIMESTAMP` columns of `table` the catalog declares finer than a microsecond.
    fn finer_than_microsecond_columns(&mut self, _table: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// The `timestamp` columns of the result of `query` the engine describes finer than a microsecond.
    fn finer_than_microsecond_in_query(&mut self, _query: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// The primary key columns of `table` in key order; `None` when it has none or the engine cannot tell.
    fn primary_key(&mut self, _table: &str) -> Result<Option<Vec<String>>> {
        Ok(None)
    }

    /// `(column, full native type)` for `table` where the wire metadata lacks widths and labels (MySQL `COLUMN_TYPE`.
    fn native_column_types(&mut self, _table: &str) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }
}

/// Split a catalog's unit-separator-joined key list; an empty list is no key.
pub(crate) fn split_key_list(joined: Option<String>) -> Option<Vec<String>> {
    non_empty_keys(
        joined?
            .split('\u{1f}')
            .filter(|c| !c.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

/// The refusal for `source.type: oracle` in a build without the `oracle` feature.
#[cfg_attr(feature = "oracle", allow(dead_code))]
pub(crate) fn oracle_feature_missing() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_SOURCE_FEATURE_MISSING,
        "source.type: oracle — this rivet was built without the `oracle` feature".to_string(),
    )
}

/// The refusal every engine's schema probe raises when columns have no safe type mapping.
pub(crate) fn unsafe_mapping_refusal(message: String) -> anyhow::Error {
    crate::error::coded(crate::error::codes::TYPE_UNSAFE_MAPPING, message)
}

/// Whether `err` is an engine's typed verdict that a relation the export reads does not exist.
pub(crate) fn names_a_missing_relation(err: &anyhow::Error) -> bool {
    if seeded!("dropped-source-table-uncoded", true, false) {
        return false;
    }
    if let Some(db) = err
        .chain()
        .find_map(|e| e.downcast_ref::<::postgres::Error>())
        .and_then(::postgres::Error::as_db_error)
    {
        return *db.code() == ::postgres::error::SqlState::UNDEFINED_TABLE;
    }
    if let Some(e) = err.chain().find_map(|e| e.downcast_ref::<::mysql::Error>()) {
        return matches!(e, ::mysql::Error::MySqlError(me) if me.code == 1146);
    }
    let text = format!("{err:#}");
    text.contains("(code: 208,") || text.contains("ORA-00942") || text.contains("ERROR 1146 (")
}

/// `err` as `RIVET_SOURCE_TABLE_NOT_FOUND` when [`names_a_missing_relation`], naming what `export` reads (its `table:`, or the one relation of a simple `query:`).
pub(crate) fn code_a_missing_relation(
    err: anyhow::Error,
    export: &str,
    table: Option<&str>,
    query: Option<&str>,
) -> anyhow::Error {
    let code = crate::error::codes::SOURCE_TABLE_NOT_FOUND;
    if crate::error::code_of(&err) == Some(code) || !names_a_missing_relation(&err) {
        return err;
    }
    let from_query = || {
        let parts = crate::sql::first_relation(query?)?;
        let names: Vec<&str> = parts.iter().map(|p| p.name.as_str()).collect();
        Some(names.join("."))
    };
    let reads = match (table, from_query()) {
        (Some(t), _) => format!("`table: {t}`"),
        (None, Some(t)) => format!("`{t}`, read by its `query:`"),
        (None, None) => "a relation in its `query:`".to_string(),
    };
    err.context(crate::error::CodedError::new(
        code,
        format!(
            "export '{export}': the table it reads does not exist ({reads}). Correct the export's \
             `table:` or `query:`, or remove the export from `exports:` if the table was dropped \
             on purpose"
        ),
    ))
}

/// What `columns_from: grants` guarantees on `engine`, said to the operator at `rivet check` and at the start of a change-stream run.
pub(crate) fn columns_from_grants_boundary(engine: crate::config::SourceType) -> &'static str {
    match engine {
        crate::config::SourceType::Mongo => mongo::column_grants::BOUNDARY,
        crate::config::SourceType::Postgres => postgres::column_grants::BOUNDARY,
        crate::config::SourceType::Mssql => mssql::column_grants::BOUNDARY,
        #[cfg(feature = "oracle")]
        crate::config::SourceType::Oracle => oracle::column_grants::BOUNDARY,
        _ => mysql::column_grants::BOUNDARY,
    }
}

/// The account's readable columns of each table, read once from the engine that enforces `columns_from: grants`.
pub(crate) fn resolve_column_grants(
    engine: crate::config::SourceType,
    url: &str,
    tls: Option<&crate::config::TlsConfig>,
    tables: &[String],
    declared: &std::collections::HashMap<String, Vec<String>>,
    capture_instance: Option<&str>,
) -> crate::error::Result<std::sync::Arc<std::collections::HashMap<String, cdc::ReadableColumns>>> {
    match engine {
        crate::config::SourceType::Oracle => oracle_column_grants(url, tls, tables, declared),
        crate::config::SourceType::Mssql => {
            mssql::column_grants::resolve_grants(url, tls, tables, capture_instance, declared)
        }
        crate::config::SourceType::Postgres => {
            postgres::column_grants::resolve_grants(url, tls, tables, declared)
        }
        crate::config::SourceType::Mongo => {
            mongo::column_grants::resolve_for_tables(url, tls, tables).map(std::sync::Arc::new)
        }
        _ => mysql::cdc::MysqlChangeStream::resolve_grants(url, tls, tables, declared),
    }
}

/// Oracle's grants read, or the refusal of a build without the `oracle` feature.
fn oracle_column_grants(
    url: &str,
    tls: Option<&crate::config::TlsConfig>,
    tables: &[String],
    declared: &std::collections::HashMap<String, Vec<String>>,
) -> crate::error::Result<std::sync::Arc<std::collections::HashMap<String, cdc::ReadableColumns>>> {
    #[cfg(feature = "oracle")]
    {
        oracle::column_grants::resolve_grants(url, tls, tables, declared)
    }
    #[cfg(not(feature = "oracle"))]
    {
        let _ = (url, tls, tables, declared);
        Err(oracle_feature_missing())
    }
}

pub(crate) use crate::connect::driver_runtime;

/// A key column list, or `None` when the table has no key.
pub(crate) fn non_empty_keys(cols: Vec<String>) -> Option<Vec<String>> {
    (!cols.is_empty()).then_some(cols)
}

/// The production bridge — LIVE-ONLY BY CONSTRUCTION, and deliberately not unit-tested.
impl crate::tuning::PressureSource for Box<dyn Source> {
    fn sample(&mut self) -> Option<u64> {
        Source::sample_governor_pressure(self.as_mut())
    }
}

pub fn create_source(config: &SourceConfig) -> Result<Box<dyn Source>> {
    let url = config.resolve_url()?;
    warn_if_tls_disabled(config);
    connect(
        config.source_type,
        url.expose(),
        config.tls.as_ref(),
        config.mongo.as_ref(),
    )
}

/// Connect to a `source_type` source at a resolved `url` — the one engine switch every connection goes through.
pub fn connect(
    source_type: crate::config::SourceType,
    url: &str,
    tls: Option<&crate::config::TlsConfig>,
    mongo: Option<&crate::config::MongoConfig>,
) -> Result<Box<dyn Source>> {
    use crate::config::SourceType;
    Ok(match source_type {
        SourceType::Postgres => Box::new(postgres::PostgresSource::connect_with_tls(url, tls)?),
        SourceType::Mysql => Box::new(mysql::MysqlSource::connect_with_tls(url, tls)?),
        SourceType::Mssql => Box::new(mssql::MssqlSource::connect_with_tls(url, tls)?),
        #[cfg(feature = "oracle")]
        SourceType::Oracle => Box::new(oracle::OracleSource::connect_with_tls(url, tls)?),
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => return Err(crate::source::oracle_feature_missing()),
        SourceType::Mongo => Box::new(mongo::MongoSource::connect(url, tls, mongo)?),
    })
}

/// The marker a [`FirstBatchProbe`] ends the export with once a batch has been built.
#[derive(Debug)]
struct ProbeDone;

impl std::fmt::Display for ProbeDone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("first batch built")
    }
}

impl std::error::Error for ProbeDone {}

/// A sink that ends the export after the first converted batch, which it judges as the destination sinks do.
struct FirstBatchProbe<'a> {
    declared: &'a ColumnOverrides,
}

impl BatchSink for FirstBatchProbe<'_> {
    fn on_schema(&mut self, _schema: SchemaRef) -> Result<()> {
        Ok(())
    }

    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        refuse_unrepresentable_values(batch, |c| self.declared.contains_key(c))?;
        Err(anyhow::Error::new(ProbeDone))
    }
}

/// Refuses a batch the destination would write wrongly: a decimal wider than its column, and text declared `json` that is not JSON.
pub(crate) fn refuse_unrepresentable_values(
    batch: &RecordBatch,
    declared: impl Fn(&str) -> bool,
) -> Result<()> {
    refuse_decimal_overflow(batch)?;
    refuse_non_json(batch, declared)
}

/// Whether `err` is the override table's refusal of a `columns:` pair.
fn is_wire_mismatch(err: &anyhow::Error) -> bool {
    crate::error::code_of(err)
        .is_some_and(|c| c.id == crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
}

/// Turns the internal "no builder" stop of a zero-row build for a `columns:` override into the coded usage refusal naming the cause and the remedy.
pub(crate) fn refuse_unbuildable_override<T>(
    engine: &str,
    column: &str,
    declared: &crate::types::RivetType,
    zero_row_build: Result<T>,
) -> Result<()> {
    use crate::types::{RivetType, TimeUnit};
    let Err(e) = zero_row_build else {
        return Ok(());
    };
    if crate::error::code_of(&e) != Some(crate::error::codes::INTERNAL_TYPE_BUILDER) {
        return Ok(());
    }
    let remedy = match declared {
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone,
        } => {
            let us = if timezone.is_some() {
                "timestamp_tz"
            } else {
                "timestamp"
            };
            format!("declare `{us}` (microseconds), or remove the override")
        }
        RivetType::Decimal { .. } => "its precision is above 38; declare the column's own `decimal(p,s)` with p <= 38 (see the source column definition), or remove the override".into(),
        _ => "declare a type the reader supports for this column, or remove the override".into(),
    };
    crate::rivet_bail!(
        crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
        "{engine}: column `{column}` is declared {} by a `columns:` override, a type the {engine} \
         reader cannot build; {remedy}",
        declared.label()
    )
}

/// Whether `err` of the first-row probe is a refusal the run raises too: the pair code or the value code.
fn is_probe_refusal(err: &anyhow::Error) -> bool {
    crate::error::code_of(err).is_some_and(|c| {
        seeded!("check-override-wire-not-refused", false, true)
            && (c.id == crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id
                || c.id == crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE.id)
    })
}

/// What orders the one-row probe: a key that is the table's whole order, else the columns to order by, and the columns the source cannot order whose value the probe reads without ordering by.
#[derive(Debug, Default, PartialEq)]
struct ProbeOrder<'a> {
    key: Vec<&'a str>,
    columns: Vec<&'a str>,
    unorderable: Vec<&'a str>,
}

/// The override table's engine for a configured source type.
pub(crate) fn override_engine_of(
    t: crate::config::SourceType,
) -> crate::types::override_table::Engine {
    use crate::config::SourceType as S;
    use crate::types::override_table::Engine as E;
    match t {
        S::Postgres => E::Postgres,
        S::Mysql => E::Mysql,
        S::Mssql => E::Mssql,
        S::Oracle => E::Oracle,
        S::Mongo => E::Mongo,
    }
}

/// The probe's order: the table's key, else the overridden columns whose pair reads the value (all the orderable overridden columns when none does), the other orderable columns only when a read column cannot be ordered or no overridden one can; `None` with no override.
fn probe_order<'a>(
    source_type: crate::config::SourceType,
    detected: &'a [crate::types::TypeMapping],
    overrides: &ColumnOverrides,
    key: &'a [String],
) -> Option<ProbeOrder<'a>> {
    if overrides.is_empty() {
        return None;
    }
    let orderable =
        |m: &&crate::types::TypeMapping| query::is_sortable(source_type, &m.source_native_type);
    let reads = |m: &&crate::types::TypeMapping| {
        overrides.get(&m.column_name).is_some_and(|t| {
            crate::types::override_table::reads_values(
                override_engine_of(source_type),
                &m.source_native_type,
                &m.rivet_type,
                t,
            )
        })
    };
    let (mut read, mut unorderable): (Vec<&str>, Vec<&str>) = (Vec::new(), Vec::new());
    for m in detected.iter().filter(reads) {
        if orderable(&m) {
            read.push(m.column_name.as_str());
        } else {
            unorderable.push(m.column_name.as_str());
        }
    }
    if read.is_empty() && unorderable.is_empty() {
        read = detected
            .iter()
            .filter(|m| overrides.contains_key(&m.column_name))
            .filter(orderable)
            .map(|m| m.column_name.as_str())
            .collect();
    }
    read.sort_unstable();
    unorderable.sort_unstable();
    let has = |k: &String| detected.iter().any(|m| m.column_name == *k);
    if !key.is_empty() && key.iter().all(has) {
        let key = key.iter().map(String::as_str).collect();
        return Some(ProbeOrder {
            key,
            columns: Vec::new(),
            unorderable,
        });
    }
    let rest = detected
        .iter()
        .filter(orderable)
        .map(|m| m.column_name.as_str())
        .filter(|c| !read.contains(c) && (read.is_empty() || !unorderable.is_empty()));
    let columns = read.iter().copied().chain(rest).collect();
    Some(ProbeOrder {
        key: Vec::new(),
        columns,
        unorderable,
    })
}

/// Names on the log the columns a probe read a value of without ordering by them.
fn warn_unorderable(order: &ProbeOrder<'_>) {
    if !order.unorderable.is_empty() {
        log::warn!(
            "override check: column(s) {} cannot be ordered by the source, so `check` reads their value only on the first row in the order of {}; a later row that no override accepts is refused by the run alone",
            order.unorderable.join(", "),
            if order.key.is_empty() {
                "the other columns"
            } else {
                "the table's key"
            }
        );
    }
}

/// The key columns of `table` that order the probe row, none when it has no key or the source cannot read it.
fn probe_key(src: &mut dyn Source, table: Option<&str>) -> Vec<String> {
    let Some(t) = table else {
        return Vec::new();
    };
    match src.primary_key(t) {
        Ok(key) => key.unwrap_or_default(),
        Err(e) => {
            log::warn!(
                "the override probe could not read the primary key of `{t}` ({e:#}); it orders the probe row by the overridden columns instead"
            );
            Vec::new()
        }
    }
}

/// Returns the run's refusal for a `columns:` override; `table` is the relation the query reads whole, whose key orders the probe.
pub(crate) fn refuse_override_wire_mismatch(
    src: &mut dyn Source,
    source_type: crate::config::SourceType,
    base_query: &str,
    column_overrides: &ColumnOverrides,
    table: Option<&str>,
) -> Result<()> {
    if column_overrides.is_empty() {
        return Ok(());
    }
    if let Err(e) = src.type_mappings(base_query, column_overrides) {
        if is_wire_mismatch(&e) {
            return Err(e);
        }
        log::warn!(
            "override check: the source could not type the export's columns ({e:#}), so the declared types were not checked against it before the run"
        );
    }
    if source_type == crate::config::SourceType::Mongo {
        return Ok(());
    }
    let detected = match src.type_mappings(base_query, &ColumnOverrides::new()) {
        Ok(detected) => detected,
        Err(e) => {
            log::warn!(
                "override check: the source could not type the export's own columns ({e:#}), so no row was read to check the declared values; the run still refuses a value no override accepts"
            );
            return Ok(());
        }
    };
    let key = probe_key(src, table);
    let Some(order) = probe_order(source_type, &detected, column_overrides, &key) else {
        return Ok(());
    };
    warn_unorderable(&order);
    let probe = query::first_row_probe_sql(source_type, base_query, &order.key, &order.columns);
    let tuning = SourceTuning::from_config(None);
    let request = ExportRequest::wrapped(&probe, base_query, &tuning, column_overrides);
    let mut sink = FirstBatchProbe {
        declared: column_overrides,
    };
    let err = match src.export(&request, &mut sink) {
        Ok(()) => return Ok(()),
        Err(e) => e,
    };
    if err.chain().any(|c| c.downcast_ref::<ProbeDone>().is_some()) {
        return Ok(());
    }
    if is_probe_refusal(&err) {
        return Err(err);
    }
    log::warn!(
        "override check: the probe query failed ({err:#}), so no row was read to check the declared values; the run still refuses a value no override accepts"
    );
    Ok(())
}

/// Pre-allocation per-value size guard, shared by every engine's `arrow_convert`.
pub(crate) fn value_within_ceiling(
    column: &str,
    len: usize,
    max_value_bytes: Option<usize>,
) -> Result<()> {
    if let Some(limit) = max_value_bytes
        && len > limit
    {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_TOO_LARGE,
            "column '{}' has a single value of {:.1} MB, exceeding the \
             per-value ceiling of {} MB. One oversized cell can OOM the process regardless of \
             batch size. Raise `tuning.max_value_mb` (or set it to 0 to disable the guard) if \
             this value is expected.",
            column,
            len as f64 / (1024.0 * 1024.0),
            limit / (1024 * 1024),
        );
    }
    Ok(())
}

/// Refuses a batch whose decimal column holds a value wider than the column's declared precision, naming the column and the decimal.
pub(crate) fn refuse_decimal_overflow(batch: &RecordBatch) -> Result<()> {
    use arrow::array::{Decimal128Array, Decimal256Array};
    use arrow::datatypes::DataType;
    let schema = batch.schema();
    for (field, col) in schema.fields().iter().zip(batch.columns()) {
        let (precision, scale, fits) = match field.data_type() {
            DataType::Decimal128(p, s) => (
                *p,
                *s,
                col.as_any()
                    .downcast_ref::<Decimal128Array>()
                    .map(|a| a.validate_decimal_precision(*p)),
            ),
            DataType::Decimal256(p, s) => (
                *p,
                *s,
                col.as_any()
                    .downcast_ref::<Decimal256Array>()
                    .map(|a| a.validate_decimal_precision(*p)),
            ),
            _ => continue,
        };
        if let Some(Err(e)) = fits {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                "column `{}` holds a value that does not fit decimal({precision},{scale}) ({e}) — rivet \
                 refuses rather than writing a wrong number. Declare a wider `decimal(p,s)`, or remove the override.",
                field.name()
            );
        }
    }
    Ok(())
}

/// Refuses a batch whose `columns:`-declared `json` column holds text that is not JSON, naming the column and the text remedy.
pub(crate) fn refuse_non_json(batch: &RecordBatch, declared: impl Fn(&str) -> bool) -> Result<()> {
    use arrow::array::AsArray;
    use arrow::datatypes::DataType;
    if !seeded!("json-override-unvalidated", false, true) {
        return Ok(());
    }
    let schema = batch.schema();
    for (field, col) in schema.fields().iter().zip(batch.columns()) {
        if field.extension_type_name() != Some("arrow.json") || !declared(field.name()) {
            continue;
        }
        let texts: Box<dyn Iterator<Item = Option<&str>>> = match field.data_type() {
            DataType::Utf8 => Box::new(col.as_string::<i32>().iter()),
            DataType::LargeUtf8 => Box::new(col.as_string::<i64>().iter()),
            _ => continue,
        };
        if texts.flatten().any(|t| !json_text::is_json_text(t)) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                "column `{}` is declared `json` but holds a value that is not JSON — rivet refuses \
                 rather than writing a column no JSON reader can open. {}",
                field.name(),
                crate::types::text_remedy(field.name())
            );
        }
    }
    Ok(())
}

/// The keyset keys among a table's single-column unique-index columns, given as (column, is the primary key).
pub(crate) fn keyset_keys_primary_first(columns: &[(String, bool)]) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    for primary in [true, false] {
        let mut class: Vec<&String> = columns
            .iter()
            .filter(|(col, is_primary)| *is_primary == primary && !keys.contains(col))
            .map(|(col, _)| col)
            .collect();
        if seeded!("keyset-key-by-catalog-order", false, true) {
            class.sort();
            class.dedup();
        }
        keys.extend(class.into_iter().cloned());
    }
    keys
}

#[cfg(test)]
mod driver_runtime_tests {
    #[test]
    fn a_process_out_of_descriptors_is_an_environment_stop_not_an_internal_error() {
        let emfile = std::io::Error::from_raw_os_error(24);
        let err = super::driver_runtime("mssql", Err(emfile)).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_RUNTIME_UNAVAILABLE")
        );
        assert!(
            matches!(crate::error::classify_exit(&err), 1 | 2),
            "exit {}: running out of descriptors is the environment, not a bug",
            crate::error::classify_exit(&err)
        );
        assert!(format!("{err:#}").starts_with("mssql: tokio runtime build failed: "));
    }
}

#[cfg(test)]
mod keyset_key_order_tests {
    use super::keyset_keys_primary_first;

    #[test]
    fn the_primary_key_comes_first_and_a_column_is_listed_once() {
        let cols = |list: &[(&str, bool)]| -> Vec<(String, bool)> {
            list.iter().map(|(c, p)| (c.to_string(), *p)).collect()
        };
        let keys = |list: &[(&str, bool)]| keyset_keys_primary_first(&cols(list));
        assert_eq!(keys(&[("email", false), ("id", true)]), ["id", "email"]);
        assert_eq!(keys(&[("id", true), ("email", false)]), ["id", "email"]);
        assert_eq!(keys(&[("a", false), ("b", false)]), ["a", "b"]);
        assert_eq!(
            keys(&[("id", false), ("ext_id", false)]),
            keys(&[("ext_id", false), ("id", false)]),
            "the catalog's return order never decides the key"
        );
        assert_eq!(keys(&[("id", false), ("ext_id", false)]), ["ext_id", "id"]);
        assert_eq!(
            keys(&[("b", true), ("a", true), ("z", false)]),
            ["a", "b", "z"],
            "each class is ordered by name"
        );
        assert_eq!(
            keys(&[("id", false), ("id", true), ("id", false)]),
            ["id"],
            "a column under two unique indexes is one key"
        );
        assert!(keys(&[]).is_empty());
    }
}

#[cfg(test)]
mod key_list_tests {
    use super::split_key_list;

    #[test]
    fn a_joined_key_splits_in_key_order_and_an_empty_one_is_no_key() {
        assert_eq!(
            split_key_list(Some("tenant\u{1f}id".into())),
            Some(vec!["tenant".to_string(), "id".to_string()])
        );
        assert_eq!(
            split_key_list(Some("a,b".into())),
            Some(vec!["a,b".to_string()])
        );
        assert_eq!(split_key_list(Some(String::new())), None);
        assert_eq!(split_key_list(None), None);
    }
}

#[cfg(test)]
mod value_ceiling_tests {
    use super::value_within_ceiling;

    #[test]
    fn sec_value_ceiling_pre_alloc_over_limit_errors() {
        let err = value_within_ceiling("payload", 2 * 1024 * 1024, Some(1024 * 1024)).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("per-value ceiling"), "got: {msg}");
        assert!(msg.contains("payload"), "names the column: {msg}");
    }

    #[test]
    fn sec_value_ceiling_pre_alloc_at_or_under_limit_ok() {
        assert!(value_within_ceiling("c", 1024 * 1024, Some(1024 * 1024)).is_ok());
        assert!(value_within_ceiling("c", 0, Some(1024 * 1024)).is_ok());
    }

    #[test]
    fn sec_value_ceiling_pre_alloc_disabled_never_errors() {
        assert!(value_within_ceiling("c", usize::MAX, None).is_ok());
    }
}

/// One-time nudge to enable TLS when the current config connects in plaintext.
pub(crate) fn warn_if_tls_disabled(config: &SourceConfig) {
    let enforced = config.tls.as_ref().is_some_and(|t| t.mode.is_enforced());
    if enforced {
        return;
    }
    if config
        .resolve_url()
        .is_ok_and(|u| host_is_loopback(u.expose()))
    {
        return;
    }
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        log::warn!(
            "source: TLS is not enforced — credentials and result rows cross the network in plaintext. \
             Add `source.tls.mode: verify-full` (with `ca_file:` if your CA is private — not yet supported for Oracle) to enable transport security."
        );
    });
}

pub(crate) use crate::config::url::{host_is_loopback, url_tls};

/// Batch positional-mapping guard: every engine's batch decoder indexes wire rows by the RESOLVE-time column order (`SELECT *` is positional at the protocol level), so a DDL slipping between chunk reads (parallel-worker idle gaps, a chunk retry on a fresh connection) would misalign values silently.
pub(crate) fn verify_wire_columns(expected: &[&str], wire: &[&str]) -> anyhow::Result<()> {
    if expected.len() != wire.len()
        || expected
            .iter()
            .zip(wire)
            .any(|(e, w)| !e.eq_ignore_ascii_case(w))
    {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_COLUMNS_CHANGED_UNDER_READ,
            "the source returned columns [{}] but this export resolved [{}] — the table's \
             schema changed while the export was running (a DDL mid-export). Re-run the \
             export: a fresh run resolves the new schema.",
            wire.join(", "),
            expected.join(", "),
        );
    }
    Ok(())
}

#[cfg(test)]
mod wire_guard_tests {
    use super::verify_wire_columns;

    #[test]
    fn verify_wire_columns_catches_every_drift_shape() {
        let ok = verify_wire_columns(&["id", "a", "b"], &["id", "a", "b"]);
        assert!(ok.is_ok());
        assert!(verify_wire_columns(&["id", "A"], &["ID", "a"]).is_ok());
        assert!(verify_wire_columns(&["id", "a", "b"], &["id", "b"]).is_err());
        assert!(verify_wire_columns(&["id", "b"], &["id", "b", "c"]).is_err());
        assert!(verify_wire_columns(&["id", "a", "b"], &["id", "b", "a"]).is_err());
        let err = verify_wire_columns(&["id", "a"], &["id"]).unwrap_err();
        assert!(err.to_string().contains("schema changed"));
    }
}

#[cfg(test)]
mod introspection_tests {
    use super::TableIntrospection;

    #[test]
    fn is_integer_column_is_case_insensitive() {
        let intro = TableIntrospection {
            int_columns: vec!["id".into(), "user_id".into()],
            ..Default::default()
        };
        assert!(intro.is_integer_column("id"));
        assert!(intro.is_integer_column("ID"));
        assert!(intro.is_integer_column("User_Id"));
        assert!(!intro.is_integer_column("name"));
    }
}

#[cfg(test)]
mod column_grants_dispatch_tests {
    use super::resolve_column_grants;
    use crate::config::SourceType;
    use std::collections::HashMap;

    fn refusal(engine: SourceType, url: &str) -> String {
        let tables = vec!["orders".to_string()];
        let err = resolve_column_grants(engine, url, None, &tables, &HashMap::new(), None)
            .expect_err("an unreachable source refuses");
        format!("{err:#}").to_lowercase()
    }

    /// The grants of each engine are read by that engine's reader, so an unreachable server is named by its own driver.
    #[test]
    fn the_grants_are_read_by_the_engine_that_enforces_them() {
        let mysql = refusal(SourceType::Mysql, "mysql://u:p@127.0.0.1:1/app");
        assert!(!mysql.contains("driver: oracle"), "{mysql}");
        let oracle = refusal(SourceType::Oracle, "oracle://u:p@127.0.0.1:1/app");
        assert!(oracle.contains("driver: oracle"), "{oracle}");
        let postgres = refusal(SourceType::Postgres, "postgresql://u:p@127.0.0.1:1/app");
        assert!(
            postgres.contains("error connecting to server"),
            "{postgres}"
        );
        let mssql = refusal(SourceType::Mssql, "sqlserver://u:p@127.0.0.1:1/app");
        assert!(mssql.contains("driver: mssql"), "{mssql}");
    }

    /// Each engine says its own boundary, and PostgreSQL's names the change stream as a client-side projection.
    #[test]
    fn each_engine_says_its_own_boundary() {
        let say = |e| super::columns_from_grants_boundary(e);
        assert!(say(SourceType::Postgres).contains("PostgreSQL change stream"));
        assert_ne!(say(SourceType::Postgres), say(SourceType::Mysql));
        assert_ne!(say(SourceType::Postgres), say(SourceType::Mongo));
        assert!(say(SourceType::Mssql).contains("SQL Server change stream"));
        assert_ne!(say(SourceType::Mssql), say(SourceType::Mysql));
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    /// The shared source seams: a missing build feature, the unsafe-mapping refusal every engine raises, the per-value ceiling, and a column list that changed under the read.
    #[test]
    fn the_shared_source_refusals_carry_their_codes() {
        let err = oracle_feature_missing();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_FEATURE_MISSING", 1);
        let err = unsafe_mapping_refusal("2 column(s) have no safe Rivet mapping".into());
        crate::error::assert_coded(&err, "RIVET_TYPE_UNSAFE_MAPPING", 1);
        let err = value_within_ceiling("c", 2, Some(1)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_TOO_LARGE", 1);
        let err = verify_wire_columns(&["a"], &["b"]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ", 2);
    }
}

#[cfg(test)]
mod missing_relation_tests {
    use super::{code_a_missing_relation, names_a_missing_relation};

    /// A real `postgres::Error` carrying `sqlstate`, from a server that answers every statement with it.
    fn pg_error(sqlstate: &'static str) -> anyhow::Error {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        let (url, queries) = answering_server(Answer::Error(sqlstate));
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let err = client
            .query("SELECT 1", &[])
            .expect_err("the server refuses every statement");
        drop(client);
        drop(queries);
        anyhow::Error::new(err)
    }

    fn mysql_error(code: u16, message: &str) -> anyhow::Error {
        anyhow::Error::new(::mysql::Error::MySqlError(::mysql::MySqlError {
            state: "42S02".to_string(),
            message: message.to_string(),
            code,
        }))
    }

    /// The driver's rendering as the SQL Server and Oracle sources lift it: a coded string.
    fn rendered(text: &str) -> anyhow::Error {
        crate::error::coded(crate::error::codes::SOURCE_QUERY_FAILED, text.to_string())
    }

    #[test]
    fn each_engines_verdict_for_a_missing_relation_is_coded_and_no_other_is() {
        let cases: Vec<(&str, anyhow::Error, bool)> = vec![
            ("postgres 42P01", pg_error("42P01"), true),
            ("postgres 42703", pg_error("42703"), false),
            (
                "mysql 1146",
                mysql_error(1146, "Table 'rivet.drop_probe_b' doesn't exist"),
                true,
            ),
            (
                "mysql 1054",
                mysql_error(1054, "Unknown column 'totl' in 'field list'"),
                false,
            ),
            (
                "mssql 208",
                rendered(
                    "mssql: query failed: Token error: 'Invalid object name 'drop_probe_b'.' on \
                     server x executing  on line 1 (code: 208, state: 1, class: 16)",
                ),
                true,
            ),
            (
                "mssql 207",
                rendered(
                    "mssql: query failed: Token error: 'Invalid column name 'totl'.' on server \
                     x executing  on line 1 (code: 207, state: 1, class: 16)",
                ),
                false,
            ),
            (
                "oracle ORA-00942",
                rendered(
                    "oracle: OracleError { code: 942, message: \"ORA-00942: table or view does \
                     not exist\" }",
                ),
                true,
            ),
            (
                "oracle ORA-00904",
                rendered(
                    "oracle: OracleError { code: 904, message: \"ORA-00904: \\\"TOTL\\\": \
                     invalid identifier\" }",
                ),
                false,
            ),
            (
                "a wrapper that re-rendered the MySQL error",
                rendered(
                    "page 3: MySqlError { ERROR 1146 (42S02): Table 'rivet.t' doesn't exist }",
                ),
                true,
            ),
            (
                "a network error",
                anyhow::anyhow!("connection reset by peer"),
                false,
            ),
        ];
        for (what, err, missing) in cases {
            assert_eq!(names_a_missing_relation(&err), missing, "{what}: {err:#}");
            let coded = code_a_missing_relation(err, "orders", Some("drop_probe_b"), None);
            let code = crate::error::error_code(&coded);
            if missing {
                assert_eq!(code, Some("RIVET_SOURCE_TABLE_NOT_FOUND"), "{what}");
                assert_eq!(crate::error::classify_exit(&coded), 1, "{what}: {coded:#}");
                let text = format!("{coded:#}");
                assert!(
                    text.starts_with(
                        "export 'orders': the table it reads does not exist (`table: drop_probe_b`)"
                    ) && text.contains("remove the export from `exports:`"),
                    "{what}: {text}"
                );
            } else {
                assert_ne!(
                    code,
                    Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
                    "{what}: {coded:#}"
                );
            }
        }
    }

    #[test]
    fn a_query_export_is_named_by_the_relation_its_query_reads_and_is_not_coded_twice() {
        let gone = || mysql_error(1146, "Table 'rivet.drop_probe_b' doesn't exist");
        let init_shape = "SELECT `id`, `v`\nFROM `drop_probe_b`";
        let once = code_a_missing_relation(gone(), "o", None, Some(init_shape));
        let twice = code_a_missing_relation(once, "o", None, Some(init_shape));
        let text = format!("{twice:#}");
        assert_eq!(
            text.matches("the table it reads does not exist").count(),
            1,
            "{text}"
        );
        assert!(
            text.starts_with(
                "export 'o': the table it reads does not exist (`drop_probe_b`, read by its `query:`)"
            ),
            "{text}"
        );
        let joined =
            code_a_missing_relation(gone(), "o", None, Some("SELECT 1 FROM a JOIN b ON 1 = 1"));
        assert!(
            format!("{joined:#}").contains("(a relation in its `query:`)"),
            "a query with no single relation names none: {joined:#}"
        );
    }
}

#[cfg(test)]
mod override_probe_tests {
    use super::*;
    use crate::config::SourceType;
    use crate::error::{CodedError, codes};
    use crate::types::RivetType;
    use arrow::datatypes::Schema;
    use std::sync::Arc;

    #[derive(Default)]
    struct Scripted {
        fail: Option<crate::error::Code>,
        table_fail: Option<crate::error::Code>,
        seen: Vec<(String, Option<String>)>,
        sink_stopped: Option<bool>,
        key: Vec<String>,
        native: &'static str,
    }

    impl Source for Scripted {
        fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
            self.seen.push((
                request.query.to_string(),
                request.catalog_hint_query.map(str::to_string),
            ));
            if let Some(code) = self.fail {
                return Err(anyhow::Error::new(CodedError::new(code, "scripted")));
            }
            let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
            let stopped = sink.on_batch(&batch);
            self.sink_stopped = Some(stopped.is_err());
            stopped
        }

        fn query_scalar(&mut self, _sql: &str) -> Result<Option<String>> {
            Ok(None)
        }

        fn primary_key(&mut self, _table: &str) -> Result<Option<Vec<String>>> {
            Ok((!self.key.is_empty()).then(|| self.key.clone()))
        }

        fn type_mappings(&mut self, _q: &str, o: &ColumnOverrides) -> Result<Vec<TypeMapping>> {
            match self.table_fail {
                Some(code) if !o.is_empty() => {
                    Err(anyhow::Error::new(CodedError::new(code, "table")))
                }
                _ => Ok(vec![TypeMapping::from_source(
                    &crate::types::SourceColumn::simple(
                        "a",
                        if self.native.is_empty() {
                            "text"
                        } else {
                            self.native
                        },
                        true,
                    ),
                    RivetType::Text,
                )]),
            }
        }
    }

    fn overrides() -> ColumnOverrides {
        ColumnOverrides::from([("a".to_string(), RivetType::Int64)])
    }

    #[test]
    fn the_runs_wire_refusal_is_returned_with_its_code() {
        let mut src = Scripted {
            fail: Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH),
            ..Default::default()
        };
        let err = refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &overrides(),
            None,
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
        );
    }

    #[test]
    fn a_value_refusal_of_the_probe_is_returned_with_its_code() {
        let mut src = Scripted {
            fail: Some(codes::SOURCE_VALUE_UNREPRESENTABLE),
            ..Default::default()
        };
        let err = refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &overrides(),
            None,
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_VALUE_UNREPRESENTABLE.id)
        );
    }

    #[test]
    fn any_other_failure_of_the_probe_is_no_verdict() {
        let mut src = Scripted {
            fail: Some(codes::SOURCE_QUERY_FAILED),
            ..Default::default()
        };
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &overrides(),
            None,
        )
        .unwrap();
    }

    #[test]
    fn the_probe_reads_one_row_of_the_export_query_and_stops_after_the_first_batch() {
        let mut src = Scripted::default();
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &overrides(),
            None,
        )
        .unwrap();
        assert_eq!(
            src.seen,
            vec![(
                query::first_row_probe_sql(SourceType::Postgres, "SELECT 1", &[], &["a"]),
                Some("SELECT 1".to_string())
            )]
        );
        assert_eq!(src.sink_stopped, Some(true));
    }

    /// An engine that does not override the catalog read declares no column finer than a microsecond.
    #[test]
    fn a_source_without_the_catalog_read_declares_no_finer_column() {
        let mut src = Scripted::default();
        assert_eq!(
            src.finer_than_microsecond_columns("t").unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn no_override_or_a_document_source_reads_nothing() {
        let mut src = Scripted {
            fail: Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH),
            ..Default::default()
        };
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &ColumnOverrides::new(),
            None,
        )
        .unwrap();
        refuse_override_wire_mismatch(&mut src, SourceType::Mongo, "{}", &overrides(), None)
            .unwrap();
        assert_eq!(src.seen.len(), 0);
    }

    #[test]
    fn the_tables_refusal_stops_check_on_every_engine_before_any_row_is_read() {
        for engine in [SourceType::Postgres, SourceType::Mongo] {
            let mut src = Scripted {
                table_fail: Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH),
                ..Default::default()
            };
            let err =
                refuse_override_wire_mismatch(&mut src, engine, "SELECT 1", &overrides(), None)
                    .unwrap_err();
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
            );
            assert!(src.seen.is_empty());
        }
    }

    #[test]
    fn any_other_failure_of_the_catalog_read_falls_through_to_the_row_probe() {
        let mut src = Scripted {
            table_fail: Some(codes::SOURCE_QUERY_FAILED),
            ..Default::default()
        };
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT 1",
            &overrides(),
            None,
        )
        .unwrap();
        assert_eq!(src.seen.len(), 1);
    }

    /// An override whose pair the table decides by its types still reads the first row, ordered by the overridden column, as one that reads the value does.
    #[test]
    fn a_pair_the_table_decides_still_reads_the_first_row_in_its_order() {
        for declared in [RivetType::Text, RivetType::Json] {
            let mut src = Scripted::default();
            let same = ColumnOverrides::from([("a".to_string(), declared.clone())]);
            refuse_override_wire_mismatch(&mut src, SourceType::Postgres, "SELECT 1", &same, None)
                .unwrap();
            assert_eq!(
                src.seen,
                vec![(
                    query::first_row_probe_sql(SourceType::Postgres, "SELECT 1", &[], &["a"]),
                    Some("SELECT 1".to_string())
                )],
                "{declared:?}"
            );
        }
    }

    fn text_column(c: &str, native: &str) -> TypeMapping {
        TypeMapping::from_source(
            &crate::types::SourceColumn::simple(c, native, true),
            RivetType::Text,
        )
    }

    /// With no key the probe orders by the overridden columns that read a value, sorted by name, and by the other orderable columns only when a read column cannot be ordered; that column is named apart.
    #[test]
    fn the_probe_orders_by_the_read_columns_sorted_then_the_rest() {
        let int = TypeMapping::from_source(
            &crate::types::SourceColumn::simple("i", "int", true),
            RivetType::Int64,
        );
        let detected = [
            text_column("z", "varchar"),
            int,
            text_column("b", "varchar"),
            text_column("untouched", "varchar"),
            text_column("l", "ntext"),
        ];
        let declared = ColumnOverrides::from([
            ("z".to_string(), RivetType::Int64),
            ("b".to_string(), RivetType::Json),
            ("i".to_string(), RivetType::Int32),
            ("l".to_string(), RivetType::Json),
        ]);
        let order = probe_order(SourceType::Mssql, &detected, &declared, &[]).unwrap();
        assert_eq!(order.columns, vec!["b", "z", "i", "untouched"]);
        assert_eq!(order.unorderable, vec!["l"]);
        assert!(order.key.is_empty());
        let mysql = probe_order(SourceType::Mysql, &detected, &declared, &[]).unwrap();
        assert_eq!(mysql.columns, vec!["b", "l", "z"]);
        assert!(mysql.unorderable.is_empty());
        let geometric = [text_column("loc", "point"), text_column("code", "text")];
        let code = ColumnOverrides::from([("code".to_string(), RivetType::Int64)]);
        let pg = probe_order(SourceType::Postgres, &geometric, &code, &[]).unwrap();
        assert_eq!(pg.columns, vec!["code"]);
        assert!(pg.unorderable.is_empty());
        assert_eq!(
            probe_order(
                SourceType::Postgres,
                &detected,
                &ColumnOverrides::new(),
                &[]
            ),
            None
        );
    }

    /// With no read column the probe orders by the orderable overridden columns sorted by name, and by the other orderable columns only when none of those is orderable.
    #[test]
    fn the_probe_orders_by_the_overridden_columns_when_none_reads_a_value() {
        let detected = [
            text_column("z", "varchar"),
            text_column("b", "varchar"),
            text_column("untouched", "varchar"),
            text_column("l", "ntext"),
        ];
        let text = |cs: &[&str]| -> ColumnOverrides {
            cs.iter()
                .map(|c| (c.to_string(), RivetType::Text))
                .collect()
        };
        let order =
            probe_order(SourceType::Mssql, &detected, &text(&["z", "b", "l"]), &[]).unwrap();
        assert_eq!(order.columns, vec!["b", "z"]);
        assert!(order.unorderable.is_empty());
        let order = probe_order(SourceType::Mssql, &detected, &text(&["l"]), &[]).unwrap();
        assert_eq!(order.columns, vec!["z", "b", "untouched"]);
        let key = vec!["untouched".to_string()];
        let order = probe_order(SourceType::Mssql, &detected, &text(&["b"]), &key).unwrap();
        assert_eq!(order.key, vec!["untouched"]);
        assert!(order.columns.is_empty());
    }

    /// A table's key whole in the output is the probe's only order; a key some column of is missing is not used.
    #[test]
    fn the_probe_orders_by_the_tables_key_when_the_query_returns_it() {
        let detected = [text_column("id", "varchar"), text_column("c", "varchar")];
        let declared = ColumnOverrides::from([("c".to_string(), RivetType::Int64)]);
        let key = vec!["id".to_string()];
        let order = probe_order(SourceType::Postgres, &detected, &declared, &key).unwrap();
        assert_eq!(order.key, vec!["id"]);
        assert!(order.columns.is_empty());
        let missing = vec!["id".to_string(), "gone".to_string()];
        let order = probe_order(SourceType::Postgres, &detected, &declared, &missing).unwrap();
        assert!(order.key.is_empty());
        assert_eq!(order.columns, vec!["c"]);
    }

    /// The probe of a table with a key orders by that key alone; with no key it orders by the columns.
    #[test]
    fn the_probe_reads_the_first_row_in_key_order_of_a_whole_table() {
        let mut src = Scripted {
            key: vec!["a".to_string()],
            ..Default::default()
        };
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            "SELECT * FROM t",
            &overrides(),
            Some("t"),
        )
        .unwrap();
        assert_eq!(
            src.seen[0].0,
            query::first_row_probe_sql(SourceType::Postgres, "SELECT * FROM t", &["a"], &[])
        );
        let mut keyless = Scripted::default();
        refuse_override_wire_mismatch(
            &mut keyless,
            SourceType::Postgres,
            "SELECT * FROM t",
            &overrides(),
            Some("t"),
        )
        .unwrap();
        assert_eq!(
            keyless.seen[0].0,
            query::first_row_probe_sql(SourceType::Postgres, "SELECT * FROM t", &[], &["a"])
        );
    }

    /// A column the source cannot order is still read on the probe row, and the probe says so.
    #[test]
    fn an_unorderable_column_alone_is_still_probed_on_the_first_row() {
        let mut src = Scripted {
            native: "long_raw",
            ..Default::default()
        };
        refuse_override_wire_mismatch(&mut src, SourceType::Oracle, "SELECT 1", &overrides(), None)
            .unwrap();
        assert_eq!(src.seen.len(), 1);
        assert!(!src.seen[0].0.contains("ORDER BY"), "{}", src.seen[0].0);
    }

    #[test]
    fn the_probe_marker_names_itself() {
        assert_eq!(ProbeDone.to_string(), "first batch built");
    }

    fn internal_stop() -> Result<()> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_TYPE_BUILDER,
            "no builder for Arrow Timestamp(Nanosecond, None)"
        )
    }

    /// A nanosecond override with no builder is a coded usage refusal naming the column, the type and the remedy.
    #[test]
    fn a_nanosecond_override_without_a_builder_is_refused_with_its_remedy() {
        use crate::types::{RivetType, TimeUnit};
        let ns = |timezone: Option<String>| RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone,
        };
        let err =
            refuse_unbuildable_override("mysql", "ts", &ns(None), internal_stop()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        assert_eq!(
            err.to_string(),
            "mysql: column `ts` is declared timestamp(nanosecond) by a `columns:` override, a type the mysql reader cannot build; declare `timestamp` (microseconds), or remove the override"
        );
        let err =
            refuse_unbuildable_override("mysql", "ts", &ns(Some("UTC".into())), internal_stop())
                .unwrap_err();
        assert!(
            err.to_string()
                .contains("declare `timestamp_tz` (microseconds)")
        );
    }

    /// A decimal override past precision 38 names the cause and the rule for the operator's own declaration, for every precision and scale a config can hold.
    #[test]
    fn a_wide_decimal_override_without_a_builder_names_the_cause_and_the_rule() {
        for (precision, scale) in [(50u8, 2i8), (50, 40), (50, -2), (39, 0), (76, 76)] {
            let err = refuse_unbuildable_override(
                "mssql",
                "d",
                &crate::types::RivetType::Decimal { precision, scale },
                internal_stop(),
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
            assert_eq!(
                err.to_string(),
                format!(
                    "mssql: column `d` is declared decimal({precision},{scale}) by a `columns:` override, a type the mssql reader cannot build; its precision is above 38; declare the column's own `decimal(p,s)` with p <= 38 (see the source column definition), or remove the override"
                )
            );
        }
    }

    /// A successful build and any other failure pass through the guard untouched.
    #[test]
    fn a_built_override_and_other_failures_pass_the_guard() {
        let rivet = crate::types::RivetType::Int32;
        refuse_unbuildable_override("mysql", "n", &rivet, Ok(())).unwrap();
        let other = crate::error::coded(codes::SOURCE_OVERRIDE_WIRE_MISMATCH, "kept");
        refuse_unbuildable_override::<()>("mysql", "n", &rivet, Err(other)).unwrap();
        refuse_unbuildable_override::<()>("mysql", "n", &rivet, Err(anyhow::anyhow!("plain")))
            .unwrap();
    }
}

#[cfg(test)]
mod grants_boundary_tests {
    use crate::config::SourceType;

    /// The boundary a MongoDB source states is its own, and each engine states one.
    #[test]
    fn each_engine_that_enforces_grants_states_its_own_boundary() {
        let mongo = super::columns_from_grants_boundary(SourceType::Mongo);
        let mysql = super::columns_from_grants_boundary(SourceType::Mysql);
        assert!(
            mongo.contains("view") && !mysql.contains("view"),
            "{mongo}\n{mysql}"
        );
        assert!(!mysql.is_empty() && mongo != mysql && !mongo.contains("xyzzy"));
    }
}

#[cfg(test)]
mod json_declared_tests {
    use super::refuse_non_json;
    use arrow::array::{ArrayRef, LargeStringArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use arrow_schema::extension::Json;
    use std::sync::Arc;

    fn batch(json: bool, ty: DataType, values: &[Option<&str>]) -> RecordBatch {
        let mut field = Field::new("v", ty.clone(), true);
        if json {
            field = field.with_extension_type(Json::default());
        }
        let col: ArrayRef = match ty {
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(values.to_vec())),
            _ => Arc::new(StringArray::from(values.to_vec())),
        };
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col]).unwrap()
    }

    fn run(b: &RecordBatch, declared: &[&str]) -> crate::error::Result<()> {
        refuse_non_json(b, |c| declared.contains(&c))
    }

    #[test]
    fn a_declared_json_column_holding_text_that_is_not_json_is_refused_by_code() {
        for bad in [
            "abc",
            "",
            " ",
            "{'a':1}",
            r#"{"a":1}x"#,
            "[1,",
            "\u{1}\u{2}",
            "NaN",
            "0102",
        ] {
            for ty in [DataType::Utf8, DataType::LargeUtf8] {
                let err = run(&batch(true, ty, &[Some("1"), Some(bad)]), &["v"]).unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
                let said = format!("{err:#}");
                for want in [
                    "column `v` is declared `json` but holds a value that is not JSON",
                    "Declare `v: text` under `columns:`",
                ] {
                    assert!(said.contains(want), "{bad:?}: {said}");
                }
                assert!(
                    !said.contains(bad) || bad.len() < 2,
                    "the refusal never prints the value"
                );
            }
        }
    }

    #[test]
    fn json_text_of_every_kind_and_null_pass() {
        let ok = [
            Some("{}"),
            Some(r#"{"a":[1,2,{"b":null}]}"#),
            Some("[]"),
            Some("5"),
            Some("-1.5e3"),
            Some(r#""x""#),
            Some("true"),
            Some("null"),
            Some("1e999"),
            Some(" [1, 2] "),
            Some("\"\u{e9}\u{65e5}\""),
            None,
        ];
        assert!(run(&batch(true, DataType::Utf8, &ok), &["v"]).is_ok());
    }

    #[test]
    fn only_a_declared_arrow_json_column_is_read() {
        let garbage = [Some("abc")];
        run(&batch(true, DataType::Utf8, &garbage), &[]).unwrap();
        run(&batch(true, DataType::Utf8, &garbage), &["w"]).unwrap();
        run(&batch(false, DataType::Utf8, &garbage), &["v"]).unwrap();
        run(&batch(false, DataType::LargeUtf8, &garbage), &["v"]).unwrap();
        assert!(run(&batch(true, DataType::Utf8, &garbage), &["v"]).is_err());
    }

    /// The probe judges its one batch as a destination sink does: text declared `json` that is not JSON and a decimal wider than its column end it with the sink's code, any other batch ends it with the probe's own stop.
    #[test]
    fn the_probe_judges_its_batch_as_the_sink_does() {
        use super::{BatchSink, FirstBatchProbe, ProbeDone};
        use crate::types::{ColumnOverrides, RivetType};
        use arrow::array::Decimal128Array;
        let declared = ColumnOverrides::from([("v".to_string(), RivetType::Json)]);
        let mut probe = FirstBatchProbe {
            declared: &declared,
        };
        let bad = batch(true, DataType::Utf8, &[Some("abc")]);
        let err = probe.on_batch(&bad).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        let good = batch(true, DataType::Utf8, &[Some("{}")]);
        let err = probe.on_batch(&good).unwrap_err();
        assert!(err.downcast_ref::<ProbeDone>().is_some(), "{err:#}");
        let wide: ArrayRef = Arc::new(
            Decimal128Array::from(vec![123_456_i128])
                .with_precision_and_scale(3, 0)
                .unwrap(),
        );
        let field = Field::new("d", wide.data_type().clone(), true);
        let b = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![wide]).unwrap();
        let err = probe.on_batch(&b).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    }
}
