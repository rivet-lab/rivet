pub(crate) mod at_fault;
pub(crate) mod batch_controller;
pub(crate) mod catalog;
pub(crate) mod cdc;
pub(crate) mod column_grants;
pub(crate) mod cursor_plan;
pub(crate) mod engine_interface;
pub(crate) mod init;
pub(crate) mod interval_iso;
pub(crate) mod json_text;
pub(crate) mod key_landing;
pub(crate) mod keyset_key;
pub(crate) mod partition_bucket;
pub(crate) mod preflight;
pub(crate) mod query;
pub(crate) mod schema_build;
pub(crate) mod server_rows;
pub(crate) mod server_stats;
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod statement_truth;
pub(crate) mod value_checksum;

use crate::scalar::to_f64;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::config::SourceConfig;
use crate::error::Result;
pub use crate::sql::CursorEdge;
use crate::sql::{Statement, TableName};
use crate::tuning::SourceTuning;
use crate::types::{ColumnOverrides, CursorState, TypeMapping};
use cursor_plan::IncrementalCursorPlan;

pub(crate) use crate::config::dial::require_url_has_host;

/// Summary of a source table relevant to chunked-mode planning.
#[derive(Debug, Clone, Default)]
pub struct TableIntrospection {
    /// Name of the single integer-family column of the declared primary key, for ranges; its values may repeat, and the run refuses a NULL among them.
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
        stored: &[TypeMapping],
    ) {
        for key in std::mem::take(&mut self.keyset_keys) {
            match self.keyset_key_refusal(
                source,
                (mappings, stored),
                keyset_key::KeyShape::Single,
                &key,
            ) {
                None => self.keyset_keys.push(key),
                Some(cause) => self.refused_keyset_keys.push((key, cause)),
            }
        }
    }

    /// The cause `column`, as the export delivers it, cannot key a keyset seek; `None` when it can.
    fn keyset_key_refusal(
        &self,
        source: crate::config::SourceType,
        (mappings, stored): (&[TypeMapping], &[TypeMapping]),
        shape: keyset_key::KeyShape,
        column: &str,
    ) -> Option<&'static str> {
        keyset_key::column_refusal(
            source,
            mappings,
            stored,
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
        table: TableName<'_>,
        base: &Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<()> {
        self.primary_key = catalog::primary_key_or_empty(src.catalog(), table)?;
        let mappings = src.catalog().type_mappings(base, column_overrides)?;
        let keys: Vec<&str> = self.primary_key.iter().map(String::as_str).collect();
        let stored = stored_mappings(src, base, column_overrides, &keys)?;
        self.tuple_cursor_columns = mappings
            .iter()
            .filter(|m| m.arrow_type.as_ref().is_some_and(is_tuple_cursor_type))
            .filter(|m| {
                self.keyset_key_refusal(
                    source,
                    (&mappings, &stored),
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

/// The columns of `query` under their own types where `overrides` declares one of `keys` another type; empty where it does not.
pub fn stored_mappings(
    src: &mut dyn Source,
    query: &Statement,
    overrides: &ColumnOverrides,
    keys: &[&str],
) -> Result<Vec<TypeMapping>> {
    let declared = overrides.keys().any(|name| {
        let column = name.rsplit('.').next().unwrap_or(name);
        keys.iter().any(|key| key.eq_ignore_ascii_case(column))
    });
    if !declared {
        return Ok(Vec::new());
    }
    src.catalog().type_mappings(query, &ColumnOverrides::new())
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
    fn set_source_cursor(&mut self, token: String);
    /// Reports `n` cells of `column` the source wrote as NULL because the target type cannot hold them.
    fn note_nulled(&mut self, column: &str, n: u64);
}

/// The columns of a read the source declares finer than a microsecond.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Finer {
    pub timestamps: Vec<String>,
    pub times: Vec<String>,
}

impl Finer {
    /// The timestamps and the times.
    pub fn all(&self) -> Vec<String> {
        [self.timestamps.as_slice(), self.times.as_slice()].concat()
    }
}

/// The columns of a read, typed under the declared types given, none for the source's own.
pub type TypedBy<'a> = &'a dyn Fn(&ColumnOverrides) -> Result<Vec<crate::types::TypeMapping>>;

/// What a read tells of its own columns before its first row.
pub struct Described<'a> {
    pub typed: TypedBy<'a>,
    /// `None` when the source could not say.
    pub finer: Option<Finer>,
}

/// What the run says to the columns a read describes; a refusal ends the read with no row taken.
pub type Judge<'a> = &'a dyn Fn(Described<'_>) -> Result<()>;

/// Read-only inputs for a single export call.
#[derive(Clone, Copy)]
pub struct ExportRequest<'a> {
    /// Already-materialized SQL (after `resolve_query`).
    pub query: &'a Statement,
    /// The *unwrapped* base query to resolve catalog-dependent type hints from (PostgreSQL `NUMERIC` precision/scale, which the wire protocol omits.
    pub catalog_hint_query: Option<&'a Statement>,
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
    /// Read one row at the edge of what the cursor column holds instead of the rows past `cursor`.
    pub edge: Option<CursorEdge>,
    /// Hears the read's own description of its columns before the first row.
    pub judge: Option<Judge<'a>>,
}

impl<'a> ExportRequest<'a> {
    /// The cursor, fallback or key part the read seeks by that `column` names, as the read spells it.
    fn sought(&self, column: &str) -> Option<&'a str> {
        let plan = self.incremental;
        let cursor = plan.map(|p| p.primary_column.as_str());
        let fallback = plan.and_then(|p| p.fallback_column.as_deref());
        let rest = self.key_rest.iter().map(String::as_str);
        let mut all = cursor.into_iter().chain(fallback).chain(rest);
        all.find(|c| c.eq_ignore_ascii_case(column))
    }

    /// A request whose `query` is already the **unwrapped base** form, so catalog type hints resolve directly from it.
    pub fn unwrapped(
        query: &'a Statement,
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
            edge: None,
            judge: None,
        }
    }

    /// A request whose `query` is a `SELECT … FROM (<base>) …` **wrapper** that hides the source table (chunked / time-window).
    pub fn wrapped(
        query: &'a Statement,
        base: &'a Statement,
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
            edge: None,
            judge: None,
        }
    }

    /// Tell the run what the read describes, when it listens.
    pub fn tell(&self, typed: TypedBy<'_>, finer: Option<Finer>) -> Result<()> {
        match self.judge {
            Some(judge) => judge(Described { typed, finer }),
            None => Ok(()),
        }
    }

    /// The same request, its description heard by `judge`.
    pub fn judged_by<'b>(&'b self, judge: Judge<'b>) -> ExportRequest<'b> {
        ExportRequest {
            judge: Some(judge),
            ..*self
        }
    }

    /// Resolve catalog type hints from `query` when given.
    pub fn with_catalog_hint_query(mut self, query: Option<&'a Statement>) -> Self {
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

    /// Read the one row at `edge` of the cursor column.
    pub fn with_edge(mut self, edge: CursorEdge) -> Self {
        self.edge = Some(edge);
        self
    }

    /// Mark a parallel range worker's page, whose composite floor and ceiling may name only the lead.
    pub fn with_key_range(mut self, key_range: bool) -> Self {
        self.key_range = key_range;
        self
    }
}

/// The harm-counter key PostgreSQL reports `pg_stat_database.temp_bytes` under.
pub const PG_TEMP_BYTES_KEY: &str = "pg_temp_bytes";

/// How a source whose keys SQL cannot seek cuts a parallel keyset read; keys are the tokens its own cursor carries.
pub trait KeySampler {
    /// The highest key of `relation` past `anchor` now, asked within `limit_s` seconds (0 = no limit); `None` when there is none.
    fn key_ceiling(
        &mut self,
        relation: &str,
        anchor: Option<&str>,
        limit_s: u64,
    ) -> Result<Option<String>>;

    /// At most `parts - 1` ordered keys that cut `relation` past `floor` up to `ceil` into ranges of about equal rows, read within `limit_s` seconds (0 = no limit).
    fn key_bounds(
        &mut self,
        relation: &str,
        parts: usize,
        floor: Option<&str>,
        ceil: Option<&str>,
        limit_s: u64,
    ) -> Result<Vec<String>>;

    /// The incarnation of `relation` this source reads, for the workers to pin; `None` before it has listed one.
    fn read_incarnation(&self, relation: &str) -> Option<String>;
}

pub trait Source: Send + std::any::Any {
    /// What this source's engine knows about its column types, as the override table asks it.
    fn types(&self) -> &'static dyn crate::types::EngineTypes;

    /// Execute `request.query` and stream batches into `sink`.
    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()>;

    /// Read `collection` only as the incarnation a stored cursor was written against.
    fn pin_incarnation(&mut self, collection: &str, incarnation: &str);

    /// The engine's own sampler of its key space; `None` where SQL seeks sample it.
    fn key_sampler(&mut self) -> Option<&mut dyn KeySampler>;

    /// The first cell of `sql`'s first row, under the lock limit and the question limit [`Source::limit_statements`] put on this source.
    fn query_scalar(&mut self, sql: &Statement) -> Result<Option<String>>;

    /// [`Source::query_scalar`] cancelled after `statement_timeout_s` seconds (0 = no limit) with the engine's typed statement-timeout error.
    fn query_scalar_within(
        &mut self,
        sql: &Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>>;

    /// Put `limits` on every question asked of this source from now on, the description of a query and [`Source::query_scalar`]; an export brings its own.
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()>;

    /// Leave this connection as a new one would be for the next export (no limits, pins or facts of the last one, its counters told to the server) and say whether it can be used again, after a question to the server when `ask`; `false` asks the caller to close it.
    fn renew(&mut self, ask: bool) -> bool;

    /// Whether the logical replication slot `slot` exists on the server this connection reads; only PostgreSQL has slots.
    fn replication_slot_exists(&mut self, slot: &str) -> Result<bool>;

    /// The chunk planner's catalog probe of `qualified_table`, on this connection.
    fn introspect_for_chunking(
        &mut self,
        qualified_table: TableName<'_>,
    ) -> Result<TableIntrospection>;

    /// Refuse a table this source's change stream cannot capture whole; an engine that captures every table answers `Ok(())`.
    fn refuse_unstreamable(&mut self, table: TableName<'_>) -> Result<()>;

    /// The catalog this source answers check, plan and run from.
    fn catalog(&mut self) -> &mut dyn catalog::Catalog;

    /// Sample the monotonic FOREIGN-pressure counter for the OPT-2 concurrency governor.
    fn sample_governor_pressure(&mut self) -> Option<u64>;

    /// The Tier-2 source-harm counter snapshot (locks, rows read, buffer misses, temp spills) the pipeline deltas around a run window and stores in `export_harm`.
    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>>;

    /// A best-effort JSON snapshot of the source SERVER's forensic context.
    fn server_context(&mut self) -> Option<String>;
}

/// Split a catalog's unit-separator-joined key list; an empty list is no key.
pub fn split_key_list(joined: Option<String>) -> Option<Vec<String>> {
    non_empty_keys(
        joined?
            .split('\u{1f}')
            .filter(|c| !c.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

/// The refusal for `source.type: oracle` in a build without the `oracle` feature.
pub fn oracle_feature_missing() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::CONFIG_SOURCE_FEATURE_MISSING,
        "source.type: oracle — this rivet was built without the `oracle` feature".to_string(),
    )
}

/// The refusal every engine's schema probe raises when columns have no safe type mapping.
pub fn unsafe_mapping_refusal(message: String) -> anyhow::Error {
    crate::error::coded(crate::error::codes::TYPE_UNSAFE_MAPPING, message)
}

/// Whether `err` is an engine's typed verdict that a relation the export reads does not exist.
pub fn names_a_missing_relation(err: &anyhow::Error) -> bool {
    if seeded!("dropped-source-table-uncoded", true, false) {
        return false;
    }
    crate::error::absent_object(err) == Some(crate::error::AbsentObject::Relation)
}

/// The SOURCE_TABLE_NOT_FOUND refusal of `err` for `export`, naming what it reads (its `table:`, or the one relation of a simple `query:`).
pub fn missing_relation_refusal(
    err: anyhow::Error,
    export: &str,
    table: Option<&str>,
    query: Option<&str>,
) -> anyhow::Error {
    if crate::error::code_of(&err) == Some(crate::error::codes::SOURCE_TABLE_NOT_FOUND) {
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
        crate::error::codes::SOURCE_TABLE_NOT_FOUND,
        format!(
            "export '{export}': the table it reads does not exist ({reads}). Correct the export's \
             `table:` or `query:`, or remove the export from `exports:` if the table was dropped \
             on purpose"
        ),
    ))
}

/// `err` as `RIVET_SOURCE_TABLE_NOT_FOUND` when [`names_a_missing_relation`], naming what `export` reads (its `table:`, or the one relation of a simple `query:`).
pub fn code_a_missing_relation(
    err: anyhow::Error,
    export: &str,
    table: Option<&str>,
    query: Option<&str>,
) -> anyhow::Error {
    let code = crate::error::codes::SOURCE_TABLE_NOT_FOUND;
    if crate::error::code_of(&err) == Some(code) || !names_a_missing_relation(&err) {
        return err;
    }
    missing_relation_refusal(err, export, table, query)
}

/// An uncoded read failure as `RIVET_SOURCE_QUERY_FAILED`, the code `rivet check` gives a refused statement, with the failure kept in the chain for its retry verdict; a coded one passes unchanged.
pub fn code_read_failure(err: anyhow::Error) -> anyhow::Error {
    let coded = crate::error::named_code(&err).is_some();
    if seeded!("refused-read-uncoded-on-run", true, coded) {
        return err;
    }
    err.context(crate::error::CodedError::new(
        crate::error::codes::SOURCE_QUERY_FAILED,
        "the source refused the read",
    ))
}

/// The sink [`read_export`] hands the source, remembering whether the sink itself failed.
struct WatchedSink<'a> {
    sink: &'a mut dyn BatchSink,
    failed: bool,
}

impl BatchSink for WatchedSink<'_> {
    fn on_schema(&mut self, schema: SchemaRef) -> Result<()> {
        let r = self.sink.on_schema(schema);
        self.failed |= r.is_err();
        r
    }

    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let r = self.sink.on_batch(batch);
        self.failed |= r.is_err();
        r
    }

    fn set_source_cursor(&mut self, token: String) {
        self.sink.set_source_cursor(token);
    }

    fn note_nulled(&mut self, column: &str, n: u64) {
        self.sink.note_nulled(column, n);
    }
}

/// The export read every pipeline path calls: [`Source::export`] into `sink`, a failure of the source coded by [`code_read_failure`], one the sink or the request's judge raised returned as it is.
pub fn read_export(
    src: &mut dyn Source,
    request: &ExportRequest<'_>,
    sink: &mut dyn BatchSink,
) -> Result<()> {
    let mut watched = WatchedSink {
        sink,
        failed: false,
    };
    let refused = std::cell::Cell::new(false);
    let judge = |described: Described<'_>| match request.judge {
        Some(judge) => judge(described).inspect_err(|_| refused.set(true)),
        None => Ok(()),
    };
    match src.export(&request.judged_by(&judge), &mut watched) {
        Err(e) if !watched.failed && !refused.get() => Err(code_read_failure(e)),
        other => other,
    }
}

/// A key column list, or `None` when the table has no key.
pub fn non_empty_keys(cols: Vec<String>) -> Option<Vec<String>> {
    (!cols.is_empty()).then_some(cols)
}

/// A reader of the source `config` names, its URL resolved, connected through `engine`.
pub(crate) fn create_source(
    engine: &dyn engine_interface::EngineInterface,
    config: &SourceConfig,
) -> Result<Box<dyn Source>> {
    let url = config.resolve_url()?;
    warn_if_tls_disabled(config);
    engine.connect(url.expose(), config.tls.as_ref(), config.mongo.as_ref())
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

impl crate::error::Coded for ProbeDone {
    fn code(&self) -> crate::error::Code {
        crate::error::codes::INTERNAL_SOURCE_INVARIANT
    }
}

/// A sink that ends the export after the first converted batch.
struct FirstBatchProbe;

impl BatchSink for FirstBatchProbe {
    fn set_source_cursor(&mut self, _token: String) {}

    fn note_nulled(&mut self, _column: &str, _n: u64) {}

    fn on_schema(&mut self, _schema: SchemaRef) -> Result<()> {
        Ok(())
    }

    fn on_batch(&mut self, _batch: &RecordBatch) -> Result<()> {
        Err(anyhow::Error::new(ProbeDone))
    }
}

/// Whether `err` is the override table's refusal of a `columns:` pair.
fn is_wire_mismatch(err: &anyhow::Error) -> bool {
    crate::error::code_of(err)
        .is_some_and(|c| c.id == crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
}

/// Turns the internal "no builder" stop of a zero-row build for a `columns:` override into the coded usage refusal naming the cause and the remedy.
pub fn refuse_unbuildable_override<T>(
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
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Float32
        | RivetType::Float64
        | RivetType::Date
        | RivetType::Time { .. }
        | RivetType::Timestamp { .. }
        | RivetType::String
        | RivetType::Text
        | RivetType::Binary
        | RivetType::Json
        | RivetType::Uuid
        | RivetType::Enum
        | RivetType::Interval
        | RivetType::List { .. }
        | RivetType::Unsupported { .. } => "declare a type the reader supports for this column, or remove the override".into(),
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

/// The primary key that orders the first-row probe of `relation`; empty when there is none to order by.
fn probe_order(src: &mut dyn Source, relation: Option<&str>) -> Vec<String> {
    let Some(relation) = relation.map(crate::sql::TableName::written) else {
        return Vec::new();
    };
    catalog::primary_key_or_empty(src.catalog(), relation).unwrap_or_else(|e| {
        log::debug!(target: "rivet::source", "override probe of `{relation}` is unordered: {e:#}");
        Vec::new()
    })
}

/// Returns the run's refusal for a `columns:` override over `base_query`, the whole of `relation` when it names one.
pub fn refuse_override_wire_mismatch(
    src: &mut dyn Source,
    source_type: crate::config::SourceType,
    relation: Option<&str>,
    base_query: &Statement,
    column_overrides: &ColumnOverrides,
) -> Result<()> {
    if column_overrides.is_empty() {
        return Ok(());
    }
    if let Err(e) = src.catalog().type_mappings(base_query, column_overrides) {
        if is_wire_mismatch(&e) {
            return Err(e);
        }
        log::debug!(target: "rivet::source", "override table probe ended without a verdict: {e:#}");
    }
    let Ok(dialect) = crate::sql::dialect::SqlEngine::try_from(source_type) else {
        return Ok(());
    };
    let key = probe_order(src, relation);
    let probe = crate::sql::first_row_sql(dialect, base_query, &key);
    let tuning = SourceTuning::from_config(None);
    let request = ExportRequest::wrapped(&probe, base_query, &tuning, column_overrides);
    let err = match src.export(&request, &mut FirstBatchProbe) {
        Ok(()) => return Ok(()),
        Err(e) => e,
    };
    if is_probe_refusal(&err) {
        return Err(err);
    }
    log::debug!(target: "rivet::source", "override probe ended without a wire verdict: {err:#}");
    Ok(())
}

/// An array of what `read` makes of each of `rows`, NULL where it says `None`.
pub fn primitive_column<T: arrow::datatypes::ArrowPrimitiveType, R>(
    rows: &[R],
    read: impl Fn(&R) -> Result<Option<T::Native>>,
) -> Result<arrow::array::PrimitiveArray<T>> {
    let mut b = arrow::array::PrimitiveBuilder::<T>::with_capacity(rows.len());
    for row in rows {
        b.append_option(read(row)?);
    }
    Ok(b.finish())
}

/// Pre-allocation per-value size guard, shared by every engine's `arrow_convert`.
pub fn value_within_ceiling(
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
            to_f64(len) / (1024.0 * 1024.0),
            limit / (1024 * 1024),
        );
    }
    Ok(())
}

/// The refusal of a value of `column` that `decimal(precision,scale)` cannot hold exactly.
pub fn unheld_decimal(
    column: &str,
    value: impl std::fmt::Display,
    precision: u8,
    scale: i8,
) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "column `{column}` holds {value}, which decimal({precision},{scale}) cannot hold \
             exactly — rivet refuses rather than rounding it or writing NULL. Declare a \
             `decimal(p,s)` with more digits, or remove the override."
        ),
    )
}

/// Refuses a batch whose decimal column, or column of decimal lists, holds a value wider than the declared precision, naming the column and the decimal.
pub fn refuse_decimal_overflow(batch: &RecordBatch) -> Result<()> {
    use arrow::array::{AsArray, Decimal128Array, Decimal256Array};
    use arrow::datatypes::DataType;
    let schema = batch.schema();
    for (field, col) in schema.fields().iter().zip(batch.columns()) {
        let (held, remedy) = match col.as_list_opt::<i32>() {
            Some(lists) => (
                lists.values(),
                "Declare the column `text` under `columns:` to deliver the server's text.",
            ),
            None => (
                col,
                "Declare a wider `decimal(p,s)`, or remove the override.",
            ),
        };
        #[expect(clippy::wildcard_enum_match_arm)]
        let (precision, scale, fits) = match held.data_type() {
            DataType::Decimal128(p, s) => (
                *p,
                *s,
                held.as_any()
                    .downcast_ref::<Decimal128Array>()
                    .map(|a| a.validate_decimal_precision(*p)),
            ),
            DataType::Decimal256(p, s) => (
                *p,
                *s,
                held.as_any()
                    .downcast_ref::<Decimal256Array>()
                    .map(|a| a.validate_decimal_precision(*p)),
            ),
            _ => continue,
        };
        if let Some(Err(e)) = fits {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                "column `{}` holds a value that does not fit decimal({precision},{scale}) ({e}) — rivet \
                 refuses rather than writing a wrong number. {remedy}",
                field.name()
            );
        }
    }
    Ok(())
}

/// Refuses a batch whose `columns:`-declared `json` column holds text that is not JSON, naming the column and the text remedy.
pub fn refuse_non_json(batch: &RecordBatch, declared: impl Fn(&str) -> bool) -> Result<()> {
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
        #[expect(clippy::wildcard_enum_match_arm)]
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
pub fn keyset_keys_primary_first(columns: &[(String, bool)]) -> Vec<String> {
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
        let err = crate::config::dial::driver_runtime("mssql", Err(emfile)).unwrap_err();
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
mod decimal_overflow_tests {
    use arrow::array::{Array, ArrayRef, Decimal128Array, Decimal256Array, ListArray, RecordBatch};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{Field, i256};
    use std::sync::Arc;

    /// A value past its declared precision is refused in a decimal column and in a list of decimals alike.
    #[test]
    fn a_value_past_its_precision_is_refused_alone_and_in_a_list() {
        for (held, fits) in [(99_999, true), (100_000, false)] {
            let plain = Decimal128Array::from(vec![Some(1), None, Some(held)])
                .with_precision_and_scale(5, 2)
                .unwrap();
            let item = Arc::new(Field::new("item", plain.data_type().clone(), true));
            let offsets = OffsetBuffer::from_lengths([1, 2]);
            let list = ListArray::new(item, offsets, Arc::new(plain.clone()), None);
            let wide = Decimal256Array::from(vec![Some(i256::from_i128(held)), None])
                .with_precision_and_scale(5, 2)
                .unwrap();
            let columns: [ArrayRef; 3] = [Arc::new(plain), Arc::new(list), Arc::new(wide)];
            for column in columns {
                let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
                let verdict = crate::source::refuse_decimal_overflow(&batch);
                assert_eq!(verdict.is_ok(), fits, "{held}: {verdict:?}");
                let listed = batch.column(0).data_type().is_list();
                if let Err(refusal) = verdict {
                    let said = refusal.to_string();
                    assert_eq!(said.contains("Declare the column `text`"), listed, "{said}");
                }
            }
        }
    }
}

#[cfg(test)]
mod keyset_key_order_tests {
    use crate::source::keyset_keys_primary_first;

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
    use crate::source::split_key_list;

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
    use crate::source::value_within_ceiling;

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
pub fn warn_if_tls_disabled(config: &SourceConfig) {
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
        log::warn!(target: "rivet::source",
            "source: TLS is not enforced — credentials and result rows cross the network in plaintext. \
             Add `source.tls.mode: verify-full` (with `ca_file:` if your CA is private — not yet supported for Oracle) to enable transport security."
        );
    });
}

pub(crate) use crate::config::url::host_is_loopback;

#[cfg(test)]
mod tls_nudge_tests {
    use crate::config::SourceConfig;
    use crate::source::warn_if_tls_disabled;
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};

    fn source(host: &str, tls: &str) -> SourceConfig {
        serde_yaml_ng::from_str(&format!(
            "type: postgres\nhost: {host}\nuser: u\npassword: p\ndatabase: d\n{tls}"
        ))
        .unwrap()
    }

    #[test]
    fn plaintext_to_a_remote_host_is_warned_once_and_enforced_tls_or_loopback_never() {
        install_warn_capture();
        warn_if_tls_disabled(&source("db.example", "tls: { mode: verify-full }\n"));
        warn_if_tls_disabled(&source("127.0.0.1", ""));
        assert_eq!(
            captured_warnings_mentioning("TLS is not enforced"),
            Vec::<String>::new()
        );
        warn_if_tls_disabled(&source("db.example", ""));
        warn_if_tls_disabled(&source("other.example", ""));
        assert_eq!(captured_warnings_mentioning("TLS is not enforced").len(), 1);
    }
}

/// Batch positional-mapping guard: every engine's batch decoder indexes wire rows by the RESOLVE-time column order (`SELECT *` is positional at the protocol level), so a DDL slipping between chunk reads (parallel-worker idle gaps, a chunk retry on a fresh connection) would misalign values silently.
pub fn verify_wire_columns(expected: &[&str], wire: &[&str]) -> anyhow::Result<()> {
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
    use crate::source::verify_wire_columns;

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
    use crate::source::TableIntrospection;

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
mod error_code_tests {
    use crate::source::{
        oracle_feature_missing, unsafe_mapping_refusal, value_within_ceiling, verify_wire_columns,
    };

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
    use crate::error::{AbsentObject, CodedError, codes};
    use crate::source::{code_a_missing_relation, names_a_missing_relation};

    /// A real `postgres::Error` carrying `sqlstate`, from a server that answers every statement with it.
    fn pg_error(sqlstate: &'static str) -> anyhow::Error {
        use crate::test_stub::pg_wire::{Answer, answering_server};
        let (url, queries) = answering_server(Answer::Error(sqlstate));
        let mut client = crate::config::dial::postgres::connect_client(&url, None).unwrap();
        let err = client
            .query("SELECT 1", &[])
            .expect_err("the server refuses every statement");
        drop(client);
        drop(queries);
        anyhow::Error::uncoded_of(&crate::config::dial::postgres::POSTGRES, err)
    }

    /// A server's own `message`, which names `absent` as missing.
    fn said(absent: Option<AbsentObject>, message: &str) -> anyhow::Error {
        crate::error::server_said(absent, crate::error::retry::PERMANENT, message)
    }

    /// A driver failure as the SQL Server and Oracle sources lift it: a coded string and the object its number names as absent.
    fn lifted(absent: Option<AbsentObject>, text: &str) -> anyhow::Error {
        anyhow::Error::new(
            CodedError::new(codes::SOURCE_QUERY_FAILED, text.to_string()).naming(absent),
        )
    }

    #[test]
    fn each_engines_verdict_for_a_missing_relation_is_coded_and_no_other_is() {
        let cases: Vec<(&str, anyhow::Error, bool)> = vec![
            ("postgres 42P01", pg_error("42P01"), true),
            ("postgres 42703", pg_error("42703"), false),
            (
                "mysql 1146",
                said(
                    Some(AbsentObject::Relation),
                    "Table 'rivet.drop_probe_b' doesn't exist",
                ),
                true,
            ),
            (
                "a text that only quotes the number of a missing table",
                test_anyhow!("ERROR 1146 ( and ORA-00942 (code: 208, state: 1)"),
                false,
            ),
            (
                "mysql 1054",
                said(None, "Unknown column 'totl' in 'field list'"),
                false,
            ),
            (
                "mssql 208",
                lifted(
                    Some(AbsentObject::Relation),
                    "mssql: query failed: Token error: 'Invalid object name 'drop_probe_b'.' on \
                     server x executing  on line 1 (code: 208, state: 1, class: 16)",
                ),
                true,
            ),
            (
                "mssql 207",
                lifted(
                    None,
                    "mssql: query failed: Token error: 'Invalid column name 'totl'.' on server \
                     x executing  on line 1 (code: 207, state: 1, class: 16)",
                ),
                false,
            ),
            (
                "oracle ORA-00942",
                lifted(
                    Some(AbsentObject::Relation),
                    "oracle: OracleError { code: 942, message: \"ORA-00942: table or view does \
                     not exist\" }",
                ),
                true,
            ),
            (
                "oracle ORA-00904",
                lifted(
                    None,
                    "oracle: OracleError { code: 904, message: \"ORA-00904: \\\"TOTL\\\": \
                     invalid identifier\" }",
                ),
                false,
            ),
            (
                "a wrapper that re-rendered the MySQL error",
                crate::error::recoded(
                    &said(
                        Some(AbsentObject::Relation),
                        "Table 'rivet.t' doesn't exist",
                    ),
                    codes::RUN_UNITS_FAILED,
                    "page 3: MySqlError { ERROR 1146 (42S02): Table 'rivet.t' doesn't exist }",
                ),
                true,
            ),
            (
                "a network error",
                test_anyhow!("connection reset by peer"),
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
        let gone = || {
            said(
                Some(AbsentObject::Relation),
                "Table 'rivet.drop_probe_b' doesn't exist",
            )
        };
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
    use crate::config::SourceType;
    use crate::error::{CodedError, Result, codes};
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::source::{ProbeDone, refuse_override_wire_mismatch, refuse_unbuildable_override};
    use crate::types::{ColumnOverrides, RivetType};
    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatch;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Probed {
        seen: Vec<(String, Option<String>)>,
        sink_stopped: Option<bool>,
    }

    type Watch = Arc<Mutex<Probed>>;

    fn scripted(
        fail: Option<crate::error::Code>,
        table_fail: Option<crate::error::Code>,
    ) -> (ScriptedSource, Watch) {
        let watch = Watch::default();
        let seen = Arc::clone(&watch);
        let catalog = ScriptedCatalog::default().mapping_with(move |_, _| match table_fail {
            Some(code) => Err(anyhow::Error::new(CodedError::new(code, "table"))),
            None => Ok(Vec::new()),
        });
        let source = ScriptedSource::over(catalog).export_with(move |request, sink| {
            let mut probed = seen.lock().unwrap();
            probed.seen.push((
                request.query.to_string(),
                request.catalog_hint_query.map(ToString::to_string),
            ));
            if let Some(code) = fail {
                return Err(anyhow::Error::new(CodedError::new(code, "scripted")));
            }
            let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
            let stopped = sink.on_batch(&batch);
            probed.sink_stopped = Some(stopped.is_err());
            stopped
        });
        (source, watch)
    }

    fn overrides() -> ColumnOverrides {
        ColumnOverrides::from([("a".to_string(), RivetType::String)])
    }

    #[test]
    fn the_runs_wire_refusal_is_returned_with_its_code() {
        let (mut src, _) = scripted(Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH), None);
        let err = refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &overrides(),
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
        );
    }

    #[test]
    fn a_value_refusal_of_the_probe_is_returned_with_its_code() {
        let (mut src, _) = scripted(Some(codes::SOURCE_VALUE_UNREPRESENTABLE), None);
        let err = refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &overrides(),
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_VALUE_UNREPRESENTABLE.id)
        );
    }

    #[test]
    fn any_other_failure_of_the_probe_is_no_verdict() {
        let (mut src, _) = scripted(Some(codes::SOURCE_QUERY_FAILED), None);
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &overrides(),
        )
        .unwrap();
    }

    #[test]
    fn the_probe_reads_one_row_of_the_export_query_and_stops_after_the_first_batch() {
        let (mut src, watch) = scripted(None, None);
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &overrides(),
        )
        .unwrap();
        assert_eq!(
            watch.lock().unwrap().seen,
            vec![(
                "SELECT * FROM (SELECT 1) rivet_probe LIMIT 1".to_string(),
                Some("SELECT 1".to_string())
            )]
        );
        assert_eq!(watch.lock().unwrap().sink_stopped, Some(true));
    }

    /// The probe of a table is ordered by its key, and by nothing when the key cannot be read.
    #[test]
    fn the_probe_of_a_table_reads_the_first_row_by_its_primary_key() {
        for (key, order) in [
            (Ok(Some(vec!["id".to_string()])), " ORDER BY \"id\""),
            (Err("the key read failed"), ""),
        ] {
            let sent = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&sent);
            let catalog = ScriptedCatalog::default().key_with(move |table| {
                assert_eq!(table, "app.t");
                key.clone().map_err(anyhow::Error::msg)
            });
            let mut src = ScriptedSource::over(catalog).export_with(move |request, _| {
                seen.lock().unwrap().push(request.query.to_string());
                Ok(())
            });
            let on = Some("app.t");
            refuse_override_wire_mismatch(
                &mut src,
                SourceType::Postgres,
                on,
                &crate::sql::Statement::in_test("q"),
                &overrides(),
            )
            .unwrap();
            assert_eq!(
                *sent.lock().unwrap(),
                [format!("SELECT * FROM (q) rivet_probe{order} LIMIT 1")]
            );
        }
    }

    #[test]
    fn no_override_or_a_document_source_reads_nothing() {
        let (mut src, watch) = scripted(Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH), None);
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &ColumnOverrides::new(),
        )
        .unwrap();
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Mongo,
            None,
            &crate::sql::Statement::in_test("{}"),
            &overrides(),
        )
        .unwrap();
        assert_eq!(watch.lock().unwrap().seen.len(), 0);
    }

    #[test]
    fn the_tables_refusal_stops_check_on_every_engine_before_any_row_is_read() {
        for engine in [SourceType::Postgres, SourceType::Mongo] {
            let (mut src, watch) = scripted(None, Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH));
            let err = refuse_override_wire_mismatch(
                &mut src,
                engine,
                None,
                &crate::sql::Statement::in_test("SELECT 1"),
                &overrides(),
            )
            .unwrap_err();
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
            );
            assert!(watch.lock().unwrap().seen.is_empty());
        }
    }

    #[test]
    fn any_other_failure_of_the_catalog_read_falls_through_to_the_row_probe() {
        let (mut src, watch) = scripted(None, Some(codes::SOURCE_QUERY_FAILED));
        refuse_override_wire_mismatch(
            &mut src,
            SourceType::Postgres,
            None,
            &crate::sql::Statement::in_test("SELECT 1"),
            &overrides(),
        )
        .unwrap();
        assert_eq!(watch.lock().unwrap().seen.len(), 1);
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
        refuse_unbuildable_override::<()>("mysql", "n", &rivet, Err(test_anyhow!("plain")))
            .unwrap();
    }
}

#[cfg(test)]
mod composite_key_read_tests {
    use crate::config::SourceType;
    use crate::source::TableIntrospection;
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    use crate::types::ColumnOverrides;

    fn read(
        catalog: ScriptedCatalog,
    ) -> (TableIntrospection, crate::error::Result<()>, Vec<String>) {
        let mut src = ScriptedSource::over(catalog);
        let mut intro = TableIntrospection::default();
        let res = intro.read_composite_key(
            SourceType::Postgres,
            &mut src,
            crate::sql::TableName::written("public.t"),
            &crate::sql::Statement::in_test("SELECT * FROM public.t"),
            &ColumnOverrides::default(),
        );
        (intro, res, src.catalog.seen_queries.clone())
    }

    #[test]
    fn a_composite_key_check_takes_the_key_in_order_and_an_unsaid_key_as_empty() {
        let (intro, res, asked) =
            read(ScriptedCatalog::default().key_with(|_| Ok(Some(vec!["b".into(), "a".into()]))));
        res.unwrap();
        assert_eq!(intro.primary_key, ["b", "a"]);
        assert_eq!(asked, ["SELECT * FROM public.t"]);
        let (intro, res, _) = read(ScriptedCatalog::default().key_with(|_| Ok(None)));
        res.unwrap();
        assert!(intro.primary_key.is_empty());
    }

    /// A column of the key declared another type is checked against its own type, asked for once more; any other declared column asks nothing.
    #[test]
    fn a_key_declared_another_type_is_checked_against_its_own() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        for (declares, queries, usable) in [("t.B", 2, false), ("other", 1, true)] {
            let catalog = ScriptedCatalog::default()
                .key_with(|_| Ok(Some(vec!["b".into()])))
                .mapping_with(|_, declared| {
                    let held = if declared.is_empty() {
                        RivetType::Text
                    } else {
                        RivetType::Int64
                    };
                    let column = SourceColumn::simple("b", "varchar", false);
                    Ok(vec![TypeMapping::from_source(&column, held)])
                });
            let mut src = ScriptedSource::over(catalog);
            let mut intro = TableIntrospection::default();
            intro
                .read_composite_key(
                    SourceType::Mysql,
                    &mut src,
                    crate::sql::TableName::written("t"),
                    &crate::sql::Statement::in_test("SELECT * FROM t"),
                    &ColumnOverrides::from([(declares.to_string(), RivetType::Int64)]),
                )
                .unwrap();
            assert_eq!(src.catalog.seen_queries.len(), queries, "{declares}");
            assert_eq!(
                intro.tuple_cursor_columns.len(),
                usize::from(usable),
                "{declares}"
            );
        }
    }

    #[test]
    fn a_failed_key_read_stops_the_composite_key_check_before_it_reads_types() {
        let (intro, res, asked) =
            read(ScriptedCatalog::default().key_with(|_| Err(test_anyhow!("connection reset"))));
        assert_eq!(format!("{:#}", res.expect_err("stops")), "connection reset");
        assert!(intro.primary_key.is_empty() && intro.tuple_cursor_columns.is_empty());
        assert!(asked.is_empty(), "{asked:?}");
    }
}

#[cfg(test)]
mod json_declared_tests {
    use crate::source::refuse_non_json;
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
        let col: ArrayRef = {
            let matched = ty;
            if let DataType::LargeUtf8 = matched {
                Arc::new(LargeStringArray::from(values.to_vec()))
            } else {
                Arc::new(StringArray::from(values.to_vec()))
            }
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
}

#[cfg(test)]
mod read_export_tests {
    use crate::error::{CodedError, Result, codes};
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::source::{BatchSink, Described, ExportRequest, code_read_failure, read_export};
    use crate::types::ColumnOverrides;
    use arrow::datatypes::{Schema, SchemaRef};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    /// A sink whose `0` step fails: `schema`, `batch` or none.
    struct Sink(&'static str);

    impl BatchSink for Sink {
        fn on_schema(&mut self, _schema: SchemaRef) -> Result<()> {
            if self.0 == "schema" {
                return Err(test_anyhow!("disk full"));
            }
            Ok(())
        }

        fn on_batch(&mut self, _batch: &RecordBatch) -> Result<()> {
            if self.0 == "batch" {
                return Err(test_anyhow!("disk full"));
            }
            Ok(())
        }

        fn set_source_cursor(&mut self, _token: String) {}

        fn note_nulled(&mut self, _column: &str, _n: u64) {}
    }

    fn read(failure: fn() -> anyhow::Error, sink_fails: &'static str) -> anyhow::Error {
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = ColumnOverrides::new();
        let asked = crate::sql::Statement::in_test("SELECT a FROM t");
        let request = ExportRequest::unwrapped(&asked, &tuning, &overrides);
        let mut src = ScriptedSource::default().export_with(move |_, sink| {
            sink.on_schema(Arc::new(Schema::empty()))?;
            sink.on_batch(&RecordBatch::new_empty(Arc::new(Schema::empty())))?;
            Err(failure())
        });
        read_export(&mut src, &request, &mut Sink(sink_fails)).unwrap_err()
    }

    #[test]
    fn a_source_failure_with_no_code_carries_the_code_check_gives_and_keeps_its_words() {
        let err = read(|| test_anyhow!("db error: column \"x\" does not exist"), "");
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        assert!(
            format!("{err:#}").contains("column \"x\" does not exist"),
            "{err:#}"
        );
    }

    #[test]
    fn a_dropped_connection_keeps_its_transient_exit_under_the_code() {
        let err = read(
            || anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
            "",
        );
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 2);
    }

    #[test]
    fn a_coded_source_failure_keeps_its_code() {
        let err = read(
            || anyhow::Error::new(CodedError::new(codes::SOURCE_TABLE_NOT_FOUND, "gone")),
            "",
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_TABLE_NOT_FOUND")
        );
    }

    #[test]
    fn the_words_the_code_adds_do_not_make_a_permanent_failure_transient() {
        let err = code_read_failure(test_anyhow!("a value the converter cannot hold"));
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
    }

    /// What the run says to the read's description is the run's own refusal.
    #[test]
    fn a_failure_the_judge_raised_is_not_called_a_source_failure() {
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = ColumnOverrides::new();
        let judge = |_: Described<'_>| Err(test_anyhow!("no baseline"));
        let asked = crate::sql::Statement::in_test("SELECT a FROM t");
        let request = ExportRequest::unwrapped(&asked, &tuning, &overrides);
        let mut src = ScriptedSource::default().exports_nothing();
        let err = read_export(&mut src, &request.judged_by(&judge), &mut Sink("")).unwrap_err();
        assert_eq!(format!("{err:#}"), "no baseline");
        read_export(&mut src, &request, &mut Sink("")).unwrap();
    }

    #[test]
    fn a_failure_the_sink_raised_is_not_called_a_source_failure() {
        for step in ["schema", "batch"] {
            let err = read(|| test_anyhow!("unused"), step);
            assert_eq!(crate::error::error_code(&err), None, "{step}: {err:#}");
        }
    }
}
