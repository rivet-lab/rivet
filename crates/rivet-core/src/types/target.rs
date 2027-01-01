//! Target-type resolver (ADR-0014 L4): what each `RivetType` becomes in a warehouse, natively and on Parquet autoload; never an `Err`.

use arrow::datatypes::DataType;
use serde::Serialize;

use crate::types::{RivetType, TypeFidelity, TypeMapping};

crate::enum_with_all! {
    /// A supported downstream warehouse target.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum ExportTarget {
        /// Reference consumer of Rivet Parquet.
        DuckDb,
        /// Cloud warehouse.
        BigQuery,
        /// Cloud warehouse.
        Snowflake,
        /// Columnar warehouse with the most faithful Parquet autoload of the warehouse targets.
        ClickHouse,
        /// An Iceberg v3 table made of the Parquet files themselves.
        Iceberg,
    }
}

impl ExportTarget {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "bigquery" | "bq" => Some(Self::BigQuery),
            "duckdb" | "duck" => Some(Self::DuckDb),
            "snowflake" | "sf" => Some(Self::Snowflake),
            "clickhouse" | "ch" => Some(Self::ClickHouse),
            "iceberg" => Some(Self::Iceberg),
            _ => None,
        }
    }

    /// Every spelling [`parse`](Self::parse) accepts, for "unknown target" error messages.
    pub fn valid_target_names() -> &'static str {
        "bigquery (bq), duckdb (duck), snowflake (sf), clickhouse (ch), iceberg"
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::BigQuery => "bigquery",
            Self::DuckDb => "duckdb",
            Self::Snowflake => "snowflake",
            Self::ClickHouse => "clickhouse",
            Self::Iceberg => "iceberg",
        }
    }

    /// Resolve one already-mapped column against this target.
    pub fn resolve_column(self, input: TargetInput<'_>) -> TargetColumnSpec {
        let mut spec = match self {
            ExportTarget::BigQuery => bigquery::resolve(&input),
            ExportTarget::DuckDb => duckdb::resolve(&input),
            ExportTarget::Snowflake => snowflake::resolve(&input),
            ExportTarget::ClickHouse => clickhouse::resolve(&input),
            ExportTarget::Iceberg => iceberg::resolve(&input),
        };
        if input.fidelity.is_unsafe_for_strict_mode() && spec.status == TargetStatus::Ok {
            spec.status = TargetStatus::Warn;
        }
        self.grade_column_name(&mut spec);
        spec
    }

    /// Flags a column name `rivet load` renames (BigQuery look-alikes) or refuses.
    fn grade_column_name(self, spec: &mut TargetColumnSpec) {
        if self == ExportTarget::DuckDb
            || crate::types::ident::is_safe_load_ident(&spec.column_name)
        {
            return;
        }
        let (status, note) = match crate::types::ident::latin_fold(&spec.column_name) {
            Some(latin) if self == ExportTarget::BigQuery => (
                TargetStatus::Warn,
                format!("Cyrillic look-alike letters: loads as `{latin}`"),
            ),
            _ => (
                TargetStatus::Fail,
                "not a plain identifier: `rivet load` refuses it — rename it in the source"
                    .to_string(),
            ),
        };
        if spec.status != TargetStatus::Fail {
            spec.status = status;
        }
        spec.note = Some(match spec.note.take() {
            Some(n) => format!("{note}; {n}"),
            None => note,
        });
    }

    /// Resolve a whole table's worth of columns, one spec per column in order.
    pub fn resolve_table(self, mappings: &[TypeMapping]) -> Vec<TargetColumnSpec> {
        self.resolve_declared(mappings, &crate::types::ColumnOverrides::new())
    }

    /// [`Self::resolve_table`] where a column `declared` under `columns:` may ask for the warehouse's own type.
    pub fn resolve_declared(
        self,
        mappings: &[TypeMapping],
        declared: &crate::types::ColumnOverrides,
    ) -> Vec<TargetColumnSpec> {
        mappings
            .iter()
            .map(|m| {
                let input = TargetInput::from(m);
                self.resolve_column(TargetInput {
                    declared_json: *input.rivet_type == RivetType::Json
                        && declared.get(&m.column_name) == Some(&RivetType::Json),
                    ..input
                })
            })
            .collect()
    }

    /// SQL that recovers target-native types after a bare autoload degraded them (ADR-0014 L5); `None` when autoload is faithful.
    pub fn recovery_sql(self, specs: &[TargetColumnSpec], table: &str) -> Option<String> {
        match self {
            ExportTarget::BigQuery => Some(bigquery_recovery_sql(specs, table)),
            ExportTarget::Snowflake => Some(snowflake_recovery_sql(specs, table)),
            ExportTarget::ClickHouse => Some(clickhouse_recovery_sql(specs, table)),
            ExportTarget::DuckDb | ExportTarget::Iceberg => None,
        }
    }
}

/// Status of a column's resolution against a specific target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetStatus {
    Ok,
    Warn,
    Fail,
}

impl TargetStatus {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

/// The borrowed subset of a [`TypeMapping`] a resolver is allowed to read.
#[derive(Debug, Clone, Copy)]
pub struct TargetInput<'a> {
    pub column_name: &'a str,
    pub rivet_type: &'a RivetType,
    /// The Arrow type, retained for callers; the resolver reads precision from `RivetType::Decimal`.
    pub arrow_type: Option<&'a DataType>,
    pub fidelity: TypeFidelity,
    /// A JSON column that `columns:` declares `json`: it takes the warehouse's own JSON type, which rounds long numbers, instead of text.
    pub declared_json: bool,
}

static TEXT_DELIVERED: RivetType = RivetType::String;

impl<'a> From<&'a TypeMapping> for TargetInput<'a> {
    /// A text-delivered column resolves as the text type on every target.
    fn from(m: &'a TypeMapping) -> Self {
        let rivet_type = match m.delivery {
            crate::types::Delivery::Text(_) => &TEXT_DELIVERED,
            crate::types::Delivery::Native => &m.rivet_type,
        };
        TargetInput {
            column_name: &m.column_name,
            rivet_type,
            arrow_type: m.arrow_type.as_ref(),
            fidelity: m.fidelity,
            declared_json: false,
        }
    }
}

/// One column's per-target materialization spec (ADR-0014 L4).
#[derive(Debug, Clone, Serialize)]
pub struct TargetColumnSpec {
    /// Name copied through so a `Vec<TargetColumnSpec>` is self-describing.
    pub column_name: String,
    /// Native warehouse type for full fidelity, e.g. "JSON", "UBIGINT", "NUMERIC".
    pub target_type: TargetType,
    /// Type a generic Parquet reader infers without a declared schema.
    pub autoload_type: TargetType,
    pub status: TargetStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Snippet that recovers the native type when autoload diverges from it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cast_sql: Option<String>,
    /// The value of the column in every row written without it, NULL when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fill: Option<crate::types::FillValue>,
    /// Where the files hold the column, when not under its name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_from: Option<FileColumn>,
}

/// Where a file written before a rename holds a column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum FileColumn {
    Named(String),
    /// Nowhere: the file's column of that name is another one.
    Absent,
}

/// A warehouse's native column type, closed per target; loaders match on it and `Display` renders the DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetType {
    BigQuery(BqType),
    Snowflake(SfType),
    ClickHouse(ChType),
    DuckDb(DuckType),
    Iceberg(IceType),
    /// No type: the column does not map (a `Fail` row), rendered `-`.
    Unmapped,
}

/// A BigQuery column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BqType {
    Bool,
    Int64,
    Float64,
    Numeric,
    BigNumeric,
    Date,
    Time,
    Timestamp,
    DateTime,
    String,
    Bytes,
    Json,
    /// `ARRAY<STRUCT<item T>>`, the shape list inference loads a Parquet list as.
    Array(Box<BqType>),
    /// `ARRAY<T>`, the shape list inference loads a Parquet list with the standard element name as; it holds no NULL element.
    PlainArray(Box<BqType>),
}

/// A Snowflake column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SfType {
    Boolean,
    /// `NUMBER` with no precision.
    Number,
    /// `NUMBER(p,s)`.
    NumberPs(u8, i8),
    Float,
    Date,
    Time,
    TimestampTz,
    TimestampNtz,
    Text,
    /// `VARCHAR(134217728)`, the longest text: a bare `TEXT` stops at 16777216 characters.
    LongText,
    Varchar,
    Integer,
    Binary,
    Variant,
    Array,
}

/// A ClickHouse column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChType {
    Bool,
    Int16,
    Int32,
    Int64,
    UInt64,
    Float32,
    Float64,
    /// `Decimal(p, s)`.
    Decimal(u16, i8),
    /// `Decimal64(s)`.
    Decimal64(u8),
    Date32,
    /// `DateTime64(p)` or `DateTime64(p, 'tz')`.
    DateTime64(u8, Option<String>),
    String,
    Json,
    Uuid,
    /// `FixedString(16)`.
    FixedString16,
    /// `Array(Nullable(T))`.
    Array(Box<ChType>),
}

/// A DuckDB column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DuckType {
    Boolean,
    SmallInt,
    Integer,
    BigInt,
    UBigInt,
    Float,
    Double,
    /// `DECIMAL` with no precision.
    DecimalBare,
    /// `DECIMAL(p,s)`.
    Decimal(u8, i8),
    /// `DECIMAL(38,*)`, a decimal past DuckDB's precision.
    DecimalWide,
    Date,
    Time,
    TimestampTz,
    TimestampNs,
    Timestamp,
    Varchar,
    Blob,
    Json,
    Uuid,
    Interval,
    /// `T[]`.
    List(Box<DuckType>),
}

/// An Iceberg v3 column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IceType {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    /// `decimal(p, s)`.
    Decimal(u8, i8),
    Date,
    Time,
    Timestamp,
    TimestampTz,
    TimestampNs,
    TimestampTzNs,
    String,
    Binary,
    Uuid,
    /// `list<T>`.
    List(Box<IceType>),
}

impl BqType {
    /// A date or timestamp column, or a list of them.
    pub fn is_temporal(&self) -> bool {
        match self {
            BqType::Date | BqType::Timestamp | BqType::DateTime => true,
            BqType::Array(inner) | BqType::PlainArray(inner) => inner.is_temporal(),
            BqType::Bool
            | BqType::Int64
            | BqType::Float64
            | BqType::Numeric
            | BqType::BigNumeric
            | BqType::Time
            | BqType::String
            | BqType::Bytes
            | BqType::Json => false,
        }
    }
}

/// How a column a table holds differs from the one a load writes, where one column cannot take both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeClash {
    /// Text on its way into a column of the warehouse's own JSON type.
    TextIntoJson,
    /// The warehouse's own JSON type on its way into a text column.
    JsonIntoText,
    /// A plain array on its way into a column of repeated records.
    PlainIntoNested,
    /// Repeated records on their way into a plain array.
    NestedIntoPlain,
}

impl TargetType {
    /// A column of repeated values, which `columns:` has no name for.
    pub fn is_array(&self) -> bool {
        matches!(
            self,
            Self::BigQuery(BqType::Array(_) | BqType::PlainArray(_))
                | Self::Snowflake(SfType::Array)
                | Self::ClickHouse(ChType::Array(_))
                | Self::DuckDb(DuckType::List(_))
                | Self::Iceberg(IceType::List(_))
        )
    }

    /// Why a table whose column is of type `held` cannot take rows of this type, or `None` when rivet knows no reason.
    pub fn clash(&self, held: &TargetType) -> Option<TypeClash> {
        match (self, held) {
            (Self::BigQuery(BqType::Array(new)), Self::BigQuery(BqType::Array(old)))
            | (Self::BigQuery(BqType::PlainArray(new)), Self::BigQuery(BqType::PlainArray(old))) => {
                Self::BigQuery((**new).clone()).clash(&Self::BigQuery((**old).clone()))
            }
            (Self::BigQuery(BqType::PlainArray(_)), Self::BigQuery(BqType::Array(_))) => {
                Some(TypeClash::PlainIntoNested)
            }
            (Self::BigQuery(BqType::Array(_)), Self::BigQuery(BqType::PlainArray(_))) => {
                Some(TypeClash::NestedIntoPlain)
            }
            (new, old) if new.is_text() && old.is_own_json() => Some(TypeClash::TextIntoJson),
            (new, old) if new.is_own_json() && old.is_text() => Some(TypeClash::JsonIntoText),
            _ => None,
        }
    }

    /// The warehouse's own JSON type, which may round a long number.
    fn is_own_json(&self) -> bool {
        matches!(
            self,
            Self::BigQuery(BqType::Json) | Self::Snowflake(SfType::Variant)
        )
    }

    /// A text column of a warehouse that also has a JSON type rivet loads.
    fn is_text(&self) -> bool {
        matches!(
            self,
            Self::BigQuery(BqType::String)
                | Self::Snowflake(SfType::Text | SfType::LongText | SfType::Varchar)
        )
    }
}

impl From<BqType> for TargetType {
    fn from(t: BqType) -> Self {
        Self::BigQuery(t)
    }
}

impl From<SfType> for TargetType {
    fn from(t: SfType) -> Self {
        Self::Snowflake(t)
    }
}

impl From<ChType> for TargetType {
    fn from(t: ChType) -> Self {
        Self::ClickHouse(t)
    }
}

impl From<DuckType> for TargetType {
    fn from(t: DuckType) -> Self {
        Self::DuckDb(t)
    }
}

impl From<IceType> for TargetType {
    fn from(t: IceType) -> Self {
        Self::Iceberg(t)
    }
}

impl std::fmt::Display for TargetType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BigQuery(t) => t.fmt(f),
            Self::Snowflake(t) => t.fmt(f),
            Self::ClickHouse(t) => t.fmt(f),
            Self::DuckDb(t) => t.fmt(f),
            Self::Iceberg(t) => t.fmt(f),
            Self::Unmapped => f.write_str("-"),
        }
    }
}

impl std::fmt::Display for BqType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Bool => "BOOL",
            Self::Int64 => "INT64",
            Self::Float64 => "FLOAT64",
            Self::Numeric => "NUMERIC",
            Self::BigNumeric => "BIGNUMERIC",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::Timestamp => "TIMESTAMP",
            Self::DateTime => "DATETIME",
            Self::String => "STRING",
            Self::Bytes => "BYTES",
            Self::Json => "JSON",
            Self::Array(inner) => return write!(f, "ARRAY<STRUCT<item {inner}>>"),
            Self::PlainArray(inner) => return write!(f, "ARRAY<{inner}>"),
        };
        f.write_str(name)
    }
}

impl std::fmt::Display for SfType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Boolean => "BOOLEAN",
            Self::Number => "NUMBER",
            Self::NumberPs(p, s) => return write!(f, "NUMBER({p},{s})"),
            Self::Float => "FLOAT",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::TimestampTz => "TIMESTAMP_TZ",
            Self::TimestampNtz => "TIMESTAMP_NTZ",
            Self::Text => "TEXT",
            Self::LongText => "VARCHAR(134217728)",
            Self::Varchar => "VARCHAR",
            Self::Integer => "INTEGER",
            Self::Binary => "BINARY",
            Self::Variant => "VARIANT",
            Self::Array => "ARRAY",
        };
        f.write_str(name)
    }
}

impl std::fmt::Display for ChType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Bool => "Bool",
            Self::Int16 => "Int16",
            Self::Int32 => "Int32",
            Self::Int64 => "Int64",
            Self::UInt64 => "UInt64",
            Self::Float32 => "Float32",
            Self::Float64 => "Float64",
            Self::Decimal(p, s) => return write!(f, "Decimal({p}, {s})"),
            Self::Decimal64(s) => return write!(f, "Decimal64({s})"),
            Self::Date32 => "Date32",
            Self::DateTime64(p, None) => return write!(f, "DateTime64({p})"),
            Self::DateTime64(p, Some(tz)) => return write!(f, "DateTime64({p}, '{tz}')"),
            Self::String => "String",
            Self::Json => "JSON",
            Self::Uuid => "UUID",
            Self::FixedString16 => "FixedString(16)",
            Self::Array(inner) => return write!(f, "Array(Nullable({inner}))"),
        };
        f.write_str(name)
    }
}

impl std::fmt::Display for DuckType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Boolean => "BOOLEAN",
            Self::SmallInt => "SMALLINT",
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
            Self::UBigInt => "UBIGINT",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::DecimalBare => "DECIMAL",
            Self::Decimal(p, s) => return write!(f, "DECIMAL({p},{s})"),
            Self::DecimalWide => "DECIMAL(38,*)",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::TimestampTz => "TIMESTAMPTZ",
            Self::TimestampNs => "TIMESTAMP_NS",
            Self::Timestamp => "TIMESTAMP",
            Self::Varchar => "VARCHAR",
            Self::Blob => "BLOB",
            Self::Json => "JSON",
            Self::Uuid => "UUID",
            Self::Interval => "INTERVAL",
            Self::List(inner) => return write!(f, "{inner}[]"),
        };
        f.write_str(name)
    }
}

impl std::fmt::Display for IceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Boolean => "boolean",
            Self::Int => "int",
            Self::Long => "long",
            Self::Float => "float",
            Self::Double => "double",
            Self::Decimal(p, s) => return write!(f, "decimal({p}, {s})"),
            Self::Date => "date",
            Self::Time => "time",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamptz",
            Self::TimestampNs => "timestamp_ns",
            Self::TimestampTzNs => "timestamptz_ns",
            Self::String => "string",
            Self::Binary => "binary",
            Self::Uuid => "uuid",
            Self::List(inner) => return write!(f, "list<{inner}>"),
        };
        f.write_str(name)
    }
}

impl Serialize for TargetType {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

#[cfg(any(test, feature = "testkit"))]
impl PartialEq<&str> for TargetType {
    fn eq(&self, other: &&str) -> bool {
        self.to_string().as_str() == *other
    }
}

/// Internal per-type resolution result, before the column name and cast substitution are applied.
struct Resolved<T> {
    /// `None` when the column does not map (a `Fail`).
    target_type: Option<T>,
    autoload_type: Option<T>,
    status: TargetStatus,
    note: Option<String>,
    /// `cast_sql` template with a `{col}` placeholder, or `None`.
    cast: Option<String>,
}

impl<T: Clone + Into<TargetType>> Resolved<T> {
    fn ok(t: T) -> Self {
        Self {
            autoload_type: Some(t.clone()),
            target_type: Some(t),
            status: TargetStatus::Ok,
            note: None,
            cast: None,
        }
    }
    /// A native type that autoloads as something else.
    fn diverge(native: T, autoload: T, note: impl Into<String>, cast: Option<&str>) -> Self {
        Self {
            target_type: Some(native),
            autoload_type: Some(autoload),
            status: TargetStatus::Warn,
            note: Some(note.into()),
            cast: cast.map(str::to_string),
        }
    }
    fn warn(t: T, note: impl Into<String>) -> Self {
        Self {
            autoload_type: Some(t.clone()),
            target_type: Some(t),
            status: TargetStatus::Warn,
            note: Some(note.into()),
            cast: None,
        }
    }
    fn fail(note: impl Into<String>) -> Self {
        Self {
            target_type: None,
            autoload_type: None,
            status: TargetStatus::Fail,
            note: Some(note.into()),
            cast: None,
        }
    }
    fn into_spec(self, input: &TargetInput<'_>) -> TargetColumnSpec {
        TargetColumnSpec {
            column_name: input.column_name.to_string(),
            target_type: self.target_type.map_or(TargetType::Unmapped, Into::into),
            autoload_type: self.autoload_type.map_or(TargetType::Unmapped, Into::into),
            status: self.status,
            note: self.note,
            cast_sql: self.cast.map(|t| t.replace("{col}", input.column_name)),
            fill: None,
            read_from: None,
        }
    }
}

fn unsupported_reason(t: &RivetType) -> String {
    match t {
        RivetType::Unsupported { reason, .. } => reason.clone(),
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Float32
        | RivetType::Float64
        | RivetType::Decimal { .. }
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
        | RivetType::PlainList { .. } => "no target mapping".into(),
    }
}

/// The recovery `SELECT` body every degrading target shares: a `cast_sql` column gets its cast, the rest go through `passthrough`.
fn recovery_projection(specs: &[TargetColumnSpec], passthrough: impl Fn(&str) -> String) -> String {
    specs
        .iter()
        .map(|s| match &s.cast_sql {
            Some(cast) => format!("  {cast} AS {name}", name = s.column_name),
            None => passthrough(&s.column_name),
        })
        .collect::<Vec<_>>()
        .join(",\n")
}

fn bigquery_recovery_sql(specs: &[TargetColumnSpec], table: &str) -> String {
    let cols = recovery_projection(specs, |name| format!("  {name}"));
    format!(
        "-- 1) bq load --autodetect --parquet_enable_list_inference \
         --source_format=PARQUET {table}__staging <parquet>\n\
         -- 2) recover native types:\n\
         CREATE OR REPLACE TABLE `{table}` AS\n\
         SELECT\n{cols}\n\
         FROM `{table}__staging`;"
    )
}

/// Snowflake type-recovery script (ADR-0014 L5): a CTAS over a `MATCH_BY_COLUMN_NAME` staging table with quoted lowercase names.
fn snowflake_recovery_sql(specs: &[TargetColumnSpec], table: &str) -> String {
    let cols = recovery_projection(specs, |name| format!("  \"{name}\" AS {name}"));
    format!(
        "-- 1) ALTER SESSION SET TIMEZONE='UTC';\n\
         -- 2) CREATE OR REPLACE FILE FORMAT rivet_pq TYPE=PARQUET BINARY_AS_TEXT=FALSE;\n\
         -- 3) PUT file://<parquet> @<stage> AUTO_COMPRESS=FALSE;\n\
         -- 4) CREATE OR REPLACE TABLE {table}__staging USING TEMPLATE (SELECT ARRAY_AGG(\n\
         --      OBJECT_CONSTRUCT(*)) FROM TABLE(INFER_SCHEMA(LOCATION=>'@<stage>', FILE_FORMAT=>'rivet_pq')));\n\
         --    COPY INTO {table}__staging FROM @<stage> FILE_FORMAT=(FORMAT_NAME='rivet_pq') MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE;\n\
         -- 5) recover native types:\n\
         CREATE OR REPLACE TABLE {table} AS\n\
         SELECT\n{cols}\n\
         FROM {table}__staging;"
    )
}

mod bigquery {
    use crate::types::target::{
        BqType, Resolved, TargetColumnSpec, TargetInput, unsupported_reason,
    };
    use crate::types::{RivetType, TimeUnit};

    /// BigQuery NUMERIC precision/scale limits.
    const NUMERIC_MAX_P: u8 = 29;
    const NUMERIC_MAX_S: i8 = 9;
    /// BigQuery BIGNUMERIC precision/scale limits.
    const BIGNUMERIC_MAX_P: u8 = 76;
    const BIGNUMERIC_MAX_S: i8 = 38;
    /// BIGNUMERIC's range is about ±5.79e38, so it holds at most 38 integer digits.
    const BIGNUMERIC_MAX_INT_DIGITS: i16 = 38;

    pub(super) fn resolve(input: &TargetInput<'_>) -> TargetColumnSpec {
        if input.declared_json {
            return declared_json().into_spec(input);
        }
        native(input.rivet_type).into_spec(input)
    }

    /// The type of a column declared `json` under `columns:`.
    fn declared_json() -> Resolved<BqType> {
        Resolved::diverge(
            BqType::Json,
            BqType::Bytes,
            "declared `json`: BigQuery JSON rounds a whole number above 64 bits and a long decimal, \
             without an error; without the declaration the column lands as STRING, every digit \
             kept. A plain load reads it as BYTES; PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING(col)) \
             recovers JSON",
            Some("PARSE_JSON(SAFE_CONVERT_BYTES_TO_STRING({col}))"),
        )
    }

    fn native(t: &RivetType) -> Resolved<BqType> {
        match t {
            RivetType::Bool => Resolved::ok(BqType::Bool),
            RivetType::Int16 | RivetType::Int32 | RivetType::Int64 => Resolved::ok(BqType::Int64),
            RivetType::UInt64 => Resolved::diverge(
                BqType::Numeric,
                BqType::Int64,
                "UINT64 > INT64_MAX overflows the INT64 autoload and cannot be recovered after \
                 load — map the column to decimal(20,0) with a source column override",
                None,
            ),
            RivetType::Float32 | RivetType::Float64 => Resolved::ok(BqType::Float64),
            RivetType::Decimal { precision, scale } => decimal(*precision, *scale),
            RivetType::Date => Resolved::ok(BqType::Date),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            } => Resolved::diverge(
                BqType::Int64,
                BqType::Int64,
                "nanosecond time of day has no BigQuery native type (TIME is microsecond) — lands \
                 as INT64 nanoseconds of day, lossless; TIME(TIMESTAMP_MICROS(DIV(col,1000))) drops \
                 the 100ns digit",
                None,
            ),
            RivetType::Time { .. } => Resolved::ok(BqType::Time),
            RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: Some(_),
            } if seeded!("bq-ns-zoned-timestamp-int64", false, true) => Resolved::diverge(
                BqType::Int64,
                BqType::Int64,
                "nanosecond zoned timestamp has no BigQuery native type (TIMESTAMP is microsecond) — \
                 lands as INT64 UTC nanoseconds since the epoch, lossless; a TIMESTAMP declared over \
                 it reads the nanoseconds as microseconds. Declare the column `timestamp_tz` for a \
                 microsecond TIMESTAMP",
                None,
            ),
            RivetType::Timestamp {
                timezone: Some(_), ..
            } => Resolved::ok(BqType::Timestamp),
            RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            } => Resolved::diverge(
                BqType::Int64,
                BqType::Int64,
                "nanosecond timestamp has no BigQuery native type — autoloads as INT64 (raw \
                 nanos, lossless); a native TIMESTAMP via TIMESTAMP_MICROS(DIV(col,1000)) drops \
                 sub-µs precision. Prefer `timestamp` (microsecond) for BigQuery targets.",
                None,
            ),
            RivetType::Timestamp { timezone: None, .. } => Resolved::diverge(
                BqType::DateTime,
                BqType::Timestamp,
                "naive timestamp autoloads as TIMESTAMP (an instant); recover wall-clock with \
                 DATETIME(col) after load",
                Some("DATETIME({col})"),
            ),
            RivetType::String | RivetType::Text | RivetType::Enum => Resolved::ok(BqType::String),
            RivetType::Binary => Resolved::ok(BqType::Bytes),
            RivetType::Json => seeded!(
                "bq-json-column-rounds-numbers",
                declared_json(),
                Resolved::diverge(
                    BqType::String,
                    BqType::Bytes,
                    "JSON lands as STRING holding the document's text, every digit kept; read a \
                     field with JSON_VALUE(col, '$.field'), or declare the column `json` under \
                     `columns:` for a JSON column, which rounds long numbers. A plain load reads it \
                     as BYTES; SAFE_CONVERT_BYTES_TO_STRING(col) recovers the text",
                    Some("SAFE_CONVERT_BYTES_TO_STRING({col})"),
                )
            ),
            RivetType::Uuid => Resolved::warn(
                BqType::Bytes,
                "BigQuery has no UUID type: the column lands as its 16 bytes; render the text in \
                 a view with TO_HEX(col)",
            ),
            RivetType::Interval => Resolved::ok(BqType::String),
            RivetType::List { inner } => list(inner),
            RivetType::PlainList { inner } => plain_list(inner),
            RivetType::Unsupported { .. } => Resolved::fail(unsupported_reason(t)),
        }
    }

    fn decimal(p: u8, s: i8) -> Resolved<BqType> {
        if s < 0 {
            return Resolved::fail(format!(
                "BigQuery has no negative scale; decimal({p},{s}) needs a STRING/INT64 cast"
            ));
        }
        let native = if p <= NUMERIC_MAX_P && s <= NUMERIC_MAX_S {
            BqType::Numeric
        } else if p <= BIGNUMERIC_MAX_P
            && s <= BIGNUMERIC_MAX_S
            && i16::from(p) - i16::from(s) <= BIGNUMERIC_MAX_INT_DIGITS
        {
            BqType::BigNumeric
        } else {
            return Resolved::fail(format!(
                "decimal({p},{s}) exceeds BigQuery BIGNUMERIC limits (max 76,38, and at most \
                 38 integer digits; this has {})",
                i16::from(p) - i16::from(s)
            ));
        };
        Resolved::ok(native)
    }

    fn list(inner: &RivetType) -> Resolved<BqType> {
        let Some(inner) = native(inner).target_type else {
            return Resolved::fail("ARRAY of unsupported element: -");
        };
        Resolved::warn(
            BqType::Array(Box::new(inner)),
            "arrays load as ARRAY<STRUCT<item T>> (nested, element named `item`); \
             flatten to a scalar array with ARRAY(SELECT el.item FROM UNNEST(col) AS el), or declare \
             the column `list` under `columns:` to load ARRAY<T>, which cannot hold a NULL element",
        )
    }

    /// A list declared `list`: `ARRAY<T>`, which refuses a NULL element.
    fn plain_list(inner: &RivetType) -> Resolved<BqType> {
        let Some(inner) = native(inner).target_type else {
            return Resolved::fail("ARRAY of unsupported element: -");
        };
        Resolved::warn(
            BqType::PlainArray(Box::new(inner)),
            "declared `list`, so it loads as ARRAY<T>, which cannot hold a NULL element: \
             `rivet load` refuses a part with one. Remove the declaration to keep NULL elements \
             (ARRAY<STRUCT<item T>>)",
        )
    }
}

mod duckdb {
    use crate::types::target::{
        DuckType, Resolved, TargetColumnSpec, TargetInput, unsupported_reason,
    };
    use crate::types::{RivetType, TimeUnit};

    pub(super) fn resolve(input: &TargetInput<'_>) -> TargetColumnSpec {
        native(input.rivet_type).into_spec(input)
    }

    /// DuckDB honors every native Parquet logical type Rivet writes, except a decimal wider than 38 digits.
    fn native(t: &RivetType) -> Resolved<DuckType> {
        match t {
            RivetType::Bool => Resolved::ok(DuckType::Boolean),
            RivetType::Int16 => Resolved::ok(DuckType::SmallInt),
            RivetType::Int32 => Resolved::ok(DuckType::Integer),
            RivetType::Int64 => Resolved::ok(DuckType::BigInt),
            RivetType::UInt64 => Resolved::ok(DuckType::UBigInt),
            RivetType::Float32 => Resolved::ok(DuckType::Float),
            RivetType::Float64 => Resolved::ok(DuckType::Double),
            RivetType::Decimal { precision, scale } => {
                if *scale < 0 {
                    Resolved::warn(
                        DuckType::DecimalBare,
                        format!(
                            "DuckDB has no negative scale; decimal({precision},{scale}) loads via cast"
                        ),
                    )
                } else if *precision <= 38 {
                    Resolved::ok(DuckType::Decimal(*precision, *scale))
                } else {
                    Resolved::diverge(
                        DuckType::DecimalWide,
                        DuckType::Double,
                        format!(
                            "decimal({precision},{scale}) exceeds DuckDB DECIMAL(38); autoloads \
                             as DOUBLE (lossy past 2^53) — narrow the source precision if exact \
                             decimals matter"
                        ),
                        None,
                    )
                }
            }
            RivetType::Date => Resolved::ok(DuckType::Date),
            RivetType::Time { .. } => Resolved::ok(DuckType::Time),
            RivetType::Timestamp {
                timezone: Some(_), ..
            } => Resolved::ok(DuckType::TimestampTz),
            RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            } => Resolved::ok(DuckType::TimestampNs),
            RivetType::Timestamp { timezone: None, .. } => Resolved::ok(DuckType::Timestamp),
            RivetType::String | RivetType::Text | RivetType::Enum => {
                Resolved::ok(DuckType::Varchar)
            }
            RivetType::Binary => Resolved::ok(DuckType::Blob),
            RivetType::Json => Resolved::ok(DuckType::Json),
            RivetType::Uuid => Resolved::ok(DuckType::Uuid),
            RivetType::Interval => Resolved::ok(DuckType::Interval),
            RivetType::List { inner } | RivetType::PlainList { inner } => {
                match native(inner).target_type {
                    Some(inner) => Resolved::ok(DuckType::List(Box::new(inner))),
                    None => Resolved::fail("LIST of unsupported element: -"),
                }
            }
            RivetType::Unsupported { .. } => Resolved::fail(unsupported_reason(t)),
        }
    }
}

mod iceberg {
    use crate::types::target::{
        IceType, Resolved, TargetColumnSpec, TargetInput, unsupported_reason,
    };
    use crate::types::{RivetType, TimeUnit};

    pub(super) fn resolve(input: &TargetInput<'_>) -> TargetColumnSpec {
        native(input.rivet_type).into_spec(input)
    }

    /// The Iceberg v3 type a column's Parquet form is read as, or why there is none.
    fn native(t: &RivetType) -> Resolved<IceType> {
        match t {
            RivetType::Bool => Resolved::ok(IceType::Boolean),
            RivetType::Int16 | RivetType::Int32 => Resolved::ok(IceType::Int),
            RivetType::Int64 => Resolved::ok(IceType::Long),
            RivetType::UInt64 => Resolved::fail(
                "Iceberg has no unsigned integer: declare the column `decimal(20,0)` under `columns:`",
            ),
            RivetType::Float32 => Resolved::ok(IceType::Float),
            RivetType::Float64 => Resolved::ok(IceType::Double),
            RivetType::Decimal { precision, scale } if *scale < 0 || *precision > 38 => {
                Resolved::fail(format!(
                    "an Iceberg decimal has at most 38 digits and no negative scale; \
                     decimal({precision},{scale}) does not fit: declare the column `text` under \
                     `columns:`"
                ))
            }
            RivetType::Decimal { precision, scale } => {
                Resolved::ok(IceType::Decimal(*precision, *scale))
            }
            RivetType::Date => Resolved::ok(IceType::Date),
            RivetType::Time {
                unit: TimeUnit::Microsecond,
            } => Resolved::ok(IceType::Time),
            RivetType::Time {
                unit: TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond,
            } => Resolved::fail(
                "an Iceberg time counts microseconds: declare the column `time` under `columns:`, or \
                 CAST it to text in the export's `query:`",
            ),
            RivetType::Timestamp { unit, timezone } => match (unit, timezone.is_some()) {
                (TimeUnit::Microsecond, false) => Resolved::ok(IceType::Timestamp),
                (TimeUnit::Microsecond, true) => Resolved::ok(IceType::TimestampTz),
                (TimeUnit::Nanosecond, false) => Resolved::ok(IceType::TimestampNs),
                (TimeUnit::Nanosecond, true) => Resolved::ok(IceType::TimestampTzNs),
                (TimeUnit::Second | TimeUnit::Millisecond, _) => Resolved::fail(
                    "an Iceberg timestamp counts microseconds or nanoseconds: declare the column \
                     `timestamp` under `columns:`",
                ),
            },
            RivetType::String
            | RivetType::Text
            | RivetType::Enum
            | RivetType::Json
            | RivetType::Interval => Resolved::ok(IceType::String),
            RivetType::Binary => Resolved::ok(IceType::Binary),
            RivetType::Uuid => Resolved::ok(IceType::Uuid),
            RivetType::List { inner } | RivetType::PlainList { inner } => {
                match native(inner).target_type {
                    Some(IceType::List(_)) => Resolved::fail(
                        "a list of lists: declare the column `text` under `columns:`",
                    ),
                    Some(inner) => Resolved::ok(IceType::List(Box::new(inner))),
                    None => Resolved::fail("list of unsupported element: -"),
                }
            }
            RivetType::Unsupported { .. } => Resolved::fail(unsupported_reason(t)),
        }
    }
}

mod snowflake {
    use crate::types::target::{
        Resolved, SfType, TargetColumnSpec, TargetInput, unsupported_reason,
    };
    use crate::types::{RivetType, TimeUnit};

    /// Snowflake NUMBER precision and scale limits.
    const NUMBER_MAX_P: u8 = 38;
    const NUMBER_MAX_S: i8 = 37;

    pub(super) fn resolve(input: &TargetInput<'_>) -> TargetColumnSpec {
        if input.declared_json {
            return declared_json().into_spec(input);
        }
        native(input.rivet_type).into_spec(input)
    }

    /// The type of a column declared `json` under `columns:`.
    fn declared_json() -> Resolved<SfType> {
        Resolved::diverge(
            SfType::Variant,
            SfType::Text,
            "declared `json`: Snowflake VARIANT rounds a number past 38 digits or in scientific \
             notation, without an error; without the declaration the column lands as text, every \
             digit kept. A plain load reads it as TEXT; PARSE_JSON recovers VARIANT",
            Some(r#"PARSE_JSON("{col}")"#),
        )
    }

    /// The NUMBER a decimal lands in, or why none holds it.
    fn decimal(precision: u8, scale: i8) -> Resolved<SfType> {
        if scale < 0 {
            Resolved::warn(
                SfType::Number,
                format!(
                    "Snowflake NUMBER has no negative scale; decimal({precision},{scale}) loads via cast"
                ),
            )
        } else if precision > NUMBER_MAX_P {
            Resolved::fail(format!(
                "decimal({precision},{scale}) exceeds Snowflake NUMBER (max precision {NUMBER_MAX_P}); \
                 narrow the source precision, or load as FLOAT via a declared schema (lossy)"
            ))
        } else if scale
            > seeded!(
                "snowflake-decimal-scale-past-37-built",
                i8::MAX,
                NUMBER_MAX_S
            )
        {
            Resolved::fail(format!(
                "decimal({precision},{scale}) exceeds Snowflake NUMBER (max scale {NUMBER_MAX_S}); \
                 narrow the source scale, or declare the column `text` under the export's `columns:` (lossless)"
            ))
        } else {
            Resolved::ok(SfType::NumberPs(precision, scale))
        }
    }

    /// Snowflake native and autoload types with their recovery casts; needs `BINARY_AS_TEXT=FALSE` in the file format.
    fn native(t: &RivetType) -> Resolved<SfType> {
        match t {
            RivetType::Bool => Resolved::ok(SfType::Boolean),
            RivetType::Int16 | RivetType::Int32 | RivetType::Int64 => {
                Resolved::ok(SfType::NumberPs(38, 0))
            }
            RivetType::UInt64 => Resolved::diverge(
                SfType::NumberPs(20, 0),
                SfType::NumberPs(38, 0),
                "UINT64 > INT64_MAX overflows the Parquet read; map to decimal(20,0) at source",
                None,
            ),
            RivetType::Float32 | RivetType::Float64 => Resolved::ok(SfType::Float),
            RivetType::Decimal { precision, scale } => decimal(*precision, *scale),
            RivetType::Date => Resolved::ok(SfType::Date),
            RivetType::Time {
                unit: TimeUnit::Nanosecond,
            } => Resolved::diverge(
                SfType::Time,
                SfType::NumberPs(38, 0),
                "TIME autoloads as NUMBER (ns of day); recover with TIME_FROM_PARTS after load",
                Some(r#"TIME_FROM_PARTS(0,0,FLOOR("{col}"/1000000000),MOD("{col}",1000000000))"#),
            ),
            RivetType::Time { .. } => Resolved::diverge(
                SfType::Time,
                SfType::NumberPs(38, 0),
                "TIME autoloads as NUMBER (µs of day); recover with TIME_FROM_PARTS after load",
                Some(r#"TIME_FROM_PARTS(0,0,FLOOR("{col}"/1000000),MOD("{col}",1000000)*1000)"#),
            ),
            RivetType::Timestamp {
                timezone: Some(_), ..
            } => Resolved::diverge(
                SfType::TimestampTz,
                SfType::TimestampNtz,
                "tz timestamp autoloads as TIMESTAMP_NTZ — ALTER SESSION SET TIMEZONE='UTC' before COPY so the instant matches",
                None,
            ),
            RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            } => Resolved::diverge(
                SfType::TimestampNtz,
                SfType::NumberPs(38, 0),
                "nanosecond timestamp autoloads as NUMBER (ns since epoch); recover with \
                 TO_TIMESTAMP_NTZ(col, 9) after load — Snowflake TIMESTAMP_NTZ holds full ns precision",
                Some(r#"TO_TIMESTAMP_NTZ("{col}", 9)"#),
            ),
            RivetType::Timestamp { timezone: None, .. } => Resolved::diverge(
                SfType::TimestampNtz,
                SfType::NumberPs(38, 0),
                "naive timestamp autoloads as NUMBER (µs since epoch); recover with TO_TIMESTAMP_NTZ after load",
                Some(r#"TO_TIMESTAMP_NTZ("{col}", 6)"#),
            ),
            RivetType::String | RivetType::Text | RivetType::Enum => Resolved::ok(SfType::Text),
            RivetType::Binary => Resolved::warn(
                SfType::Binary,
                "set BINARY_AS_TEXT=FALSE in the Parquet FILE FORMAT or non-UTF8 bytes fail to load",
            ),
            RivetType::Json => seeded!(
                "snowflake-json-column-rounds-numbers",
                declared_json(),
                Resolved::ok(SfType::LongText)
            ),
            RivetType::Uuid => Resolved::diverge(
                SfType::Text,
                SfType::Binary,
                "UUID autoloads as 16-byte BINARY; recover canonical text with HEX_ENCODE + REGEXP after load",
                Some(
                    r#"REGEXP_REPLACE(LOWER(HEX_ENCODE("{col}")),'^(.{8})(.{4})(.{4})(.{4})(.{12})$','\\1-\\2-\\3-\\4-\\5')"#,
                ),
            ),
            RivetType::Interval => Resolved::ok(SfType::Text),
            RivetType::List { inner } | RivetType::PlainList { inner } => {
                if native(inner).target_type.is_none() {
                    Resolved::fail("ARRAY of unsupported element: -")
                } else {
                    Resolved::diverge(
                        SfType::Array,
                        SfType::Variant,
                        "list autoloads as VARIANT (the JSON array); recover native ARRAY with ::ARRAY after load",
                        Some(r#""{col}"::ARRAY"#),
                    )
                }
            }
            RivetType::Unsupported { .. } => Resolved::fail(unsupported_reason(t)),
        }
    }
}

fn clickhouse_recovery_sql(specs: &[TargetColumnSpec], table: &str) -> String {
    let cols = recovery_projection(specs, |name| format!("  {name}"));
    format!(
        "-- 1) load the Parquet into a staging table, e.g.\n\
         --    CREATE TABLE {table}__staging ENGINE = MergeTree ORDER BY tuple() AS\n\
         --      SELECT * FROM file('<parquet>', 'Parquet');\n\
         -- 2) recover native types:\n\
         CREATE TABLE {table} ENGINE = MergeTree ORDER BY tuple() AS\n\
         SELECT\n{cols}\n\
         FROM {table}__staging;"
    )
}

/// The zone every ClickHouse timestamp column is declared in, naive or not.
pub const CLICKHOUSE_TIMESTAMP_ZONE: &str = "UTC";

/// The calendar families whose range a warehouse states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalKind {
    Date,
    Timestamp,
}

/// What one warehouse temporal type holds, in Unix seconds (a date is its midnight).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueRange {
    pub warehouse: &'static str,
    pub type_name: &'static str,
    pub lo_secs: i64,
    pub hi_secs: i64,
    pub enforced: &'static str,
    pub beyond: &'static str,
    pub nothing_done: &'static str,
    pub silent: bool,
}

impl ValueRange {
    /// `1900-01-01 to 2299-12-31`.
    pub fn span(&self) -> String {
        let day = |secs: i64| {
            chrono::DateTime::from_timestamp(secs, 0)
                .map_or_else(|| secs.to_string(), |t| t.format("%Y-%m-%d").to_string())
        };
        format!("{} to {}", day(self.lo_secs), day(self.hi_secs))
    }
}

/// What ClickHouse `Date32` holds.
const CLICKHOUSE_DATE: ValueRange = ValueRange {
    warehouse: "ClickHouse",
    type_name: "Date32",
    lo_secs: -2_208_988_800,
    hi_secs: 10_413_791_999,
    enforced: "rejecting the insert, and storing 2300-01-01 as 2299-12-31 silently",
    beyond: "reject the insert, or store 2300-01-01 as 2299-12-31 silently",
    nothing_done: "nothing was inserted",
    silent: true,
};

/// What ClickHouse `DateTime64` holds.
const CLICKHOUSE_TIMESTAMP: ValueRange = ValueRange {
    warehouse: "ClickHouse",
    type_name: "DateTime64",
    lo_secs: -2_208_988_800,
    hi_secs: 10_413_791_999,
    enforced: "storing the nearest end silently",
    beyond: "store the nearest end instead, silently",
    nothing_done: "nothing was inserted",
    silent: true,
};

/// ClickHouse `Date32` and `DateTime64`: 1900-01-01 to 2299-12-31, the one place every guard and note reads.
pub const CLICKHOUSE_TEMPORAL_RANGES: [(TemporalKind, ValueRange); 2] = [
    (TemporalKind::Date, CLICKHOUSE_DATE),
    (TemporalKind::Timestamp, CLICKHOUSE_TIMESTAMP),
];

/// BigQuery `DATE`, `TIMESTAMP` and `DATETIME`: 0001-01-01 to 9999-12-31, which a load job enforces by failing as a whole.
pub const BIGQUERY_TEMPORAL_RANGES: [(TemporalKind, ValueRange); 2] = [
    (
        TemporalKind::Date,
        ValueRange {
            warehouse: "BigQuery",
            type_name: "DATE",
            lo_secs: -62_135_596_800,
            hi_secs: 253_402_300_799,
            enforced: "failing the whole load job",
            beyond: "fail the whole load job",
            nothing_done: "nothing was loaded",
            silent: false,
        },
    ),
    (
        TemporalKind::Timestamp,
        ValueRange {
            warehouse: "BigQuery",
            type_name: "TIMESTAMP/DATETIME",
            lo_secs: -62_135_596_800,
            hi_secs: 253_402_300_799,
            enforced: "failing the whole load job",
            beyond: "fail the whole load job",
            nothing_done: "nothing was loaded",
            silent: false,
        },
    ),
];

/// The ClickHouse range of one temporal kind.
pub(crate) fn clickhouse_range(kind: TemporalKind) -> ValueRange {
    match kind {
        TemporalKind::Date => CLICKHOUSE_DATE,
        TemporalKind::Timestamp => CLICKHOUSE_TIMESTAMP,
    }
}

mod clickhouse {
    use crate::types::target::{
        ChType, Resolved, TargetColumnSpec, TargetInput, TemporalKind, clickhouse_range,
        unsupported_reason,
    };
    use crate::types::{RivetType, TimeUnit};

    pub(super) fn resolve(input: &TargetInput<'_>) -> TargetColumnSpec {
        native(input.rivet_type).into_spec(input)
    }

    /// The Decimal that holds a decimal, or why none does.
    fn decimal(precision: u8, scale: i8) -> Resolved<ChType> {
        if scale < 0 {
            let width = u16::from(precision) + u16::from(scale.unsigned_abs());
            if width > 76 {
                Resolved::fail(format!(
                    "decimal({precision},{scale}) needs Decimal({width}, 0) to hold its \
                     whole numbers, past ClickHouse's precision 76"
                ))
            } else {
                Resolved::warn(
                    ChType::Decimal(width, 0),
                    format!(
                        "ClickHouse Decimal has no negative scale; decimal({precision},{scale}) \
                         is declared Decimal({width}, 0), which holds its whole numbers exactly"
                    ),
                )
            }
        } else if precision > 76 {
            Resolved::fail(format!(
                "decimal({precision},{scale}) exceeds ClickHouse Decimal (max precision 76); \
                 narrow the source precision"
            ))
        } else {
            Resolved::ok(ChType::Decimal(u16::from(precision), scale))
        }
    }

    /// The digits of a second `unit` keeps.
    fn fraction_digits(unit: TimeUnit) -> u8 {
        match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 3,
            TimeUnit::Microsecond => 6,
            TimeUnit::Nanosecond => 9,
        }
    }

    /// ClickHouse native and Parquet autoload types, pinned by the live `clickhouse_load` matrix.
    fn native(t: &RivetType) -> Resolved<ChType> {
        match t {
            RivetType::Bool => Resolved::ok(ChType::Bool),
            RivetType::Int16 => Resolved::ok(ChType::Int16),
            RivetType::Int32 => Resolved::ok(ChType::Int32),
            RivetType::Int64 => Resolved::ok(ChType::Int64),
            RivetType::UInt64 => Resolved::ok(ChType::UInt64),
            RivetType::Float32 => Resolved::ok(ChType::Float32),
            RivetType::Float64 => Resolved::ok(ChType::Float64),
            RivetType::Decimal { precision, scale } => decimal(*precision, *scale),
            RivetType::Date => {
                let range = clickhouse_range(TemporalKind::Date);
                Resolved::warn(
                    ChType::Date32,
                    format!(
                        "{} holds {}; rivet load refuses a part holding a value outside it, pushed \
                         or pulled through a named collection, before ClickHouse would {}",
                        range.type_name,
                        range.span(),
                        range.beyond
                    ),
                )
            }
            RivetType::Time { unit } => {
                let p = fraction_digits(*unit);
                Resolved::diverge(
                    ChType::Decimal64(p),
                    ChType::DateTime64(
                        p,
                        Some(crate::types::target::CLICKHOUSE_TIMESTAMP_ZONE.into()),
                    ),
                    "ClickHouse has no TIME type: rivet load declares seconds since midnight as \
                     Decimal64, keeping the fraction; a plain Parquet autoload reads the time as \
                     a DateTime64 on 1970-01-01",
                    None,
                )
            }
            RivetType::Timestamp { unit, .. } => {
                let p = fraction_digits(*unit);
                let range = clickhouse_range(TemporalKind::Timestamp);
                Resolved::warn(
                    ChType::DateTime64(
                        p,
                        Some(crate::types::target::CLICKHOUSE_TIMESTAMP_ZONE.into()),
                    ),
                    format!(
                        "{} holds {}; rivet load refuses a part holding a value outside it, pushed \
                         or pulled through a named collection, but any other reader of the Parquet \
                         gets the nearest end, silently",
                        range.type_name,
                        range.span()
                    ),
                )
            }
            RivetType::String | RivetType::Text | RivetType::Enum => Resolved::ok(ChType::String),
            RivetType::Binary => Resolved::ok(ChType::String),
            RivetType::Json => Resolved::diverge(
                ChType::Json,
                ChType::String,
                "JSON lands as String holding the valid JSON text (rivet load declares String; \
                 a ClickHouse JSON column refuses the Parquet insert); read it with the \
                 JSONExtract* functions",
                None,
            ),
            RivetType::Uuid => Resolved::diverge(
                ChType::Uuid,
                ChType::FixedString16,
                "UUID autoloads as FixedString(16) through a plain Parquet read; `rivet load` \
                 converts it to a native UUID, and a direct read recovers it with toUUID",
                Some(
                    "toUUID(concat(substring(lower(hex({col})),1,8),'-',substring(lower(hex({col})),9,4),'-',substring(lower(hex({col})),13,4),'-',substring(lower(hex({col})),17,4),'-',substring(lower(hex({col})),21,12)))",
                ),
            ),
            RivetType::Interval => Resolved::ok(ChType::String),
            RivetType::List { inner } | RivetType::PlainList { inner } => {
                let inner_r = native(inner);
                if let (Some(inner), Some(inner_autoload)) =
                    (inner_r.target_type, inner_r.autoload_type)
                {
                    let null_note = "a ClickHouse Array cannot be NULL: a NULL list is refused at load \
                                     (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE)";
                    let note = match &inner_r.note {
                        Some(n) => format!("{null_note}; each element: {n}"),
                        None => null_note.to_string(),
                    };
                    Resolved::diverge(
                        ChType::Array(Box::new(inner)),
                        ChType::Array(Box::new(inner_autoload)),
                        note,
                        None,
                    )
                } else {
                    Resolved::fail("Array of unsupported element: -")
                }
            }
            RivetType::Unsupported { .. } => Resolved::fail(unsupported_reason(t)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::target::iceberg;
    use crate::types::target::{
        BqType, ChType, DuckType, ExportTarget, SfType, TargetColumnSpec, TargetInput,
        TargetStatus, TargetType, TemporalKind, clickhouse_range, unsupported_reason,
    };
    use crate::types::{RivetType, TypeFidelity, TypeMapping};
    use arrow::datatypes::DataType;

    /// An Iceberg column has the type its Parquet form is read as, spelled as the metadata spells it, or a refusal.
    #[test]
    fn an_iceberg_type_is_spelled_as_the_metadata_spells_it() {
        use crate::types::TimeUnit;
        let target = ExportTarget::parse("iceberg").expect("a target");
        assert_eq!(target, ExportTarget::Iceberg);
        let decimal = |precision, scale| RivetType::Decimal { precision, scale };
        let stamp = |unit, zone: Option<&str>| RivetType::Timestamp {
            unit,
            timezone: zone.map(Into::into),
        };
        let list = |inner| RivetType::List {
            inner: Box::new(inner),
        };
        let micro = TimeUnit::Microsecond;
        let nano = TimeUnit::Nanosecond;
        for (ty, want) in [
            (RivetType::Bool, "boolean"),
            (RivetType::Int16, "int"),
            (RivetType::Int64, "long"),
            (RivetType::Float32, "float"),
            (RivetType::Float64, "double"),
            (decimal(38, 0), "decimal(38, 0)"),
            (decimal(12, 2), "decimal(12, 2)"),
            (RivetType::Date, "date"),
            (RivetType::Time { unit: micro }, "time"),
            (stamp(micro, None), "timestamp"),
            (stamp(micro, Some("UTC")), "timestamptz"),
            (stamp(nano, None), "timestamp_ns"),
            (stamp(nano, Some("UTC")), "timestamptz_ns"),
            (RivetType::Json, "string"),
            (RivetType::Binary, "binary"),
            (RivetType::Uuid, "uuid"),
            (list(RivetType::Int32), "list<int>"),
        ] {
            let spec = iceberg::resolve(&input(&ty));
            assert_eq!(spec.status, TargetStatus::Ok, "{ty:?}: {:?}", spec.note);
            assert_eq!(spec.target_type.to_string(), want, "{ty:?}");
        }
        for ty in [
            RivetType::UInt64,
            decimal(39, 0),
            decimal(5, -1),
            RivetType::Time { unit: nano },
            stamp(TimeUnit::Second, None),
            stamp(TimeUnit::Millisecond, Some("UTC")),
            list(list(RivetType::Int32)),
            list(RivetType::UInt64),
        ] {
            let spec = iceberg::resolve(&input(&ty));
            assert_eq!(spec.status, TargetStatus::Fail, "{ty:?}");
        }
    }

    #[test]
    fn a_target_type_equals_its_own_name_and_no_other() {
        assert_eq!(TargetType::DuckDb(DuckType::Date), "DATE");
        assert!(TargetType::DuckDb(DuckType::Date) != "TIME");
    }

    fn input(rt: &RivetType) -> TargetInput<'_> {
        TargetInput {
            column_name: "c",
            rivet_type: rt,
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
            declared_json: false,
        }
    }

    fn bq(rt: &RivetType) -> TargetColumnSpec {
        ExportTarget::BigQuery.resolve_column(input(rt))
    }

    #[test]
    fn a_server_text_column_resolves_as_text_on_every_target() {
        let mapping = crate::types::TypeMapping {
            column_name: "c".into(),
            source_native_type: "money".into(),
            rivet_type: RivetType::Unsupported {
                native_type: "money".into(),
                reason: "no Arrow mapping".into(),
            },
            arrow_type: Some(DataType::Utf8),
            fidelity: TypeFidelity::LogicalString,
            nullable: true,
            warnings: Vec::new(),
            delivery: crate::types::Delivery::Text(crate::types::TextForm::ServerText),
            refusal: None,
            once_probed_as: None,
        };
        for target in [
            ExportTarget::DuckDb,
            ExportTarget::BigQuery,
            ExportTarget::Snowflake,
            ExportTarget::ClickHouse,
        ] {
            let spec = target.resolve_column(TargetInput::from(&mapping));
            assert_eq!(spec.status, TargetStatus::Ok, "{target:?}: {:?}", spec.note);
        }
    }

    #[test]
    fn check_names_the_lookalike_rename_and_the_name_load_refuses() {
        let named = |target: ExportTarget, name: &str| {
            target.resolve_column(TargetInput {
                column_name: name,
                ..input(&RivetType::String)
            })
        };
        let folded = named(ExportTarget::BigQuery, "\u{441}omment");
        assert_eq!(folded.status, TargetStatus::Warn);
        assert!(folded.note.unwrap().contains("loads as `comment`"));
        assert_eq!(
            named(ExportTarget::Snowflake, "\u{441}omment").status,
            TargetStatus::Fail
        );
        assert_eq!(
            named(ExportTarget::BigQuery, "\u{438}\u{43c}\u{44f}").status,
            TargetStatus::Fail
        );
        let plain = named(ExportTarget::BigQuery, "comment");
        assert_eq!((plain.status, plain.note), (TargetStatus::Ok, None));
    }
    /// Every target type renders the exact DDL spelling the resolver emitted as text before it was typed.
    #[test]
    fn every_target_type_renders_its_ddl_spelling() {
        let utc = Some("UTC".to_string());
        let cases: Vec<(TargetType, &str)> = vec![
            (BqType::Bool.into(), "BOOL"),
            (BqType::Int64.into(), "INT64"),
            (BqType::Float64.into(), "FLOAT64"),
            (BqType::Numeric.into(), "NUMERIC"),
            (BqType::BigNumeric.into(), "BIGNUMERIC"),
            (BqType::Date.into(), "DATE"),
            (BqType::Time.into(), "TIME"),
            (BqType::Timestamp.into(), "TIMESTAMP"),
            (BqType::DateTime.into(), "DATETIME"),
            (BqType::String.into(), "STRING"),
            (BqType::Bytes.into(), "BYTES"),
            (BqType::Json.into(), "JSON"),
            (
                BqType::Array(Box::new(BqType::Array(Box::new(BqType::Int64)))).into(),
                "ARRAY<STRUCT<item ARRAY<STRUCT<item INT64>>>>",
            ),
            (SfType::Boolean.into(), "BOOLEAN"),
            (SfType::Number.into(), "NUMBER"),
            (SfType::NumberPs(38, 0).into(), "NUMBER(38,0)"),
            (SfType::Float.into(), "FLOAT"),
            (SfType::Date.into(), "DATE"),
            (SfType::Time.into(), "TIME"),
            (SfType::TimestampTz.into(), "TIMESTAMP_TZ"),
            (SfType::TimestampNtz.into(), "TIMESTAMP_NTZ"),
            (SfType::Text.into(), "TEXT"),
            (SfType::Varchar.into(), "VARCHAR"),
            (SfType::Integer.into(), "INTEGER"),
            (SfType::Binary.into(), "BINARY"),
            (SfType::Variant.into(), "VARIANT"),
            (SfType::Array.into(), "ARRAY"),
            (ChType::Bool.into(), "Bool"),
            (ChType::Int16.into(), "Int16"),
            (ChType::Int32.into(), "Int32"),
            (ChType::Int64.into(), "Int64"),
            (ChType::UInt64.into(), "UInt64"),
            (ChType::Float32.into(), "Float32"),
            (ChType::Float64.into(), "Float64"),
            (ChType::Decimal(76, 2).into(), "Decimal(76, 2)"),
            (ChType::Decimal64(6).into(), "Decimal64(6)"),
            (ChType::Date32.into(), "Date32"),
            (ChType::DateTime64(9, None).into(), "DateTime64(9)"),
            (ChType::DateTime64(3, utc).into(), "DateTime64(3, 'UTC')"),
            (ChType::String.into(), "String"),
            (ChType::Json.into(), "JSON"),
            (ChType::Uuid.into(), "UUID"),
            (ChType::FixedString16.into(), "FixedString(16)"),
            (
                ChType::Array(Box::new(ChType::Array(Box::new(ChType::Uuid)))).into(),
                "Array(Nullable(Array(Nullable(UUID))))",
            ),
            (DuckType::Boolean.into(), "BOOLEAN"),
            (DuckType::SmallInt.into(), "SMALLINT"),
            (DuckType::Integer.into(), "INTEGER"),
            (DuckType::BigInt.into(), "BIGINT"),
            (DuckType::UBigInt.into(), "UBIGINT"),
            (DuckType::Float.into(), "FLOAT"),
            (DuckType::Double.into(), "DOUBLE"),
            (DuckType::DecimalBare.into(), "DECIMAL"),
            (DuckType::Decimal(18, 2).into(), "DECIMAL(18,2)"),
            (DuckType::DecimalWide.into(), "DECIMAL(38,*)"),
            (DuckType::Date.into(), "DATE"),
            (DuckType::Time.into(), "TIME"),
            (DuckType::TimestampTz.into(), "TIMESTAMPTZ"),
            (DuckType::TimestampNs.into(), "TIMESTAMP_NS"),
            (DuckType::Timestamp.into(), "TIMESTAMP"),
            (DuckType::Varchar.into(), "VARCHAR"),
            (DuckType::Blob.into(), "BLOB"),
            (DuckType::Json.into(), "JSON"),
            (DuckType::Uuid.into(), "UUID"),
            (DuckType::Interval.into(), "INTERVAL"),
            (
                DuckType::List(Box::new(DuckType::List(Box::new(DuckType::Json)))).into(),
                "JSON[][]",
            ),
            (TargetType::Unmapped, "-"),
        ];
        for (t, want) in cases {
            assert_eq!(t.to_string(), want, "{t:?}");
        }
    }

    /// The `--json` report carries a target type as its DDL string, as it did before the type was typed.
    #[test]
    fn a_target_type_serialises_as_its_ddl_string() {
        let spec = ch(&RivetType::List {
            inner: Box::new(RivetType::Uuid),
        });
        let v = serde_json::to_value(&spec).unwrap();
        assert_eq!(v["target_type"], "Array(Nullable(UUID))");
        assert_eq!(v["autoload_type"], "Array(Nullable(FixedString(16)))");
    }

    fn duck(rt: &RivetType) -> TargetColumnSpec {
        ExportTarget::DuckDb.resolve_column(input(rt))
    }
    fn sf(rt: &RivetType) -> TargetColumnSpec {
        ExportTarget::Snowflake.resolve_column(input(rt))
    }
    fn ch(rt: &RivetType) -> TargetColumnSpec {
        ExportTarget::ClickHouse.resolve_column(input(rt))
    }

    #[test]
    fn bq_nanosecond_timestamp_autoloads_as_int64() {
        let ns = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Nanosecond,
            timezone: None,
        };
        let s = bq(&ns);
        assert_eq!(s.target_type, "INT64");
        assert_eq!(s.autoload_type, "INT64");
        assert_eq!(s.status, TargetStatus::Warn);
        assert!(s.cast_sql.is_none(), "ns→BQ has no lossless temporal cast");
    }

    #[test]
    fn bq_nanosecond_zoned_timestamp_lands_as_int64_like_the_naive_one() {
        let ns_tz = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Nanosecond,
            timezone: Some("UTC".into()),
        };
        let s = bq(&ns_tz);
        assert_eq!(s.target_type, "INT64");
        assert_eq!(s.autoload_type, "INT64");
        assert_eq!(s.status, TargetStatus::Warn);
        assert!(s.cast_sql.is_none());
        for unit in [
            crate::types::TimeUnit::Second,
            crate::types::TimeUnit::Millisecond,
            crate::types::TimeUnit::Microsecond,
        ] {
            let s = bq(&RivetType::Timestamp {
                unit,
                timezone: Some("UTC".into()),
            });
            assert_eq!(s.target_type, "TIMESTAMP");
            assert_eq!(s.status, TargetStatus::Ok);
        }
    }

    #[test]
    fn duckdb_nanosecond_timestamp_is_native_timestamp_ns() {
        let ns = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Nanosecond,
            timezone: None,
        };
        let s = duck(&ns);
        assert_eq!(s.target_type, "TIMESTAMP_NS");
        assert_eq!(s.status, TargetStatus::Ok);
    }

    #[test]
    fn snowflake_nanosecond_timestamp_recovers_losslessly_at_scale_9() {
        let ns = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Nanosecond,
            timezone: None,
        };
        let s = sf(&ns);
        assert_eq!(s.target_type, "TIMESTAMP_NTZ");
        assert_eq!(s.autoload_type, "NUMBER(38,0)");
        assert_eq!(s.cast_sql.as_deref(), Some(r#"TO_TIMESTAMP_NTZ("c", 9)"#));
    }

    #[test]
    fn bq_uuid_lands_as_the_bytes_it_autoloads_as() {
        let s = bq(&RivetType::Uuid);
        assert_eq!(s.target_type, "BYTES");
        assert_eq!(s.autoload_type, "BYTES");
        assert_eq!(s.status, TargetStatus::Warn);
        assert!(s.note.unwrap().contains("TO_HEX(col)"));
        assert_eq!(s.cast_sql, None, "nothing diverges, so nothing to recover");
    }

    #[test]
    fn json_lands_as_text_and_as_the_warehouses_own_type_only_when_declared() {
        use crate::types::{ColumnOverrides, SourceColumn};
        let json =
            TypeMapping::from_source(&SourceColumn::simple("doc", "jsonb", true), RivetType::Json);
        let list = TypeMapping::from_source(
            &SourceColumn::simple("docs", "_jsonb", true),
            RivetType::List {
                inner: Box::new(RivetType::Json),
            },
        );
        let text =
            TypeMapping::from_source(&SourceColumn::simple("note", "text", true), RivetType::Text);
        let mappings = [json, list, text];
        let declares = |column: &str| ColumnOverrides::from([(column.into(), RivetType::Json)]);
        let landed = |target: ExportTarget, declared: &ColumnOverrides| {
            let specs = target.resolve_declared(&mappings, declared);
            specs.iter().map(|s| s.target_type.to_string()).collect()
        };
        let (none, doc) = (ColumnOverrides::new(), declares("doc"));
        let (bytes, item) = ("ARRAY<STRUCT<item STRING>>", "STRING");
        let long = "VARCHAR(134217728)";
        for (target, declared, want) in [
            (ExportTarget::BigQuery, &none, [item, bytes, item]),
            (ExportTarget::BigQuery, &doc, ["JSON", bytes, item]),
            (
                ExportTarget::BigQuery,
                &declares("other"),
                [item, bytes, item],
            ),
            (
                ExportTarget::BigQuery,
                &declares("note"),
                [item, bytes, item],
            ),
            (ExportTarget::Snowflake, &none, [long, "ARRAY", "TEXT"]),
            (ExportTarget::Snowflake, &doc, ["VARIANT", "ARRAY", "TEXT"]),
            (
                ExportTarget::ClickHouse,
                &none,
                ["JSON", "Array(Nullable(JSON))", "String"],
            ),
            (
                ExportTarget::ClickHouse,
                &doc,
                ["JSON", "Array(Nullable(JSON))", "String"],
            ),
            (
                ExportTarget::Iceberg,
                &doc,
                ["string", "list<string>", "string"],
            ),
        ] {
            let got: Vec<String> = landed(target, declared);
            assert_eq!(got, want, "{target:?} {declared:?}");
        }
        for (target, text) in [
            (ExportTarget::BigQuery, item),
            (ExportTarget::Snowflake, long),
        ] {
            let specs = target.resolve_table(&mappings);
            assert_eq!(specs[0].target_type, text);
            let native = target.resolve_declared(&mappings, &doc).remove(0);
            assert_eq!(native.status, TargetStatus::Warn);
            assert!(native.note.unwrap().contains("rounds"));
            assert!(native.cast_sql.unwrap().starts_with("PARSE_JSON("));
        }
        let sent = bq(&RivetType::Json);
        assert_eq!(sent.autoload_type, "BYTES");
        assert_eq!(
            sent.cast_sql.as_deref(),
            Some("SAFE_CONVERT_BYTES_TO_STRING(c)")
        );
        let kept = sf(&RivetType::Json);
        assert_eq!((kept.status, kept.cast_sql), (TargetStatus::Ok, None));
    }

    /// Text and the warehouse's own JSON clash in both directions, inside an array too, and nothing else does.
    #[test]
    fn a_target_type_clashes_with_a_held_column_of_the_other_json_form() {
        use crate::types::target::IceType;
        use crate::types::target::TypeClash::{JsonIntoText, TextIntoJson};
        let array = |t: BqType| BqType::Array(Box::new(t));
        let bq = |new: BqType, old: BqType| TargetType::from(new).clash(&old.into());
        let sf = |new: SfType, old: SfType| TargetType::from(new).clash(&old.into());
        assert_eq!(bq(BqType::String, BqType::Json), Some(TextIntoJson));
        assert_eq!(bq(BqType::Json, BqType::String), Some(JsonIntoText));
        let (texts, docs) = (array(BqType::String), array(BqType::Json));
        assert_eq!(bq(texts.clone(), docs.clone()), Some(TextIntoJson));
        assert_eq!(bq(docs.clone(), texts.clone()), Some(JsonIntoText));
        for (new, old) in [
            (BqType::String, BqType::String),
            (BqType::Json, BqType::Json),
            (texts.clone(), texts),
            (docs.clone(), docs),
            (BqType::Int64, BqType::Json),
            (BqType::String, BqType::Int64),
        ] {
            assert_eq!(bq(new, old), None);
        }
        for text in [SfType::Text, SfType::LongText, SfType::Varchar] {
            assert_eq!(sf(text.clone(), SfType::Variant), Some(TextIntoJson));
            assert_eq!(sf(SfType::Variant, text), Some(JsonIntoText));
        }
        assert_eq!(sf(SfType::LongText, SfType::Text), None);
        assert_eq!(sf(SfType::Array, SfType::Variant), None);
        let json: TargetType = ChType::Json.into();
        assert_eq!(json.clash(&ChType::String.into()), None);
        for (ty, is_array) in [
            (TargetType::from(array(BqType::Json)), true),
            (SfType::Array.into(), true),
            (ChType::Array(Box::new(ChType::String)).into(), true),
            (DuckType::List(Box::new(DuckType::Json)).into(), true),
            (IceType::List(Box::new(IceType::String)).into(), true),
            (BqType::Json.into(), false),
            (SfType::Variant.into(), false),
            (TargetType::Unmapped, false),
        ] {
            assert_eq!(ty.is_array(), is_array, "{ty}");
        }
    }

    #[test]
    fn bq_naive_timestamp_is_datetime_native_timestamp_autoload() {
        let naive = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let s = bq(&naive);
        assert_eq!(s.target_type, "DATETIME");
        assert_eq!(s.autoload_type, "TIMESTAMP");
        assert_eq!(s.status, TargetStatus::Warn);
    }

    #[test]
    fn bq_tz_timestamp_is_timestamp_ok() {
        let tz = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        };
        let s = bq(&tz);
        assert_eq!(s.target_type, "TIMESTAMP");
        assert_eq!(s.autoload_type, "TIMESTAMP");
        assert_eq!(s.status, TargetStatus::Ok);
    }

    #[test]
    fn bq_decimal_within_numeric_is_numeric() {
        let s = bq(&RivetType::Decimal {
            precision: 18,
            scale: 2,
        });
        assert_eq!(s.target_type, "NUMERIC");
        assert_eq!(s.status, TargetStatus::Ok);
    }

    #[test]
    fn bq_decimal_escalates_to_bignumeric() {
        let s = bq(&RivetType::Decimal {
            precision: 38,
            scale: 9,
        });
        assert_eq!(s.target_type, "BIGNUMERIC");
        assert_eq!(s.status, TargetStatus::Ok);
    }

    #[test]
    fn bq_decimal_negative_scale_fails() {
        let s = bq(&RivetType::Decimal {
            precision: 5,
            scale: -2,
        });
        assert_eq!(s.status, TargetStatus::Fail);
    }

    #[test]
    fn bq_uint64_recommends_numeric_warns_overflow() {
        let s = bq(&RivetType::UInt64);
        assert_eq!(s.target_type, "NUMERIC");
        assert_eq!(s.autoload_type, "INT64");
        assert_eq!(s.status, TargetStatus::Warn);
    }

    #[test]
    fn bq_list_declares_loadable_array_struct_item_ddl() {
        let t = RivetType::List {
            inner: Box::new(RivetType::String),
        };
        let s = bq(&t);
        assert_eq!(s.target_type, "ARRAY<STRUCT<item STRING>>");
        assert_eq!(s.autoload_type, "ARRAY<STRUCT<item STRING>>");
        assert!(
            !s.target_type.to_string().starts_with("REPEATED "),
            "must not emit invalid REPEATED DDL"
        );
        assert_eq!(s.status, TargetStatus::Warn);
    }

    /// A list declared plain is `ARRAY<T>` in BigQuery, with a warning that it takes no NULL element, and the type of any list everywhere else.
    #[test]
    fn a_plain_list_is_an_array_of_scalars_in_bigquery_and_any_list_elsewhere() {
        let of = |inner: RivetType| {
            let inner = Box::new(inner);
            let nested = RivetType::List {
                inner: inner.clone(),
            };
            (RivetType::PlainList { inner }, nested)
        };
        for (inner, want) in [
            (RivetType::String, "ARRAY<STRING>"),
            (RivetType::Int64, "ARRAY<INT64>"),
            (RivetType::Date, "ARRAY<DATE>"),
        ] {
            let (plain, nested) = of(inner);
            let s = bq(&plain);
            assert_eq!(
                [s.target_type, s.autoload_type].map(|t| t.to_string()),
                [want; 2]
            );
            assert_eq!((s.status, s.cast_sql), (TargetStatus::Warn, None));
            let note = s.note.unwrap();
            assert!(note.contains("cannot hold a NULL element"), "{note}");
            for resolve in [duck, sf, ch] {
                assert_eq!(resolve(&plain).target_type, resolve(&nested).target_type);
            }
        }
        let (bad, _) = of(RivetType::Unsupported {
            native_type: "geometry".into(),
            reason: "no Arrow mapping".into(),
        });
        for spec in [bq(&bad), duck(&bad), sf(&bad), ch(&bad)] {
            assert_eq!(spec.status, TargetStatus::Fail);
        }
    }

    /// The nested and the plain form of an array clash in both directions; two arrays of one form clash as their elements do.
    #[test]
    fn the_two_forms_of_a_bigquery_array_clash() {
        use crate::types::target::TypeClash::{NestedIntoPlain, PlainIntoNested, TextIntoJson};
        let nested = |t: BqType| BqType::Array(Box::new(t));
        let plain = |t: BqType| BqType::PlainArray(Box::new(t));
        let clash = |new: BqType, old: BqType| TargetType::from(new).clash(&old.into());
        for (new, old, want) in [
            (
                plain(BqType::Int64),
                nested(BqType::Int64),
                Some(PlainIntoNested),
            ),
            (
                nested(BqType::Int64),
                plain(BqType::Int64),
                Some(NestedIntoPlain),
            ),
            (plain(BqType::Int64), plain(BqType::Int64), None),
            (
                plain(BqType::String),
                plain(BqType::Json),
                Some(TextIntoJson),
            ),
            (plain(BqType::Int64), BqType::Int64, None),
        ] {
            assert_eq!(clash(new.clone(), old.clone()), want, "{new} into {old}");
        }
        assert!(TargetType::from(plain(BqType::Int64)).is_array());
        assert!(plain(BqType::Date).is_temporal() && !plain(BqType::Int64).is_temporal());
    }

    #[test]
    fn bq_unsupported_is_fail_row_not_panic() {
        let t = RivetType::Unsupported {
            native_type: "geometry".into(),
            reason: "no mapping".into(),
        };
        let s = bq(&t);
        assert_eq!(s.status, TargetStatus::Fail);
        assert_eq!(s.target_type, "-");
    }

    #[test]
    fn bq_standard_scalars_ok() {
        for (rt, native) in [
            (RivetType::Bool, "BOOL"),
            (RivetType::Int64, "INT64"),
            (RivetType::Float64, "FLOAT64"),
            (RivetType::Date, "DATE"),
            (RivetType::String, "STRING"),
            (RivetType::Binary, "BYTES"),
            (RivetType::Enum, "STRING"),
        ] {
            let s = bq(&rt);
            assert_eq!(s.target_type, native, "{rt:?}");
            assert_eq!(s.autoload_type, native, "{rt:?}");
            assert_eq!(s.status, TargetStatus::Ok, "{rt:?}");
        }
    }

    #[test]
    fn duckdb_reads_everything_natively() {
        let naive = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        for rt in [
            RivetType::Json,
            RivetType::Uuid,
            RivetType::UInt64,
            naive,
            RivetType::List {
                inner: Box::new(RivetType::Int64),
            },
        ] {
            let s = duck(&rt);
            assert_eq!(
                s.target_type, s.autoload_type,
                "DuckDB autoload must equal native for {rt:?}"
            );
            assert_ne!(s.status, TargetStatus::Fail, "{rt:?}");
        }
    }

    #[test]
    fn duckdb_native_type_names() {
        assert_eq!(duck(&RivetType::Json).target_type, "JSON");
        assert_eq!(duck(&RivetType::Uuid).target_type, "UUID");
        assert_eq!(duck(&RivetType::UInt64).target_type, "UBIGINT");
        assert_eq!(
            duck(&RivetType::Decimal {
                precision: 18,
                scale: 2
            })
            .target_type,
            "DECIMAL(18,2)"
        );
        assert_eq!(
            duck(&RivetType::List {
                inner: Box::new(RivetType::Int64)
            })
            .target_type,
            "BIGINT[]"
        );
    }

    #[test]
    fn parse_accepts_aliases() {
        assert_eq!(ExportTarget::parse("bq"), Some(ExportTarget::BigQuery));
        assert_eq!(
            ExportTarget::parse("BigQuery"),
            Some(ExportTarget::BigQuery)
        );
        assert_eq!(ExportTarget::parse("duckdb"), Some(ExportTarget::DuckDb));
        assert_eq!(ExportTarget::parse("nope"), None);
    }

    #[test]
    fn resolve_table_preserves_order_and_names() {
        use crate::types::SourceColumn;
        let mappings = vec![
            TypeMapping::from_source(&SourceColumn::simple("a", "int8", true), RivetType::Int64),
            TypeMapping::from_source(&SourceColumn::simple("b", "jsonb", true), RivetType::Json),
        ];
        let specs = ExportTarget::BigQuery.resolve_table(&mappings);
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].column_name, "a");
        assert_eq!(specs[1].column_name, "b");
        assert_eq!(specs[1].target_type, "STRING");
    }

    #[test]
    fn cast_sql_is_none_when_post_load_recovery_is_impossible() {
        let u = bq(&RivetType::UInt64);
        assert!(
            u.cast_sql.is_none(),
            "overflowed UINT64 has no lossless post-load recovery"
        );
        let note = u.note.unwrap().to_lowercase();
        assert!(
            note.contains("override"),
            "UINT64 note must point to the source-side override, got: {note}"
        );
    }

    #[test]
    fn cast_sql_present_only_when_lossless_post_load() {
        assert!(
            bq(&RivetType::Json)
                .cast_sql
                .unwrap()
                .contains("SAFE_CONVERT_BYTES_TO_STRING")
        );
        let naive = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        assert!(bq(&naive).cast_sql.unwrap().contains("DATETIME"));
    }

    #[test]
    fn every_divergence_offers_a_recovery_path() {
        let naive = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let cases = [RivetType::Json, RivetType::UInt64, naive];
        for rt in cases {
            let s = bq(&rt);
            assert_ne!(s.autoload_type, s.target_type, "case must diverge: {rt:?}");
            let has_cast = s.cast_sql.is_some();
            let note = s.note.as_deref().unwrap_or("").to_lowercase();
            let describes_recovery = note.contains("after load") || note.contains("override");
            assert!(
                has_cast || describes_recovery,
                "divergent {rt:?} must offer a recovery (cast_sql or a recovery note)"
            );
        }
    }

    #[test]
    fn bq_decimal_limit_boundaries() {
        assert_eq!(
            bq(&RivetType::Decimal {
                precision: 76,
                scale: 38
            })
            .status,
            TargetStatus::Ok
        );
        assert_eq!(
            bq(&RivetType::Decimal {
                precision: 77,
                scale: 38
            })
            .status,
            TargetStatus::Fail
        );
        assert_eq!(
            bq(&RivetType::Decimal {
                precision: 76,
                scale: 39
            })
            .status,
            TargetStatus::Fail
        );
        for (p, s, want) in [
            (38, 0, TargetStatus::Ok),
            (39, 1, TargetStatus::Ok),
            (39, 0, TargetStatus::Fail),
            (50, 0, TargetStatus::Fail),
            (65, 0, TargetStatus::Fail),
            (76, 0, TargetStatus::Fail),
        ] {
            let r = bq(&RivetType::Decimal {
                precision: p,
                scale: s,
            });
            assert_eq!(r.status, want, "decimal({p},{s}): {:?}", r.note);
        }
        assert_eq!(
            bq(&RivetType::Decimal {
                precision: 30,
                scale: 0
            })
            .target_type,
            "BIGNUMERIC"
        );
    }

    #[test]
    fn duckdb_decimal_over_38_autoloads_as_double_not_a_false_native_decimal() {
        let s = duck(&RivetType::Decimal {
            precision: 40,
            scale: 2,
        });
        assert_eq!(s.status, TargetStatus::Warn);
        assert_eq!(
            s.autoload_type, "DOUBLE",
            "autoload_type must tell the truth (real DuckDB autoloads wide decimals as DOUBLE)"
        );
        assert_ne!(
            s.target_type, s.autoload_type,
            "a lossy autoload must be flagged as a divergence, not autoload==target"
        );
        assert!(
            s.cast_sql.is_none(),
            "DOUBLE is already lossy — no post-load cast recovers the dropped precision"
        );
    }

    #[test]
    fn snowflake_decimal_over_38_fails_not_falsely_ok() {
        assert_eq!(
            sf(&RivetType::Decimal {
                precision: 50,
                scale: 10
            })
            .status,
            TargetStatus::Fail,
            "p>38 has no exact Snowflake NUMBER type"
        );
        assert_eq!(
            sf(&RivetType::Decimal {
                precision: 38,
                scale: 10
            })
            .status,
            TargetStatus::Ok
        );
    }

    /// Snowflake NUMBER holds scale 0..=37 at precision <= 38: scale 37 builds, scale 38 is refused.
    #[test]
    fn snowflake_decimal_scale_past_37_fails() {
        let dec = |precision, scale| sf(&RivetType::Decimal { precision, scale });
        let ok = dec(38, 37);
        assert_eq!(ok.status, TargetStatus::Ok);
        assert_eq!(ok.target_type, "NUMBER(38,37)");
        let past = dec(38, 38);
        assert_eq!(past.status, TargetStatus::Fail);
        assert_eq!(past.target_type, TargetType::Unmapped);
        let note = past.note.unwrap();
        assert!(
            note.contains("decimal(38,38)") && note.contains("max scale 37"),
            "{note}"
        );
        assert_eq!(dec(37, 37).target_type, "NUMBER(37,37)");
        assert_eq!(dec(30, 38).status, TargetStatus::Fail);
        assert_eq!(dec(50, 40).status, TargetStatus::Fail);
    }

    /// Every decimal Snowflake built before the scale ceiling still builds as it did; the other targets are not reached.
    #[test]
    fn decimals_below_the_snowflake_scale_ceiling_resolve_as_before() {
        for precision in 1..=38u8 {
            for scale in 0..=i8::try_from(precision.min(37)).unwrap() {
                let rt = RivetType::Decimal { precision, scale };
                let s = sf(&rt);
                assert_eq!(s.status, TargetStatus::Ok, "decimal({precision},{scale})");
                assert_eq!(
                    s.target_type,
                    format!("NUMBER({precision},{scale})").as_str()
                );
                assert_eq!(s.autoload_type, s.target_type);
                assert!(s.note.is_none() && s.cast_sql.is_none());
            }
        }
        let neg = sf(&RivetType::Decimal {
            precision: 10,
            scale: -3,
        });
        assert_eq!(neg.status, TargetStatus::Warn);
        assert_eq!(neg.target_type, "NUMBER");
        let wide = RivetType::Decimal {
            precision: 38,
            scale: 38,
        };
        assert_eq!(bq(&wide).target_type, "BIGNUMERIC");
        assert_eq!(duck(&wide).target_type, "DECIMAL(38,38)");
        assert_eq!(ch(&wide).target_type, "Decimal(38, 38)");
        for target in [
            ExportTarget::BigQuery,
            ExportTarget::DuckDb,
            ExportTarget::ClickHouse,
        ] {
            assert_eq!(
                target.resolve_column(input(&wide)).status,
                TargetStatus::Ok,
                "{target:?}"
            );
        }
    }

    #[test]
    fn clickhouse_decimal_over_76_fails() {
        assert_eq!(
            ch(&RivetType::Decimal {
                precision: 80,
                scale: 2
            })
            .status,
            TargetStatus::Fail
        );
        assert_eq!(
            ch(&RivetType::Decimal {
                precision: 76,
                scale: 2
            })
            .status,
            TargetStatus::Ok
        );
    }

    /// `rivet load` refuses a non-identifier column on ClickHouse too, so `check` must say so.
    #[test]
    fn clickhouse_grades_a_column_name_the_load_refuses_as_fail() {
        let mut spec = TargetColumnSpec {
            column_name: "naïve col".into(),
            target_type: ChType::String.into(),
            autoload_type: ChType::String.into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        };
        ExportTarget::ClickHouse.grade_column_name(&mut spec);
        assert_eq!(spec.status, TargetStatus::Fail, "{:?}", spec.note);
        let mut plain = TargetColumnSpec {
            column_name: "naive_col".into(),
            ..spec.clone()
        };
        plain.status = TargetStatus::Ok;
        plain.note = None;
        ExportTarget::ClickHouse.grade_column_name(&mut plain);
        assert_eq!(plain.status, TargetStatus::Ok);
    }

    #[test]
    fn clickhouse_time_loads_as_decimal_seconds_of_day() {
        let s = ch(&RivetType::Time {
            unit: crate::types::TimeUnit::Microsecond,
        });
        assert_eq!(s.target_type, "Decimal64(6)");
        assert_eq!(s.autoload_type, "DateTime64(6, 'UTC')");
        assert_eq!(s.status, TargetStatus::Warn);
    }

    #[test]
    fn clickhouse_says_what_its_timestamps_and_arrays_cannot_hold() {
        let ts = ch(&RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        });
        assert_eq!(
            (ts.target_type.to_string().as_str(), ts.status),
            ("DateTime64(6, 'UTC')", TargetStatus::Warn)
        );
        assert!(
            ts.note
                .as_deref()
                .unwrap_or("")
                .contains("1900-01-01 to 2299-12-31")
        );
        let list = ch(&RivetType::List {
            inner: Box::new(RivetType::Int32),
        });
        assert_eq!(list.status, TargetStatus::Warn);
        assert!(
            list.note
                .as_deref()
                .unwrap_or("")
                .contains("a NULL list is refused at load (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE)")
        );
        let uuids = ch(&RivetType::List {
            inner: Box::new(RivetType::Uuid),
        });
        assert_eq!(
            (
                uuids.target_type.to_string().as_str(),
                uuids.autoload_type.to_string().as_str()
            ),
            ("Array(Nullable(UUID))", "Array(Nullable(FixedString(16)))"),
            "an array's autoload is its element's"
        );
        assert!(
            uuids
                .note
                .as_deref()
                .unwrap_or("")
                .contains("UUID autoloads as FixedString(16)"),
            "{:?}",
            uuids.note
        );
        let json = ch(&RivetType::List {
            inner: Box::new(RivetType::Json),
        });
        assert_eq!(json.autoload_type, "Array(Nullable(String))");
        let stamps = ch(&RivetType::List {
            inner: Box::new(RivetType::Timestamp {
                unit: crate::types::TimeUnit::Microsecond,
                timezone: None,
            }),
        });
        assert!(
            stamps
                .note
                .as_deref()
                .unwrap_or("")
                .contains("1900-01-01 to 2299-12-31"),
            "an element's range warning reaches the array: {:?}",
            stamps.note
        );
    }

    /// ClickHouse's date and timestamp ranges are the ones measured on the server, and the notes quote them.
    #[test]
    fn clickhouse_ranges_are_the_measured_ones_and_the_notes_quote_them() {
        for (kind, name) in [
            (TemporalKind::Date, "Date32"),
            (TemporalKind::Timestamp, "DateTime64"),
        ] {
            let r = clickhouse_range(kind);
            assert_eq!(
                (r.type_name, r.lo_secs, r.hi_secs, r.span().as_str()),
                (
                    name,
                    -2_208_988_800,
                    10_413_791_999,
                    "1900-01-01 to 2299-12-31"
                )
            );
        }
        let date = ch(&RivetType::Date);
        assert_eq!(
            (date.target_type.to_string().as_str(), date.status),
            ("Date32", TargetStatus::Warn)
        );
        assert_eq!(
            date.note.as_deref(),
            Some(
                "Date32 holds 1900-01-01 to 2299-12-31; rivet load refuses a part holding a value \
                 outside it, pushed or pulled through a named collection, before ClickHouse would \
                 reject the insert, or store 2300-01-01 as 2299-12-31 silently"
            )
        );
        let dates = ch(&RivetType::List {
            inner: Box::new(RivetType::Date),
        });
        assert!(
            dates
                .note
                .as_deref()
                .unwrap_or("")
                .contains("Date32 holds 1900-01-01 to 2299-12-31"),
            "{:?}",
            dates.note
        );
    }

    #[test]
    fn clickhouse_nanosecond_timestamp_is_datetime64_9() {
        let s = ch(&RivetType::Timestamp {
            unit: crate::types::TimeUnit::Nanosecond,
            timezone: None,
        });
        assert_eq!(s.target_type, "DateTime64(9, 'UTC')");
        assert_eq!(
            s.status,
            TargetStatus::Warn,
            "the 1900-2299 range is said, not hidden"
        );
    }

    #[test]
    fn clickhouse_enum_autoloads_as_text() {
        let s = ch(&RivetType::Enum);
        assert_eq!(s.target_type, "String");
        assert_eq!(s.status, TargetStatus::Ok);
    }

    #[test]
    fn snowflake_enum_autoloads_as_text() {
        let s = sf(&RivetType::Enum);
        assert_eq!(
            s.status,
            TargetStatus::Ok,
            "enum labels are a clean text autoload"
        );
        assert_eq!(
            s.autoload_type, s.target_type,
            "a text enum has no autoload divergence"
        );
    }

    #[test]
    fn list_of_unsupported_element_fails_on_every_target() {
        let bad = RivetType::List {
            inner: Box::new(RivetType::Unsupported {
                native_type: "geometry".into(),
                reason: "no Arrow mapping".into(),
            }),
        };
        for spec in [bq(&bad), duck(&bad), sf(&bad), ch(&bad)] {
            assert_eq!(
                spec.status,
                TargetStatus::Fail,
                "a list of an unsupported element must fail cleanly"
            );
        }
    }

    #[test]
    fn interval_resolves_to_a_text_or_native_type_per_target() {
        assert_eq!(bq(&RivetType::Interval).target_type, "STRING");
        assert_eq!(duck(&RivetType::Interval).target_type, "INTERVAL");
        assert_eq!(sf(&RivetType::Interval).target_type, "TEXT");
        assert_eq!(ch(&RivetType::Interval).target_type, "String");
        for spec in [
            bq(&RivetType::Interval),
            duck(&RivetType::Interval),
            sf(&RivetType::Interval),
            ch(&RivetType::Interval),
        ] {
            assert_eq!(spec.status, TargetStatus::Ok);
        }
    }

    #[test]
    fn decimal_negative_scale_is_handled_not_dropped_per_target() {
        let neg = RivetType::Decimal {
            precision: 10,
            scale: -2,
        };
        assert_eq!(bq(&neg).status, TargetStatus::Fail);
        assert_eq!(duck(&neg).status, TargetStatus::Warn);
        assert_eq!(sf(&neg).status, TargetStatus::Warn);
        assert_eq!(ch(&neg).status, TargetStatus::Warn);
        assert_eq!(
            ch(&neg).target_type,
            "Decimal(12, 0)",
            "never the bare `Decimal`, which ClickHouse reads as Decimal(10, 0)"
        );
        let wide = RivetType::Decimal {
            precision: 70,
            scale: -10,
        };
        assert_eq!(ch(&wide).status, TargetStatus::Fail);
        let edge = RivetType::Decimal {
            precision: 70,
            scale: -6,
        };
        assert_eq!(
            ch(&edge).target_type,
            "Decimal(76, 0)",
            "width 76 still fits"
        );
        let zero = RivetType::Decimal {
            precision: 10,
            scale: 0,
        };
        assert_eq!(
            (ch(&zero).status, ch(&zero).target_type.to_string().as_str()),
            (TargetStatus::Ok, "Decimal(10, 0)"),
            "scale 0 is an ordinary decimal"
        );
    }

    /// Scale 0 is an ordinary decimal on DuckDB and Snowflake too: the negative-scale warning starts below zero.
    #[test]
    fn a_decimal_of_scale_zero_is_not_a_negative_scale() {
        let zero = RivetType::Decimal {
            precision: 10,
            scale: 0,
        };
        for spec in [duck(&zero), sf(&zero)] {
            assert_eq!(spec.status, TargetStatus::Ok, "{:?}", spec.target_type);
            assert_eq!(spec.note, None);
        }
        assert_eq!(duck(&zero).target_type.to_string(), "DECIMAL(10,0)");
        assert_eq!(sf(&zero).target_type.to_string(), "NUMBER(10,0)");
    }

    /// A column rivet cannot map fails on every target with the source's own reason, not a blank or a stock phrase.
    #[test]
    fn an_unsupported_column_fails_with_the_sources_reason() {
        let odd = RivetType::Unsupported {
            native_type: "geometry".into(),
            reason: "PostGIS geometry has no interchange form".into(),
        };
        for spec in [bq(&odd), duck(&odd), sf(&odd), ch(&odd)] {
            assert_eq!(spec.status, TargetStatus::Fail);
            assert_eq!(
                spec.note.as_deref(),
                Some("PostGIS geometry has no interchange form")
            );
        }
        assert_eq!(unsupported_reason(&RivetType::Bool), "no target mapping");
    }

    #[test]
    fn bq_recovery_sql_casts_native_types() {
        use crate::types::{SourceColumn, TimeUnit};
        let naive = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let mappings = vec![
            TypeMapping::from_source(&SourceColumn::simple("id", "int8", true), RivetType::Int64),
            TypeMapping::from_source(
                &SourceColumn::simple("attrs", "jsonb", true),
                RivetType::Json,
            ),
            TypeMapping::from_source(&SourceColumn::simple("uid", "uuid", true), RivetType::Uuid),
            TypeMapping::from_source(
                &SourceColumn::simple("created_at", "timestamp", true),
                naive,
            ),
            TypeMapping::from_source(
                &SourceColumn::simple("tags", "_text", true),
                RivetType::List {
                    inner: Box::new(RivetType::String),
                },
            ),
        ];
        let specs = ExportTarget::BigQuery.resolve_table(&mappings);
        let sql = ExportTarget::BigQuery
            .recovery_sql(&specs, "payments")
            .expect("BigQuery has a recovery SQL");
        assert!(sql.contains("  SAFE_CONVERT_BYTES_TO_STRING(attrs) AS attrs"));
        assert!(
            !sql.contains("AS uid"),
            "uuid lands as the BYTES it autoloads as: no cast"
        );
        assert!(sql.contains("DATETIME(created_at) AS created_at"));
        assert!(!sql.contains("AS tags") && !sql.contains("UNNEST(tags)"));
        assert!(sql.contains("SELECT\n  id"));
        assert!(sql.contains("CREATE OR REPLACE TABLE `payments`"));
        assert!(sql.contains("FROM `payments__staging`"));
    }

    #[test]
    fn duckdb_needs_no_recovery() {
        let mappings = vec![TypeMapping::from_source(
            &crate::types::SourceColumn::simple("attrs", "json", true),
            RivetType::Json,
        )];
        let specs = ExportTarget::DuckDb.resolve_table(&mappings);
        assert!(
            ExportTarget::DuckDb.recovery_sql(&specs, "t").is_none(),
            "DuckDB autoloads every logical type natively — no recovery needed"
        );
    }

    #[test]
    fn recovery_sql_projects_every_column_once_and_only_casts_divergent() {
        use crate::types::{SourceColumn, TimeUnit};
        let naive = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let cols: [(&str, RivetType); 6] = [
            ("id", RivetType::Int64),
            (
                "amount",
                RivetType::Decimal {
                    precision: 18,
                    scale: 2,
                },
            ),
            ("attrs", RivetType::Json),
            ("uid", RivetType::Uuid),
            ("created_at", naive),
            (
                "tags",
                RivetType::List {
                    inner: Box::new(RivetType::String),
                },
            ),
        ];
        let mappings: Vec<_> = cols
            .iter()
            .cloned()
            .map(|(n, rt)| TypeMapping::from_source(&SourceColumn::simple(n, "x", true), rt))
            .collect();
        let specs = ExportTarget::BigQuery.resolve_table(&mappings);
        let sql = ExportTarget::BigQuery.recovery_sql(&specs, "t").unwrap();

        let body = sql
            .split("SELECT\n")
            .nth(1)
            .and_then(|s| s.split("\nFROM").next())
            .expect("recovery SQL has a SELECT … FROM body");
        assert_eq!(
            body.split(",\n").count(),
            cols.len(),
            "one projection per column, got:\n{body}"
        );
        for (name, _) in &cols {
            assert!(body.contains(name), "column {name} missing:\n{body}");
        }
        assert!(body.contains("  id,") && !body.contains("AS id"));
        assert!(body.contains("  amount,") && !body.contains("AS amount"));
        assert!(body.contains("  SAFE_CONVERT_BYTES_TO_STRING(attrs) AS attrs"));
        assert!(
            !body.contains("AS uid"),
            "uuid is BYTES on both sides: passthrough"
        );
        assert!(body.contains("DATETIME(created_at) AS created_at"));
        assert!(!body.contains("AS tags") && !body.contains("UNNEST(tags)"));
    }

    #[test]
    fn clickhouse_recovery_sql_casts_uuid_from_its_own_cast_sql() {
        use crate::types::SourceColumn;
        let cols: [(&str, RivetType); 4] = [
            ("id", RivetType::Int64),
            ("attrs", RivetType::Json),
            ("uid", RivetType::Uuid),
            ("k", RivetType::Int32),
        ];
        let mappings: Vec<_> = cols
            .iter()
            .cloned()
            .map(|(n, rt)| TypeMapping::from_source(&SourceColumn::simple(n, "x", true), rt))
            .collect();
        let specs = ExportTarget::ClickHouse.resolve_table(&mappings);
        let sql = ExportTarget::ClickHouse
            .recovery_sql(&specs, "events")
            .expect("ClickHouse has a recovery SQL");

        assert!(
            sql.contains("toUUID(concat(") && sql.contains("hex(uid)") && sql.contains("AS uid"),
            "uuid must recover via the emitted toUUID cast:\n{sql}"
        );
        assert!(sql.contains("  attrs") && !sql.contains("AS attrs"));
        assert!(sql.contains("  id") && !sql.contains("AS id"));
        assert!(sql.contains("CREATE TABLE events ENGINE = MergeTree"));
        assert!(sql.contains("FROM events__staging"));
        let body = sql
            .split("SELECT\n")
            .nth(1)
            .and_then(|s| s.split("\nFROM").next())
            .expect("recovery SQL has a SELECT … FROM body");
        assert_eq!(
            body.split(",\n").count(),
            cols.len(),
            "one projection per column:\n{body}"
        );
    }

    #[test]
    fn snowflake_autoload_degradations_and_native_casts() {
        let u = sf(&RivetType::Uuid);
        assert_eq!(u.target_type, "TEXT");
        assert_eq!(u.autoload_type, "BINARY");
        assert!(u.cast_sql.unwrap().contains("HEX_ENCODE"));
        let naive = RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let t = sf(&naive);
        assert_eq!(t.target_type, "TIMESTAMP_NTZ");
        assert_eq!(t.autoload_type, "NUMBER(38,0)");
        assert!(t.cast_sql.unwrap().contains("TO_TIMESTAMP_NTZ"));
        let tm = sf(&RivetType::Time {
            unit: crate::types::TimeUnit::Microsecond,
        });
        assert_eq!(tm.target_type, "TIME");
        assert!(tm.cast_sql.unwrap().contains("TIME_FROM_PARTS"));
        let d = sf(&RivetType::Decimal {
            precision: 18,
            scale: 2,
        });
        assert_eq!(d.target_type, "NUMBER(18,2)");
        assert!(d.cast_sql.is_none());
        let l = sf(&RivetType::List {
            inner: Box::new(RivetType::Int64),
        });
        assert_eq!(l.target_type, "ARRAY");
        assert_eq!(l.autoload_type, "VARIANT");
        assert!(l.cast_sql.unwrap().ends_with("::ARRAY"));
    }

    #[test]
    fn snowflake_recovery_sql_quotes_columns_and_casts() {
        use crate::types::{SourceColumn, TimeUnit};
        let naive = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let mappings = vec![
            TypeMapping::from_source(&SourceColumn::simple("id", "int8", true), RivetType::Int64),
            TypeMapping::from_source(
                &SourceColumn::simple("attrs", "jsonb", true),
                RivetType::Json,
            ),
            TypeMapping::from_source(&SourceColumn::simple("uid", "uuid", true), RivetType::Uuid),
            TypeMapping::from_source(
                &SourceColumn::simple("created_at", "timestamp", true),
                naive,
            ),
        ];
        let specs = ExportTarget::Snowflake.resolve_table(&mappings);
        let sql = ExportTarget::Snowflake.recovery_sql(&specs, "t").unwrap();
        assert!(sql.contains("\"id\" AS id"));
        assert!(sql.contains("\"attrs\" AS attrs"));
        assert!(sql.contains("HEX_ENCODE(\"uid\")"));
        assert!(sql.contains("TO_TIMESTAMP_NTZ(\"created_at\", 6) AS created_at"));
        assert!(sql.contains("BINARY_AS_TEXT=FALSE"));
        assert!(sql.contains("MATCH_BY_COLUMN_NAME"));
        assert!(sql.contains("FROM t__staging"));
    }

    #[test]
    fn parse_accepts_snowflake() {
        assert_eq!(
            ExportTarget::parse("snowflake"),
            Some(ExportTarget::Snowflake)
        );
        assert_eq!(ExportTarget::parse("sf"), Some(ExportTarget::Snowflake));
    }

    #[test]
    fn parse_accepts_clickhouse() {
        assert_eq!(
            ExportTarget::parse("clickhouse"),
            Some(ExportTarget::ClickHouse)
        );
        assert_eq!(ExportTarget::parse("ch"), Some(ExportTarget::ClickHouse));
    }

    #[test]
    fn valid_target_names_lists_every_parseable_target() {
        let names = ExportTarget::valid_target_names();
        assert!(names.contains("snowflake"), "got: {names}");
        assert!(names.contains("bigquery"), "got: {names}");
        assert!(names.contains("duckdb"), "got: {names}");
        assert!(names.contains("clickhouse"), "got: {names}");
    }
}
