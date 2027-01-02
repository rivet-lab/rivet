//! Postgres → Arrow conversion machinery.

use crate::config::dial::postgres::Pg as _;
use crate::error::codes;
use anyhow::OrCode as _;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, ListBuilder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Schema, SchemaRef, Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow::record_batch::RecordBatch;
use chrono::Timelike as _;
use postgres::Row;
use postgres::types::{FromSql as PgFromSql, Kind, Type};

use crate::error::Result;
use crate::source::pg_numeric_wire::{
    PgNumericWire, numeric_wire_plain_at_display_scale, numeric_wire_special_text,
    numeric_wire_to_scaled_i128,
};
use crate::source::schema_build::SchemaBuild;
use crate::types::kind::CommonKind;
use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};

use crate::source::interval_iso::pg_interval_to_iso8601;
use crate::source::{primitive_column, unheld_decimal, value_within_ceiling};

/// A PostgreSQL `uuid` as its canonical 16 bytes, borrowed from the row.
struct PgUuidBytes<'a>(Cow<'a, [u8; 16]>);

impl<'a> PgFromSql<'a> for PgUuidBytes<'a> {
    fn accepts(ty: &Type) -> bool {
        ty == &Type::UUID
    }

    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if let Ok(bytes) = raw.try_into() {
            return Ok(Self(Cow::Borrowed(bytes)));
        }
        let text = simdutf8::basic::from_utf8(raw)?.trim();
        Ok(Self(Cow::Owned(uuid::Uuid::parse_str(text)?.into_bytes())))
    }
}

/// PostgreSQL `time` as raw microseconds since midnight, refusing `24:00:00`.
struct PgTimeMicros(i64);

impl<'a> PgFromSql<'a> for PgTimeMicros {
    fn accepts(ty: &Type) -> bool {
        ty == &Type::TIME
    }

    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let us = i64::from_be_bytes(raw.try_into()?);
        if !crate::types::is_time_of_day(us) {
            return Err(format!("time of {us} microseconds is outside 00:00..24:00").into());
        }
        Ok(Self(us))
    }
}

/// Any PostgreSQL integer cell (`int2`/`int4`/`int8`/`oid`) decoded at its wire width, widened to i64.
struct PgInt(i64);

impl<'a> PgFromSql<'a> for PgInt {
    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8 | Type::OID)
    }

    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(match *ty {
            Type::INT2 => i16::from_be_bytes(raw.try_into()?).into(),
            Type::INT4 => i32::from_be_bytes(raw.try_into()?).into(),
            Type::OID => u32::from_be_bytes(raw.try_into()?).into(),
            _ => i64::from_be_bytes(raw.try_into()?),
        }))
    }
}

/// A `columns:` override the wire value cannot be read as, named instead of panicking in `Row::get`.
fn pg_override_mismatch(
    col: &str,
    wire: &Type,
    declared: &str,
    cause: impl std::fmt::Display,
) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
        format!(
            "postgres: column `{col}` is declared {declared} by a `columns:` override but \
             PostgreSQL sends it as {wire} ({cause}) — rivet does not convert it. Remove the \
             override, or CAST the column to that type in the export's `query:`.",
        ),
    ))
}

/// A wire payload that does not decode (invalid UTF-8 from a SQL_ASCII server, a malformed value), refused by name.
fn pg_undecodable(
    col: &str,
    wire: &Type,
    cause: &(dyn std::error::Error + 'static),
) -> anyhow::Error {
    let msg = if cause.is::<std::str::Utf8Error>() || cause.is::<simdutf8::basic::Utf8Error>() {
        format!(
            "postgres: column `{col}` ({wire}) holds a value that is not valid UTF-8 ({cause}) — \
             the server stored the bytes unchecked (a SQL_ASCII database does). rivet refuses \
             rather than aborting or writing NULL. {}",
            crate::source::postgres::broken_text::remedy(col)
        )
    } else {
        format!(
            "postgres: column `{col}` ({wire}) sent a malformed wire payload rivet cannot decode \
             ({cause}). rivet refuses rather than writing NULL, because a NULL here is \
             indistinguishable from a genuinely absent value. CAST the column to text in the \
             export's `query:`, or exclude the column."
        )
    };
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        msg,
    ))
}

/// Name a failed cell read: a wire type the declared type rejects, or a payload that does not decode.
fn pg_cell_error(
    col: &str,
    wire: &Type,
    declared: &str,
    cause: &(dyn std::error::Error + 'static),
) -> anyhow::Error {
    if cause.is::<postgres::types::WrongType>() {
        pg_override_mismatch(col, wire, declared, cause)
    } else {
        pg_undecodable(col, wire, cause)
    }
}

/// Read one cell as `T`, turning a wire/override mismatch or an undecodable payload into a named error.
fn pg_cell<'a, T: PgFromSql<'a>>(
    row: &'a Row,
    col_idx: usize,
    declared: &str,
) -> Result<Option<T>> {
    row.try_get::<_, Option<T>>(col_idx).map_err(|e| {
        let c = match pg_column(row, col_idx) {
            Ok(c) => c,
            Err(narrow) => return narrow,
        };
        let cause = std::error::Error::source(&e).unwrap_or(&e);
        pg_cell_error(c.name(), c.type_(), declared, cause)
    })
}

/// Side A re-reads a cell `build_array` already decoded; an error there surfaces as a checksum mismatch.
fn side_a<T>(cell: Result<Option<T>>) -> Option<T> {
    cell.ok().flatten()
}

/// Narrow a widened integer to the declared width, refusing a value that does not fit.
fn narrow_int<T: TryFrom<i64>>(
    v: i64,
    col: &str,
    wire: impl std::fmt::Display,
    declared: &str,
) -> Result<T> {
    T::try_from(v).map_err(|_too_large| {
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "postgres: column `{col}` ({wire}) holds {v}, which does not fit the {declared} \
                 declared by its `columns:` override — rivet refuses rather than wrapping \
                 or writing NULL. Declare a wider integer type, or remove the override.",
            ),
        ))
    })
}

/// The column `col_idx` of `row`, or the coded stop of a row narrower than its schema.
fn pg_column(row: &Row, col_idx: usize) -> Result<&postgres::Column> {
    row.columns().get(col_idx).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            format!(
                "postgres: the schema reads column {col_idx} of a row that holds {}",
                row.columns().len()
            ),
        )
    })
}

/// An integer cell narrowed to the declared width, refusing a value that does not fit.
fn pg_int_cell<T: TryFrom<i64>>(row: &Row, col_idx: usize, declared: &str) -> Result<Option<T>> {
    match pg_cell::<PgInt>(row, col_idx, declared)? {
        None => Ok(None),
        Some(PgInt(v)) => {
            let c = pg_column(row, col_idx)?;
            narrow_int(v, c.name(), c.type_(), declared).map(Some)
        }
    }
}

/// PostgreSQL `json` / `jsonb` cells borrowed as their raw source text.
pub(super) struct PgJsonRawText<'a>(pub(super) &'a str);

impl<'a> PgFromSql<'a> for PgJsonRawText<'a> {
    fn accepts(ty: &Type) -> bool {
        ty == &Type::JSON || ty == &Type::JSONB
    }

    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let payload = if *ty == Type::JSONB {
            match raw.split_first() {
                Some((&1, rest)) => rest,
                _ => return Err("unsupported JSONB wire format version (expected 1)".into()),
            }
        } else {
            raw
        };
        Ok(Self(simdutf8::basic::from_utf8(payload)?))
    }
}

/// A PostgreSQL date/time/timestamp the Arrow type cannot hold.
fn unrepresentable_temporal(col: &str, kind: &str, cause: impl std::fmt::Display) -> anyhow::Error {
    let msg = format!(
        "postgres: column `{col}` holds a {kind} value Arrow cannot represent ({cause}) — \
         almost certainly PostgreSQL's `infinity` or `-infinity` sentinel, which has \
         no instant to map to, or a time of `24:00:00`, which Arrow's TIME range \
         [00:00, 24:00) excludes. rivet refuses rather than writing NULL, because a NULL \
         here is indistinguishable from a genuinely absent value and every count and \
         checksum would agree about the loss. {}",
        crate::types::override_table::text_remedy(col)
    );
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        msg,
    ))
}

fn pg_numeric_optional_utf8_string(row: &Row, col_idx: usize) -> Result<Option<String>> {
    match row.try_get::<_, Option<PgNumericWire<'_>>>(col_idx).pg()? {
        None => Ok(None),
        Some(w) => Ok(numeric_raw_to_optional_decimal_text(w.0)),
    }
}

fn numeric_raw_to_optional_decimal_text(raw: &[u8]) -> Option<String> {
    numeric_wire_plain_at_display_scale(raw)
        .or_else(|| numeric_wire_special_text(raw).map(str::to_owned))
        .or_else(|| {
            let text = simdutf8::basic::from_utf8(raw).ok()?.trim();
            (!text.is_empty()).then(|| text.to_owned())
        })
}

/// One past the highest oid PostgreSQL assigns by hand or at initdb.
const BUILT_IN_OIDS: u32 = 16_384;

/// The common kind a PostgreSQL wire type is read as, or `None` for a type this engine alone carries.
fn pg_common_kind(t: &Type) -> Option<CommonKind> {
    Some(match *t {
        Type::BOOL => CommonKind::Bool,
        Type::INT2 => CommonKind::I16,
        Type::INT4 => CommonKind::I32,
        Type::INT8 => CommonKind::I64,
        Type::FLOAT4 => CommonKind::F32,
        Type::FLOAT8 => CommonKind::F64,
        Type::NUMERIC => CommonKind::Dec,
        Type::DATE => CommonKind::Date,
        Type::TIMESTAMP => CommonKind::Naive,
        Type::TIMESTAMPTZ => CommonKind::Utc,
        Type::TIME => CommonKind::Time,
        Type::UUID => CommonKind::Uuid,
        Type::INTERVAL => CommonKind::Interval,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => CommonKind::Text,
        Type::BYTEA => CommonKind::Binary,
        Type::JSON | Type::JSONB => CommonKind::Json,
        _ => return None,
    })
}

/// The common kinds the built-in wire types are read as.
pub(super) fn common_kinds() -> Vec<CommonKind> {
    let built_in = (0..BUILT_IN_OIDS).filter_map(Type::from_oid);
    CommonKind::each_once(built_in.filter_map(|t| pg_common_kind(&t)))
}

/// The names of the built-in wire types a column is delivered from without an override.
pub(super) fn native_types() -> Vec<String> {
    (0..BUILT_IN_OIDS)
        .filter_map(Type::from_oid)
        .filter(is_delivered)
        .map(|t| t.name().to_string())
        .collect()
}

/// Whether a column of wire type `t` is delivered without an override; an array is by its elements, and an array of arrays is not.
fn is_delivered(t: &Type) -> bool {
    let is_scalar_delivered = |t: &Type| {
        let engine_only = !matches!(
            pg_type_to_rivet(t),
            RivetType::Unsupported { .. } | RivetType::List { .. }
        );
        pg_common_kind(t).is_some() || engine_only
    };
    is_scalar_delivered(if let Kind::Array(element) = t.kind() {
        element
    } else {
        t
    })
}

/// The widest decimal an array of `numeric` is delivered as a list of; a wider one is the server's text.
const LISTED_DECIMAL_DIGITS: u8 = 38;

/// The type of a `numeric` column whose precision and scale the wire does not carry.
fn bare_numeric() -> RivetType {
    RivetType::Unsupported {
        native_type: "numeric".into(),
        reason: "precision/scale unavailable from query metadata and catalog lookup; \
                 use a column override (e.g. columns: amount: decimal(18,2)), \
                 or a single-table SELECT ... FROM schema.table \
                 when the DDL declares numeric precision."
            .into(),
    }
}

/// Map a PostgreSQL wire-protocol type to Rivet's canonical type.
fn pg_type_to_rivet(t: &Type) -> RivetType {
    if let Some(kind) = pg_common_kind(t) {
        return kind.rivet_type().unwrap_or_else(bare_numeric);
    }
    match *t {
        Type::OID => RivetType::Int64,
        #[expect(clippy::wildcard_enum_match_arm)]
        _ => match t.kind() {
            Kind::Enum(_) => RivetType::Enum,
            Kind::Array(elem_type) => RivetType::List {
                inner: Box::new(pg_type_to_rivet(elem_type)),
            },
            Kind::Composite(_) => RivetType::Unsupported {
                native_type: t.name().to_string(),
                reason: crate::source::postgres::engine_types::PG_COMPOSITE_REASON.into(),
            },
            _ => RivetType::Unsupported {
                native_type: t.name().to_string(),
                reason: crate::source::postgres::engine_types::PG_UNMAPPED_REASON.into(),
            },
        },
    }
}

/// The type a catalog hint gives column `name` of wire type `t`: a `numeric` is that decimal, and an array of `numeric` a list of it where every target holds it.
fn hinted_numeric(
    t: &Type,
    name: &str,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> Option<RivetType> {
    let (precision, scale) = *numeric_hints.and_then(|h| h.get(name))?;
    let decimal = RivetType::Decimal { precision, scale };
    if pg_common_kind(t) == Some(CommonKind::Dec) {
        return Some(decimal);
    }
    let listed = *t == Type::NUMERIC_ARRAY
        && precision <= LISTED_DECIMAL_DIGITS
        && scale >= 0
        && seeded!("pg-numeric-array-delivered-as-text", false, true);
    listed.then(|| RivetType::List {
        inner: Box::new(decimal),
    })
}

/// The type of column `name` read as wire type `t`, its catalog hint before the type's own.
fn pg_column_rivet_type(
    t: &Type,
    name: &str,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> RivetType {
    hinted_numeric(t, name, numeric_hints).unwrap_or_else(|| pg_type_to_rivet(t))
}

/// Whether `r` has no Arrow mapping, alone or as the element of a list.
fn unmapped(r: &RivetType) -> bool {
    match r {
        RivetType::Unsupported { .. } => seeded!(
            "pg-unmapped-type-refused",
            false,
            seeded!("pg-bare-numeric-refused", *r != bare_numeric(), true)
        ),
        RivetType::List { inner } => unmapped(inner),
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
        | RivetType::Interval => false,
    }
}

/// Whether wire type `t` has no Rivet mapping of its own and is delivered as the server's own text.
pub(super) fn pg_server_text(t: &Type) -> bool {
    unmapped(&pg_type_to_rivet(t))
}

/// Whether wire type `t` is delivered as text: a text, enum or JSON column, or a type with no Rivet mapping of its own.
pub(super) fn pg_text_delivered(t: &Type) -> bool {
    matches!(
        pg_type_to_rivet(t),
        RivetType::String | RivetType::Text | RivetType::Enum | RivetType::Json
    ) || pg_server_text(t)
}

/// Whether a `columns:` override declares `name` text over a date, time, timestamp or array wire type, which the server renders.
fn pg_text_declared(t: &Type, name: &str, column_overrides: &ColumnOverrides) -> bool {
    let declared = matches!(
        column_overrides.get(name),
        Some(RivetType::String | RivetType::Text)
    ) && matches!(
        pg_type_to_rivet(t),
        RivetType::Date
            | RivetType::Time { .. }
            | RivetType::Timestamp { .. }
            | RivetType::List { .. }
            | RivetType::Bool
            | RivetType::Int16
            | RivetType::Int32
            | RivetType::Int64
    );
    seeded!("value-refusal-text-remedy", false, declared)
}

/// Whether column `name` of wire type `t` is read through the text projection: a `numeric` keeps its wire read when a catalog hint or a `columns:` override types it.
fn pg_text_projected(
    t: &Type,
    name: &str,
    column_overrides: &ColumnOverrides,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> bool {
    let hinted = hinted_numeric(t, name, numeric_hints).is_some();
    if pg_common_kind(t) == Some(CommonKind::Dec) {
        return !column_overrides.contains_key(name) && !hinted;
    }
    if hinted {
        return pg_text_declared(t, name, column_overrides);
    }
    pg_server_text(t) || pg_text_declared(t, name, column_overrides)
}

/// The SQL that renders `expr`, a cell of wire type `t`, as the server's own output text.
fn pg_text_render(t: &Type, expr: &str) -> String {
    if *t == Type::INET && seeded!("pg-inet-host-text-gains-a-mask", false, true) {
        return format!(
            "CASE WHEN masklen({expr}) = CASE family({expr}) WHEN 4 THEN 32 ELSE 128 END \
             THEN host({expr}) ELSE {expr}::pg_catalog.text END"
        );
    }
    format!("{expr}::pg_catalog.text")
}

/// `sql` read through a projection that renders every server-text column (name, wire type, whether it is one) as text, or `None` when no column is one.
pub(super) fn pg_server_text_query(sql: &str, columns: &[(&str, &Type, bool)]) -> Option<String> {
    if !columns.iter().any(|(.., text)| *text) {
        return None;
    }
    let names = (0..columns.len())
        .map(|i| format!("_c{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let projection = columns
        .iter()
        .enumerate()
        .map(|(i, (name, t, text))| {
            let cell = format!("_rivet_text._c{i}");
            let value = if *text {
                pg_text_render(t, &cell)
            } else {
                cell
            };
            let name = crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Postgres, name);
            format!("{value} AS {name}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!(
        "SELECT {projection} FROM ({sql}\n) AS _rivet_text ({names})"
    ))
}

/// The statement's columns as `pg_server_text_query` takes them: name, wire type and whether the column is read as text.
pub(super) fn pg_text_columns<'a>(
    declared: impl Iterator<Item = (&'a str, &'a Type)>,
    column_overrides: &ColumnOverrides,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> Vec<(&'a str, &'a Type, bool)> {
    declared
        .map(|(name, t)| {
            let text = pg_text_projected(t, name, column_overrides, numeric_hints);
            (name, t, text)
        })
        .collect()
}

/// The mapping of one PostgreSQL column: its override, else its autodetected type, an unmapped type as the server's text.
pub(super) fn pg_column_mapping(
    col: &postgres::Column,
    column_overrides: &ColumnOverrides,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> crate::error::Result<TypeMapping> {
    let mapping = pg_type_mapping(col.name(), col.type_(), column_overrides, numeric_hints)?;
    Ok(mapping.numbered(col.column_id().map(i64::from)))
}

/// [`pg_column_mapping`] of a column named `name` of wire type `t`.
pub(super) fn pg_type_mapping(
    name: &str,
    t: &Type,
    column_overrides: &ColumnOverrides,
    numeric_hints: Option<&HashMap<String, (u8, i8)>>,
) -> crate::error::Result<TypeMapping> {
    let rivet = crate::types::resolve_column(
        &crate::source::postgres::PostgresEngine,
        column_overrides,
        name,
        t.name(),
        || pg_column_rivet_type(t, name, numeric_hints),
    )?;
    let source = SourceColumn::simple(name, t.name(), true);
    let overridden = column_overrides.contains_key(name);
    Ok(pg_delivery(
        TypeMapping::from_source(&source, rivet),
        overridden,
    ))
}

/// `mapping` of a column: an undeclared type with no Arrow mapping is delivered as the server's text.
pub(super) fn pg_delivery(mapping: TypeMapping, overridden: bool) -> TypeMapping {
    if !overridden && unmapped(&mapping.rivet_type) {
        mapping.with_text(crate::types::TextForm::ServerText)
    } else {
        mapping
    }
}

/// The refusal line of a column with no Arrow field: the mapping's own reason, else the generic unmapped one.
fn unmapped_column_line(name: &str, pg_type: &str, why: Option<&str>) -> String {
    let reason = why.unwrap_or(crate::source::postgres::engine_types::PG_UNMAPPED_REASON);
    format!("  • {name} (PG type '{pg_type}'): {reason}")
}

/// Build an Arrow `Schema` from PostgreSQL `Column` descriptors by routing each column through the `SourceColumn → RivetType → TypeMapping → Field` pipeline.
pub(super) fn pg_columns_to_schema(
    columns: &[postgres::Column],
    column_overrides: &ColumnOverrides,
    numeric_catalog_hints: Option<&HashMap<String, (u8, i8)>>,
) -> crate::error::Result<Schema> {
    let mut schema = SchemaBuild::default();
    for col in columns {
        let mapping = pg_column_mapping(col, column_overrides, numeric_catalog_hints)?;
        schema.take(&mapping, |why| {
            unmapped_column_line(col.name(), col.type_().name(), why)
        });
    }
    schema.finish(|n| {
        format!(
            "{n} column(s) have no safe Rivet mapping — add column overrides in rivet.yaml:\n\
             columns"
        )
    })
}

/// Reads a PostgreSQL `INTERVAL` value from its 16-byte binary wire format.
pub(super) struct PgInterval {
    pub(super) microseconds: i64,
    pub(super) days: i32,
    pub(super) months: i32,
}

impl<'a> postgres_types::FromSql<'a> for PgInterval {
    fn from_sql(
        _ty: &postgres_types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let fields = raw.split_first_chunk().and_then(|(micros, rest)| {
            let (days, months) = rest.split_first_chunk()?;
            Some((micros, days, months.try_into().ok()?))
        });
        let Some((micros, days, months)) = fields else {
            return Err(format!("expected 16-byte interval, got {}", raw.len()).into());
        };
        Ok(Self {
            microseconds: i64::from_be_bytes(*micros),
            days: i32::from_be_bytes(*days),
            months: i32::from_be_bytes(months),
        })
    }
    fn accepts(ty: &postgres_types::Type) -> bool {
        *ty == postgres_types::Type::INTERVAL
    }
}

/// Any PostgreSQL value read as the UTF-8 text its bytes hold, borrowed from the row.
struct AnyAsStr<'a>(&'a str);

impl<'a> PgFromSql<'a> for AnyAsStr<'a> {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(simdutf8::basic::from_utf8(raw)?))
    }
    fn accepts(_ty: &Type) -> bool {
        true
    }
}

/// [`AnyAsStr`] owned, for the elements of an array.
pub(super) struct AnyAsString(String);

impl<'a> postgres_types::FromSql<'a> for AnyAsString {
    fn from_sql(
        ty: &postgres_types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(AnyAsStr::from_sql(ty, raw)?.0.to_string()))
    }
    fn accepts(_ty: &postgres_types::Type) -> bool {
        true
    }
}

pub(super) fn rows_to_record_batch_typed(
    schema: &SchemaRef,
    columns: &[(String, Type)],
    rows: &[Row],
    max_value_bytes: Option<usize>,
) -> Result<RecordBatch> {
    if let Some(first) = rows.first() {
        let expected: Vec<&str> = columns.iter().map(|(n, _)| n.as_str()).collect();
        let wire: Vec<&str> = first.columns().iter().map(|c| c.name()).collect();
        crate::source::verify_wire_columns(&expected, &wire)?;
    }
    let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(columns.len());
    for (col_idx, (name, pg_type)) in columns.iter().enumerate() {
        let target_type = schema.field(col_idx).data_type();
        let arr = build_array(pg_type, target_type, col_idx, rows, name, max_value_bytes)?;
        if arr.data_type() != target_type {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                "column '{name}' (PG wire type {pg_type:?}): the value converter produced \
                 {:?} but the resolved column type is {target_type:?} — a column override \
                 retyped it to something the converter cannot build; remove the override \
                 or choose a compatible target type",
                arr.data_type(),
            );
        }
        arrays.push(arr);
    }
    let batch =
        RecordBatch::try_new(schema.clone(), arrays).or_code(&codes::INTERNAL_TYPE_BUILDER)?;
    let a =
        crate::source::value_checksum::source_checksums(schema, &PgCellSource { columns, rows });
    let b = crate::source::value_checksum::arrow_batch_checksums(&batch);
    crate::source::value_checksum::verify(&a, &b, schema)?;
    Ok(batch)
}

/// Side A of the Form A value-checksum for Postgres.
struct PgCellSource<'a> {
    columns: &'a [(String, Type)],
    rows: &'a [Row],
}

impl<'a> PgCellSource<'a> {
    /// The row at `row`.
    fn row(&self, row: usize) -> Option<&'a Row> {
        <[Row]>::get(self.rows, row)
    }

    /// The type the server declared for column `col`.
    fn column_type(&self, col: usize) -> Option<&Type> {
        <[(String, Type)]>::get(self.columns, col).map(|(_, declared)| declared)
    }
}

impl crate::source::value_checksum::CellSource for PgCellSource<'_> {
    fn num_rows(&self) -> usize {
        self.rows.len()
    }
    fn int16(&self, col: usize, row: usize) -> Option<i16> {
        side_a(pg_int_cell(self.row(row)?, col, "int2"))
    }
    fn int32(&self, col: usize, row: usize) -> Option<i32> {
        side_a(pg_int_cell(self.row(row)?, col, "int4"))
    }
    fn int64(&self, col: usize, row: usize) -> Option<i64> {
        side_a(pg_int_cell(self.row(row)?, col, "int8"))
    }
    fn uint64(&self, _col: usize, _row: usize) -> Option<u64> {
        None
    }
    fn float32(&self, col: usize, row: usize) -> Option<f32> {
        side_a(pg_cell(self.row(row)?, col, "float4"))
    }
    fn float64(&self, col: usize, row: usize) -> Option<f64> {
        side_a(pg_cell(self.row(row)?, col, "float8"))
    }
    fn decimal128(&self, col: usize, row: usize, scale: i8) -> Option<i128> {
        let Ok(wire) = self.row(row)?.try_get::<_, Option<PgNumericWire<'_>>>(col) else {
            let PgDecimalFallback(t) = self
                .row(row)?
                .try_get::<_, Option<PgDecimalFallback>>(col)
                .ok()
                .flatten()?;
            return crate::types::decimal::decimal_str_to_scaled_i128(&t, scale);
        };
        let wire = wire?;
        let bd = crate::source::pg_numeric_wire::wire_to_big_decimal(wire.0)?;
        let scaled = bd.with_scale_round(i64::from(scale), bigdecimal::RoundingMode::Down);
        bigdecimal::num_traits::ToPrimitive::to_i128(&scaled.into_bigint_and_exponent().0)
    }
    fn date32(&self, col: usize, row: usize) -> Option<i32> {
        let d = self
            .row(row)?
            .try_get::<_, Option<chrono::NaiveDate>>(col)
            .ok()
            .flatten()?;
        Some(d.to_epoch_days())
    }
    fn ts_micros(&self, col: usize, row: usize) -> Option<i64> {
        if *self.column_type(col)? == Type::TIMESTAMPTZ {
            self.row(row)?
                .try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(col)
                .ok()
                .flatten()
                .map(|ts| ts.timestamp_micros())
        } else {
            self.row(row)?
                .try_get::<_, Option<chrono::NaiveDateTime>>(col)
                .ok()
                .flatten()
                .map(|ts| ts.and_utc().timestamp_micros())
        }
    }
    fn boolean(&self, col: usize, row: usize) -> Option<bool> {
        side_a(pg_cell(self.row(row)?, col, "bool"))
    }
    fn binary(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        side_a(pg_cell::<&[u8]>(self.row(row)?, col, "bytes")).map(Cow::Borrowed)
    }
    fn utf8(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        let r = self.row(row)?;
        match *self.column_type(col)? {
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
                side_a(pg_cell::<&str>(r, col, "string")).map(|t| Cow::Borrowed(t.as_bytes()))
            }
            Type::JSON | Type::JSONB => match r.try_get::<_, Option<PgJsonRawText<'_>>>(col) {
                Ok(Some(PgJsonRawText(t))) => Some(Cow::Borrowed(t.as_bytes())),
                _ => None,
            },
            Type::NUMERIC => match pg_numeric_optional_utf8_string(r, col) {
                Ok(Some(t)) => Some(Cow::Owned(t.into_bytes())),
                _ => None,
            },
            Type::UUID => match r.try_get::<_, Option<PgUuidBytes<'_>>>(col) {
                Ok(Some(PgUuidBytes(b))) => Some(Cow::Owned(
                    uuid::Uuid::from_bytes(*b).to_string().into_bytes(),
                )),
                _ => None,
            },
            Type::INTERVAL => side_a(pg_cell::<PgInterval>(r, col, "string")).map(|iv| {
                Cow::Owned(pg_interval_to_iso8601(iv.months, iv.days, iv.microseconds).into_bytes())
            }),
            ref t if matches!(t.kind(), Kind::Enum(_)) => {
                side_a(pg_cell::<AnyAsStr<'_>>(r, col, "string"))
                    .map(|s| Cow::Borrowed(s.0.as_bytes()))
            }
            _ => None,
        }
    }
    fn time64_micros(&self, col: usize, row: usize) -> Option<i64> {
        self.row(row)?
            .try_get::<_, Option<chrono::NaiveTime>>(col)
            .ok()
            .flatten()
            .map(naive_time_to_micros)
    }
    fn fixed_binary(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        match self.row(row)?.try_get::<_, Option<PgUuidBytes<'_>>>(col) {
            Ok(Some(PgUuidBytes(Cow::Borrowed(b)))) => Some(Cow::Borrowed(b)),
            Ok(Some(PgUuidBytes(Cow::Owned(b)))) => Some(Cow::Owned(b.to_vec())),
            _ => None,
        }
    }
    fn decimal256(&self, col: usize, row: usize, scale: i8) -> Option<arrow::datatypes::i256> {
        use crate::types::decimal::decimal_str_to_scaled_i256;
        match pg_numeric_optional_plain(self.row(row)?, col) {
            Ok(Some(t)) => decimal_str_to_scaled_i256(&t, scale),
            _ => None,
        }
    }
    fn list(
        &self,
        col: usize,
        row: usize,
        elem: &DataType,
    ) -> Option<Vec<crate::source::value_checksum::ListElem>> {
        use crate::source::value_checksum::ListElem as E;
        let r = self.row(row)?;
        macro_rules! l {
            ($T:ty, $mk:expr) => {
                r.try_get::<_, Option<Vec<Option<$T>>>>(col)
                    .ok()
                    .flatten()
                    .map(|v| {
                        v.into_iter()
                            .map(|o| o.map($mk).unwrap_or(E::Null))
                            .collect()
                    })
            };
        }
        #[expect(clippy::wildcard_enum_match_arm)]
        match elem {
            DataType::Boolean => l!(bool, E::Bool),
            DataType::Int16 => l!(i16, E::I16),
            DataType::Int32 => l!(i32, E::I32),
            DataType::Int64 if is_oid_array(self.column_type(col)?) => {
                l!(PgInt, |v: PgInt| E::I64(v.0))
            }
            DataType::Int64 => l!(i64, E::I64),
            DataType::Float32 => l!(f32, E::F32),
            DataType::Float64 => l!(f64, E::F64),
            DataType::Decimal128(_, scale) => r
                .try_get::<_, Option<Vec<Option<PgNumericWire<'_>>>>>(col)
                .ok()
                .flatten()?
                .into_iter()
                .map(|element| {
                    element.map_or(Some(E::Null), |wire| {
                        numeric_wire_plain_at_display_scale(wire.0)
                            .and_then(|v| {
                                crate::types::decimal::decimal_str_to_scaled_i128(&v, *scale)
                            })
                            .map(E::Dec)
                    })
                })
                .collect(),
            DataType::Utf8 => read_utf8_list(self.column_type(col)?, r, col)
                .ok()
                .flatten()
                .map(|v| {
                    v.into_iter()
                        .map(|o| o.map(|s| E::Str(s.into_bytes())).unwrap_or(E::Null))
                        .collect()
                }),
            _ => None,
        }
    }
}

/// Microseconds since midnight, truncating sub-microsecond nanos.
fn naive_time_to_micros(t: chrono::NaiveTime) -> i64 {
    i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond()) / 1_000
}

/// Column `col_idx` of `rows` as an array of `target_type`.
fn build_array(
    pg_type: &Type,
    target_type: &DataType,
    col_idx: usize,
    rows: &[Row],
    column: &str,
    max_value_bytes: Option<usize>,
) -> Result<Arc<dyn Array>> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match target_type {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(rows.len());
            for row in rows {
                b.append_option(pg_cell::<bool>(row, col_idx, "bool")?);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int16 => {
            primitive::<Int16Type>(rows, |row| pg_int_cell::<i16>(row, col_idx, "int2"))
        }
        DataType::Int32 => {
            primitive::<Int32Type>(rows, |row| pg_int_cell::<i32>(row, col_idx, "int4"))
        }
        DataType::Int64 => {
            primitive::<Int64Type>(rows, |row| pg_int_cell::<i64>(row, col_idx, "int8"))
        }
        DataType::Float32 => {
            primitive::<Float32Type>(rows, |row| pg_cell::<f32>(row, col_idx, "float4"))
        }
        DataType::Float64 => {
            primitive::<Float64Type>(rows, |row| pg_cell::<f64>(row, col_idx, "float8"))
        }
        DataType::Decimal128(p, s) => pg_numeric_to_decimal128(*p, *s, col_idx, rows),
        DataType::Decimal256(p, s) => pg_numeric_to_decimal256(*p, *s, col_idx, rows),
        DataType::Binary => build_pg_bytes_array(col_idx, rows, column, max_value_bytes),
        DataType::Date32 => primitive::<Date32Type>(rows, |row| {
            let day: Option<chrono::NaiveDate> = temporal_cell(row, col_idx, column, "DATE")?;
            Ok(day.map(Date32Type::from_naive_date))
        }),
        DataType::Time64(_) => primitive::<Time64MicrosecondType>(rows, |row| {
            let time: Option<PgTimeMicros> = temporal_cell(row, col_idx, column, "TIME")?;
            Ok(time.map(|PgTimeMicros(us)| us))
        }),
        DataType::Timestamp(_, tz) => {
            let zoned = *pg_type == Type::TIMESTAMPTZ;
            let at = primitive_column::<TimestampMicrosecondType, _>(rows, |row| {
                timestamp_micros_cell(row, col_idx, column, zoned)
            })?;
            Ok(Arc::new(at.with_timezone_opt(tz.clone())))
        }
        DataType::FixedSizeBinary(16) => build_pg_uuid_array(col_idx, rows),
        DataType::Utf8 => build_pg_text_array(pg_type, col_idx, rows, column, max_value_bytes),
        DataType::List(_) => build_pg_list_array(pg_type, target_type, col_idx, rows),
        other => crate::rivet_bail!(
            crate::error::codes::INTERNAL_TYPE_BUILDER,
            "no PostgreSQL value converter for target Arrow type {other:?} \
             (wire type {pg_type:?}, column index {col_idx})"
        ),
    }
}

/// [`primitive_column`] as a shared array.
fn primitive<T: ArrowPrimitiveType>(
    rows: &[Row],
    read: impl Fn(&Row) -> Result<Option<T::Native>>,
) -> Result<Arc<dyn Array>> {
    Ok(Arc::new(primitive_column::<T, _>(rows, read)?))
}

/// A date or time cell, a value the driver cannot hold refused as a `sql` value.
fn temporal_cell<'r, T: PgFromSql<'r>>(
    row: &'r Row,
    col_idx: usize,
    column: &str,
    sql: &str,
) -> Result<Option<T>> {
    row.try_get(col_idx)
        .map_err(|e| unrepresentable_temporal(column, sql, e))
}

/// A timestamp cell in microseconds, a zoned one in UTC.
fn timestamp_micros_cell(
    row: &Row,
    col_idx: usize,
    column: &str,
    zoned: bool,
) -> Result<Option<i64>> {
    if zoned {
        let at: Option<chrono::DateTime<chrono::Utc>> =
            temporal_cell(row, col_idx, column, "TIMESTAMPTZ")?;
        return Ok(at.map(|ts| ts.timestamp_micros()));
    }
    let at: Option<chrono::NaiveDateTime> = temporal_cell(row, col_idx, column, "TIMESTAMP")?;
    Ok(at.map(|ts| ts.and_utc().timestamp_micros()))
}

/// A `bytea` column.
fn build_pg_bytes_array(
    col_idx: usize,
    rows: &[Row],
    column: &str,
    max_value_bytes: Option<usize>,
) -> Result<Arc<dyn Array>> {
    let mut b = BinaryBuilder::with_capacity(rows.len(), rows.len() * 64);
    for row in rows {
        match pg_cell::<&[u8]>(row, col_idx, "bytes")? {
            Some(v) => {
                value_within_ceiling(column, v.len(), max_value_bytes)?;
                b.append_value(v);
            }
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// A `uuid` column.
fn build_pg_uuid_array(col_idx: usize, rows: &[Row]) -> Result<Arc<dyn Array>> {
    let mut b = FixedSizeBinaryBuilder::with_capacity(rows.len(), 16);
    for row in rows {
        match row.try_get::<_, Option<PgUuidBytes<'_>>>(col_idx).pg()? {
            None => b.append_null(),
            Some(PgUuidBytes(bytes)) => b
                .append_value(*bytes)
                .or_code(&codes::INTERNAL_TYPE_BUILDER)?,
        }
    }
    Ok(Arc::new(b.finish()))
}

/// Build a `Utf8` array from whichever PostgreSQL wire type the schema resolved to text.
fn build_pg_text_array(
    pg_type: &Type,
    col_idx: usize,
    rows: &[Row],
    column: &str,
    max_value_bytes: Option<usize>,
) -> Result<Arc<dyn Array>> {
    let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 32);
    match *pg_type {
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
            for row in rows {
                match pg_cell::<&str>(row, col_idx, "string")? {
                    Some(s) => {
                        value_within_ceiling(column, s.len(), max_value_bytes)?;
                        b.append_value(s);
                    }
                    None => b.append_null(),
                }
            }
        }
        Type::JSON | Type::JSONB => {
            for row in rows {
                match pg_cell::<PgJsonRawText<'_>>(row, col_idx, "string")? {
                    None => b.append_null(),
                    Some(PgJsonRawText(text)) => {
                        value_within_ceiling(column, text.len(), max_value_bytes)?;
                        b.append_value(text);
                    }
                }
            }
        }
        Type::NUMERIC => {
            for row in rows {
                let val = pg_numeric_optional_utf8_string(row, col_idx)?;
                b.append_option(val.as_deref());
            }
        }
        Type::UUID => {
            for row in rows {
                match row.try_get::<_, Option<PgUuidBytes<'_>>>(col_idx).pg()? {
                    None => b.append_null(),
                    Some(PgUuidBytes(bytes)) => {
                        let mut text = uuid::Uuid::encode_buffer();
                        let id = uuid::Uuid::from_bytes(*bytes).hyphenated();
                        b.append_value(id.encode_lower(&mut text));
                    }
                }
            }
        }
        Type::INTERVAL => {
            for row in rows {
                match pg_cell::<PgInterval>(row, col_idx, "string")? {
                    Some(iv) => {
                        b.append_value(pg_interval_to_iso8601(iv.months, iv.days, iv.microseconds))
                    }
                    None => b.append_null(),
                }
            }
        }
        _ if matches!(pg_type.kind(), Kind::Enum(_)) => {
            for row in rows {
                match pg_cell::<AnyAsStr<'_>>(row, col_idx, "string")? {
                    Some(s) => b.append_value(s.0),
                    None => b.append_null(),
                }
            }
        }
        _ => crate::rivet_bail!(
            crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            "no text rendering for PostgreSQL wire type {pg_type:?} (column index \
             {col_idx}); a `string` override is supported only for \
             text/json/enum/interval/numeric/uuid columns"
        ),
    }
    Ok(Arc::new(b.finish()))
}

/// A PostgreSQL array cell failed to decode into a 1-D `Vec<Option<T>>`.
fn pg_array_decode_error(rows: &[Row], col_idx: usize, e: &postgres::Error) -> anyhow::Error {
    let col = rows
        .first()
        .and_then(|r| r.columns().get(col_idx))
        .map(|c| c.name())
        .unwrap_or("?");
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        array_decode_message(col, e),
    )
}

/// The refusal text for an array cell that does not decode.
fn array_decode_message(col: &str, e: &dyn std::fmt::Display) -> String {
    format!(
        "column '{col}': a PostgreSQL array value could not be decoded as a one-dimensional \
         Arrow List ({e}). The usual cause is a MULTI-dimensional (nested) array value, which \
         Arrow's one-dimensional List cannot hold; in a date, time or timestamp array an element \
         of `infinity`, `-infinity` or `24:00:00` fails the same way. {}",
        crate::types::override_table::text_remedy(col)
    )
}

/// The element type of a PostgreSQL array wire type.
fn pg_array_element(pg_type: &Type) -> Option<&Type> {
    if let Kind::Array(elem) = pg_type.kind() {
        Some(elem)
    } else {
        None
    }
}

/// Whether the wire type is an array of `oid`, read at its unsigned width.
fn is_oid_array(pg_type: &Type) -> bool {
    pg_array_element(pg_type) == Some(&Type::OID)
        && seeded!("pg-array-element-wire-type-refused", false, true)
}

/// A `json` / `jsonb` element read as its raw source text.
struct PgJsonText(String);

impl<'a> PgFromSql<'a> for PgJsonText {
    fn accepts(ty: &Type) -> bool {
        PgJsonRawText::accepts(ty)
    }

    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(PgJsonRawText::from_sql(ty, raw)?.0.to_owned()))
    }
}

/// The elements of an array cell, each turned into text by `read`.
fn text_elements<T>(
    row: &Row,
    col: usize,
    read: impl Fn(T) -> String,
) -> std::result::Result<Option<Vec<Option<String>>>, postgres::Error>
where
    T: for<'a> PgFromSql<'a>,
{
    Ok(row
        .try_get::<_, Option<Vec<Option<T>>>>(col)?
        .map(|v| v.into_iter().map(|e| e.map(&read)).collect()))
}

/// How the elements of a text-like array are read off the wire.
#[derive(Debug, PartialEq, Eq)]
enum Utf8ListRead {
    Json,
    Interval,
    Enum,
    Text,
}

/// The wire reader for an array whose element type is `element`.
fn utf8_list_read(element: Option<&Type>) -> Utf8ListRead {
    let typed = seeded!("pg-array-element-wire-type-refused", false, true);
    match element {
        Some(e) if typed && (*e == Type::JSON || *e == Type::JSONB) => Utf8ListRead::Json,
        Some(e) if typed && *e == Type::INTERVAL => Utf8ListRead::Interval,
        Some(e) if typed && matches!(e.kind(), Kind::Enum(_)) => Utf8ListRead::Enum,
        _ => Utf8ListRead::Text,
    }
}

/// The text of every element of a `text`, `json`, `jsonb`, `interval` or enum array cell.
fn read_utf8_list(
    pg_type: &Type,
    row: &Row,
    col: usize,
) -> std::result::Result<Option<Vec<Option<String>>>, postgres::Error> {
    match utf8_list_read(pg_array_element(pg_type)) {
        Utf8ListRead::Json => text_elements::<PgJsonText>(row, col, |v| v.0),
        Utf8ListRead::Interval => text_elements::<PgInterval>(row, col, |v| {
            pg_interval_to_iso8601(v.months, v.days, v.microseconds)
        }),
        Utf8ListRead::Enum => text_elements::<AnyAsString>(row, col, |v| v.0),
        Utf8ListRead::Text => text_elements::<String>(row, col, |v| v),
    }
}

/// Build a `List<Utf8>` from an array of text, json, interval or enum elements.
fn build_pg_utf8_list(pg_type: &Type, col_idx: usize, rows: &[Row]) -> Result<Arc<dyn Array>> {
    let mut lb = ListBuilder::new(StringBuilder::new());
    for row in rows {
        match read_utf8_list(pg_type, row, col_idx) {
            Ok(Some(v)) => {
                for elem in v {
                    lb.values().append_option(elem);
                }
                lb.append(true);
            }
            Ok(None) => lb.append(false),
            Err(e) => return Err(pg_array_decode_error(rows, col_idx, &e)),
        }
    }
    Ok(Arc::new(lb.finish()))
}

/// One list per row of a PostgreSQL array column, each element handed to `push`.
fn list_rows<T, B>(
    rows: &[Row],
    col_idx: usize,
    mut lists: ListBuilder<B>,
    mut push: impl FnMut(&mut B, Option<T>) -> Result<()>,
) -> Result<Arc<dyn Array>>
where
    T: for<'r> PgFromSql<'r>,
    B: arrow::array::ArrayBuilder,
{
    for row in rows {
        let cell = row
            .try_get::<_, Option<Vec<Option<T>>>>(col_idx)
            .map_err(|e| pg_array_decode_error(rows, col_idx, &e))?;
        let present = cell.is_some();
        for elem in cell.into_iter().flatten() {
            push(lists.values(), elem)?;
        }
        lists.append(present);
    }
    Ok(Arc::new(lists.finish()))
}

/// Build a `List<Decimal128>` from an array of `numeric`, each element read off the row's own bytes.
fn build_pg_decimal_list(
    precision: u8,
    scale: i8,
    col_idx: usize,
    rows: &[Row],
) -> Result<Arc<dyn Array>> {
    let item = Decimal128Builder::new().with_data_type(DataType::Decimal128(precision, scale));
    let mut lists = ListBuilder::new(item);
    for row in rows {
        let cell = row
            .try_get::<_, Option<Vec<Option<PgNumericWire<'_>>>>>(col_idx)
            .map_err(|e| pg_array_decode_error(rows, col_idx, &e))?;
        let present = cell.is_some();
        for element in cell.into_iter().flatten() {
            let value = match element {
                Some(wire) => {
                    let column = pg_column(row, col_idx)?.name();
                    Some(scaled_numeric(&wire, column, precision, scale)?)
                }
                None => None,
            };
            lists.values().append_option(value);
        }
        lists.append(present);
    }
    Ok(Arc::new(lists.finish()))
}

/// The scaled integer of one finite `numeric` of `column`, or the refusal of a value no such decimal holds.
fn scaled_numeric(
    wire: &PgNumericWire<'_>,
    column: &str,
    precision: u8,
    scale: i8,
) -> Result<i128> {
    if let Some(v) = numeric_wire_to_scaled_i128(wire.0, scale) {
        return Ok(v);
    }
    let Some(plain) = numeric_wire_plain_at_display_scale(wire.0) else {
        return Err(not_finite(column));
    };
    crate::types::decimal::decimal_str_to_scaled_i128(&plain, scale)
        .ok_or_else(|| unheld_element(column, &plain, precision, scale))
}

/// The refusal of an array element of `column` that the decimal of its list cannot hold exactly.
fn unheld_element(column: &str, value: &str, precision: u8, scale: i8) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "column `{column}` holds an array with {value}, which decimal({precision},{scale}) \
             cannot hold exactly — rivet refuses rather than rounding it or writing NULL. Declare \
             `{column}: text` under `columns:` to deliver the server's text."
        ),
    )
}

/// The refusal of a `numeric` of `column` that is NaN or an infinity.
fn not_finite(column: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "postgres: column `{column}` holds NaN or an infinity, which no decimal holds — \
             rivet refuses rather than writing NULL. Declare `{column}: text` to deliver the \
             server's text, or leave these rows out in the export's `query:`."
        ),
    )
}

/// The refusal of an array column whose elements have no list builder.
fn undecodable_elements(rows: &[Row], col_idx: usize, other: &DataType) -> anyhow::Error {
    let col = rows
        .first()
        .and_then(|r| r.columns().get(col_idx))
        .map_or("?", |c| c.name());
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "column '{col}': PG array column has element type {other:?} which the list \
     builder cannot decode — it would export as 100% NULL. Cast the column to \
     text[] in the source query, or exclude it."
        ),
    )
}

/// Build an Arrow `ListArray` from a PostgreSQL array column.
fn build_pg_list_array(
    pg_type: &Type,
    target_type: &DataType,
    col_idx: usize,
    rows: &[Row],
) -> Result<Arc<dyn Array>> {
    let (field_ref, inner_dt) = if let DataType::List(field_ref) = target_type {
        (field_ref, field_ref.data_type())
    } else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_TYPE_BUILDER,
            "build_pg_list_array called with non-List target type"
        );
    };

    macro_rules! list_of {
        ($T:ty, $Builder:ty) => {
            list_rows::<$T, _>(
                rows,
                col_idx,
                ListBuilder::new(<$Builder>::new()),
                |b, v| {
                    b.append_option(v);
                    Ok(())
                },
            )
        };
    }

    macro_rules! list_mapped {
        ($T:ty, $builder:expr, $b:ident, $x:ident => $push:expr) => {
            list_rows::<$T, _>(
                rows,
                col_idx,
                ListBuilder::new($builder).with_field(field_ref.clone()),
                |$b, elem| {
                    match elem {
                        Some($x) => $push,
                        None => $b.append_null(),
                    }
                    Ok(())
                },
            )
        };
    }

    #[expect(clippy::wildcard_enum_match_arm)]
    match inner_dt {
        DataType::Boolean => list_of!(bool, BooleanBuilder),
        DataType::Int16 => list_of!(i16, Int16Builder),
        DataType::Int32 => list_of!(i32, Int32Builder),
        DataType::Int64 if is_oid_array(pg_type) => {
            list_mapped!(PgInt, Int64Builder::new(), b, v => b.append_value(v.0))
        }
        DataType::Int64 => list_of!(i64, Int64Builder),
        DataType::Float32 => list_of!(f32, Float32Builder),
        DataType::Float64 => list_of!(f64, Float64Builder),
        DataType::Utf8 => build_pg_utf8_list(pg_type, col_idx, rows),
        DataType::Decimal128(p, s) => build_pg_decimal_list(*p, *s, col_idx, rows),
        DataType::Date32 if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) => {
            list_mapped!(
                chrono::NaiveDate,
                Date32Builder::new(),
                b,
                d => b.append_value(d.to_epoch_days())
            )
        }
        DataType::Time64(_) if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) => {
            list_mapped!(PgTimeMicros, Time64MicrosecondBuilder::new(), b, t => b.append_value(t.0))
        }
        DataType::Timestamp(_, Some(tz))
            if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) =>
        {
            list_mapped!(
                chrono::DateTime<chrono::Utc>,
                TimestampMicrosecondBuilder::new().with_timezone(tz.as_ref()),
                b,
                ts => b.append_value(ts.timestamp_micros())
            )
        }
        DataType::Timestamp(_, None)
            if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) =>
        {
            list_mapped!(
                chrono::NaiveDateTime,
                TimestampMicrosecondBuilder::new(),
                b,
                ts => b.append_value(ts.and_utc().timestamp_micros())
            )
        }
        DataType::FixedSizeBinary(16)
            if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) =>
        {
            list_mapped!(
                uuid::Uuid,
                FixedSizeBinaryBuilder::new(16),
                b,
                u => b.append_value(u.as_bytes()).or_code(&codes::INTERNAL_TYPE_BUILDER)?
            )
        }
        DataType::Binary if seeded!("pg-temporal-uuid-bytea-array-refused", false, true) => {
            list_mapped!(Vec<u8>, BinaryBuilder::new(), b, v => b.append_value(v))
        }
        other => Err(undecodable_elements(rows, col_idx, other)),
    }
}

/// Decode a single `NUMERIC` cell to a scaled `i128` for Arrow `Decimal128`.
fn pg_numeric_optional_plain(row: &Row, col_idx: usize) -> Result<Option<String>> {
    match row.try_get::<_, Option<PgNumericWire<'_>>>(col_idx) {
        Ok(Some(wire)) => match numeric_wire_plain_at_display_scale(wire.0) {
            Some(plain) => Ok(non_empty_text(plain)),
            None => Err(not_finite(pg_column(row, col_idx)?.name())),
        },
        Ok(None) => Ok(None),
        Err(_) => match row.try_get::<_, Option<PgDecimalFallback>>(col_idx) {
            Ok(v) => Ok(v.and_then(|PgDecimalFallback(t)| non_empty_text(t))),
            Err(_) => {
                let c = pg_column(row, col_idx)?;
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                    "postgres: column `{}` is declared decimal by a `columns:` override but \
                     PostgreSQL sends it as {} — rivet does not convert it, and writing it as \
                     NULL would lose every value. Remove the override, or CAST the column to \
                     numeric in the export's `query:`.",
                    c.name(),
                    c.type_()
                )
            }
        },
    }
}

/// A cell's text, or `None` when it is empty.
fn non_empty_text(t: String) -> Option<String> {
    (!t.is_empty()).then_some(t)
}

/// A non-`numeric` cell read under a `decimal` override: an integer or text, as plain text.
struct PgDecimalFallback(String);

impl<'a> PgFromSql<'a> for PgDecimalFallback {
    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8) || <&str as PgFromSql>::accepts(ty)
    }

    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(match *ty {
            Type::INT2 => i16::from_sql(ty, raw)?.to_string(),
            Type::INT4 => i32::from_sql(ty, raw)?.to_string(),
            Type::INT8 => i64::from_sql(ty, raw)?.to_string(),
            _ => <&str as PgFromSql>::from_sql(ty, raw)?.trim().to_string(),
        }))
    }
}

fn pg_numeric_optional_scaled_i128(
    row: &Row,
    col_idx: usize,
    precision: u8,
    scale: i8,
) -> Result<Option<i128>> {
    if let Ok(Some(PgNumericWire(wire))) = row.try_get(col_idx)
        && let Some(v) = numeric_wire_to_scaled_i128(wire, scale)
    {
        return Ok(Some(v));
    }
    let Some(text) = pg_numeric_optional_plain(row, col_idx)? else {
        return Ok(None);
    };
    match crate::types::decimal::decimal_str_to_scaled_i128(&text, scale) {
        Some(v) => Ok(Some(v)),
        None => {
            let column = pg_column(row, col_idx)?.name();
            Err(unheld_decimal(column, text, precision, scale))
        }
    }
}

/// Build a `Decimal128Array` from a PostgreSQL `NUMERIC` column.
fn pg_numeric_to_decimal128(
    precision: u8,
    scale: i8,
    col_idx: usize,
    rows: &[Row],
) -> Result<Arc<dyn Array>> {
    let mut b = Decimal128Builder::with_capacity(rows.len());
    for row in rows {
        match pg_numeric_optional_scaled_i128(row, col_idx, precision, scale)? {
            Some(v) => b.append_value(v),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(
        b.finish()
            .with_precision_and_scale(precision, scale)
            .or_code(&codes::INTERNAL_TYPE_BUILDER)?,
    ))
}

/// Build a `Decimal256Array` for precision > 38 (roadmap §12).
fn pg_numeric_to_decimal256(
    precision: u8,
    scale: i8,
    col_idx: usize,
    rows: &[Row],
) -> Result<Arc<dyn Array>> {
    use crate::types::decimal::decimal_str_to_scaled_i256;
    let mut b = Decimal256Builder::with_capacity(rows.len());
    for row in rows {
        match pg_numeric_optional_plain(row, col_idx)? {
            Some(t) => {
                let Some(v) = decimal_str_to_scaled_i256(&t, scale) else {
                    let column = pg_column(row, col_idx)?.name();
                    return Err(unheld_decimal(column, t, precision, scale));
                };
                b.append_value(v);
            }
            None => b.append_null(),
        }
    }
    Ok(Arc::new(
        b.finish()
            .with_precision_and_scale(precision, scale)
            .or_code(&codes::INTERNAL_TYPE_BUILDER)?,
    ))
}

#[cfg(test)]
mod decimal_override_tests {
    use crate::source::postgres::arrow_convert::PgDecimalFallback;
    use postgres::types::{FromSql, Type};

    /// A `decimal` override on a PG integer column reads the integer exactly.
    #[test]
    fn an_integer_column_under_a_decimal_override_reads_its_value() {
        for ty in [
            Type::INT2,
            Type::INT4,
            Type::INT8,
            Type::TEXT,
            Type::VARCHAR,
        ] {
            assert!(PgDecimalFallback::accepts(&ty), "{ty}");
        }
        let v = |ty: &Type, raw: &[u8]| PgDecimalFallback::from_sql(ty, raw).unwrap().0;
        assert_eq!(v(&Type::INT2, &(-7i16).to_be_bytes()), "-7");
        assert_eq!(v(&Type::INT4, &123_456i32.to_be_bytes()), "123456");
        assert_eq!(
            v(&Type::INT8, &i64::MAX.to_be_bytes()),
            "9223372036854775807"
        );
        assert_eq!(v(&Type::TEXT, b" 12.50 "), "12.50");
    }

    /// A wire type rivet does not convert (float, bool) is refused, never nulled.
    #[test]
    fn a_float_column_under_a_decimal_override_is_not_accepted() {
        for ty in [Type::FLOAT4, Type::FLOAT8, Type::BOOL, Type::DATE] {
            assert!(!PgDecimalFallback::accepts(&ty), "{ty}");
        }
    }
}

#[cfg(test)]
mod cell_refusal_tests {
    use crate::error::CodedError;
    use crate::source::postgres::arrow_convert::{narrow_int, pg_cell_error};
    use postgres::types::{Type, WrongType};

    fn code(e: &anyhow::Error) -> &'static str {
        e.downcast_ref::<CodedError>().expect("coded").code()
    }

    /// Exact fits pass through; one past either bound, and an OID above i32::MAX, are refused.
    #[test]
    fn narrow_int_keeps_exact_fits_and_refuses_one_past_the_bound() {
        assert_eq!(
            narrow_int::<i16>(-32_768, "c", "int4", "int2").unwrap(),
            i16::MIN
        );
        assert_eq!(
            narrow_int::<i16>(32_767, "c", "int4", "int2").unwrap(),
            i16::MAX
        );
        assert_eq!(
            narrow_int::<i32>(2_147_483_647, "c", "oid", "int4").unwrap(),
            i32::MAX
        );
        assert_eq!(
            narrow_int::<i64>(4_000_000_000, "c", "oid", "int8").unwrap(),
            4_000_000_000
        );
        for (v, wire) in [(-32_769i64, "int4"), (32_768, "int4")] {
            let e = narrow_int::<i16>(v, "qty", wire, "int2").unwrap_err();
            assert_eq!(code(&e), "RIVET_SOURCE_VALUE_UNREPRESENTABLE");
            assert!(
                e.to_string().contains(&format!("`qty` ({wire}) holds {v}")),
                "{e}"
            );
        }
        let e = narrow_int::<i32>(4_000_000_000, "o", "oid", "int4").unwrap_err();
        assert!(
            e.to_string()
                .contains("holds 4000000000, which does not fit the int4"),
            "{e}"
        );
    }

    /// Invalid UTF-8 from either decoder is a named value refusal with the remedy that delivers the bytes.
    #[test]
    fn invalid_utf8_is_refused_by_name_not_as_an_override() {
        let bytes: &[u8] = b"caf\xe9";
        let std_err = std::str::from_utf8(std::hint::black_box(bytes)).unwrap_err();
        let simd_err = simdutf8::basic::from_utf8(bytes).unwrap_err();
        let causes: [&(dyn std::error::Error + 'static); 2] = [&std_err, &simd_err];
        for cause in causes {
            let e = pg_cell_error("name", &Type::TEXT, "string", cause);
            assert_eq!(code(&e), "RIVET_SOURCE_VALUE_UNREPRESENTABLE");
            let m = e.to_string();
            assert!(
                m.contains("column `name` (text) holds a value that is not valid UTF-8"),
                "{m}"
            );
            assert!(
                m.contains(
                    r#"`convert_to(CAST("name" AS text), getdatabaseencoding()) AS "name"`"#
                ) && !m.contains("override"),
                "{m}"
            );
        }
    }

    /// A malformed payload is a value refusal; only a rejected wire type blames the override.
    #[test]
    fn a_malformed_payload_is_not_reported_as_an_override_mismatch() {
        let bad: Box<dyn std::error::Error + Sync + Send> =
            "expected 16-byte interval, got 3".into();
        let e = pg_cell_error("iv", &Type::INTERVAL, "string", &*bad);
        assert_eq!(code(&e), "RIVET_SOURCE_VALUE_UNREPRESENTABLE");
        assert!(
            e.to_string()
                .contains("`iv` (interval) sent a malformed wire payload"),
            "{e}"
        );
        assert!(!e.to_string().contains("override"), "{e}");

        let wrong = WrongType::new::<i32>(Type::TEXT);
        let e = pg_cell_error("n", &Type::TEXT, "int4", &wrong);
        assert_eq!(code(&e), "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH");
        assert!(
            e.to_string()
                .contains("`n` is declared int4 by a `columns:` override"),
            "{e}"
        );
    }
}

#[cfg(test)]
mod server_text_projection_tests {
    use crate::source::postgres::arrow_convert;
    use crate::source::postgres::arrow_convert::{
        ColumnOverrides, HashMap, RivetType, TypeMapping, pg_delivery, pg_server_text,
        pg_server_text_query, pg_text_columns, pg_text_delivered, pg_text_projected,
        pg_text_render,
    };
    use postgres::types::Type;

    /// A type with no Arrow mapping, a list of one, and a `numeric` with no precision are server text; a mapped type is not.
    #[test]
    fn only_a_type_with_no_mapping_is_server_text() {
        for t in [
            Type::INET,
            Type::CIDR,
            Type::MACADDR,
            Type::MONEY,
            Type::INET_ARRAY,
            Type::TS_VECTOR,
            Type::NUMERIC,
            Type::NUMERIC_ARRAY,
        ] {
            assert!(pg_server_text(&t), "{t} is server text");
        }
        for t in [Type::INT4, Type::TEXT, Type::INT4_ARRAY, Type::TEXT_ARRAY] {
            assert!(!pg_server_text(&t), "{t} is not server text");
        }
    }

    /// A text, enum, JSON, numeric or unmapped type is delivered as text; a number, bool, date, time, uuid or bytea is not.
    #[test]
    fn a_text_enum_json_or_unmapped_type_is_delivered_as_text() {
        use postgres::types::Kind;
        let mood = Type::new(
            "mood".into(),
            90_200,
            Kind::Enum(vec!["a".into()]),
            "public".into(),
        );
        let comp = Type::new(
            "comp".into(),
            90_201,
            Kind::Composite(vec![]),
            "public".into(),
        );
        for t in [
            Type::TEXT,
            Type::VARCHAR,
            Type::BPCHAR,
            Type::NAME,
            Type::JSONB,
            Type::INET,
            Type::NUMERIC,
            mood,
            comp,
        ] {
            assert!(pg_text_delivered(&t), "{t} is delivered as text");
        }
        for t in [
            Type::INT4,
            Type::INT8,
            Type::BOOL,
            Type::FLOAT8,
            Type::DATE,
            Type::TIMESTAMP,
            Type::TIME,
            Type::UUID,
            Type::BYTEA,
        ] {
            assert!(!pg_text_delivered(&t), "{t} is not delivered as text");
        }
    }

    /// An extension type with no rivet mapping (PostGIS `geometry`, `geography`, `hstore`) is server text, read as `::text`, never refused.
    #[test]
    fn an_extension_type_is_server_text_not_a_refusal() {
        use postgres::types::Kind;
        for name in ["geometry", "geography", "hstore"] {
            let t = Type::new(name.into(), 90_100, Kind::Simple, "public".into());
            assert!(pg_server_text(&t), "{name} is server text");
            assert_eq!(
                pg_server_text_query("SELECT 1", &[("g", &t, true)]).as_deref(),
                Some(
                    "SELECT _rivet_text._c0::pg_catalog.text AS \"g\" FROM (SELECT 1\n) AS _rivet_text (_c0)"
                ),
                "{name}"
            );
        }
    }

    /// A `numeric` the catalog or a `columns:` override types keeps its wire read; one nothing types is read as text, and an array of it follows the same hint.
    #[test]
    fn a_numeric_is_read_as_text_only_where_nothing_types_it() {
        let hints: HashMap<String, (u8, i8)> = [("hinted".to_string(), (10, 2))].into();
        let overrides: ColumnOverrides = [("declared".to_string(), RivetType::String)].into();
        let projected = |t: &Type, name: &str| pg_text_projected(t, name, &overrides, Some(&hints));
        assert!(projected(&Type::NUMERIC, "bare"));
        assert!(!projected(&Type::NUMERIC, "hinted"));
        assert!(!projected(&Type::NUMERIC, "declared"));
        assert!(projected(&Type::NUMERIC_ARRAY, "bare"));
        assert!(!projected(&Type::NUMERIC_ARRAY, "hinted"));
        assert!(pg_text_projected(
            &Type::NUMERIC_ARRAY,
            "declared",
            &overrides,
            Some(&[("declared".to_string(), (10, 2))].into())
        ));
        assert!(projected(&Type::INET, "declared"));
        assert!(!projected(&Type::INT4, "bare"));
        assert!(pg_text_projected(
            &Type::NUMERIC,
            "bare",
            &ColumnOverrides::new(),
            None
        ));
    }

    /// A date, time, timestamp, array, boolean or integer declared text is read as the server's text; nothing else moves, and an undeclared one keeps its wire read.
    #[test]
    fn a_temporal_or_array_declared_text_is_projected_and_nothing_else_is() {
        let text: ColumnOverrides = [("c".to_string(), RivetType::String)].into();
        let int: ColumnOverrides = [("c".to_string(), RivetType::Int64)].into();
        let none = ColumnOverrides::new();
        for t in [
            Type::DATE,
            Type::TIME,
            Type::TIMESTAMP,
            Type::TIMESTAMPTZ,
            Type::INT4_ARRAY,
            Type::TEXT_ARRAY,
            Type::DATE_ARRAY,
            Type::BOOL,
            Type::INT2,
            Type::INT4,
            Type::INT8,
            Type::OID,
        ] {
            assert!(pg_text_projected(&t, "c", &text, None), "{t} declared text");
            assert!(!pg_text_projected(&t, "c", &none, None), "{t} undeclared");
            assert!(!pg_text_projected(&t, "c", &int, None), "{t} declared int");
            assert!(
                !pg_text_projected(&t, "other", &text, None),
                "{t} other column"
            );
        }
        for t in [
            Type::TEXT,
            Type::UUID,
            Type::BYTEA,
            Type::JSONB,
            Type::FLOAT8,
        ] {
            assert!(
                !pg_text_projected(&t, "c", &text, None),
                "{t} keeps its wire read"
            );
        }
    }

    /// An undeclared column with no Arrow mapping is labelled server text; a hinted numeric and an overridden column are not.
    #[test]
    fn the_server_text_label_follows_the_mapping_the_column_resolved_to() {
        let mapping = |t: RivetType| {
            TypeMapping::from_source(&crate::types::SourceColumn::simple("c", "numeric", true), t)
        };
        let bare = arrow_convert::bare_numeric();
        let labelled = pg_delivery(mapping(bare.clone()), false);
        assert_eq!(
            labelled.delivery,
            crate::types::Delivery::Text(crate::types::TextForm::ServerText)
        );
        assert_ne!(
            pg_delivery(mapping(bare), true).delivery,
            labelled.delivery,
            "an overridden column is not labelled"
        );
        let hinted = pg_delivery(
            mapping(RivetType::Decimal {
                precision: 10,
                scale: 2,
            }),
            false,
        );
        assert_eq!(hinted.delivery, crate::types::Delivery::Native);
    }

    /// An `inet` cell loses a host mask only, every other type is the server's `::text`.
    #[test]
    fn a_cell_is_rendered_as_its_text_and_an_inet_without_a_host_mask() {
        assert_eq!(
            pg_text_render(&Type::INET, "c"),
            "CASE WHEN masklen(c) = CASE family(c) WHEN 4 THEN 32 ELSE 128 END THEN host(c) ELSE c::pg_catalog.text END"
        );
        assert_eq!(pg_text_render(&Type::MONEY, "c"), "c::pg_catalog.text");
        assert_eq!(pg_text_render(&Type::CIDR, "c"), "c::pg_catalog.text");
    }

    /// Each declared column keeps its name and wire type, flagged as text exactly where `pg_text_projected` says so.
    #[test]
    fn the_declared_columns_are_flagged_in_order_by_what_projects_them() {
        let hints: HashMap<String, (u8, i8)> = [("hinted".to_string(), (10, 2))].into();
        let declared = [
            ("id", &Type::INT4),
            ("bare", &Type::NUMERIC),
            ("hinted", &Type::NUMERIC),
            ("ip", &Type::INET),
        ];
        assert_eq!(
            pg_text_columns(declared.into_iter(), &ColumnOverrides::new(), Some(&hints)),
            vec![
                ("id", &Type::INT4, false),
                ("bare", &Type::NUMERIC, true),
                ("hinted", &Type::NUMERIC, false),
                ("ip", &Type::INET, true),
            ]
        );
        assert!(pg_text_columns(std::iter::empty(), &ColumnOverrides::new(), None).is_empty());
    }

    /// A query with no server-text column is left as it is; with one, only that column is rendered and the others pass through by name.
    #[test]
    fn the_projection_renders_the_server_text_columns_and_nothing_else() {
        assert_eq!(
            pg_server_text_query(
                "SELECT 1",
                &[("a", &Type::INT4, false), ("b", &Type::TEXT, false)]
            ),
            None
        );
        assert_eq!(pg_server_text_query("SELECT 1", &[]), None);
        assert_eq!(
            pg_server_text_query(
                "SELECT * FROM t",
                &[("id", &Type::INT4, false), ("m\"x", &Type::MONEY, true)]
            ),
            Some(
                "SELECT _rivet_text._c0 AS \"id\", _rivet_text._c1::pg_catalog.text AS \"m\"\"x\" \
                 FROM (SELECT * FROM t\n) AS _rivet_text (_c0, _c1)"
                    .to_string()
            )
        );
    }
}

#[cfg(test)]
mod temporal_refusal_tests {
    use crate::source::postgres::arrow_convert::{PgInt, PgTimeMicros};
    use crate::types::MICROS_PER_DAY;
    use postgres::types::{FromSql, Type};

    /// PostgreSQL's legal `time '24:00:00'` is refused, not wrapped to midnight.
    #[test]
    fn a_time_of_24_00_is_refused_not_wrapped_to_midnight() {
        let raw = 86_400_000_000i64.to_be_bytes();
        let wrapped = <chrono::NaiveTime as FromSql>::from_sql(&Type::TIME, &raw).unwrap();
        assert_eq!(
            wrapped,
            chrono::NaiveTime::MIN,
            "driver wraps 24:00 to midnight"
        );
        assert!(PgTimeMicros::from_sql(&Type::TIME, &raw).is_err());
        assert!(PgTimeMicros::from_sql(&Type::TIME, &(-1i64).to_be_bytes()).is_err());
        let last = MICROS_PER_DAY - 1;
        let got = PgTimeMicros::from_sql(&Type::TIME, &last.to_be_bytes()).unwrap();
        assert_eq!(got.0, 86_399_999_999);
        let got = PgTimeMicros::from_sql(&Type::TIME, &3_723_456_789i64.to_be_bytes()).unwrap();
        assert_eq!(got.0, 3_723_456_789);
    }

    /// No temporal column is read with the PANICKING `Row::get`.
    #[test]
    fn no_temporal_column_is_read_with_panicking_get() {
        let src = include_str!("arrow_convert.rs");
        let product = &src[..src.find("#[cfg(test)]").unwrap()];
        for needle in [
            [".get::<_, Option<", "chrono::"].concat(),
            [".get::<_, Option<", "PgTimeMicros"].concat(),
        ] {
            assert!(
                !product.contains(&needle),
                "a temporal read goes through Row::get, which panics on `infinity`: {needle}"
            );
        }
    }

    /// Every integer wire width decodes at its own width and widens exactly to i64.
    #[test]
    fn an_integer_cell_is_decoded_at_its_wire_width_and_widened() {
        let dec = |ty: &Type, raw: &[u8]| PgInt::from_sql(ty, raw).unwrap().0;
        assert_eq!(dec(&Type::INT2, &(-12_345i16).to_be_bytes()), -12_345);
        assert_eq!(
            dec(&Type::INT4, &(-2_000_000_001i32).to_be_bytes()),
            -2_000_000_001
        );
        assert_eq!(
            dec(&Type::INT8, &(-9_000_000_000_123i64).to_be_bytes()),
            -9_000_000_000_123
        );
        assert_eq!(
            dec(&Type::OID, &4_000_000_000u32.to_be_bytes()),
            4_000_000_000
        );
        assert!(PgInt::from_sql(&Type::INT8, &7i32.to_be_bytes()).is_err());
        assert!(!<PgInt as FromSql>::accepts(&Type::BOOL));
        for ty in [Type::INT2, Type::INT4, Type::INT8, Type::OID] {
            assert!(<PgInt as FromSql>::accepts(&ty), "{ty}");
        }
    }

    /// Side A keeps a decoded value and turns only a decode error into a missing cell.
    #[test]
    fn side_a_keeps_the_value_and_drops_only_an_error() {
        use crate::source::postgres::arrow_convert::side_a;
        assert_eq!(side_a(Ok(Some(7i16))), Some(7));
        assert_eq!(side_a::<i16>(Ok(None)), None);
        assert_eq!(side_a::<i16>(Err(test_anyhow!("x"))), None);
    }

    /// No cell is read with the panicking `Row::get`; the only `.get(` calls are on non-Row receivers.
    #[test]
    fn no_scalar_column_is_read_with_panicking_get() {
        let src = include_str!("arrow_convert.rs");
        let product = &src[..src.find("#[cfg(test)]").unwrap()];
        let panicking: Vec<&str> = product
            .lines()
            .filter(|l| l.contains(".get(") || l.contains(".get::<"))
            .filter(|l| {
                !l.contains("columns().get(")
                    && !l.contains("h.get(name)")
                    && !l.contains("column_overrides.get(name)")
            })
            .collect();
        assert!(
            panicking.is_empty(),
            "Row::get panics on an override: {panicking:?}"
        );
    }
}

#[cfg(test)]
mod time_arithmetic_tests {
    use crate::source::postgres::arrow_convert::naive_time_to_micros;
    use chrono::NaiveTime;

    /// Pins every arithmetic step of the `time` conversion.
    #[test]
    fn naive_time_to_micros_pins_every_arithmetic_step() {
        let t = NaiveTime::from_hms_nano_opt(1, 2, 3, 456_789_000).unwrap();
        assert_eq!(naive_time_to_micros(t), 3723 * 1_000_000 + 456_789);

        let t = NaiveTime::from_hms_nano_opt(0, 0, 1, 999).unwrap();
        assert_eq!(naive_time_to_micros(t), 1_000_000);

        let t = NaiveTime::from_hms_nano_opt(23, 59, 59, 999_999_000).unwrap();
        assert_eq!(naive_time_to_micros(t), 86_399 * 1_000_000 + 999_999);
    }
}

#[cfg(test)]
mod type_table;

#[cfg(test)]
mod type_map_tests {
    use crate::source::postgres::PostgresEngine;
    use crate::source::postgres::arrow_convert;
    use crate::source::postgres::arrow_convert::{
        bare_numeric, pg_column_rivet_type, pg_common_kind, pg_type_to_rivet, unmapped_column_line,
    };
    use crate::types::EngineTypes as _;
    use crate::types::kind::CommonKind;
    use crate::types::{RivetType, TimeUnit as RivetTimeUnit};
    use postgres::types::{Kind, Type};
    use std::collections::HashMap;

    /// Every arm of `pg_type_to_rivet`, in one table.
    #[test]
    fn every_pg_type_maps_to_its_declared_rivet_type() {
        let cases: &[(Type, RivetType)] = &[
            (Type::BOOL, RivetType::Bool),
            (Type::INT2, RivetType::Int16),
            (Type::INT4, RivetType::Int32),
            (Type::INT8, RivetType::Int64),
            (Type::OID, RivetType::Int64),
            (Type::FLOAT4, RivetType::Float32),
            (Type::FLOAT8, RivetType::Float64),
            (Type::DATE, RivetType::Date),
            (
                Type::TIME,
                RivetType::Time {
                    unit: RivetTimeUnit::Microsecond,
                },
            ),
            (Type::TEXT, RivetType::String),
            (Type::VARCHAR, RivetType::String),
            (Type::BPCHAR, RivetType::String),
            (Type::NAME, RivetType::String),
            (Type::BYTEA, RivetType::Binary),
            (Type::JSON, RivetType::Json),
            (Type::JSONB, RivetType::Json),
            (Type::UUID, RivetType::Uuid),
            (Type::INTERVAL, RivetType::Interval),
        ];
        for (pg, want) in cases {
            let got = pg_type_to_rivet(pg);
            assert_eq!(
                &got, want,
                "postgres type {pg:?} must map to {want:?}, got {got:?} — a dropped \
                 arm falls through to Unsupported and silently changes the schema"
            );
        }
    }

    /// Every wire type the table reads as a common kind, and the engine-only ones it leaves out.
    #[test]
    fn the_common_wire_types_read_as_their_common_kind_and_the_rest_as_none() {
        use crate::types::kind::CommonKind::*;
        let cases: &[(Type, Option<CommonKind>)] = &[
            (Type::BOOL, Some(Bool)),
            (Type::INT2, Some(I16)),
            (Type::INT4, Some(I32)),
            (Type::INT8, Some(I64)),
            (Type::FLOAT4, Some(F32)),
            (Type::FLOAT8, Some(F64)),
            (Type::NUMERIC, Some(Dec)),
            (Type::DATE, Some(Date)),
            (Type::TIMESTAMP, Some(Naive)),
            (Type::TIMESTAMPTZ, Some(Utc)),
            (Type::TEXT, Some(Text)),
            (Type::VARCHAR, Some(Text)),
            (Type::BPCHAR, Some(Text)),
            (Type::NAME, Some(Text)),
            (Type::BYTEA, Some(Binary)),
            (Type::JSON, Some(Json)),
            (Type::JSONB, Some(Json)),
            (Type::TIME, Some(Time)),
            (Type::UUID, Some(Uuid)),
            (Type::INTERVAL, Some(Interval)),
            (Type::OID, None),
            (Type::INT4_ARRAY, None),
            (Type::MONEY, None),
        ];
        for (pg, want) in cases {
            assert_eq!(&pg_common_kind(pg), want, "{pg:?}");
        }
    }

    /// Every built-in wire type: one no common kind reads is delivered as a common type only where the engine declares it.
    #[test]
    fn no_built_in_type_outside_the_common_kinds_is_delivered_as_a_common_type() {
        let rows = (0..20_000).filter_map(Type::from_oid).map(|t| {
            (
                t.name().to_string(),
                pg_common_kind(&t),
                pg_type_to_rivet(&t),
            )
        });
        crate::types::kind::assert_engine_only_rows_are_declared(
            crate::config::SourceType::Postgres,
            &arrow_convert::common_kinds(),
            rows,
        );
    }

    /// A composite keeps its own reason, so its text is never read as JSON even under a name whose text can be a document.
    #[test]
    fn a_composite_named_as_a_type_with_json_text_is_never_json() {
        let named = |kind| Type::new("citext".into(), 90_202, kind, "public".into());
        let composite = pg_type_to_rivet(&named(Kind::Composite(vec![])));
        let plain = pg_type_to_rivet(&named(Kind::Simple));
        assert!(PostgresEngine.is_never_json_unmapped(&composite));
        assert!(!PostgresEngine.is_never_json_unmapped(&plain));
    }

    /// A catalog hint types a `numeric` column of that name and nothing else.
    #[test]
    fn a_numeric_hint_types_only_the_numeric_column_it_names() {
        let hints = HashMap::from([("amount".to_string(), (18u8, 2i8))]);
        let decimal = RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        assert_eq!(
            pg_column_rivet_type(&Type::NUMERIC, "amount", Some(&hints)),
            decimal
        );
        for (t, name, hints) in [
            (&Type::NUMERIC, "other", Some(&hints)),
            (&Type::NUMERIC, "amount", None),
        ] {
            assert_eq!(pg_column_rivet_type(t, name, hints), bare_numeric());
        }
        assert_eq!(
            pg_column_rivet_type(&Type::INT8, "amount", Some(&hints)),
            RivetType::Int64
        );
        assert_eq!(
            pg_column_rivet_type(&Type::FLOAT8, "amount", Some(&hints)),
            RivetType::Float64
        );
    }

    /// A hinted array of `numeric` is a list of that decimal up to 38 digits and no negative scale; any other stays the server's text.
    #[test]
    fn a_numeric_hint_types_an_array_every_target_can_hold() {
        let typed = |precision: u8, scale: i8| {
            let hints = HashMap::from([("a".to_string(), (precision, scale))]);
            pg_column_rivet_type(&Type::NUMERIC_ARRAY, "a", Some(&hints))
        };
        let text = pg_type_to_rivet(&Type::NUMERIC_ARRAY);
        for (precision, scale) in [(10, 2), (38, 0), (38, 38)] {
            let inner = Box::new(RivetType::Decimal { precision, scale });
            assert_eq!(typed(precision, scale), RivetType::List { inner });
        }
        for (precision, scale) in [(39, 0), (60, 10), (4, -1)] {
            assert_eq!(typed(precision, scale), text, "{precision},{scale}");
        }
        let hints = HashMap::from([("a".to_string(), (10, 2))]);
        let other = pg_column_rivet_type(&Type::INT4_ARRAY, "a", Some(&hints));
        assert_eq!(other, pg_type_to_rivet(&Type::INT4_ARRAY));
    }

    /// The two timestamp arms differ ONLY in the timezone field, which is the whole point (roadmap §13.
    #[test]
    fn timestamptz_carries_utc_and_timestamp_does_not() {
        let other = pg_type_to_rivet(&Type::TIMESTAMP);
        let RivetType::Timestamp { timezone, .. } = other else {
            panic!("TIMESTAMP mapped to {other:?}");
        };
        assert_eq!(timezone, None, "naive TIMESTAMP must carry NO timezone");
        let other = pg_type_to_rivet(&Type::TIMESTAMPTZ);
        let RivetType::Timestamp { timezone, .. } = other else {
            panic!("TIMESTAMPTZ mapped to {other:?}");
        };
        assert_eq!(
            timezone.as_deref(),
            Some("UTC"),
            "TIMESTAMPTZ must carry UTC, or the instant loses its meaning downstream"
        );
    }

    /// A refused column names the mapping's own reason, not the generic unmapped one; a mapping without a reason takes the generic one.
    #[test]
    fn refusal_line_carries_the_mappings_own_reason() {
        let generic = crate::source::postgres::engine_types::PG_UNMAPPED_REASON;
        let own = "precision/scale unavailable from query metadata";
        let line = unmapped_column_line("amount", "numeric", Some(own));
        assert_eq!(
            line,
            "  • amount (PG type 'numeric'): precision/scale unavailable from query metadata"
        );
        assert!(
            !line.contains(generic),
            "generic reason replaced the own one: {line}"
        );
        assert_eq!(
            unmapped_column_line("flag", "bool", None),
            format!("  • flag (PG type 'bool'): {generic}")
        );
    }

    /// NUMERIC without declared precision is Unsupported ON PURPOSE, and the reason must stay actionable.
    #[test]
    fn bare_numeric_is_unsupported_with_an_actionable_reason() {
        let other = pg_type_to_rivet(&Type::NUMERIC);
        let RivetType::Unsupported { reason, .. } = other else {
            panic!("bare NUMERIC mapped to {other:?} — it has no precision to use");
        };
        for needle in ["override", "decimal("] {
            assert!(
                reason.contains(needle),
                "the NUMERIC reason must mention {needle:?}, got: {reason}"
            );
        }
    }
}

#[cfg(test)]
mod numeric_string_path_tests {
    use crate::source::postgres::arrow_convert::numeric_raw_to_optional_decimal_text;

    /// PostgreSQL `numeric` binary header, built from the wire spec by hand.
    fn wire(sign: u16) -> Vec<u8> {
        let mut v = Vec::new();
        v.extend_from_slice(&0u16.to_be_bytes());
        v.extend_from_slice(&0i16.to_be_bytes());
        v.extend_from_slice(&sign.to_be_bytes());
        v.extend_from_slice(&0u16.to_be_bytes());
        v
    }

    /// A `columns: { c: string }` override on a PG `numeric` must carry the three non-finite values as text, not degrade them to NULL.
    #[test]
    fn a_string_override_carries_nan_and_infinity_instead_of_nulling_them() {
        for (sign, expected) in [
            (0xC000u16, "NaN"),
            (0xD000, "Infinity"),
            (0xF000, "-Infinity"),
        ] {
            assert_eq!(
                numeric_raw_to_optional_decimal_text(&wire(sign)).as_deref(),
                Some(expected),
                "sign field {sign:#06x} must render as {expected}, not degrade to NULL — \
                 a string column holds it losslessly"
            );
        }
    }

    /// The finite path is untouched, and a genuinely undecodable payload still yields None rather than a bogus string.
    #[test]
    fn finite_values_are_unaffected_and_garbage_still_yields_none() {
        let mut finite = Vec::new();
        finite.extend_from_slice(&1u16.to_be_bytes());
        finite.extend_from_slice(&0i16.to_be_bytes());
        finite.extend_from_slice(&0u16.to_be_bytes());
        finite.extend_from_slice(&0u16.to_be_bytes());
        finite.extend_from_slice(&1u16.to_be_bytes());
        assert_eq!(
            numeric_raw_to_optional_decimal_text(&finite).as_deref(),
            Some("1"),
            "finite decoding must not regress"
        );

        assert_eq!(
            numeric_raw_to_optional_decimal_text(&[]).as_deref(),
            None,
            "an empty payload has no text form"
        );
    }
}

#[cfg(test)]
mod renderer_twins {
    use crate::source::postgres::arrow_convert::pg_interval_to_iso8601;
    use crate::types::{iso8601_duration, uuid36};

    /// Inputs on which the PG interval renderer and the canonical one agree.
    const AGREE: &[(i32, i32, i64)] = &[
        (0, 0, 0),
        (14, 3, 14_706_000_001),
        (-14, 0, 0),
        (12, 0, 0),
        (-1, 5, 0),
        (0, -1, 3_600_000_000),
        (0, 0, -14_706_000_000),
        (0, 0, 1),
        (0, 0, 456_789),
        (0, 0, 60_000_000),
        (0, 0, 90_000_000_000),
        (i32::MAX, i32::MAX, i64::MAX - 1),
        (i32::MIN, i32::MIN, i64::MIN + 1),
    ];

    #[test]
    fn pg_interval_matches_the_canonical_duration() {
        for &(m, d, us) in AGREE {
            assert_eq!(
                pg_interval_to_iso8601(m, d, us),
                iso8601_duration(m, d, us),
                "({m}, {d}, {us})"
            );
        }
    }

    #[test]
    /// Strict known divergence: ADR-0038 divergence.
    #[should_panic(expected = "assertion")]
    fn pg_interval_fraction_matches_the_canonical_duration() {
        for &(m, d, us) in &[(0, 0, 500_000), (0, 0, -1_500_000), (14, 3, 14_706_789_000)] {
            assert_eq!(
                pg_interval_to_iso8601(m, d, us),
                iso8601_duration(m, d, us),
                "({m}, {d}, {us})"
            );
        }
    }

    #[test]
    fn pg_uuid_text_matches_uuid36() {
        let mixed = [
            0x12, 0x3E, 0x45, 0x67, 0xE8, 0x9B, 0x12, 0xD3, 0xA4, 0x56, 0x42, 0x66, 0x14, 0x17,
            0x40, 0x00,
        ];
        for b in [[0u8; 16], [0xFF; 16], mixed] {
            assert_eq!(uuid::Uuid::from_bytes(b).to_string(), uuid36(&b));
        }
    }
}

#[cfg(test)]
mod array_decode_message_text {
    use crate::source::postgres::arrow_convert::array_decode_message;

    /// The refusal names the column, the nested-array cause, the temporal bounds cause and the text override remedy.
    #[test]
    fn the_refusal_text_names_cause_and_remedy() {
        let m = array_decode_message("tags", &"wire error");
        assert!(m.starts_with("column 'tags': a PostgreSQL array value could not be decoded"));
        assert!(m.contains("(wire error)"));
        assert!(m.contains("MULTI-dimensional"));
        assert!(m.contains("`infinity`, `-infinity` or `24:00:00` fails the same way"));
        assert!(m.contains("Declare `tags: text` under `columns:`"));
    }
}

#[cfg(test)]
mod unrepresentable_temporal_text {
    use crate::source::postgres::arrow_convert::unrepresentable_temporal;

    /// The refusal names the text override of its own column as the remedy.
    #[test]
    fn the_temporal_refusal_names_the_text_override_of_its_column() {
        let m = unrepresentable_temporal("seen_at", "TIMESTAMP", "out of range").to_string();
        assert!(
            m.contains(
                "Declare `seen_at: text` under `columns:` and rivet delivers the server's own text for every row"
            ),
            "{m}"
        );
    }
}

#[cfg(test)]
mod array_element_tests {
    use crate::source::postgres::arrow_convert::{
        PgInt, PgJsonText, is_oid_array, non_empty_text, pg_array_element,
    };
    use postgres::types::{FromSql as PgFromSql, Type};

    #[test]
    fn an_array_type_names_its_element_and_a_scalar_names_none() {
        assert_eq!(pg_array_element(&Type::JSON_ARRAY), Some(&Type::JSON));
        assert_eq!(pg_array_element(&Type::JSONB_ARRAY), Some(&Type::JSONB));
        assert_eq!(
            pg_array_element(&Type::INTERVAL_ARRAY),
            Some(&Type::INTERVAL)
        );
        assert_eq!(pg_array_element(&Type::OID_ARRAY), Some(&Type::OID));
        assert_eq!(pg_array_element(&Type::INT4_ARRAY), Some(&Type::INT4));
        assert_eq!(pg_array_element(&Type::TEXT_ARRAY), Some(&Type::TEXT));
        assert_eq!(pg_array_element(&Type::JSONB), None);
        assert_eq!(pg_array_element(&Type::OID), None);
    }

    #[test]
    fn a_json_element_reads_its_own_text() {
        let json = PgJsonText::from_sql(&Type::JSON, br#"{"a": 1}"#).unwrap();
        assert_eq!(json.0, r#"{"a": 1}"#);
        let mut jsonb = vec![1u8];
        jsonb.extend_from_slice(br#"{"a": 1}"#);
        let jsonb = PgJsonText::from_sql(&Type::JSONB, &jsonb).unwrap();
        assert_eq!(jsonb.0, r#"{"a": 1}"#);
    }

    #[test]
    fn a_jsonb_element_of_another_wire_version_or_none_is_refused() {
        assert!(PgJsonText::from_sql(&Type::JSONB, &[2, b'1']).is_err());
        assert!(PgJsonText::from_sql(&Type::JSONB, &[0, b'1']).is_err());
        assert!(PgJsonText::from_sql(&Type::JSONB, &[]).is_err());
    }

    #[test]
    fn only_json_and_jsonb_elements_are_read_as_json_text() {
        assert!(PgJsonText::accepts(&Type::JSON));
        assert!(PgJsonText::accepts(&Type::JSONB));
        assert!(!PgJsonText::accepts(&Type::TEXT));
        assert!(!PgJsonText::accepts(&Type::JSON_ARRAY));
    }

    #[test]
    fn only_an_oid_array_is_read_at_its_unsigned_width() {
        assert!(is_oid_array(&Type::OID_ARRAY));
        assert!(!is_oid_array(&Type::INT8_ARRAY));
        assert!(!is_oid_array(&Type::INT4_ARRAY));
        assert!(!is_oid_array(&Type::OID));
    }

    #[test]
    fn an_array_is_read_by_its_element_type() {
        use crate::source::postgres::arrow_convert::{Utf8ListRead as R, utf8_list_read};
        let en = Type::new(
            "st".into(),
            90_000,
            postgres::types::Kind::Enum(vec!["a".into()]),
            "public".into(),
        );
        assert_eq!(utf8_list_read(Some(&Type::JSON)), R::Json);
        assert_eq!(utf8_list_read(Some(&Type::JSONB)), R::Json);
        assert_eq!(utf8_list_read(Some(&Type::INTERVAL)), R::Interval);
        assert_eq!(utf8_list_read(Some(&en)), R::Enum);
        assert_eq!(utf8_list_read(Some(&Type::TEXT)), R::Text);
        assert_eq!(utf8_list_read(Some(&Type::VARCHAR)), R::Text);
        assert_eq!(utf8_list_read(Some(&Type::INT4)), R::Text);
        assert_eq!(utf8_list_read(None), R::Text);
    }

    #[test]
    fn an_oid_element_keeps_its_unsigned_range() {
        let top = PgInt::from_sql(&Type::OID, &u32::MAX.to_be_bytes()).unwrap();
        assert_eq!(top.0, 4_294_967_295);
        let zero = PgInt::from_sql(&Type::OID, &0u32.to_be_bytes()).unwrap();
        assert_eq!(zero.0, 0);
        assert!(PgInt::from_sql(&Type::OID, &[0, 0, 1]).is_err());
    }
    #[test]
    fn a_numeric_cell_is_text_unless_it_is_empty() {
        assert_eq!(non_empty_text(String::new()), None);
        assert_eq!(non_empty_text("0".into()), Some("0".into()));
        assert_eq!(non_empty_text("1.50".into()), Some("1.50".into()));
    }
}

#[cfg(test)]
mod numeric_cell_tests {
    use crate::connect::postgres::connect_client;
    use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
    use crate::source::postgres::arrow_convert;
    use arrow::array::{Array, Decimal128Array, Decimal256Array, StringArray};
    use postgres::Row;

    /// One `numeric` cell as the wire writes it: weight 0, `sign`, `scale` and the base-10000 `digits`.
    fn cell(sign: u16, scale: u16, digits: &[u16]) -> Option<Vec<u8>> {
        let count = u16::try_from(digits.len()).unwrap();
        let head = [count, 0, sign, scale];
        Some(
            head.iter()
                .chain(digits)
                .flat_map(|n| n.to_be_bytes())
                .collect(),
        )
    }

    /// The rows a server answers with these cells of one `numeric` column named `c`.
    fn rows_of(cells: Vec<Option<Vec<u8>>>) -> Vec<Row> {
        rows_typed(1700, cells)
    }

    /// The rows a server answers with these cells of one column named `c` of the type `oid`.
    fn rows_typed(oid: u32, cells: Vec<Option<Vec<u8>>>) -> Vec<Row> {
        let (url, _queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "SELECT",
            params: vec![],
            columns: vec![oid],
            rows: cells.into_iter().map(|c| vec![c]).collect(),
        }]));
        let mut client = connect_client(&url, None).unwrap();
        client.query("SELECT c FROM t", &[]).unwrap()
    }

    #[test]
    fn a_numeric_cell_reads_as_its_exact_decimal_and_null_as_null() {
        let rows = rows_of(vec![cell(0, 2, &[1, 2500]), None, cell(0x4000, 2, &[3])]);
        let narrow = arrow_convert::pg_numeric_to_decimal128(10, 2, 0, &rows).unwrap();
        let narrow = narrow.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(
            narrow.iter().collect::<Vec<_>>(),
            [Some(125), None, Some(-300)]
        );
        let wide = arrow_convert::pg_numeric_to_decimal256(60, 2, 0, &rows).unwrap();
        let wide = wide.as_any().downcast_ref::<Decimal256Array>().unwrap();
        let wide: Vec<_> = wide.iter().map(|v| v.map(|v| v.as_i128())).collect();
        assert_eq!(wide, [Some(125), None, Some(-300)]);
    }

    /// A cell reads as its value, NULL as none, an integer at the declared width, and what the declared type cannot hold is refused naming the column.
    #[test]
    fn a_cell_reads_as_its_value_and_a_misfit_is_refused_naming_its_column() {
        use crate::source::postgres::arrow_convert::{pg_cell, pg_int_cell};
        let int4 = |n: i32| Some(n.to_be_bytes().to_vec());
        let rows = rows_typed(23, vec![int4(7), None, int4(70_000)]);
        assert_eq!(pg_cell::<i32>(&rows[0], 0, "int4").unwrap(), Some(7));
        assert_eq!(pg_cell::<i32>(&rows[1], 0, "int4").unwrap(), None);
        assert_eq!(pg_int_cell::<i16>(&rows[0], 0, "int2").unwrap(), Some(7));
        assert_eq!(pg_int_cell::<i16>(&rows[1], 0, "int2").unwrap(), None);
        let (mismatch, misfit) = (
            "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH",
            "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
        );
        for (refused, code, exit) in [
            (pg_cell::<bool>(&rows[0], 0, "bool").map(drop), mismatch, 1),
            (pg_int_cell::<i16>(&rows[2], 0, "int2").map(drop), misfit, 5),
        ] {
            let err = refused.unwrap_err();
            crate::error::assert_coded(&err, code, exit);
            assert!(err.to_string().contains("column `c`"), "{err}");
        }
    }

    /// A JSON, `numeric` or UUID cell read as text is the server's own spelling, and NULL stays NULL.
    #[test]
    fn a_cell_read_as_text_keeps_its_spelling_and_null_as_null() {
        use postgres::types::Type;
        for (pg_type, sent, text) in [
            (Type::JSON, Some(b"{\"a\": 1}".to_vec()), "{\"a\": 1}"),
            (Type::NUMERIC, cell(0, 2, &[1, 2500]), "1.25"),
            (
                Type::UUID,
                Some(vec![0x11; 16]),
                "11111111-1111-1111-1111-111111111111",
            ),
        ] {
            let rows = rows_typed(pg_type.oid(), vec![sent, None]);
            let read = arrow_convert::build_pg_text_array(&pg_type, 0, &rows, "c", None).unwrap();
            let read = read.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(read.iter().collect::<Vec<_>>(), [Some(text), None]);
        }
    }

    /// One one-dimensional `numeric[]` cell as the wire writes it.
    fn array_cell(elements: &[Option<Vec<u8>>]) -> Option<Vec<u8>> {
        let count = i32::try_from(elements.len()).unwrap();
        let head = [1, 1, 1700, count, 1];
        let mut sent: Vec<u8> = head.iter().flat_map(|n: &i32| n.to_be_bytes()).collect();
        for element in elements {
            let held = element.as_deref().unwrap_or_default();
            let len = element
                .as_ref()
                .map_or(-1, |e| i32::try_from(e.len()).unwrap());
            sent.extend(len.to_be_bytes());
            sent.extend(held);
        }
        Some(sent)
    }

    /// The elements of a `numeric` array are read exactly at the column's scale, and one that no such decimal holds is refused naming the column.
    #[test]
    fn a_numeric_array_reads_as_its_exact_decimals_or_is_refused() {
        use arrow::array::AsArray as _;
        use arrow::datatypes::Decimal128Type;
        let read = |cell| {
            arrow_convert::build_pg_decimal_list(10, 2, 0, &rows_typed(1231, vec![cell, None]))
        };
        let held = [cell(0, 2, &[1, 2500]), None, cell(0x4000, 2, &[3])];
        let lists = read(array_cell(&held)).unwrap();
        let lists = lists.as_list::<i32>();
        assert!(lists.is_valid(0) && lists.is_null(1));
        let first = lists.value(0);
        let first = first.as_primitive::<Decimal128Type>();
        assert_eq!(
            first.iter().collect::<Vec<_>>(),
            [Some(125), None, Some(-300)]
        );
        for (sent, said) in [
            (
                cell(0, 3, &[1, 50]),
                "column `c` holds an array with 1.005, which decimal(",
            ),
            (cell(0xC000, 0, &[]), "column `c` holds NaN or an infinity"),
        ] {
            let err = read(array_cell(&[sent])).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
            assert!(err.to_string().contains(said), "{err}");
            assert!(err.to_string().contains("Declare `c: text`"), "{err}");
        }
    }

    #[test]
    fn a_numeric_cell_no_decimal_holds_is_refused_naming_its_column() {
        for (sent, said) in [
            (
                cell(0, 3, &[1, 50]),
                "column `c` holds 1.005, which decimal(",
            ),
            (cell(0xC000, 0, &[]), "column `c` holds NaN or an infinity"),
        ] {
            let rows = rows_of(vec![sent]);
            for read in [
                arrow_convert::pg_numeric_to_decimal128(10, 2, 0, &rows),
                arrow_convert::pg_numeric_to_decimal256(60, 2, 0, &rows),
            ] {
                let err = read.unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
                assert!(err.to_string().contains(said), "{err}");
            }
        }
    }
}

#[cfg(test)]
mod borrowed_cell_tests {
    use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server};
    use crate::source::postgres::arrow_convert::{AnyAsStr, PgCellSource};
    use crate::source::value_checksum::{CellSource as _, ListElem};
    use arrow::datatypes::DataType;
    use postgres::types::{FromSql as _, Kind, Type};

    /// The checksum side reads a uuid sent as 16 bytes, as text or as NULL.
    #[test]
    fn the_checksum_side_reads_the_bytes_of_a_uuid() {
        let id = uuid::Uuid::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        let (url, queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "SELECT u FROM t",
            params: vec![],
            columns: vec![Type::UUID.oid()],
            rows: vec![
                vec![Some(id.as_bytes().to_vec())],
                vec![Some(id.to_string().into_bytes())],
                vec![None],
            ],
        }]));
        let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
        let rows = client.query("SELECT u FROM t", &[]).unwrap();
        drop(client);
        drop(queries);
        let columns = [("u".to_string(), Type::UUID)];
        let side = PgCellSource {
            columns: &columns,
            rows: &rows,
        };
        for row in 0..2 {
            assert_eq!(
                side.fixed_binary(0, row).as_deref(),
                Some(&id.as_bytes()[..])
            );
        }
        assert_eq!(side.fixed_binary(0, 2), None);
    }

    /// The checksum side reads every element of a `numeric(10,2)[]`, its NULL included.
    #[test]
    fn the_checksum_side_reads_a_list_of_decimals() {
        let words = |words: &[i16]| -> Vec<u8> {
            words.iter().flat_map(|word| word.to_be_bytes()).collect()
        };
        let long = |n: i32| n.to_be_bytes().to_vec();
        let value = |bytes: Vec<u8>| {
            let length = i32::try_from(bytes.len()).unwrap();
            [long(length), bytes].concat()
        };
        let array = [
            [long(1), long(1), long(1700), long(3), long(1)].concat(),
            value(words(&[2, 0, 0, 2, 1, 5000])),
            long(-1),
            value(words(&[2, 0, 0x4000, 2, 3, 2500])),
        ]
        .concat();
        let (url, queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "SELECT m FROM t",
            params: vec![],
            columns: vec![Type::NUMERIC_ARRAY.oid()],
            rows: vec![vec![Some(array)], vec![None]],
        }]));
        let mut client = crate::source::postgres::connect_client(&url, None).unwrap();
        let rows = client.query("SELECT m FROM t", &[]).unwrap();
        drop(client);
        drop(queries);
        let columns = [("m".to_string(), Type::NUMERIC_ARRAY)];
        let side = PgCellSource {
            columns: &columns,
            rows: &rows,
        };
        let money = DataType::Decimal128(10, 2);
        assert_eq!(
            side.list(0, 0, &money),
            Some(vec![
                ListElem::Dec(150),
                ListElem::Null,
                ListElem::Dec(-325)
            ])
        );
        assert_eq!(side.list(0, 1, &money), None);
    }

    /// An enum of the user's own is read as the text its bytes hold, and bytes that are no text are refused.
    #[test]
    fn an_enum_cell_is_read_as_its_text() {
        let labels = Kind::Enum(vec!["calm".to_string()]);
        let mood = Type::new("mood".to_string(), 70_000, labels, "public".to_string());
        assert!(AnyAsStr::accepts(&mood));
        assert_eq!(AnyAsStr::from_sql(&mood, b"calm").unwrap().0, "calm");
        assert!(AnyAsStr::from_sql(&mood, &[0xff]).is_err());
    }
}
