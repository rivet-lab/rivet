//! Oracle result metadata → Rivet/Arrow types, and fetched rows → Arrow batches.

use crate::error::codes;
use crate::source::oracle;
use anyhow::OrCode as _;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
};
use arrow::datatypes::{DataType, Schema, TimeUnit as ArrowTimeUnit};
use arrow::record_batch::RecordBatch;
use oracledb::{Metadata, OracleIntervalDS, OracleIntervalYM, OracleNumber, OracleTimestamp, Row};

use crate::error::Result;
use crate::source::oracle::Ora;
use crate::source::oracle::kind::{DRIVER_TYPES, OraKind, label_of, native_label};
use crate::source::schema_build::{SchemaBuild, refuse_an_override_without_builder};
use crate::types::decimal::decimal_str_to_scaled_i128;
use crate::types::kind::CommonKind;
use crate::types::{ColumnOverrides, RivetType, SourceColumn, TextForm, TypeMapping};

/// Warning attached to a bare `NUMBER` column `name` (no declared precision) exported as exact text.
pub(super) fn bare_number_warning(name: &str) -> String {
    format!(
        "NUMBER without declared precision → exact decimal text (Utf8): its range \
         (1E-130..1E126) fits no fixed-scale decimal. Declare the type to load it as a \
         number: `columns: {{{name}: \"decimal(38,0)\"}}` for whole numbers, or a scale \
         the values need, e.g. \"decimal(38,10)\""
    )
}

/// The Rivet type for one re-projected column.
pub(super) fn oracle_type_to_rivet(
    meta: &Metadata,
    native: &str,
    overrides: &ColumnOverrides,
) -> crate::error::Result<RivetType> {
    crate::types::resolve_column(
        &oracle::OracleEngine,
        overrides,
        meta.name(),
        native,
        || {
            autodetect(
                OraKind::of(meta),
                native,
                meta.precision(),
                meta.scale(),
                &native_label(meta),
            )
        },
    )
}

/// The precision and scale of a `NUMBER` of each kind a declared one is read as.
const NUMBERS: [(u8, i8); 3] = [(9, 0), (18, 0), (38, 0)];

/// The common kinds a `NUMBER` column is read as.
pub(super) fn number_kinds() -> Vec<CommonKind> {
    NUMBERS.map(|(p, s)| number_kind(p, s)).to_vec()
}

/// The common kinds the columns the mapper tells apart are read as: every driver kind, the natives read by name and a `NUMBER` of each kind.
pub(super) fn common_kinds() -> Vec<CommonKind> {
    let by_name = ["timestamp_tz", "interval", "json"].map(|n| (OraKind::Text, n, 0, 0));
    let numbers = NUMBERS.map(|(p, s)| (OraKind::Number, "number", p, s));
    let by_kind = OraKind::ALL.map(|kind| (kind, "", 0, 0));
    let columns = by_name.into_iter().chain(numbers).chain(by_kind);
    CommonKind::each_once(
        columns.filter_map(|(k, native, p, s)| oracle_common_kind(k, native, p, s)),
    )
}

/// The labels of the driver types a column is delivered from without an override.
pub(super) fn native_types() -> Vec<String> {
    let labels: BTreeSet<String> = DRIVER_TYPES
        .iter()
        .map(|(name, kind)| (label_of(name), *kind))
        .filter(|(label, kind)| {
            let read = autodetect(*kind, label, 0, 0, label);
            kind.projection(label).is_some() || !matches!(read, RivetType::Unsupported { .. })
        })
        .map(|(label, _)| label)
        .collect();
    labels.into_iter().collect()
}

/// The common kind a re-projected column of `kind`, declared as `native`, is read as, or `None` for a type this engine alone carries.
fn oracle_common_kind(kind: OraKind, native: &str, precision: u8, scale: i8) -> Option<CommonKind> {
    Some(match kind {
        _ if native.starts_with("timestamp_tz") || native.starts_with("timestamp_ltz") => {
            CommonKind::Utc
        }
        _ if native.starts_with("interval") => CommonKind::Interval,
        _ if native == "json" => CommonKind::Json,
        OraKind::Number => number_kind(precision, scale),
        OraKind::BinaryFloat => CommonKind::F32,
        OraKind::BinaryDouble => CommonKind::F64,
        OraKind::Boolean => CommonKind::Bool,
        OraKind::Date | OraKind::Timestamp => CommonKind::Naive,
        OraKind::Text | OraKind::Clob => CommonKind::Text,
        OraKind::Raw | OraKind::Blob => CommonKind::Binary,
        OraKind::TimestampTz
        | OraKind::TimestampLtz
        | OraKind::IntervalDs
        | OraKind::IntervalYm
        | OraKind::Rowid
        | OraKind::Json
        | OraKind::Object
        | OraKind::Vector
        | OraKind::Other => return None,
    })
}

/// The type of a column this engine alone carries: `Unsupported` named `label`.
fn oracle_engine_type(label: &str) -> RivetType {
    RivetType::Unsupported {
        native_type: label.to_string(),
        reason: format!(
            "Oracle column type {label} has no Rivet mapping; select a convertible \
             expression of it in a `query:`, or drop it"
        ),
    }
}

/// The Rivet type of a re-projected column of `kind`, declared as `native`; `label` names it when unmapped.
fn autodetect(kind: OraKind, native: &str, precision: u8, scale: i8, label: &str) -> RivetType {
    match oracle_common_kind(kind, native, precision, scale) {
        Some(common) => common
            .rivet_type()
            .unwrap_or_else(|| number_decimal(precision, scale)),
        None => oracle_engine_type(label),
    }
}

/// NUMBER(p,s): small integers, then `Dec`; a bare NUMBER, a FLOAT (scale -127) and what no fixed-scale decimal holds as text.
fn number_kind(precision: u8, scale: i8) -> CommonKind {
    match (precision, scale) {
        (0, _) => CommonKind::Text,
        (1..=9, 0) => CommonKind::I32,
        (10..=18, 0) => CommonKind::I64,
        (p, s) if s.is_negative() => match p.checked_add(s.unsigned_abs()).filter(|w| *w <= 38) {
            Some(_) => CommonKind::Dec,
            None => CommonKind::Text,
        },
        (_, s) if s > 38 => CommonKind::Text,
        _ => CommonKind::Dec,
    }
}

/// The `Decimal` a NUMBER of kind `Dec` is delivered as: a negative scale widens the precision into an integer.
fn number_decimal(precision: u8, scale: i8) -> RivetType {
    if scale.is_negative() {
        RivetType::Decimal {
            precision: precision + scale.unsigned_abs(),
            scale: 0,
        }
    } else {
        RivetType::Decimal {
            precision: precision.max(scale.unsigned_abs()),
            scale,
        }
    }
}

/// True for a bare `NUMBER`/`FLOAT` (exported as exact text).
fn is_bare_number(kind: OraKind, precision: u8, scale: i8) -> bool {
    kind == OraKind::Number && (precision == 0 || scale == -127)
}

/// `TypeMapping` for every column, with the Oracle-specific warnings attached.
pub(super) fn oracle_type_mappings(
    metas: &[Metadata],
    native: &[String],
    overrides: &ColumnOverrides,
) -> Result<Vec<TypeMapping>> {
    metas
        .iter()
        .zip(native)
        .map(|(m, native)| {
            let rivet = oracle_type_to_rivet(m, native, overrides)?;
            let source = SourceColumn::simple(m.name(), native.clone(), m.nullable());
            let mapping = TypeMapping::from_source(&source, rivet);
            Ok(if overrides.contains_key(m.name()) {
                mapping
            } else {
                let kind = OraKind::of(m);
                let mapping = deliver_number_text(mapping, kind, m.precision(), m.scale());
                with_oracle_warning(
                    mapping,
                    is_bare_number(kind, m.precision(), m.scale()),
                    sub_microsecond(native, m.scale()),
                )
            })
        })
        .collect()
}

/// A NUMBER that no fixed-scale decimal holds, labelled as plain decimal text (ADR-0038 CP5).
fn deliver_number_text(
    mapping: TypeMapping,
    kind: OraKind,
    precision: u8,
    scale: i8,
) -> TypeMapping {
    if kind == OraKind::Number
        && number_kind(precision, scale) == CommonKind::Text
        && seeded!("number-text-without-its-label", false, true)
    {
        mapping.with_text(TextForm::DecimalPlain)
    } else {
        mapping
    }
}

/// The un-overridden mapping with its Oracle warning; an undeclared `TIMESTAMP(7..9)` is delivered as nanosecond text.
fn with_oracle_warning(mapping: TypeMapping, bare_number: bool, sub_us: bool) -> TypeMapping {
    if bare_number {
        let name = mapping.column_name.clone();
        mapping.with_warning(bare_number_warning(&name))
    } else if sub_us && mapping.source_native_type.starts_with("timestamp") {
        seeded!(
            "oracle-timestamp-ns-undeclared-truncated",
            {
                let name = mapping.column_name.clone();
                TypeMapping {
                    fidelity: crate::types::TypeFidelity::Lossy,
                    ..mapping
                }
                .with_warning(format!(
                    "column `{name}`: TIMESTAMP(7..9) is read at microseconds, so its sub-microsecond digits are dropped"
                ))
            },
            mapping.with_text(TextForm::IsoTimestampNanos)
        )
    } else {
        mapping
    }
}

/// True for a TIMESTAMP / INTERVAL DAY TO SECOND whose fraction is finer than the µs rivet keeps.
pub(super) fn sub_microsecond(native: &str, scale: i8) -> bool {
    (native.starts_with("timestamp") || native.starts_with("interval_ds")) && scale > 6
}

/// The Arrow schema for a result set; an error names every column without a mapping.
pub(super) fn oracle_schema(
    metas: &[Metadata],
    native: &[String],
    overrides: &ColumnOverrides,
) -> Result<Schema> {
    schema_from_mappings(oracle_type_mappings(metas, native, overrides)?, overrides)
}

/// The Arrow schema for resolved column mappings.
fn schema_from_mappings(mappings: Vec<TypeMapping>, overrides: &ColumnOverrides) -> Result<Schema> {
    let mut schema = SchemaBuild::default();
    for mapping in &mappings {
        let name = &mapping.column_name;
        refuse_an_override_without_builder("oracle", mapping, overrides, |dt| {
            build_column(&[], 0, name, dt, None, None, false)
        })?;
        schema.take(mapping, |why| {
            let other = || format!("no Arrow type for {:?}", mapping.rivet_type);
            format!("  • {name}: {}", why.map_or_else(other, str::to_owned))
        });
    }
    schema.finish(|n| format!("Oracle export: {n} column(s) have no safe type mapping"))
}

/// An Oracle interval cell as the ISO 8601 duration rivet writes for every engine.
fn interval_iso(row: &Row, idx: usize, kind: OraKind, column: &str) -> Result<Option<String>> {
    Ok(match kind {
        OraKind::IntervalDs => row
            .get::<Option<OracleIntervalDS>>(idx)
            .ora()?
            .map(|v| {
                interval_ds_iso(
                    column,
                    v.days(),
                    v.hours(),
                    v.minutes(),
                    v.seconds(),
                    v.nanoseconds(),
                )
            })
            .transpose()?,
        OraKind::Number
        | OraKind::BinaryFloat
        | OraKind::BinaryDouble
        | OraKind::Boolean
        | OraKind::Date
        | OraKind::Timestamp
        | OraKind::TimestampTz
        | OraKind::TimestampLtz
        | OraKind::IntervalYm
        | OraKind::Text
        | OraKind::Clob
        | OraKind::Blob
        | OraKind::Raw
        | OraKind::Rowid
        | OraKind::Json
        | OraKind::Object
        | OraKind::Vector
        | OraKind::Other => row
            .get::<Option<OracleIntervalYM>>(idx)
            .ora()?
            .map(|v| interval_ym_iso(v.years(), i32::from(v.months()))),
    })
}

/// ISO 8601 for a DAY TO SECOND interval's fields, or a coded refusal when a sub-microsecond digit would be dropped.
fn interval_ds_iso(
    column: &str,
    days: i32,
    hours: i8,
    minutes: i8,
    seconds: i8,
    nanos: i32,
) -> Result<String> {
    if nanos % 1_000 != 0 && seeded!("oracle-interval-ns-truncated", false, true) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "oracle: column `{column}` holds an INTERVAL DAY TO SECOND with a sub-microsecond \
             fraction ({nanos} ns): rivet writes microseconds and refuses rather than dropping \
             the last digits. Select `TO_CHAR({column}) AS {column}` in the query to export the \
             exact text."
        );
    }
    let us = i64::from(hours) * 3_600_000_000
        + i64::from(minutes) * 60_000_000
        + i64::from(seconds) * 1_000_000
        + i64::from(nanos) / 1_000;
    Ok(crate::source::interval_iso::pg_interval_to_iso8601(
        0, days, us,
    ))
}

/// ISO 8601 for a YEAR TO MONTH interval, straight from its fields (YEAR(9) overflows i32 months).
fn interval_ym_iso(years: i32, months: i32) -> String {
    match (years, months) {
        (0, 0) => "PT0S".to_string(),
        (0, m) => format!("P{m}M"),
        (y, 0) => format!("P{y}Y"),
        (y, m) => format!("P{y}Y{m}M"),
    }
}

/// Oracle's signed year as chrono's proleptic one: Oracle has no year 0, so -1 (1 BC) is chrono 0.
pub(super) fn chrono_year(oracle: i32) -> i32 {
    if oracle.is_negative() {
        oracle + 1
    } else {
        oracle
    }
}

/// A timestamp's fields as the driver decoded them; it can hold a year Oracle stored past its own range, which the driver's constructors refuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stamp {
    year: i16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    nanoseconds: u32,
}

impl Stamp {
    /// The fields of a fetched value.
    pub(super) fn of(t: &OracleTimestamp) -> Self {
        Self {
            year: t.year(),
            month: t.month(),
            day: t.day(),
            hour: t.hour(),
            minute: t.minute(),
            second: t.second(),
            nanoseconds: t.nanoseconds(),
        }
    }
}

impl std::fmt::Display for Stamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&timestamp_text(self))
    }
}

/// An Oracle timestamp's fields as a proleptic-Gregorian date-time, read as UTC.
fn timestamp_datetime(t: &Stamp) -> Result<chrono::NaiveDateTime> {
    let year = chrono_year(i32::from(t.year));
    let date = chrono::NaiveDate::from_ymd_opt(year, u32::from(t.month), u32::from(t.day))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                format!("oracle: invalid date {t}"),
            )
        })?;
    let time = chrono::NaiveTime::from_hms_nano_opt(
        u32::from(t.hour),
        u32::from(t.minute),
        u32::from(t.second),
        t.nanoseconds,
    )
    .ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!("oracle: invalid time {t}"),
        )
    })?;
    Ok(date.and_time(time))
}

/// True for a stored year-10000 value that is a real instant: 1 January before 16:00, where a zoned value up to 9999-12-31 23:59:59.999999 with a negative offset lands.
fn is_instant_past_the_ceiling(t: &Stamp) -> bool {
    t.year == 10000 && t.month == 1 && t.day == 1 && t.hour < 16
}

/// The coded refusal for a timestamp Oracle stored or computed a year past its 9999 ceiling, whatever type the column reports, and, for an LTZ column, before its 4712 BC floor; a real instant just past the ceiling is delivered.
fn timestamp_within_range(t: &Stamp, name: &str, ltz: bool) -> Result<()> {
    let outside = (t.year > 9999 && !is_instant_past_the_ceiling(t)) || (ltz && t.year < -4712);
    if seeded!("oracle-ltz-year-past-ceiling-delivered", false, outside) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "oracle: column {name} holds the value {t}, outside Oracle's own 4712 BC to 9999 \
             range: Oracle stored or computed it a year past that end, which a TIMESTAMP WITH \
             LOCAL TIME ZONE value written from a session whose zone is ahead of or behind UTC \
             within its offset of a range end also produces (read directly, or through a CAST, a \
             view or arithmetic over one), so the instant it stands for cannot be told apart \
             (Oracle cannot print such a stored value either, ORA-01877). Nothing was written for \
             it. Leave {name} out of the export (list the other columns in a `query:`), keep the \
             value Oracle computes within 9999 in the `query:`, or rewrite a stored local-zone \
             value from a UTC session"
        )
    }
    Ok(())
}

/// Microseconds since the Unix epoch for an Oracle timestamp's fields, read as UTC.
pub(super) fn timestamp_micros(t: &Stamp) -> Result<i64> {
    Ok(timestamp_datetime(t)?.and_utc().timestamp_micros())
}

/// Nanoseconds since the Unix epoch, or the coded refusal naming `name` outside Arrow's 1677..2262 range.
fn timestamp_nanos(t: &Stamp, name: &str) -> Result<i64> {
    crate::types::timestamp_nanos_or_refuse(timestamp_datetime(t)?, "oracle", "", name)
}

/// Appends a RAW value that fills exactly `width` bytes, or refuses it by value code naming `name`.
fn append_raw_of_width(
    b: &mut FixedSizeBinaryBuilder,
    v: &[u8],
    width: i32,
    name: &str,
) -> Result<()> {
    b.append_value(v).map_err(|_other_width| {
        crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "oracle: column {name} holds a {}-byte value; a `uuid` override needs exactly \
                 {width} bytes (RAW({width}))",
                v.len()
            ),
        )
    })
}

/// Days since the Unix epoch, or an error naming `name` when the value has a time of day.
fn date_days(t: &Stamp, name: &str) -> Result<i32> {
    let dt = timestamp_datetime(t)?;
    if dt.time() != chrono::NaiveTime::MIN {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "oracle: column {name} = {t} has a time of day, which a `date` override would drop; \
         declare it `timestamp`, or select TRUNC({name}) in a `query:`"
        )
    }
    i32::try_from(dt.and_utc().timestamp() / 86_400).or_code(&codes::INTERNAL_VALUE_CONVERTER)
}

/// Oracle's own `SYYYY-MM-DD"T"HH24:MI:SS.FF` text of a timestamp: 6 fractional digits, 9 when finer.
fn timestamp_text(t: &Stamp) -> String {
    crate::types::oracle_fields_text(
        i32::from(t.year),
        [t.month, t.day, t.hour, t.minute, t.second].map(u32::from),
        t.nanoseconds,
    )
}

/// Upper-case hex, as Oracle's `RAWTOHEX` renders bytes.
fn upper_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// True when `row`'s zero-length flag column (see `super::Projection`) is set.
fn flagged_empty(row: &Row, flag: Option<usize>) -> Result<bool> {
    match flag {
        Some(j) => Ok(row.get::<Option<OracleNumber>>(j).ora()?.is_some()),
        None => Ok(false),
    }
}

/// Whether `text` is what the client prints for Oracle's NUMBER infinity: `-` and 126 zeros, or `1` and 125 zeros.
pub(super) fn is_number_infinity_text(text: &str) -> bool {
    let (negative, digits) = text.strip_prefix('-').map_or((false, text), |d| (true, d));
    let zeros = |s: &str| s.bytes().all(|b| b == b'0');
    digits.len() == 126
        && match negative {
            true => zeros(digits),
            false => digits.strip_prefix('1').is_some_and(zeros),
        }
}

/// An Oracle NUMBER as plain text, or a coded refusal when it is the text the client cannot tell from infinity.
fn number_text(n: &OracleNumber, column: &str) -> Result<String> {
    let text = n.to_string();
    if is_number_infinity_text(&text)
        && seeded!("oracle-number-infinity-delivered-finite", false, true)
    {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "oracle: column `{column}` holds Oracle's NUMBER infinity (FLOAT arithmetic that \
             overflows 9.99E125 stores it), or exactly 1E125, which the client reads as the \
             same bytes. rivet refuses rather than writing a finite number for an infinite \
             value. Select `TO_CHAR({column}) AS {column}` in the query to export the \
             server's own text for every value (infinity prints as `~`)."
        );
    }
    Ok(text)
}

/// A NUMBER cell as plain text, refused by code when it is infinity.
fn number_cell(row: &Row, idx: usize, column: &str) -> Result<Option<String>> {
    let cell = row.get::<Option<OracleNumber>>(idx).ora()?;
    cell.map(|n| number_text(&n, column)).transpose()
}

/// The `float8` of an Oracle NUMBER's text, or a coded refusal when the float would round it.
fn number_f64(column: &str, text: &str) -> Result<f64> {
    crate::types::decimal::exact_f64_of_text(column, text)?.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!("column `{column}` holds {text}, which is not a number a float8 reads"),
        )
    })
}

/// The integer an Oracle NUMBER's text holds, or a coded refusal naming the column when it holds a fraction or overflows `T`.
fn integer<T: std::str::FromStr>(column: &str, text: &str) -> Result<T> {
    text.parse::<T>().map_err(|_not_a_number| {
        crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "column `{column}` holds {text}, which is not an integer of the declared width — rivet \
                 refuses rather than writing a wrong number. Declare `decimal(p,s)` or a wider integer, or remove the override."
            ),
        )
    })
}

/// The timestamp as fetched, or the coded refusal when it lies outside Oracle's own range.
fn checked_timestamp(t: Option<Stamp>, name: &str, ltz: bool) -> Result<Option<Stamp>> {
    if let Some(t) = &t {
        timestamp_within_range(t, name, ltz)?;
    }
    Ok(t)
}

/// True when column `i` of the projection is a `TIMESTAMP WITH LOCAL TIME ZONE`.
fn is_ltz(native: &[String], i: usize) -> bool {
    native
        .get(i)
        .is_some_and(|n| n.starts_with("timestamp_ltz"))
}

/// The timestamp cell at `idx`; every column type that reads a timestamp goes through here.
fn timestamp_cell(r: &Row, idx: usize, name: &str, ltz: bool) -> Result<Option<Stamp>> {
    checked_timestamp(
        r.get::<Option<OracleTimestamp>>(idx)
            .ora()?
            .as_ref()
            .map(Stamp::of),
        name,
        ltz,
    )
}

/// One microsecond timestamp column.
fn timestamp_micros_column(
    rows: &[Row],
    idx: usize,
    name: &str,
    tz: Option<Arc<str>>,
    ltz: bool,
) -> Result<ArrayRef> {
    let mut b = TimestampMicrosecondBuilder::with_capacity(rows.len());
    for r in rows {
        match timestamp_cell(r, idx, name, ltz)? {
            Some(t) => b.append_value(timestamp_micros(&t)?),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish().with_timezone_opt(tz)))
}

/// The `iso_timestamp_nanos` text of an Oracle timestamp: nine fraction digits whatever the year, `Z` for a zoned value read as UTC.
fn timestamp_iso_nanos(t: &Stamp, zoned: bool) -> Result<String> {
    Ok(crate::types::iso_timestamp_nanos(
        timestamp_datetime(t)?,
        zoned,
    ))
}

/// One undeclared `TIMESTAMP(7..9)` column as `iso_timestamp_nanos` text.
fn timestamp_iso_column(
    rows: &[Row],
    idx: usize,
    name: &str,
    (zoned, ltz): (bool, bool),
) -> Result<ArrayRef> {
    let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 32);
    for r in rows {
        match timestamp_cell(r, idx, name, ltz)? {
            Some(t) => b.append_value(timestamp_iso_nanos(&t, zoned)?),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// True when the field is delivered as `iso_timestamp_nanos` text.
fn is_iso_nanos_field(field: &arrow::datatypes::Field) -> bool {
    field
        .metadata()
        .get(crate::types::META_TEXT_FORM)
        .map(String::as_str)
        == Some(TextForm::IsoTimestampNanos.label())
}

/// One Date32 column.
fn date_column(rows: &[Row], idx: usize, name: &str, ltz: bool) -> Result<ArrayRef> {
    let mut b = Date32Builder::with_capacity(rows.len());
    for r in rows {
        match timestamp_cell(r, idx, name, ltz)? {
            Some(t) => b.append_value(date_days(&t, name)?),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// What Arrow's builder made, or its refusal as a bug of rivet.
fn built<T>(made: std::result::Result<T, arrow::error::ArrowError>) -> Result<T> {
    made.or_code(&codes::INTERNAL_TYPE_BUILDER)
}

/// A cell a Float64 column stores: a binary float widened, a NUMBER that a double holds exactly, or a double.
fn float64_cell(row: &Row, idx: usize, name: &str, kind: OraKind) -> Result<Option<f64>> {
    Ok(match kind {
        OraKind::BinaryFloat => row.get::<Option<f32>>(idx).ora()?.map(f64::from),
        OraKind::Number => match number_cell(row, idx, name)? {
            Some(text) => Some(number_f64(name, &text)?),
            None => None,
        },
        OraKind::BinaryDouble
        | OraKind::Boolean
        | OraKind::Date
        | OraKind::Timestamp
        | OraKind::TimestampTz
        | OraKind::TimestampLtz
        | OraKind::IntervalDs
        | OraKind::IntervalYm
        | OraKind::Text
        | OraKind::Clob
        | OraKind::Blob
        | OraKind::Raw
        | OraKind::Rowid
        | OraKind::Json
        | OraKind::Object
        | OraKind::Vector
        | OraKind::Other => row.get::<Option<f64>>(idx).ora()?,
    })
}

/// One Arrow column from the fetched rows, typed by `dt`.
fn build_column(
    rows: &[Row],
    idx: usize,
    name: &str,
    dt: &DataType,
    max_value_bytes: Option<usize>,
    empty_flag: Option<usize>,
    ltz: bool,
) -> Result<ArrayRef> {
    let number = |r: &Row| number_cell(r, idx, name);
    let kind = rows
        .first()
        .and_then(|r| r.columns().get(idx))
        .map_or(OraKind::Other, OraKind::of);
    #[expect(clippy::wildcard_enum_match_arm)]
    Ok(match dt {
        DataType::Int16 => {
            let mut b = Int16Builder::with_capacity(rows.len());
            for r in rows {
                b.append_option(number(r)?.map(|s| integer::<i16>(name, &s)).transpose()?);
            }
            Arc::new(b.finish())
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(rows.len());
            for r in rows {
                b.append_option(number(r)?.map(|s| integer::<i32>(name, &s)).transpose()?);
            }
            Arc::new(b.finish())
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(rows.len());
            for r in rows {
                b.append_option(number(r)?.map(|s| integer::<i64>(name, &s)).transpose()?);
            }
            Arc::new(b.finish())
        }
        DataType::Decimal128(p, s) => {
            let b = Decimal128Builder::with_capacity(rows.len());
            let mut b = built(b.with_precision_and_scale(*p, *s))?;
            for r in rows {
                match number(r)? {
                    Some(text) => {
                        b.append_value(decimal_str_to_scaled_i128(&text, *s).ok_or_else(|| {
                            crate::error::coded(
                                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                                format!("oracle: {name} = {text} does not fit decimal({p},{s})"),
                            )
                        })?)
                    }
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(rows.len());
            for r in rows {
                b.append_option(r.get::<Option<f32>>(idx).ora()?);
            }
            Arc::new(b.finish())
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(rows.len());
            for r in rows {
                b.append_option(float64_cell(r, idx, name, kind)?);
            }
            Arc::new(b.finish())
        }
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(rows.len());
            for r in rows {
                b.append_option(r.get::<Option<bool>>(idx).ora()?);
            }
            Arc::new(b.finish())
        }
        DataType::Timestamp(ArrowTimeUnit::Microsecond, tz) => {
            timestamp_micros_column(rows, idx, name, tz.clone(), ltz)?
        }
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, tz) => {
            let mut b = TimestampNanosecondBuilder::with_capacity(rows.len());
            for r in rows {
                match timestamp_cell(r, idx, name, ltz)? {
                    Some(t) => match seeded!(
                        "mssql-ns-override-out-of-range-null",
                        timestamp_nanos(&t, name).ok(),
                        Some(timestamp_nanos(&t, name)?)
                    ) {
                        Some(n) => b.append_value(n),
                        None => b.append_null(),
                    },
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish().with_timezone_opt(tz.clone()))
        }
        DataType::Date32 => date_column(rows, idx, name, ltz)?,
        DataType::FixedSizeBinary(width) => {
            let mut b = FixedSizeBinaryBuilder::with_capacity(rows.len(), *width);
            for r in rows {
                match r.get::<Option<Vec<u8>>>(idx).ora()? {
                    Some(v) => append_raw_of_width(&mut b, &v, *width, name)?,
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::with_capacity(rows.len(), 0);
            for r in rows {
                match r.get::<Option<Vec<u8>>>(idx).ora()? {
                    Some(v) => {
                        crate::source::value_within_ceiling(name, v.len(), max_value_bytes)?;
                        b.append_value(v);
                    }
                    None if flagged_empty(r, empty_flag)? => b.append_value(b""),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DataType::Utf8 => {
            let mut b = StringBuilder::with_capacity(rows.len(), 0);
            for r in rows {
                #[expect(clippy::wildcard_enum_match_arm)]
                let v = match kind {
                    OraKind::Number => number(r)?,
                    OraKind::IntervalDs | OraKind::IntervalYm => interval_iso(r, idx, kind, name)?,
                    OraKind::Date | OraKind::Timestamp => {
                        timestamp_cell(r, idx, name, ltz)?.map(|t| timestamp_text(&t))
                    }
                    OraKind::BinaryFloat => r.get::<Option<f32>>(idx).ora()?.map(|v| v.to_string()),
                    OraKind::BinaryDouble => {
                        r.get::<Option<f64>>(idx).ora()?.map(|v| v.to_string())
                    }
                    OraKind::Boolean => r.get::<Option<bool>>(idx).ora()?.map(|v| v.to_string()),
                    OraKind::Raw | OraKind::Blob => {
                        r.get::<Option<Vec<u8>>>(idx).ora()?.map(|v| upper_hex(&v))
                    }
                    _ => r.get::<Option<String>>(idx).ora()?,
                };
                match v {
                    Some(v) => {
                        crate::source::value_within_ceiling(name, v.len(), max_value_bytes)?;
                        b.append_value(v);
                    }
                    None if flagged_empty(r, empty_flag)? => b.append_value(""),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        other => crate::rivet_bail!(
            crate::error::codes::INTERNAL_TYPE_BUILDER,
            "oracle: column {name}: no row decoder for Arrow {other:?}"
        ),
    })
}

/// The columns of a read whose cells hold data of any length: text, and binary.
pub(super) struct LongCells {
    text: Vec<usize>,
    binary: Vec<usize>,
}

impl LongCells {
    /// Those among `metas`, the columns the server described.
    pub(super) fn of(metas: &[Metadata]) -> Self {
        let at = |kinds: [OraKind; 2]| {
            (0..)
                .zip(metas)
                .filter(|(_, meta)| kinds.contains(&OraKind::of(meta)))
                .map(|(i, _)| i)
                .collect()
        };
        Self {
            text: at([OraKind::Text, OraKind::Clob]),
            binary: at([OraKind::Raw, OraKind::Blob]),
        }
    }

    /// The bytes `row` holds: its cells and the text or binary data of each.
    pub(super) fn row_bytes(&self, row: &Row) -> usize {
        let text = |i: &usize| {
            row.get::<Option<&str>>(*i)
                .ok()
                .flatten()
                .map_or(0, str::len)
        };
        let binary = |i: &usize| {
            row.get::<Option<&[u8]>>(*i)
                .ok()
                .flatten()
                .map_or(0, <[u8]>::len)
        };
        row.columns().len() * size_of::<Option<OracleNumber>>()
            + self.text.iter().map(text).sum::<usize>()
            + self.binary.iter().map(binary).sum::<usize>()
    }
}

/// A record batch for `rows` against the already-built `schema`.
pub(super) fn rows_to_batch(
    rows: &[Row],
    schema: &Arc<Schema>,
    max_value_bytes: Option<usize>,
    empty_flags: &[Option<usize>],
    row_index: &[usize],
    native: &[String],
) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let flag = empty_flags.get(i).copied().flatten();
            let at = row_index.get(i).copied().unwrap_or(i);
            let ltz = is_ltz(native, i);
            if is_iso_nanos_field(f) {
                let zoned = native
                    .get(i)
                    .is_some_and(|n| crate::types::is_zoned_timestamp_label(n));
                return timestamp_iso_column(rows, at, f.name(), (zoned, ltz));
            }
            build_column(
                rows,
                at,
                f.name(),
                f.data_type(),
                max_value_bytes,
                flag,
                ltz,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).or_code(&codes::INTERNAL_TYPE_BUILDER)
}

#[cfg(test)]
mod common_kind_tests;
#[cfg(test)]
mod type_table;

#[cfg(test)]
mod tests {
    use super::*;

    impl Stamp {
        /// A value with every field given.
        pub(super) fn new(
            year: i16,
            month: u8,
            day: u8,
            hour: u8,
            minute: u8,
            second: u8,
            nanos: u32,
        ) -> Self {
            Self {
                year,
                month,
                day,
                hour,
                minute,
                second,
                nanoseconds: nanos,
            }
        }

        /// Midnight of a day.
        pub(super) fn date(year: i16, month: u8, day: u8) -> Self {
            Self::new(year, month, day, 0, 0, 0, 0)
        }
    }
    use crate::types::TimeUnit;

    /// What the Oracle mapper lands a catalog type as is what a load key or order is admitted by.
    #[test]
    fn an_oracle_number_landing_as_text_is_not_admitted_as_an_order_column() {
        use crate::source::key_landing::KeyLanding;
        use crate::types::SourceColumn;
        let landing = |kind, native: &str, p, s| {
            let rivet = autodetect(kind, native, p, s, native);
            let mapping =
                TypeMapping::from_source(&SourceColumn::simple("K", native, false), rivet);
            KeyLanding::of(&deliver_number_text(mapping, kind, p, s), false)
        };
        for (kind, native, p, s) in [
            (OraKind::Number, "number", 0, 0),
            (OraKind::Number, "number", 0, -127),
            (OraKind::Number, "number", 38, 39),
            (OraKind::Number, "number", 126, -127),
        ] {
            assert_eq!(
                landing(kind, native, p, s),
                KeyLanding::NumberAsText,
                "{native} {p} {s}"
            );
        }
        for (kind, native, p, s) in [
            (OraKind::Number, "number", 10, 0),
            (OraKind::Number, "number", 9, 0),
            (OraKind::Number, "number", 12, 2),
            (OraKind::Number, "number", 38, 0),
            (OraKind::BinaryFloat, "binary_float", 0, 0),
            (OraKind::BinaryDouble, "binary_double", 0, 0),
            (OraKind::Text, "varchar", 0, 0),
            (OraKind::Text, "nchar", 0, 0),
            (OraKind::Date, "date", 0, 0),
            (OraKind::Timestamp, "timestamp", 6, 6),
        ] {
            assert_eq!(
                landing(kind, native, p, s),
                KeyLanding::Exact,
                "{native} {p} {s}"
            );
        }
    }

    /// The seam over what an Oracle catalog type is delivered as.
    #[test]
    fn an_oracle_catalog_type_keys_a_seek_by_what_it_is_delivered_as() {
        use crate::config::SourceType;
        use crate::source::keyset_key::{KeyShape, Wider, keyset_key_refusal};
        use crate::types::SourceColumn;
        let refusal = |kind, native: &str, p, s, wider| {
            let rivet = autodetect(kind, native, p, s, native);
            let mapping =
                TypeMapping::from_source(&SourceColumn::simple("K", native, false), rivet);
            let mapping = deliver_number_text(mapping, kind, p, s);
            keyset_key_refusal(SourceType::Oracle, &mapping, wider, KeyShape::Single)
        };
        for (kind, native, p, s) in [
            (OraKind::Number, "number", 10, 0),
            (OraKind::Number, "number", 38, 0),
            (OraKind::Number, "number", 0, 0),
            (OraKind::Number, "number", 0, -127),
            (OraKind::Text, "varchar", 0, 0),
            (OraKind::Text, "nchar", 0, 0),
            (OraKind::Date, "date", 0, 0),
            (OraKind::Timestamp, "timestamp", 6, 0),
            (OraKind::Timestamp, "timestamp", 6, 6),
        ] {
            assert_eq!(refusal(kind, native, p, s, None), None, "{native} {p} {s}");
        }
        for (kind, native, p, s, wider) in [
            (OraKind::Number, "number", 12, 2, None),
            (OraKind::Number, "number", 10, 3, None),
            (OraKind::Number, "number", 7, -2, Some(Wider::InexactNumber)),
            (
                OraKind::Number,
                "number",
                38,
                -5,
                Some(Wider::InexactNumber),
            ),
            (
                OraKind::Number,
                "number",
                38,
                39,
                Some(Wider::InexactNumber),
            ),
            (OraKind::Number, "number", 0, 2, Some(Wider::InexactNumber)),
            (
                OraKind::Number,
                "number",
                126,
                -127,
                Some(Wider::InexactNumber),
            ),
            (OraKind::BinaryFloat, "binary_float", 0, 0, None),
            (OraKind::BinaryDouble, "binary_double", 0, 0, None),
            (
                OraKind::Timestamp,
                "timestamp",
                9,
                9,
                Some(Wider::FinerTimestamp),
            ),
            (OraKind::TimestampTz, "timestamp_tz", 6, 6, None),
            (OraKind::TimestampLtz, "timestamp_ltz", 6, 6, None),
            (OraKind::Raw, "raw", 0, 0, None),
            (OraKind::Boolean, "boolean", 0, 0, None),
            (OraKind::IntervalDs, "interval_ds", 0, 0, None),
        ] {
            assert!(
                refusal(kind, native, p, s, wider).is_some(),
                "{native} {p} {s} cannot key a seek"
            );
        }
    }

    /// Every NUMBER and FLOAT catalog shape keys a seek exactly when the catalog filter the seam replaced admitted it.
    #[test]
    fn an_oracle_number_keys_a_seek_exactly_when_the_catalog_filter_it_replaced_admitted_it() {
        use crate::config::SourceType;
        use crate::source::keyset_key::{KeyShape, Wider, keyset_key_refusal};
        use crate::source::oracle::is_inexact_number_type;
        use crate::types::SourceColumn;
        let before = |data_type: &str, precision: Option<u32>, scale: Option<i32>| match data_type {
            "NUMBER" => scale == Some(0) || (precision.is_none() && scale.is_none()),
            _ => false,
        };
        let mut shapes: Vec<(&str, Option<u32>, Option<i32>)> = vec![("FLOAT", Some(126), None)];
        for p in [
            None,
            Some(1),
            Some(5),
            Some(9),
            Some(10),
            Some(18),
            Some(19),
            Some(38),
        ] {
            for s in [
                None,
                Some(0),
                Some(2),
                Some(-2),
                Some(-5),
                Some(38),
                Some(39),
                Some(127),
            ] {
                if p.is_some() && s.is_none() {
                    continue;
                }
                shapes.push(("NUMBER", p, s));
            }
        }
        for (data_type, p, s) in shapes {
            let (prec, scale) = match (data_type, p, s) {
                ("FLOAT", ..) => (126u8, -127i8),
                (_, None, None) => (0, -127),
                (_, p, s) => (
                    u8::try_from(p.unwrap_or(0)).unwrap(),
                    i8::try_from(s.unwrap_or(0)).unwrap(),
                ),
            };
            let rivet = autodetect(OraKind::Number, "number", prec, scale, "number");
            let mapping =
                TypeMapping::from_source(&SourceColumn::simple("K", "number", false), rivet);
            let mapping = deliver_number_text(mapping, OraKind::Number, prec, scale);
            let wider = is_inexact_number_type(data_type, p, s).then_some(Wider::InexactNumber);
            assert_eq!(
                keyset_key_refusal(SourceType::Oracle, &mapping, wider, KeyShape::Single).is_none(),
                before(data_type, p, s),
                "{data_type} {p:?} {s:?}"
            );
        }
    }

    fn mapping(native: &str) -> TypeMapping {
        use crate::types::SourceColumn;
        TypeMapping::from_source(
            &SourceColumn::simple("TS9", native, true),
            RivetType::String,
        )
    }

    #[test]
    fn a_sub_microsecond_timestamp_is_text_and_a_bare_number_warns_by_name() {
        use crate::types::{Delivery, TypeFidelity};
        let plain = with_oracle_warning(mapping("timestamp(9)"), false, false);
        assert_ne!(plain.fidelity, TypeFidelity::Lossy);
        assert!(plain.warnings.is_empty());
        assert_eq!(plain.refusal, None);
        assert_eq!(plain.delivery, Delivery::Native);
        let text = with_oracle_warning(mapping("timestamp(9)"), false, true);
        assert_eq!(text.delivery, Delivery::Text(TextForm::IsoTimestampNanos));
        assert_eq!(text.refusal, None);
        assert!(text.warnings.is_empty());
        let bare = with_oracle_warning(mapping("timestamp(9)"), true, false);
        assert_eq!(bare.warnings, vec![bare_number_warning("TS9")]);
        assert_eq!(bare.refusal, None);
    }

    #[test]
    fn an_undeclared_sub_microsecond_timestamp_is_delivered_as_nanosecond_text_not_refused() {
        use crate::types::{Delivery, TypeFidelity};
        for native in [
            "timestamp(7)",
            "timestamp(9)",
            "timestamp_tz(7)",
            "timestamp_tz(9)",
            "timestamp_ltz(7)",
            "timestamp_ltz(9)",
        ] {
            let m = with_oracle_warning(mapping(native), false, true);
            assert_eq!(m.refusal, None, "{native}");
            assert_eq!(
                m.delivery,
                Delivery::Text(TextForm::IsoTimestampNanos),
                "{native}"
            );
            assert_eq!(m.arrow_type, Some(DataType::Utf8), "{native}");
            assert_eq!(m.fidelity, TypeFidelity::LogicalString, "{native}");
            assert!(m.warnings.is_empty(), "{native}");
        }
    }

    #[test]
    fn a_sub_microsecond_interval_is_decided_per_value_not_per_column() {
        use crate::types::TypeFidelity;
        let iv = with_oracle_warning(mapping("interval_ds(9)"), false, true);
        assert_ne!(iv.fidelity, TypeFidelity::Lossy);
        assert!(iv.warnings.is_empty());
        assert_eq!(iv.refusal, None);
    }

    #[test]
    fn number_precision_and_scale_pick_the_narrowest_lossless_type() {
        let number_type = |p, s| autodetect(OraKind::Number, "number", p, s, "number");
        assert_eq!(number_type(9, 0), RivetType::Int32);
        assert_eq!(number_type(10, 0), RivetType::Int64);
        assert_eq!(number_type(18, 0), RivetType::Int64);
        assert_eq!(
            number_type(19, 0),
            RivetType::Decimal {
                precision: 19,
                scale: 0
            }
        );
        assert_eq!(
            number_type(5, 2),
            RivetType::Decimal {
                precision: 5,
                scale: 2
            }
        );
        let dec = |precision, scale| RivetType::Decimal { precision, scale };
        assert_eq!(number_type(3, 5), dec(5, 5), "s > p widens to (s,s)");
        assert_eq!(number_type(10, 60), RivetType::String, "s > 38: exact text");
        assert_eq!(
            number_type(10, 38),
            dec(38, 38),
            "s = 38 still fits Decimal128"
        );
        assert_eq!(
            number_type(5, -2),
            dec(7, 0),
            "negative scale widens to integers"
        );
        assert_eq!(
            number_type(38, -1),
            RivetType::String,
            "past 38 digits: exact text"
        );
        assert_eq!(number_type(0, -127), RivetType::String, "bare NUMBER");
        assert_eq!(number_type(126, -127), RivetType::String, "FLOAT(126)");
    }

    #[test]
    fn timestamp_fields_become_utc_micros_across_the_whole_oracle_range() {
        let t = Stamp::new(2024, 2, 29, 13, 14, 15, 123_456_789);
        assert_eq!(timestamp_micros(&t).unwrap(), 1_709_212_455_123_456);
        let bc = Stamp::date(-4712, 1, 1);
        assert!(timestamp_micros(&bc).unwrap() < 0);
        let one_bc = Stamp::date(-1, 6, 15);
        assert_eq!(timestamp_micros(&one_bc).unwrap(), -62_152_876_800_000_000);
        let max = Stamp::new(9999, 12, 31, 23, 59, 59, 999_999_999);
        assert_eq!(timestamp_micros(&max).unwrap(), 253_402_300_799_999_999);
    }

    #[test]
    fn a_year_to_month_interval_renders_past_the_i32_month_range() {
        assert_eq!(interval_ym_iso(999_999_999, 11), "P999999999Y11M");
        assert_eq!(interval_ym_iso(-999_999_999, -11), "P-999999999Y-11M");
        assert_eq!(interval_ym_iso(0, -3), "P-3M");
        assert_eq!(interval_ym_iso(2, 0), "P2Y");
        assert_eq!(interval_ym_iso(0, 0), "PT0S");
    }

    #[test]
    fn a_number_held_as_text_is_labelled_plain_decimal_and_every_other_column_is_not() {
        use crate::types::{Delivery, SourceColumn};
        let delivered = |kind, native: &str, p, sc| {
            let rivet = autodetect(kind, native, p, sc, "lbl");
            let m = TypeMapping::from_source(&SourceColumn::simple("C", native, true), rivet);
            deliver_number_text(m, kind, p, sc)
        };
        let label = |m: &TypeMapping| {
            crate::types::build_arrow_field(m)
                .unwrap()
                .metadata()
                .get("rivet.text_form")
                .cloned()
        };
        for (p, sc, what) in [
            (0, 0, "bare NUMBER"),
            (126, -127, "FLOAT"),
            (38, 40, "scale past 38"),
            (38, -5, "negative scale past 38 digits"),
        ] {
            let m = delivered(OraKind::Number, "number", p, sc);
            assert_eq!(m.delivery, Delivery::Text(TextForm::DecimalPlain), "{what}");
            assert_eq!(
                m.arrow_type,
                Some(arrow::datatypes::DataType::Utf8),
                "{what}"
            );
            assert_eq!(label(&m).as_deref(), Some("decimal_plain"), "{what}");
        }
        for (kind, native, p, sc, want) in [
            (OraKind::Number, "number(9)", 9, 0, RivetType::Int32),
            (OraKind::Number, "number(18)", 18, 0, RivetType::Int64),
            (
                OraKind::Number,
                "number(10,2)",
                10,
                2,
                RivetType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            (
                OraKind::Number,
                "number(5,-3)",
                5,
                -3,
                RivetType::Decimal {
                    precision: 8,
                    scale: 0,
                },
            ),
            (OraKind::Text, "varchar", 0, 0, RivetType::String),
            (OraKind::Clob, "clob", 0, 0, RivetType::String),
        ] {
            let m = delivered(kind, native, p, sc);
            assert_eq!(m.rivet_type, want, "{native}");
            assert_eq!(m.delivery, Delivery::Native, "{native}");
            assert_eq!(label(&m), None, "{native}");
        }
    }

    #[test]
    fn the_bare_number_warning_names_its_own_column() {
        let w = bare_number_warning("AMT");
        assert!(
            w.contains("`columns: {AMT: \"decimal(38,0)\"}` for whole numbers"),
            "{w}"
        );
    }

    #[test]
    fn every_timestamp_cell_passes_the_range_check_and_only_an_ltz_column_is_checked_at_the_floor()
    {
        let shifted = Stamp::new(10000, 12, 31, 0, 0, 0, 0);
        let err = checked_timestamp(Some(shifted), "L", true).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert!(err.to_string().contains("column L"), "{err}");
        let err = checked_timestamp(Some(shifted), "TZ", false).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        let day = Stamp::new(9999, 12, 31, 23, 59, 59, 0);
        assert_eq!(checked_timestamp(Some(day), "L", true).unwrap(), Some(day));
        assert_eq!(checked_timestamp(None, "L", true).unwrap(), None);
        let native: Vec<String> = [
            "timestamp_ltz(6)",
            "timestamp_tz(6)",
            "timestamp(6)",
            "number",
        ]
        .map(String::from)
        .to_vec();
        assert!(is_ltz(&native, 0));
        assert!([1, 2, 3, 9].iter().all(|i| !is_ltz(&native, *i)));
    }

    #[test]
    fn timestamp_text_is_oracles_signed_iso_rendering() {
        let t = Stamp::new(2024, 2, 29, 13, 14, 15, 123_456_000);
        assert_eq!(timestamp_text(&t), "2024-02-29T13:14:15.123456");
        let ns = Stamp::new(2024, 2, 29, 13, 14, 15, 1);
        assert_eq!(timestamp_text(&ns), "2024-02-29T13:14:15.000000001");
        let bc = Stamp::date(-1, 6, 15);
        assert_eq!(timestamp_text(&bc), "-0001-06-15T00:00:00.000000");
        let one = Stamp::date(1, 1, 1);
        assert_eq!(timestamp_text(&one), "0001-01-01T00:00:00.000000");
    }

    #[test]
    fn an_ltz_value_outside_the_4712_bc_to_9999_range_is_refused_by_code_and_a_zoned_one_is_delivered()
     {
        let ceiling = Stamp::new(9999, 12, 31, 23, 59, 59, 999_999_999);
        timestamp_within_range(&ceiling, "L", true).unwrap();
        let shifted = Stamp::new(10000, 12, 31, 23, 59, 59, 0);
        let err = timestamp_within_range(&shifted, "L", true).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        let text = err.to_string();
        assert!(
            text.contains("column L holds the value ")
                && text.contains("Oracle stored or computed it a year past that end")
                && text.contains("or arithmetic over one")
                && text.contains("ORA-01877")
                && text.contains("keep the value Oracle computes within 9999 in the `query:`")
                && !text.contains("it is a TIMESTAMP WITH LOCAL TIME ZONE value"),
            "{text}"
        );
        for kind_is_ltz in [false, true] {
            let err = timestamp_within_range(&shifted, "TZ", kind_is_ltz).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        }
        let real = Stamp::new(10000, 1, 1, 3, 0, 0, 0);
        timestamp_within_range(&real, "L", true).unwrap();
        timestamp_within_range(&real, "TZ", false).unwrap();
        assert_eq!(timestamp_micros(&real).unwrap(), 253_402_311_600_000_000);
        let last = Stamp::new(10000, 1, 1, 15, 59, 59, 999_999_000);
        timestamp_within_range(&last, "L", true).unwrap();
        for stored in [
            Stamp::new(10000, 1, 1, 16, 0, 0, 0),
            Stamp::new(10000, 1, 2, 3, 0, 0, 0),
            Stamp::new(10000, 12, 31, 10, 0, 0, 0),
            Stamp::new(10001, 1, 1, 3, 0, 0, 0),
        ] {
            for kind_is_ltz in [false, true] {
                let err = timestamp_within_range(&stored, "L", kind_is_ltz).unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
            }
        }
        let first = Stamp::new(-4712, 1, 1, 0, 0, 0, 0);
        timestamp_within_range(&first, "L", true).unwrap();
        let before = Stamp::new(-4713, 8, 3, 0, 0, 0, 0);
        let err = timestamp_within_range(&before, "L", true).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        timestamp_within_range(&before, "TZ", false).unwrap();
        assert_eq!(timestamp_micros(&shifted).unwrap(), 253_433_923_199_000_000);
    }

    #[test]
    fn a_date_is_whole_days_and_a_time_of_day_is_refused_by_name() {
        assert_eq!(date_days(&Stamp::date(1970, 1, 2), "D").unwrap(), 1);
        assert_eq!(date_days(&Stamp::date(1969, 12, 31), "D").unwrap(), -1);
        let noon = Stamp::new(1970, 1, 2, 12, 0, 0, 0);
        crate::error::assert_coded(
            &date_days(&noon, "DT").unwrap_err(),
            "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
            5,
        );
        let err = date_days(&noon, "DT").unwrap_err().to_string();
        assert!(
            err.contains("column DT = ") && err.contains("time of day"),
            "{err}"
        );
        let ns = Stamp::new(1970, 1, 2, 0, 0, 0, 1);
        assert!(
            date_days(&ns, "DT").is_err(),
            "a nanosecond is a time of day"
        );
    }

    /// A RAW that is not exactly the uuid width is refused by value code naming the column and the length.
    #[test]
    fn a_raw_of_the_wrong_width_is_a_value_refusal_and_the_right_width_passes() {
        let mut b = FixedSizeBinaryBuilder::new(16);
        append_raw_of_width(&mut b, &[7; 16], 16, "U").unwrap();
        for len in [0usize, 15, 17] {
            let err = append_raw_of_width(&mut b, &vec![7; len], 16, "U").unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
            let msg = err.to_string();
            assert!(
                msg.contains("column U") && msg.contains(&format!("{len}-byte")),
                "{msg}"
            );
        }
    }

    #[test]
    fn nanosecond_timestamps_keep_every_digit_and_refuse_past_arrows_range() {
        let t = Stamp::new(1970, 1, 1, 0, 0, 1, 123_456_789);
        assert_eq!(timestamp_nanos(&t, "T").unwrap(), 1_123_456_789);
        let far = Stamp::date(9999, 12, 31);
        let err = timestamp_nanos(&far, "T").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert_eq!(
            format!("{err:#}"),
            "oracle: column `T` holds 9999-12-31 00:00:00, outside the nanosecond timestamp range (1677-09-21..2262-04-11) its nanosecond type (a sub-microsecond column, or a `timestamp_ns` / `timestamp_tz_ns` override) delivers, and writing it as NULL would lose the value. Declare `T: text` under `columns:` and rivet delivers the server's own text for every row. Declare the column `timestamp` (microseconds, full range) or `timestamp_tz` in `columns:` instead, or CAST it in the export's `query:`."
        );
    }

    #[test]
    fn every_kind_autodetects_to_its_rivet_type() {
        let ts = |tz: Option<&str>| RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz.map(Into::into),
        };
        let a = |k, native| autodetect(k, native, 10, 2, "lbl");
        assert_eq!(a(OraKind::Timestamp, "timestamp_tz(6)"), ts(Some("UTC")));
        assert_eq!(a(OraKind::Timestamp, "timestamp_ltz(6)"), ts(Some("UTC")));
        assert_eq!(a(OraKind::Timestamp, "timestamp(6)"), ts(None));
        assert_eq!(a(OraKind::Date, "date"), ts(None));
        assert_eq!(a(OraKind::Text, "interval_ds"), RivetType::Interval);
        assert_eq!(a(OraKind::Clob, "json"), RivetType::Json);
        for n in ["vector", "object", "xmltype"] {
            assert_eq!(a(OraKind::Clob, n), RivetType::String, "{n}");
        }
        assert_eq!(
            a(OraKind::Number, "number(10,2)"),
            RivetType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        assert_eq!(a(OraKind::BinaryFloat, "binary_float"), RivetType::Float32);
        assert_eq!(
            a(OraKind::BinaryDouble, "binary_double"),
            RivetType::Float64
        );
        assert_eq!(a(OraKind::Boolean, "boolean"), RivetType::Bool);
        assert_eq!(a(OraKind::Text, "varchar"), RivetType::String);
        assert_eq!(a(OraKind::Clob, "clob"), RivetType::String);
        assert_eq!(a(OraKind::Raw, "raw"), RivetType::Binary);
        assert_eq!(a(OraKind::Blob, "blob"), RivetType::Binary);
        let other = a(OraKind::Other, "bfile");
        let RivetType::Unsupported {
            native_type,
            reason,
        } = other
        else {
            panic!("{other:?}");
        };
        assert_eq!(native_type, "lbl");
        assert!(reason.contains("Oracle column type lbl has no Rivet mapping"));
    }

    #[test]
    fn only_an_undeclared_number_is_bare() {
        assert!(is_bare_number(OraKind::Number, 0, 0));
        assert!(is_bare_number(OraKind::Number, 126, -127));
        assert!(!is_bare_number(OraKind::Number, 10, 0));
        assert!(!is_bare_number(OraKind::Number, 1, -1));
        assert!(!is_bare_number(OraKind::BinaryDouble, 0, 0));
        assert!(!is_bare_number(OraKind::Text, 0, -127));
    }

    #[test]
    fn a_day_to_second_interval_renders_every_field() {
        let iso = |d, h, m, s, n| interval_ds_iso("c", d, h, m, s, n).unwrap();
        assert_eq!(iso(1, 2, 3, 4, 5_000), "P1DT2H3M4.000005S");
        assert_eq!(iso(0, 0, 0, 1, 0), "PT1S");
        assert_eq!(iso(0, 0, 1, 0, 0), "PT1M");
        assert_eq!(iso(0, 1, 0, 0, 0), "PT1H");
    }

    #[test]
    fn a_sub_microsecond_interval_is_refused_with_its_column_and_remedy() {
        for nanos in [1, 999, 1_001, 999_999_999] {
            let e = interval_ds_iso("dur", 1, 2, 3, 4, nanos)
                .unwrap_err()
                .to_string();
            assert!(e.contains("column `dur`"), "{e}");
            assert!(e.contains("`TO_CHAR(dur) AS dur`"), "{e}");
        }
        for nanos in [0, 1_000, 999_000, 123_456_000] {
            assert!(interval_ds_iso("dur", 0, 0, 0, 0, nanos).is_ok(), "{nanos}");
        }
        assert_eq!(
            interval_ds_iso("dur", 999_999_999, 23, 59, 59, 999_999_000).unwrap(),
            "P999999999DT23H59M59.999999S"
        );
    }

    #[test]
    fn number_infinity_text_is_exactly_the_two_126_digit_shapes() {
        let zeros = |n: usize| "0".repeat(n);
        assert!(is_number_infinity_text(&format!("-{}", zeros(126))));
        assert!(is_number_infinity_text(&format!("1{}", zeros(125))));
        assert!(!is_number_infinity_text(&format!("-{}", zeros(125))));
        assert!(!is_number_infinity_text(&format!("-{}", zeros(127))));
        assert!(!is_number_infinity_text(&format!("1{}", zeros(124))));
        assert!(!is_number_infinity_text(&format!("1{}", zeros(126))));
        assert!(!is_number_infinity_text(&format!("2{}", zeros(125))));
        assert!(!is_number_infinity_text(&format!("-1{}", zeros(125))));
        assert!(!is_number_infinity_text(&format!("1{}1", zeros(124))));
        assert!(!is_number_infinity_text(&format!("9{}", "9".repeat(125))));
        assert!(!is_number_infinity_text(""));
        assert!(!is_number_infinity_text("-"));
        assert!(!is_number_infinity_text("0"));
        assert!(!is_number_infinity_text("1"));
    }

    #[test]
    fn bytes_render_as_upper_hex() {
        assert_eq!(upper_hex(&[0x00, 0xab, 0xff]), "00ABFF");
        assert_eq!(upper_hex(&[]), "");
    }

    #[test]
    fn only_a_sub_microsecond_fraction_is_lossy() {
        assert!(sub_microsecond("timestamp", 9));
        assert!(sub_microsecond("interval_ds", 7));
        assert!(!sub_microsecond("timestamp", 6));
        assert!(!sub_microsecond("number", 9));
    }
}

#[cfg(test)]
mod renderer_twins {
    use crate::source::oracle::arrow_convert;
    use crate::source::oracle::arrow_convert::Stamp;
    use crate::source::oracle::arrow_convert::{
        interval_ym_iso, timestamp_datetime, timestamp_text, upper_hex,
    };
    use crate::types::{hex_bytes, iso_timestamp_nanos, iso8601_duration};

    /// Byte strings every hex twin is fed.
    fn byte_cases() -> Vec<Vec<u8>> {
        vec![vec![], vec![0x00], vec![0x0A, 0xFF], (0..=255).collect()]
    }

    #[test]
    fn timestamp_iso_nanos_prints_nine_digits_in_any_year_and_z_only_when_zoned() {
        for (y, zoned, want) in [
            (1500, false, "1500-06-07T08:09:10.123456789"),
            (2262, false, "2262-06-07T08:09:10.123456789"),
            (2500, true, "2500-06-07T08:09:10.123456789Z"),
            (9999, true, "9999-06-07T08:09:10.123456789Z"),
        ] {
            let t = Stamp::new(y, 6, 7, 8, 9, 10, 123_456_789);
            assert_eq!(
                arrow_convert::timestamp_iso_nanos(&t, zoned).expect("text"),
                want
            );
        }
    }

    #[test]
    fn upper_hex_matches_hex_bytes_but_for_case() {
        for b in byte_cases() {
            assert_eq!(upper_hex(&b).to_lowercase(), hex_bytes(&b));
        }
    }

    #[test]
    /// Strict known divergence: ADR-0038 divergence.
    #[should_panic(expected = "assertion")]
    fn upper_hex_matches_hex_bytes() {
        for b in byte_cases() {
            assert_eq!(upper_hex(&b), hex_bytes(&b));
        }
    }

    #[test]
    fn interval_ym_iso_matches_the_canonical_duration_inside_i32_months() {
        for (y, m) in [(0, 0), (0, -3), (2, 0), (1, 2), (-1, -2), (178_956_970, 7)] {
            assert_eq!(
                interval_ym_iso(y, m),
                iso8601_duration(y * 12 + m, 0, 0),
                "({y}, {m})"
            );
        }
    }

    #[test]
    /// Strict known divergence: ADR-0038 divergence.
    #[should_panic(expected = "assertion")]
    fn interval_ym_iso_matches_the_canonical_duration_at_year_9() {
        let months = i32::try_from(999_999_999i64 * 12 + 11);
        assert_eq!(
            months.map(|m| iso8601_duration(m, 0, 0)).ok().as_deref(),
            Some(interval_ym_iso(999_999_999, 11).as_str())
        );
    }

    #[test]
    fn timestamp_text_matches_iso_timestamp_nanos_at_nanosecond_precision() {
        for t in [
            Stamp::new(2024, 2, 29, 13, 14, 15, 1),
            Stamp::new(9999, 12, 31, 23, 59, 59, 999_999_999),
            Stamp::new(1, 1, 1, 0, 0, 0, 123_456_789),
        ] {
            let canonical = iso_timestamp_nanos(timestamp_datetime(&t).unwrap(), false);
            assert_eq!(timestamp_text(&t), canonical, "{t}");
        }
    }

    #[test]
    /// Strict known divergence: ADR-0038 divergence.
    #[should_panic(expected = "assertion")]
    fn timestamp_text_matches_iso_timestamp_nanos() {
        for t in [
            Stamp::new(2024, 2, 29, 13, 14, 15, 123_456_000),
            Stamp::date(1970, 1, 1),
            Stamp::date(-1, 6, 15),
        ] {
            let canonical = iso_timestamp_nanos(timestamp_datetime(&t).unwrap(), false);
            assert_eq!(timestamp_text(&t), canonical, "{t}");
        }
    }
}

#[cfg(test)]
mod override_builder_tests {
    use super::*;

    /// Every override type either builds on zero rows or is refused by code at the schema stage, never an internal stop.
    #[test]
    fn no_override_type_ends_as_an_internal_stop_on_zero_rows() {
        for ov in [
            "bool",
            "int2",
            "int4",
            "int8",
            "float4",
            "float8",
            "decimal(10,2)",
            "decimal(50,2)",
            "text",
            "binary",
            "date",
            "json",
            "uuid",
            "timestamp",
            "timestamp_ns",
            "timestamp_tz",
            "timestamp_tz_ns",
        ] {
            let rivet = crate::types::parse_type_str(ov).unwrap();
            let mapping = TypeMapping::from_source(&SourceColumn::simple("c", "x", true), rivet);
            let dt = mapping
                .arrow_type
                .clone()
                .expect("override has an Arrow type");
            let probe = build_column(&[], 0, "c", &dt, None, None, false);
            let verdict = crate::source::refuse_unbuildable_override(
                "oracle",
                "c",
                &mapping.rivet_type,
                probe,
            );
            assert_eq!(verdict.is_err(), ov == "decimal(50,2)", "{ov}");
            if let Err(e) = verdict {
                crate::error::assert_coded(&e, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
            }
        }
    }

    /// An operator-chosen decimal(p,s) with p <= 38 builds a Decimal128 column whose converter delivers the cents exactly and inside its precision.
    #[test]
    fn a_valid_decimal_declaration_delivers_the_cents_on_oracle() {
        use arrow::array::Decimal128Array;
        use arrow::util::display::array_value_to_string;
        for (declared, text, delivered) in [
            ("decimal(10,2)", "12.5", "12.50"),
            ("decimal(38,2)", "1234.56", "1234.56"),
            ("decimal(38,10)", "12.5", "12.5000000000"),
        ] {
            let rivet = crate::types::parse_type_str(declared).unwrap();
            let mapping =
                TypeMapping::from_source(&SourceColumn::simple("d", "number", true), rivet);
            let schema = schema_from_mappings(
                vec![mapping.clone()],
                &ColumnOverrides::from([("d".to_string(), mapping.rivet_type.clone())]),
            )
            .unwrap();
            let DataType::Decimal128(p, s) = schema.field(0).data_type().clone() else {
                panic!("{declared}: not a Decimal128");
            };
            let scaled = decimal_str_to_scaled_i128(text, s)
                .unwrap_or_else(|| panic!("{declared}: {text} does not convert"));
            let array = Decimal128Array::from(vec![scaled])
                .with_precision_and_scale(p, s)
                .unwrap();
            array
                .validate_decimal_precision(p)
                .unwrap_or_else(|e| panic!("{declared}: {e}"));
            assert_eq!(
                array_value_to_string(&array, 0).unwrap(),
                delivered,
                "{declared}"
            );
        }
    }

    /// The schema stage refuses a wide decimal override by code, builds a narrow one, and leaves the same column without an override alone.
    #[test]
    fn the_oracle_schema_stage_refuses_a_wide_decimal_override() {
        let mapping_of = |ov: &str| {
            let rivet = crate::types::parse_type_str(ov).unwrap();
            TypeMapping::from_source(&SourceColumn::simple("d", "number", true), rivet)
        };
        let declared = |ov: &str| {
            ColumnOverrides::from([("d".to_string(), crate::types::parse_type_str(ov).unwrap())])
        };
        let err = schema_from_mappings(
            vec![mapping_of("decimal(50,2)")],
            &declared("decimal(50,2)"),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
        assert!(
            err.to_string().contains(
                "its precision is above 38; declare the column's own `decimal(p,s)` with p <= 38"
            ),
            "{err}"
        );
        let ok = schema_from_mappings(
            vec![mapping_of("decimal(38,2)")],
            &declared("decimal(38,2)"),
        )
        .unwrap();
        assert_eq!(ok.fields().len(), 1);
        let unoverridden =
            schema_from_mappings(vec![mapping_of("decimal(50,2)")], &ColumnOverrides::new())
                .unwrap();
        assert_eq!(unoverridden.fields().len(), 1);
    }
}
