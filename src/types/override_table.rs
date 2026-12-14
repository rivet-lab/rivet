//! The override compatibility table: for one engine, may a `columns:` override retype a column it did not autodetect.

use super::kind::CommonKind;
use super::{ColumnOverrides, RivetType, TimeUnit};
use crate::engine::SourceType;
use crate::error::{Result, codes};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Bool,
    I16,
    I32,
    I64,
    U64,
    F32,
    F64,
    Dec,
    Date,
    Time,
    Naive,
    Utc,
    NaiveNs,
    UtcNs,
    Text,
    Json,
    Enum,
    Interval,
    Uuid,
    Binary,
    List,
    Unsupported,
}

use Kind::*;

impl From<CommonKind> for Kind {
    fn from(c: CommonKind) -> Self {
        match c {
            CommonKind::Bool => Bool,
            CommonKind::I16 => I16,
            CommonKind::I32 => I32,
            CommonKind::I64 => I64,
            CommonKind::F32 => F32,
            CommonKind::F64 => F64,
            CommonKind::Dec => Dec,
            CommonKind::Date => Date,
            CommonKind::Naive => Naive,
            CommonKind::Utc => Utc,
            CommonKind::Text => Text,
            CommonKind::Binary => Binary,
            CommonKind::Json => Json,
            CommonKind::Time => Time,
            CommonKind::Uuid => Uuid,
            CommonKind::Interval => Interval,
        }
    }
}

fn kind_of(t: &RivetType) -> Kind {
    match t {
        RivetType::UInt64 => U64,
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        } => NaiveNs,
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: Some(_),
        } => UtcNs,
        RivetType::Enum => Enum,
        RivetType::List { .. } => List,
        RivetType::Unsupported { .. } => Unsupported,
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::Float32
        | RivetType::Float64
        | RivetType::Decimal { .. }
        | RivetType::Date
        | RivetType::Timestamp { .. }
        | RivetType::String
        | RivetType::Text
        | RivetType::Json
        | RivetType::Binary
        | RivetType::Time { .. }
        | RivetType::Uuid
        | RivetType::Interval => CommonKind::of(t).map_or(Unsupported, Kind::from),
    }
}

const TEXTS: &[Kind] = &[Text, Json];
const STAMPS: &[Kind] = &[Naive, Utc];
const STAMPS_NS: &[Kind] = &[Naive, Utc, NaiveNs, UtcNs];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Native {
    Bit,
    Money,
    Number,
    Spatial,
    OpaqueText,
    Plain,
}

fn native_class(native: &str) -> Native {
    let n = native.to_ascii_lowercase();
    if n.starts_with("bit") {
        Native::Bit
    } else if matches!(n.as_str(), "money" | "money4" | "smallmoney") {
        Native::Money
    } else if n.starts_with("number") {
        Native::Number
    } else if n == "geometry" {
        Native::Spatial
    } else if matches!(n.as_str(), "xml" | "udt" | "ssvariant") {
        Native::OpaqueText
    } else {
        Native::Plain
    }
}

fn mysql_reads(native: Native, src: Kind, tgt: Kind) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    let allowed: &[Kind] = match src {
        Bool if native == Native::Bit => &[Bool, I64, Binary, Text],
        I16 | I32 | I64 | U64 if native == Native::Bit => &[I64, Binary, Text],
        Bool => &[Bool, I16, I32, I64, F32, F64, Dec, Text, Json],
        I16 | I32 | I64 | U64 => &[Bool, I16, I32, I64, F32, F64, Dec, Text, Json],
        F32 => &[F32, F64, Text, Json],
        F64 => &[F64, Text, Json],
        Dec => &[I16, I32, I64, F64, Dec, Text, Json],
        Text => &[
            I16, I32, I64, F32, F64, Dec, Date, Naive, Utc, Uuid, Text, Json,
        ],
        Unsupported => &[Binary, Text],
        Enum | Json => &[Binary, Text, Json],
        Binary => &[Bool, Uuid, Binary, Text],
        Date => &[Date, Naive, Utc, Text],
        Naive | Utc => {
            if seeded!("override-without-builder-internal-stop", true, false) {
                &[Naive, Utc, NaiveNs, UtcNs, Text]
            } else {
                &[Naive, Utc, Text]
            }
        }
        _ => &[],
    };
    allowed.contains(&tgt)
}

fn postgres_reads(src: Kind, tgt: Kind) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    let allowed: &[Kind] = match src {
        I16 | I32 | I64 => &[I16, I32, I64, Dec, Text],
        Bool => &[Text],
        Dec => &[Dec, Text, Json],
        Text | Json | Enum => TEXTS,
        Uuid => &[Uuid, Text],
        Interval => &[Text],
        Naive | Utc => &[Naive, Utc, Text],
        Date | Time | List => &[Text],
        Unsupported => TEXTS,
        _ => &[],
    };
    allowed.contains(&tgt)
}

fn mssql_reads(native: Native, src: Kind, tgt: Kind) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    let allowed: &[Kind] = match src {
        Dec if native == Native::Money => &[Dec, F64, Text],
        Dec => &[Dec, Text],
        I16 | I32 => &[Dec, Text],
        I64 => &[I64, Dec, Text],
        Text if native == Native::OpaqueText
            && seeded!("mssql-opaque-text-json-read", false, true) =>
        {
            &[Text, Uuid]
        }
        Text => &[Text, Json, Uuid],
        Naive if seeded!("mssql-text-over-datetime-refused", true, false) => STAMPS_NS,
        Utc if seeded!("mssql-text-over-datetime-refused", true, false) => STAMPS,
        Naive => &[Naive, Utc, NaiveNs, UtcNs, Text],
        Utc => &[Naive, Utc, Text],
        _ => &[],
    };
    allowed.contains(&tgt)
}

fn oracle_reads(native: Native, src: Kind, tgt: Kind) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    let allowed: &[Kind] = match src {
        _ if native == Native::Number => &[I16, I32, I64, F64, Dec, Text, Json],
        F32 => &[F32, F64, Text, Json],
        F64 => &[F64, Text, Json],
        Text | Bool => TEXTS,
        Interval => &[Text],
        Naive | Utc => &[Naive, Utc, NaiveNs, UtcNs, Date, Text],
        Binary => &[Binary, Uuid, Text],
        _ => &[],
    };
    allowed.contains(&tgt)
}

fn decimal_fits(engine: SourceType, tgt: &RivetType) -> bool {
    match (engine, tgt) {
        (_, RivetType::Decimal { scale, .. }) if *scale < 0 => false,
        (SourceType::Mssql | SourceType::Oracle, RivetType::Decimal { precision, .. }) => {
            *precision <= 38
        }
        (SourceType::Postgres | SourceType::Mysql | SourceType::Mongo, _)
        | (SourceType::Mssql | SourceType::Oracle, _) => true,
    }
}

/// Whether the pair narrows by type alone: a fraction into an integer, or a 64-bit or decimal number into a 32-bit float.
fn narrows(src: &RivetType, t: Kind) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    match src {
        RivetType::Decimal { scale, .. } => *scale > 0 && matches!(t, I16 | I32 | I64) || t == F32,
        RivetType::Float64 => t == F32,
        _ => false,
    }
}

/// Whether a column of this kind delivers text that is never JSON: a date, a time, a stamp, a uuid or an interval.
fn is_never_json(s: Kind) -> bool {
    matches!(
        s,
        Date | Time | Naive | Utc | NaiveNs | UtcNs | Uuid | Interval
    )
}

const NEVER_JSON_NATIVE: &[&str] = &[
    "inet",
    "cidr",
    "macaddr",
    "macaddr8",
    "timetz",
    "point",
    "line",
    "lseg",
    "box",
    "path",
    "polygon",
    "circle",
    "int4range",
    "int8range",
    "daterange",
    "tsvector",
    "tsquery",
    "pg_lsn",
    "tid",
    "record",
    "txid_snapshot",
    "pg_snapshot",
    "money",
    "aclitem",
    "pg_node_tree",
    "gtsvector",
    "pg_mcv_list",
    "pg_brin_bloom_summary",
    "pg_brin_minmax_multi_summary",
    "hstore",
    "cube",
    "isbn",
    "isbn13",
    "issn",
    "ismn",
    "ean13",
    "geometry",
    "geography",
    "box2d",
    "box3d",
    "raster",
    "sparsevec",
];

/// The reason a PostgreSQL composite type carries: its server text is `(a,b)`, never JSON, whatever the type is named.
pub(crate) const PG_COMPOSITE_REASON: &str = "no Rivet mapping for this PostgreSQL composite type";

/// The reason a PostgreSQL type with no Arrow mapping carries; the never-JSON names are read only under it.
pub(crate) const PG_UNMAPPED_REASON: &str = "no Rivet mapping for this PostgreSQL type";

/// Whether `t` is a PostgreSQL type no Rivet mapping covers whose server text is never JSON: a network address, a geometric value, `int4range`, `int8range` or `daterange`, a text-search value, `money`, `aclitem`, `pg_node_tree`, a planner statistics type, `hstore`, `cube`, an ISBN or ISSN family type, a PostGIS or `sparsevec` value, a composite, a record, a snapshot.
fn is_never_json_native(t: &RivetType) -> bool {
    matches!(t, RivetType::Unsupported { native_type, reason }
        if reason == PG_COMPOSITE_REASON
            || reason == PG_UNMAPPED_REASON && NEVER_JSON_NATIVE.contains(&native_type.as_str()))
        && seeded!("unmapped-never-json-read-as-json", false, true)
}

/// Whether a column autodetected as `t` delivers text that is never JSON.
pub(crate) fn is_never_json_type(t: &RivetType) -> bool {
    is_never_json(kind_of(t)) || is_never_json_native(t)
}

/// Whether a native type is `xml` or an Oracle `xmltype`.
fn is_xml_native(native: &str) -> bool {
    matches!(native.to_ascii_lowercase().as_str(), "xml" | "xmltype")
}

/// Whether a column of `engine` declared `native` is an XML document: PostgreSQL `xml`, or an Oracle XMLTYPE, which the driver names `object` once re-read as text.
fn is_xml_document(engine: SourceType, native: &str) -> bool {
    match engine {
        SourceType::Postgres => is_xml_native(native),
        SourceType::Oracle => is_xml_native(native) || native.eq_ignore_ascii_case("object"),
        SourceType::Mysql | SourceType::Mssql | SourceType::Mongo => false,
    }
}

/// Whether a native type is `xml`, a CLR UDT (hex of its bytes) or `sql_variant` (whole: it holds any base type), refused by type, whatever the value.
fn is_opaque_text_native(native: &str) -> bool {
    native_class(native) == Native::OpaqueText
}

/// Whether a MySQL `bit` or a MySQL or Oracle binary column is delivered as raw bytes or a bit pattern, never JSON text.
fn is_never_json_bytes(engine: SourceType, native: &str, t: &RivetType) -> bool {
    match engine {
        SourceType::Mysql => kind_of(t) == Binary || native_class(native) == Native::Bit,
        SourceType::Oracle => kind_of(t) == Binary,
        SourceType::Postgres | SourceType::Mssql | SourceType::Mongo => false,
    }
}

/// Whether a column of `engine` read as `t` under native type `native` delivers text that is never JSON.
fn is_never_json_column(engine: SourceType, native: &str, t: &RivetType) -> bool {
    is_never_json_type(t)
        || is_opaque_text_native(native)
        || is_xml_document(engine, native)
        || is_never_json_bytes(engine, native, t)
}

/// Whether a json override over this column mapping is the table's pair on the CDC legs: a never-JSON type, an `xml`, UDT, `sql_variant` or XMLTYPE, bytes on any engine, a MySQL `bit`, or a MySQL `TIME` delivered as duration text.
pub(crate) fn is_never_json_mapping(engine: Option<SourceType>, m: &super::TypeMapping) -> bool {
    is_never_json_type(&m.rivet_type)
        || is_opaque_text_native(&m.source_native_type)
        || is_xml_native(&m.source_native_type)
        || (m.rivet_type == RivetType::Binary
            || engine == Some(SourceType::Mysql)
                && native_class(&m.source_native_type) == Native::Bit)
            && seeded!("json-override-skips-bytes-routing", false, true)
        || m.delivery == super::Delivery::Text(super::TextForm::TimeBeyondDay)
}

/// Whether `engine` converts a column it autodetects as `src` (native type `native`) to the overridden `tgt`.
pub(crate) fn override_is_read(
    engine: SourceType,
    native: &str,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    let (s, t) = (kind_of(src), kind_of(tgt));
    let class = native_class(native);
    let spatial = engine == SourceType::Mysql
        && class == Native::Spatial
        && seeded!("mysql-spatial-override-raw-bytes", false, true);
    if t == Json
        && (is_never_json_native(src)
            || is_xml_document(engine, native)
                && seeded!("json-override-over-xml-read", false, true))
    {
        return false;
    }
    if s == Time
        && t == Time
        && (engine == SourceType::Mysql
            || src != tgt
                && matches!(
                    tgt,
                    RivetType::Time {
                        unit: TimeUnit::Nanosecond
                    }
                ))
    {
        return false;
    }
    if src == tgt
        || s == Unsupported && engine != SourceType::Postgres && !spatial
        || s == t && !matches!(s, Dec)
    {
        return true;
    }
    if seeded!(
        "json-override-over-never-json-read",
        t == Json && is_never_json(s),
        false
    ) {
        return true;
    }
    if seeded!(
        "json-override-over-bytes-read",
        t == Json && is_never_json_bytes(engine, native, src),
        false
    ) {
        return true;
    }
    if !decimal_fits(engine, tgt) || narrows(src, t) {
        return false;
    }
    if seeded!(
        "text-over-a-typed-column-refused",
        t == Text
            && matches!(
                (engine, s),
                (SourceType::Postgres, Bool | I16 | I32 | I64)
                    | (SourceType::Mssql, I16 | I32 | I64 | Dec)
            ),
        false
    ) {
        return false;
    }
    match engine {
        SourceType::Mysql => mysql_reads(class, s, t),
        SourceType::Postgres => postgres_reads(s, t),
        SourceType::Mssql => mssql_reads(class, s, t),
        SourceType::Oracle => oracle_reads(class, s, t),
        SourceType::Mongo => s == Json && t == Text,
    }
}

/// The type of `column`: its override when the table reads that pair, a coded refusal when it does not, else the autodetected type.
pub(crate) fn resolve_column(
    engine: SourceType,
    overrides: &ColumnOverrides,
    column: &str,
    native: &str,
    autodetect: impl FnOnce() -> RivetType,
) -> Result<RivetType> {
    let detected = autodetect();
    match overrides.get(column) {
        None => Ok(detected),
        Some(target) if override_is_read(engine, native, &detected, target) => Ok(target.clone()),
        Some(target) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(engine, column, native, &detected, target),
        )),
    }
}

/// Whether `src` is a SQL Server date-time, which the batch reader delivers as the server's own text under a text declaration.
fn is_mssql_datetime(src: &RivetType) -> bool {
    matches!(kind_of(src), Naive | Utc | NaiveNs | UtcNs)
}

/// Whether `text` over a `src` column of `engine` is refused on a CDC baseline leg, or the change stream renders it in another spelling than the baseline does.
pub(crate) fn text_differs_between_the_cdc_legs(
    engine: SourceType,
    native: &str,
    src: &RivetType,
) -> bool {
    engine == SourceType::Mssql && is_mssql_datetime(src)
        || is_server_text_projection(engine, src, &RivetType::Text)
        || engine == SourceType::Mysql && native_class(native) == Native::Bit
        || engine == SourceType::Oracle
            && kind_of(src) == Binary
            && native.eq_ignore_ascii_case("raw")
}

/// The first of `detected` that `overrides` declares text over a SQL Server date-time, which the batch reader delivers as the server's own text and a CDC change stream renders in its own form.
pub(crate) fn mssql_datetime_text_declared<'a>(
    detected: &'a [crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Option<&'a crate::types::TypeMapping> {
    detected.iter().find(|m| {
        is_mssql_datetime(&m.rivet_type)
            && overrides
                .get(&m.column_name)
                .is_some_and(|target| kind_of(target) == Text)
    })
}

/// Whether the batch reader delivers a `src` column declared `tgt` as the server's own text, which a CDC change stream renders in its own form.
pub(crate) fn is_server_text_projection(
    engine: SourceType,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    engine == SourceType::Postgres
        && matches!(kind_of(src), Date | Time | Naive | Utc | List)
        && !is_numeric_list(src)
        && kind_of(tgt) == Text
}

/// Whether `src` is a PostgreSQL `numeric[]`, whose text both CDC legs write as the server prints it.
fn is_numeric_list(src: &RivetType) -> bool {
    let RivetType::List { inner } = src else {
        return false;
    };
    #[expect(clippy::wildcard_enum_match_arm)]
    match &**inner {
        RivetType::Decimal { .. } => true,
        RivetType::Unsupported { native_type, .. } => native_type == "numeric",
        _ => false,
    }
}

/// The first of `detected` that `overrides` declares text over a SQL Server date or uniqueidentifier, a pair the batch table refuses and a change stream would deliver in its own form.
pub(crate) fn mssql_unread_text_declared<'a>(
    detected: &'a [crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Option<&'a crate::types::TypeMapping> {
    detected.iter().find(|m| {
        matches!(kind_of(&m.rivet_type), Date | Uuid)
            && overrides
                .get(&m.column_name)
                .is_some_and(|target| kind_of(target) == Text)
            && !override_is_read(
                SourceType::Mssql,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            )
    })
}

/// The CDC leg that raises a text-declaration refusal: the baseline leg of the named export, or the change stream.
#[derive(Clone, Copy)]
pub(crate) enum CdcLeg<'a> {
    Baseline(&'a str),
    Stream,
}

/// The coded refusal when `overrides` declares text over a column of `detected` that the two CDC legs of `engine` spell differently; the one text the baseline guards and the stream share.
pub(crate) fn refuse_cdc_text_declaration(
    engine: SourceType,
    leg: CdcLeg<'_>,
    detected: &[crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Result<()> {
    let declared = match engine {
        SourceType::Postgres => server_text_declared(engine, detected, overrides),
        SourceType::Mssql => mssql_datetime_text_declared(detected, overrides),
        SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => None,
    };
    if let Some(m) = declared {
        return Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            two_spellings_message(engine, leg, m),
        ));
    }
    match (engine, leg, mssql_unread_text_declared(detected, overrides)) {
        (SourceType::Mssql, CdcLeg::Stream, Some(m)) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(
                SourceType::Mssql,
                &m.column_name,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            ),
        )),
        (SourceType::Mssql, CdcLeg::Stream, None)
        | (SourceType::Mssql, CdcLeg::Baseline(_), _)
        | (
            SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo,
            _,
            _,
        ) => Ok(()),
    }
}

/// The refusal text for a text declaration over a column the two CDC legs write in two spellings: the column, its native type, the leg and the remedy.
fn two_spellings_message(
    engine: SourceType,
    leg: CdcLeg<'_>,
    m: &crate::types::TypeMapping,
) -> String {
    let column = &m.column_name;
    let native = match engine {
        SourceType::Mssql => mssql_native_label(&m.source_native_type),
        SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
            m.source_native_type.as_str()
        }
    };
    let who = match leg {
        CdcLeg::Baseline(parent) => format!(
            "export '{parent}': column '{column}' is declared text over a `{native}` column, which the baseline leg would deliver"
        ),
        CdcLeg::Stream => format!(
            "cdc: column '{column}' is declared text over a `{native}` column, which a batch export delivers"
        ),
    };
    let range = match (engine, m.source_native_type.as_str()) {
        (SourceType::Mssql, wire @ ("datetime2" | "datetimeoffsetn")) => format!(
            "; if the column holds a value outside {}, declare `{column}: {}` instead, which delivers the full range at microseconds on both",
            crate::types::NANOSECOND_RANGE,
            if wire == "datetimeoffsetn" {
                "timestamp_tz"
            } else {
                "timestamp"
            }
        ),
        (SourceType::Mssql, _)
        | (SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo, _) => {
            String::new()
        }
    };
    format!(
        "{who} as the server's own text while the change stream renders the same cell in its own form, so one `__changes` log would hold two spellings of it; no row was delivered. Remove `{column}` from `columns:` and the baseline and the stream both deliver the `{native}` column's own type{range}."
    )
}

/// The name a SQL Server date-time column has in a refusal: the wire label the catalog reports, spelled as the DDL type.
pub(crate) fn mssql_native_label(wire: &str) -> &str {
    match wire {
        "datetimeoffsetn" => "datetimeoffset",
        "datetimen" => "datetime or smalldatetime",
        "datetime4" => "smalldatetime",
        other => other,
    }
}

/// Whether `overrides` declares any column text, the only declaration a server-rendered column can conflict with.
pub(crate) fn declares_text(overrides: &ColumnOverrides) -> bool {
    overrides.values().any(|target| kind_of(target) == Text)
}

/// The first of `detected` that `overrides` declares text and the batch reader delivers as the server's own text.
pub(crate) fn server_text_declared<'a>(
    engine: SourceType,
    detected: &'a [crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Option<&'a crate::types::TypeMapping> {
    detected.iter().find(|m| {
        overrides
            .get(&m.column_name)
            .is_some_and(|target| is_server_text_projection(engine, &m.rivet_type, target))
    })
}

/// The remedy a value refusal names: the column declared text delivers the server's own text for every row.
pub fn text_remedy(column: &str) -> String {
    format!(
        "Declare `{column}: text` under `columns:` and rivet delivers the server's own text for \
         every row, or project the column in the export's `query:`."
    )
}

/// The refusal text for a pair the table does not read: names the column, both types and the two remedies.
pub fn refusal_message(
    engine: SourceType,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> String {
    let spatial = engine == SourceType::Mysql && native_class(native) == Native::Spatial;
    let mysql_time = engine == SourceType::Mysql
        && matches!(
            (detected, target),
            (RivetType::Time { .. }, RivetType::Time { .. })
        );
    #[expect(clippy::wildcard_enum_match_arm)]
    let remedy = match target {
        _ if mysql_time => "Remove the override: the column is delivered as \
             `[-]hh:mm:ss.ffffff` text on batch and on CDC."
            .to_string(),
        _ if spatial => {
            "Instead: declare `text` (the standard WKB as lowercase hex, the form an undeclared \
             column has) or `binary` (MySQL's internal bytes), or remove the override."
                .to_string()
        }
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone,
        } => {
            let us = if timezone.is_some() {
                "timestamp_tz"
            } else {
                "timestamp"
            };
            format!("Instead: declare `{us}` (microseconds), or remove the override.")
        }
        RivetType::Decimal { precision, .. } if *precision > 38 => {
            "Instead: its precision is above 38; declare the column's own `decimal(p,s)` with p <= 38 (see \
             the source column definition), or remove the override."
                .to_string()
        }
        RivetType::Json
            if is_never_json_column(engine, native, detected)
                && override_is_read(engine, native, detected, &RivetType::Text)
                && seeded!(
                    "json-override-text-remedy-ignores-cdc-leg",
                    true,
                    !text_differs_between_the_cdc_legs(engine, native, detected)
                ) =>
        {
            format!(
            "Instead: declare `{column}: text` to deliver the column as text, or remove the override."
        )
        }
        RivetType::Json if is_never_json_type(detected) => "Instead: remove the override.".to_string(),
        _ => "Remove the override, or CAST the column to the declared type in the export's `query:` \
              (a `mode: cdc` export has no `query:`: remove the override)."
            .to_string(),
    };
    let consequence = if mysql_time {
        "and a MySQL TIME is a signed duration to 838:59:59 that no time of day holds"
    } else if spatial {
        "and would deliver MySQL's internal SRID and WKB bytes, not that type"
    } else if matches!(target, RivetType::Json) && is_never_json_column(engine, native, detected) {
        "and its text is never JSON"
    } else {
        "and writing it as NULL would lose every value"
    };
    format!(
        "column `{column}` is {native} (read as {}) and `columns:` declares it {} — {engine:?} does \
         not convert that pair, {consequence}. {remedy}",
        detected.label(),
        target.label(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `time` reads a time of either unit; `time_ns` only one the source already holds at nanoseconds.
    #[test]
    fn time_ns_is_read_only_over_a_nanosecond_time() {
        let time = |unit| RivetType::Time { unit };
        let (us, ns) = (time(TimeUnit::Microsecond), time(TimeUnit::Nanosecond));
        for engine in [SourceType::Mssql, SourceType::Postgres] {
            assert!(!override_is_read(engine, "time", &us, &ns), "{engine:?}");
            assert!(override_is_read(engine, "time", &us, &us), "{engine:?}");
            assert!(override_is_read(engine, "time", &ns, &ns), "{engine:?}");
            assert!(override_is_read(engine, "time", &ns, &us), "{engine:?}");
        }
    }

    /// A MySQL TIME reads neither `time` nor `time_ns`, and the refusal says how it is delivered.
    #[test]
    fn a_mysql_time_reads_no_time_declaration() {
        let time = |unit| RivetType::Time { unit };
        let us = time(TimeUnit::Microsecond);
        for target in [us.clone(), time(TimeUnit::Nanosecond)] {
            assert!(!override_is_read(SourceType::Mysql, "time", &us, &target));
            assert_eq!(
                refusal_message(SourceType::Mysql, "c", "time", &us, &target),
                format!(
                    "column `c` is time (read as {}) and `columns:` declares it {} — Mysql does not \
                     convert that pair, and a MySQL TIME is a signed duration to 838:59:59 that no \
                     time of day holds. Remove the override: the column is delivered as \
                     `[-]hh:mm:ss.ffffff` text on batch and on CDC.",
                    us.label(),
                    target.label()
                )
            );
        }
    }

    /// `declares_text` is true only for an override whose target is text.
    #[test]
    fn declares_text_is_true_only_for_a_text_target() {
        assert!(!declares_text(&ColumnOverrides::new()));
        assert!(!declares_text(&one("c", RivetType::Int64)));
        assert!(declares_text(&one("c", RivetType::String)));
        let mixed = ColumnOverrides::from([
            ("a".to_string(), RivetType::Int64),
            ("b".to_string(), RivetType::String),
        ]);
        assert!(declares_text(&mixed));
    }

    const ENGINES: [SourceType; 5] = [
        SourceType::Postgres,
        SourceType::Mysql,
        SourceType::Mssql,
        SourceType::Oracle,
        SourceType::Mongo,
    ];

    fn one(column: &str, t: RivetType) -> ColumnOverrides {
        ColumnOverrides::from([(column.to_string(), t)])
    }

    fn mapping(column: &str, native: &str, t: RivetType) -> crate::types::TypeMapping {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple(column, native, true),
            t,
        )
    }

    /// `mssql_unread_text_declared` names a date or uniqueidentifier column declared text, and no column on any other side of its three operands.
    #[test]
    fn mssql_unread_text_declared_is_a_date_or_uuid_declared_text_and_nothing_else() {
        let date = mapping("d", "date", RivetType::Date);
        let guid = mapping("g", "guid", RivetType::Uuid);
        let float = mapping("f", "float8", RivetType::Float64);
        let int = mapping("i", "intn", RivetType::Int32);
        let named = |detected: &[crate::types::TypeMapping], declared: ColumnOverrides| {
            mssql_unread_text_declared(detected, &declared).map(|m| m.column_name.clone())
        };
        assert_eq!(
            named(std::slice::from_ref(&date), one("d", RivetType::Text)),
            Some("d".to_string())
        );
        assert_eq!(
            named(std::slice::from_ref(&guid), one("g", RivetType::String)),
            Some("g".to_string())
        );
        assert_eq!(
            named(&[float.clone(), date.clone()], one("d", RivetType::Text)),
            Some("d".to_string())
        );
        assert_eq!(
            named(std::slice::from_ref(&date), ColumnOverrides::new()),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&date), one("d", RivetType::Int64)),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&guid), one("d", RivetType::Text)),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&float), one("f", RivetType::Text)),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&float), ColumnOverrides::new()),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&int), one("i", RivetType::Text)),
            None
        );
        assert_eq!(
            named(std::slice::from_ref(&int), ColumnOverrides::new()),
            None
        );
    }

    #[test]
    fn postgres_reads_a_date_time_timestamp_or_array_as_text_and_nothing_wider() {
        let ts = |tz| RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz,
        };
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        let list = RivetType::List {
            inner: Box::new(RivetType::Int32),
        };
        for (native, src) in [
            ("date", RivetType::Date),
            ("time", time.clone()),
            ("timestamp", ts(None)),
            ("timestamptz", ts(Some("UTC".into()))),
            ("_int4", list.clone()),
        ] {
            assert!(
                override_is_read(SourceType::Postgres, native, &src, &RivetType::String),
                "{native}"
            );
            assert!(
                !override_is_read(SourceType::Postgres, native, &src, &RivetType::Json),
                "{native} json"
            );
            assert!(
                !override_is_read(SourceType::Postgres, native, &src, &RivetType::Int64),
                "{native} int"
            );
        }
        assert!(!override_is_read(
            SourceType::Postgres,
            "date",
            &RivetType::Date,
            &ts(None)
        ));
        assert!(!override_is_read(
            SourceType::Postgres,
            "time",
            &time,
            &RivetType::Date
        ));
        assert!(!override_is_read(
            SourceType::Mssql,
            "date",
            &RivetType::Date,
            &RivetType::String
        ));
    }

    fn decimal(precision: u8, scale: i8) -> RivetType {
        RivetType::Decimal { precision, scale }
    }

    #[test]
    fn text_is_read_over_the_typed_columns_whose_server_text_the_stream_writes() {
        let admitted = [
            (SourceType::Postgres, "bool", RivetType::Bool),
            (SourceType::Postgres, "int2", RivetType::Int16),
            (SourceType::Postgres, "int4", RivetType::Int32),
            (SourceType::Postgres, "int8", RivetType::Int64),
            (SourceType::Postgres, "oid", RivetType::Int64),
            (SourceType::Postgres, "rivet_posint", RivetType::Int32),
            (SourceType::Mssql, "bigint", RivetType::Int64),
            (SourceType::Mssql, "int", RivetType::Int32),
            (SourceType::Mssql, "smallint", RivetType::Int16),
            (SourceType::Mssql, "tinyint", RivetType::Int16),
            (SourceType::Mssql, "decimal", decimal(18, 4)),
            (SourceType::Mssql, "money", decimal(19, 4)),
            (SourceType::Mssql, "smallmoney", decimal(10, 4)),
        ];
        for (engine, native, src) in admitted {
            for tgt in [RivetType::String, RivetType::Text] {
                assert!(
                    override_is_read(engine, native, &src, &tgt),
                    "{engine:?} {native} {tgt:?}"
                );
            }
        }
    }

    #[test]
    fn text_is_still_refused_over_the_columns_the_stream_spells_otherwise_and_the_neighbours_keep_their_verdict()
     {
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        let refused = [
            (SourceType::Postgres, "bytea", RivetType::Binary),
            (SourceType::Postgres, "float4", RivetType::Float32),
            (SourceType::Postgres, "float8", RivetType::Float64),
            (SourceType::Mssql, "bitn", RivetType::Bool),
            (SourceType::Mssql, "float8", RivetType::Float64),
            (SourceType::Mssql, "float4", RivetType::Float32),
            (SourceType::Mssql, "timen", time),
            (SourceType::Mssql, "bigbinary", RivetType::Binary),
            (SourceType::Mssql, "bigvarbin", RivetType::Binary),
            (SourceType::Mssql, "image", RivetType::Binary),
        ];
        for (engine, native, src) in refused {
            assert!(
                !override_is_read(engine, native, &src, &RivetType::String),
                "{engine:?} {native}"
            );
        }
        let neighbours = [
            (
                SourceType::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Json,
                false,
            ),
            (
                SourceType::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Float64,
                false,
            ),
            (
                SourceType::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Int64,
                true,
            ),
            (
                SourceType::Postgres,
                "bool",
                RivetType::Bool,
                RivetType::Int64,
                false,
            ),
            (
                SourceType::Postgres,
                "bool",
                RivetType::Bool,
                RivetType::Json,
                false,
            ),
            (
                SourceType::Postgres,
                "numeric",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                SourceType::Postgres,
                "numeric",
                decimal(18, 4),
                RivetType::Json,
                true,
            ),
            (
                SourceType::Mssql,
                "int",
                RivetType::Int32,
                RivetType::Json,
                false,
            ),
            (
                SourceType::Mssql,
                "int",
                RivetType::Int32,
                RivetType::Int64,
                false,
            ),
            (
                SourceType::Mssql,
                "int",
                RivetType::Int32,
                decimal(18, 4),
                true,
            ),
            (
                SourceType::Mssql,
                "bigint",
                RivetType::Int64,
                decimal(18, 4),
                true,
            ),
            (
                SourceType::Mssql,
                "decimal",
                decimal(18, 4),
                RivetType::Json,
                false,
            ),
            (
                SourceType::Mssql,
                "decimal",
                decimal(18, 4),
                RivetType::Float64,
                false,
            ),
            (
                SourceType::Mssql,
                "money",
                decimal(19, 4),
                RivetType::Float64,
                true,
            ),
            (
                SourceType::Mssql,
                "bitn",
                RivetType::Bool,
                RivetType::Int64,
                false,
            ),
            (
                SourceType::Mysql,
                "int",
                RivetType::Int32,
                RivetType::String,
                true,
            ),
            (
                SourceType::Mysql,
                "decimal",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                SourceType::Mysql,
                "double",
                RivetType::Float64,
                RivetType::String,
                true,
            ),
            (
                SourceType::Oracle,
                "number",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                SourceType::Oracle,
                "binary_double",
                RivetType::Float64,
                RivetType::String,
                true,
            ),
        ];
        for (engine, native, src, tgt, read) in neighbours {
            assert_eq!(
                override_is_read(engine, native, &src, &tgt),
                read,
                "{engine:?} {native} -> {tgt:?}"
            );
        }
    }

    #[test]
    fn the_text_remedy_names_the_column_and_the_override() {
        assert_eq!(
            text_remedy("seen_at"),
            "Declare `seen_at: text` under `columns:` and rivet delivers the server's own text for every row, or project the column in the export's `query:`."
        );
    }

    #[test]
    fn a_column_without_an_override_keeps_its_detected_type_on_every_engine() {
        for e in ENGINES {
            let got = resolve_column(e, &one("other", RivetType::Int64), "c", "x", || {
                RivetType::Date
            });
            assert_eq!(got.unwrap(), RivetType::Date, "{e:?}");
        }
    }

    #[test]
    fn sql_server_reads_a_date_time_as_text_and_nothing_wider() {
        let ts = |tz| RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz,
        };
        for (native, src) in [
            ("datetime2", ts(None)),
            ("datetime", ts(None)),
            ("smalldatetime", ts(None)),
            ("datetimeoffset", ts(Some("UTC".into()))),
        ] {
            assert!(
                override_is_read(SourceType::Mssql, native, &src, &RivetType::String),
                "{native}"
            );
            assert!(
                !override_is_read(SourceType::Mssql, native, &src, &RivetType::Json),
                "{native} json"
            );
            assert!(
                !override_is_read(SourceType::Mssql, native, &src, &RivetType::Int64),
                "{native} int"
            );
        }
    }

    #[test]
    fn sql_server_refuses_text_over_a_time_or_a_date_with_the_wire_code() {
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        for (native, src) in [("time", time), ("date", RivetType::Date)] {
            for tgt in [RivetType::String, RivetType::Text] {
                assert!(
                    !override_is_read(SourceType::Mssql, native, &src, &tgt),
                    "{native} {tgt:?}"
                );
                let err = resolve_column(SourceType::Mssql, &one("t", tgt), "t", native, || {
                    src.clone()
                })
                .unwrap_err();
                assert_eq!(
                    crate::error::code_of(&err).map(|c| c.id),
                    Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id),
                    "{native}"
                );
            }
        }
    }

    #[test]
    fn a_declared_text_over_a_sql_server_date_time_is_found_and_nothing_else() {
        let col = |name: &str, ty: RivetType| {
            crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple(name, "datetime2", true),
                ty,
            )
        };
        let ts = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let detected = [
            col("id", RivetType::Int64),
            col("s", RivetType::String),
            col("v", ts.clone()),
        ];
        let declared = |c: &str, t: RivetType| ColumnOverrides::from([(c.to_string(), t)]);
        for text in [RivetType::String, RivetType::Text] {
            let found = mssql_datetime_text_declared(&detected, &declared("v", text));
            assert_eq!(found.map(|m| m.column_name.as_str()), Some("v"));
        }
        assert!(mssql_datetime_text_declared(&detected, &declared("s", RivetType::Text)).is_none());
        assert!(
            mssql_datetime_text_declared(&detected, &declared("id", RivetType::Text)).is_none()
        );
        let nanos = RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        };
        assert!(mssql_datetime_text_declared(&detected, &declared("v", nanos)).is_none());
        assert!(mssql_datetime_text_declared(&detected, &ColumnOverrides::new()).is_none());
    }

    #[test]
    fn an_override_to_the_detected_type_is_read_on_every_engine() {
        for e in ENGINES {
            let got = resolve_column(e, &one("c", RivetType::Json), "c", "document", || {
                RivetType::Json
            });
            assert_eq!(got.unwrap(), RivetType::Json, "{e:?}");
        }
    }

    #[test]
    fn an_unread_pair_is_refused_with_the_wire_code_and_names_column_and_both_types() {
        let err = resolve_column(
            SourceType::Mongo,
            &one("_id", RivetType::Int64),
            "_id",
            "objectid",
            || RivetType::String,
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
        );
        let text = format!("{err:#}");
        assert!(
            text.contains("`_id`") && text.contains("objectid") && text.contains("int64"),
            "{text}"
        );
    }

    #[test]
    fn mongo_reads_its_document_as_plain_text_and_refuses_any_other_retype() {
        let doc =
            |t: RivetType| override_is_read(SourceType::Mongo, "document", &RivetType::Json, &t);
        assert!(doc(RivetType::String));
        assert!(!doc(RivetType::Int64));
        assert!(!override_is_read(
            SourceType::Mongo,
            "objectid",
            &RivetType::String,
            &RivetType::Json
        ));
    }

    #[test]
    fn a_decimal_wider_than_38_digits_is_refused_where_the_wire_cannot_carry_it() {
        let wide = RivetType::Decimal {
            precision: 60,
            scale: 2,
        };
        let src = RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        assert!(!override_is_read(SourceType::Mssql, "decimal", &src, &wide));
        assert!(!override_is_read(SourceType::Oracle, "number", &src, &wide));
        assert!(override_is_read(
            SourceType::Postgres,
            "numeric",
            &src,
            &wide
        ));
    }

    fn dec(precision: u8, scale: i8) -> RivetType {
        RivetType::Decimal { precision, scale }
    }

    #[test]
    fn a_pair_that_narrows_by_type_is_refused_on_every_engine() {
        for e in ENGINES {
            assert!(
                !override_is_read(e, "decimal", &dec(18, 2), &RivetType::Int64),
                "{e:?}"
            );
            assert!(
                !override_is_read(e, "double", &RivetType::Float64, &RivetType::Float32),
                "{e:?}"
            );
            assert!(
                !override_is_read(e, "decimal", &dec(18, 2), &RivetType::Float32),
                "{e:?}"
            );
            assert!(
                !override_is_read(e, "decimal", &dec(18, 2), &dec(18, -2)),
                "{e:?}"
            );
        }
    }

    #[test]
    fn the_pairs_main_delivered_whole_stay_read() {
        let read = [
            (
                SourceType::Mysql,
                "binary",
                RivetType::Binary,
                RivetType::Bool,
            ),
            (SourceType::Mysql, "decimal", dec(18, 0), RivetType::Int64),
            (SourceType::Mssql, "decimal", dec(18, 4), dec(38, 10)),
            (
                SourceType::Oracle,
                "NUMBER(9)",
                RivetType::Int32,
                RivetType::Int64,
            ),
            (
                SourceType::Oracle,
                "NUMBER(18)",
                RivetType::Int64,
                dec(38, 10),
            ),
            (
                SourceType::Mssql,
                "nvarchar",
                RivetType::String,
                RivetType::Uuid,
            ),
            (SourceType::Mssql, "int", RivetType::Int32, dec(10, 2)),
            (SourceType::Mssql, "bigint", RivetType::Int64, dec(19, 0)),
            (
                SourceType::Oracle,
                "BINARY_DOUBLE",
                RivetType::Float64,
                RivetType::Text,
            ),
            (SourceType::Mssql, "smallint", RivetType::Int16, dec(10, 2)),
            (
                SourceType::Oracle,
                "DATE",
                RivetType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                },
                RivetType::Date,
            ),
            (
                SourceType::Oracle,
                "BOOLEAN",
                RivetType::Bool,
                RivetType::Text,
            ),
            (
                SourceType::Oracle,
                "INTERVAL DAY TO SECOND",
                RivetType::Interval,
                RivetType::String,
            ),
            (
                SourceType::Oracle,
                "NUMBER(38,10)",
                dec(38, 10),
                RivetType::String,
            ),
            (
                SourceType::Postgres,
                "cidr",
                RivetType::Unsupported {
                    native_type: "cidr".into(),
                    reason: String::new(),
                },
                RivetType::String,
            ),
        ];
        for (e, native, src, tgt) in read {
            assert!(
                override_is_read(e, native, &src, &tgt),
                "{e:?} {native} -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn a_pair_an_engine_does_not_convert_is_refused() {
        assert!(!override_is_read(
            SourceType::Mssql,
            "int",
            &RivetType::Int32,
            &RivetType::Json
        ));
        assert!(!override_is_read(
            SourceType::Oracle,
            "RAW",
            &RivetType::Binary,
            &RivetType::Bool
        ));
    }

    #[test]
    fn an_integer_is_read_as_a_flag_only_where_the_engine_checks_each_value() {
        for (native, ty) in [
            ("tinyint", RivetType::Int16),
            ("int", RivetType::Int32),
            ("bigint", RivetType::Int64),
            ("bigint unsigned", RivetType::Int64),
        ] {
            assert!(
                override_is_read(SourceType::Mysql, native, &ty, &RivetType::Bool),
                "mysql {native}"
            );
            for engine in [SourceType::Postgres, SourceType::Mssql, SourceType::Oracle] {
                assert!(
                    !override_is_read(engine, native, &ty, &RivetType::Bool),
                    "{engine:?} {native}"
                );
            }
        }
    }

    #[test]
    fn a_wider_bit_or_an_unmapped_postgres_type_is_not_read_as_what_it_is_not() {
        assert!(!override_is_read(
            SourceType::Mysql,
            "bit",
            &RivetType::Int64,
            &RivetType::Bool
        ));
        assert!(override_is_read(
            SourceType::Mysql,
            "bit",
            &RivetType::Bool,
            &RivetType::Bool
        ));
        let cidr = RivetType::Unsupported {
            native_type: "cidr".into(),
            reason: String::new(),
        };
        assert!(!override_is_read(
            SourceType::Postgres,
            "cidr",
            &cidr,
            &RivetType::Uuid
        ));
        assert!(!override_is_read(
            SourceType::Mysql,
            "datetime",
            &RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None
            },
            &RivetType::Date
        ));
    }

    fn ts(unit: TimeUnit, utc: bool) -> RivetType {
        RivetType::Timestamp {
            unit,
            timezone: utc.then(|| "UTC".into()),
        }
    }

    #[test]
    fn mysql_reads_a_date_and_a_datetime_as_the_stamps_and_text_it_can_build() {
        let us = |utc| ts(TimeUnit::Microsecond, utc);
        let read = [
            ("date", RivetType::Date, RivetType::Date),
            ("date", RivetType::Date, us(false)),
            ("date", RivetType::Date, us(true)),
            ("date", RivetType::Date, RivetType::Text),
            ("datetime", us(false), us(true)),
            ("datetime", us(true), us(false)),
            ("datetime", us(false), RivetType::Text),
        ];
        for (native, src, tgt) in read {
            assert!(
                override_is_read(SourceType::Mysql, native, &src, &tgt),
                "mysql {native} -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn a_type_whose_text_is_never_json_is_not_read_as_json_on_every_engine() {
        let us = |utc| ts(TimeUnit::Microsecond, utc);
        let never = [
            RivetType::Date,
            RivetType::Time {
                unit: TimeUnit::Microsecond,
            },
            us(false),
            us(true),
            ts(TimeUnit::Nanosecond, false),
            ts(TimeUnit::Nanosecond, true),
            RivetType::Uuid,
            RivetType::Interval,
        ];
        for e in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
            SourceType::Mongo,
        ] {
            for src in &never {
                assert!(
                    !override_is_read(e, "native", src, &RivetType::Json),
                    "{e:?} {} -> json",
                    src.label()
                );
            }
        }
    }

    fn unmapped(native: &str) -> RivetType {
        RivetType::Unsupported {
            native_type: native.into(),
            reason: PG_UNMAPPED_REASON.into(),
        }
    }

    #[test]
    fn an_unmapped_type_whose_text_is_never_json_is_not_read_as_json_on_every_engine() {
        for e in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
            SourceType::Mongo,
        ] {
            for native in NEVER_JSON_NATIVE {
                let src = unmapped(native);
                assert!(
                    !override_is_read(e, native, &src, &RivetType::Json),
                    "{e:?} {native} -> json"
                );
                assert!(is_never_json_type(&src), "{native}");
            }
        }
    }

    #[test]
    fn a_never_json_name_under_another_engines_reason_is_not_classified() {
        for reason in [
            "no Rivet mapping for this MySQL type",
            "no Rivet mapping for this SQL Server type",
            "no mapping",
            "",
        ] {
            for native in NEVER_JSON_NATIVE {
                let src = RivetType::Unsupported {
                    native_type: (*native).into(),
                    reason: reason.into(),
                };
                assert!(!is_never_json_type(&src), "{native} under `{reason}`");
            }
        }
    }

    #[test]
    fn a_composite_is_never_json_whatever_it_is_named() {
        let pair = RivetType::Unsupported {
            native_type: "my_pair".into(),
            reason: PG_COMPOSITE_REASON.into(),
        };
        assert!(is_never_json_type(&pair));
        assert!(!override_is_read(
            SourceType::Postgres,
            "my_pair",
            &pair,
            &RivetType::Json
        ));
        assert!(override_is_read(
            SourceType::Postgres,
            "my_pair",
            &pair,
            &RivetType::Text
        ));
        assert!(!is_never_json_type(&unmapped("my_pair")));
    }

    #[test]
    fn an_unmapped_type_whose_text_can_be_json_keeps_every_pair_it_read() {
        let pairs = [
            RivetType::Text,
            RivetType::String,
            RivetType::Json,
            RivetType::Binary,
        ];
        for native in [
            "jsonpath",
            "numrange",
            "tsrange",
            "tstzrange",
            "int4multirange",
            "xid",
            "xid8",
            "bit",
            "char",
            "regtype",
            "unknown",
            "numeric",
        ] {
            let src = unmapped(native);
            assert!(!is_never_json_type(&src), "{native}");
            for t in &pairs {
                let want = matches!(t, RivetType::Text | RivetType::String | RivetType::Json);
                assert_eq!(
                    override_is_read(SourceType::Postgres, native, &src, t),
                    want,
                    "{native} -> {}",
                    t.label()
                );
            }
        }
    }

    #[test]
    fn an_unmapped_never_json_type_still_reads_as_text_and_its_json_refusal_names_that_remedy() {
        let inet = unmapped("inet");
        assert!(override_is_read(
            SourceType::Postgres,
            "inet",
            &inet,
            &RivetType::Text
        ));
        assert!(override_is_read(
            SourceType::Postgres,
            "inet",
            &inet,
            &RivetType::String
        ));
        assert!(!override_is_read(
            SourceType::Postgres,
            "inet",
            &inet,
            &RivetType::Uuid
        ));
        assert_eq!(
            refusal_message(SourceType::Postgres, "v", "inet", &inet, &RivetType::Json),
            "column `v` is inet (read as unsupported(inet)) and `columns:` declares it json — Postgres does not convert that pair, and its text is never JSON. Instead: declare `v: text` to deliver the column as text, or remove the override."
        );
    }

    #[test]
    fn an_xml_document_is_not_read_as_json_on_postgresql_and_oracle_and_is_read_as_text() {
        let xml = |native: &str| RivetType::Unsupported {
            native_type: native.into(),
            reason: "no mapping".into(),
        };
        for (engine, native) in [
            (SourceType::Postgres, "xml"),
            (SourceType::Oracle, "xmltype"),
            (SourceType::Oracle, "XMLTYPE"),
            (SourceType::Oracle, "object"),
        ] {
            let src = xml(native);
            assert!(
                !override_is_read(engine, native, &src, &RivetType::Json),
                "{engine:?} {native} -> json"
            );
            assert!(
                override_is_read(engine, native, &src, &RivetType::Text),
                "{engine:?} {native} -> text"
            );
        }
        assert!(
            !override_is_read(
                SourceType::Oracle,
                "object",
                &RivetType::String,
                &RivetType::Json
            ),
            "an Oracle XMLTYPE re-read as text is still an XML document"
        );
        assert!(
            override_is_read(
                SourceType::Oracle,
                "clob",
                &RivetType::String,
                &RivetType::Json
            ),
            "an Oracle CLOB is not an XML document"
        );
    }

    #[test]
    fn an_xml_refusal_names_the_text_remedy_and_says_its_text_is_never_json() {
        for (engine, native) in [
            (SourceType::Postgres, "xml"),
            (SourceType::Oracle, "xmltype"),
        ] {
            let src = RivetType::Unsupported {
                native_type: native.into(),
                reason: "no mapping".into(),
            };
            let said = refusal_message(engine, "doc", native, &src, &RivetType::Json);
            assert!(
                said.ends_with(
                    "and its text is never JSON. Instead: declare `doc: text` to deliver the column as text, or remove the override."
                ),
                "{engine:?}: {said}"
            );
        }
    }

    #[test]
    fn the_pairs_next_to_an_xml_document_keep_the_answer_main_gave() {
        let text_like = [
            (SourceType::Postgres, "text", RivetType::Text),
            (SourceType::Postgres, "varchar", RivetType::String),
            (SourceType::Postgres, "jsonb", RivetType::Json),
            (SourceType::Mssql, "nvarchar", RivetType::String),
            (SourceType::Oracle, "clob", RivetType::Text),
            (SourceType::Oracle, "varchar2", RivetType::String),
            (SourceType::Mysql, "longtext", RivetType::Text),
        ];
        for (engine, native, src) in text_like {
            assert!(
                override_is_read(engine, native, &src, &RivetType::Json),
                "{engine:?} {native} -> json"
            );
        }
    }

    #[test]
    fn a_json_override_routes_to_the_table_over_an_xml_document_and_bytes_on_the_cdc_legs() {
        let mapping = |native: &str, t: RivetType| {
            crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple("v", native.to_string(), true),
                t,
            )
        };
        let unsupported = RivetType::Unsupported {
            native_type: "xml".into(),
            reason: "no mapping".into(),
        };
        for (native, t) in [
            ("xml", unsupported.clone()),
            ("XMLTYPE", unsupported),
            ("bytea", RivetType::Binary),
            ("varbinary", RivetType::Binary),
        ] {
            assert!(is_never_json_mapping(None, &mapping(native, t)), "{native}");
        }
        for (native, t) in [
            ("text", RivetType::Text),
            ("int4", RivetType::Int32),
            (
                "numeric",
                RivetType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            ("jsonb", RivetType::Json),
        ] {
            assert!(
                !is_never_json_mapping(None, &mapping(native, t)),
                "{native}"
            );
        }
    }

    #[test]
    fn sql_server_refuses_json_over_xml_a_clr_udt_and_a_sql_variant_and_names_the_text_remedy() {
        for native in ["xml", "udt", "ssvariant", "XML", "Udt"] {
            let src = RivetType::String;
            assert!(
                !override_is_read(SourceType::Mssql, native, &src, &RivetType::Json),
                "{native} json"
            );
            let said = refusal_message(SourceType::Mssql, "v", native, &src, &RivetType::Json);
            assert!(said.contains("and its text is never JSON"), "{said}");
            assert!(
                said.contains("declare `v: text` to deliver the column as text"),
                "{said}"
            );
            for tgt in [RivetType::String, RivetType::Text, RivetType::Uuid] {
                assert!(
                    override_is_read(SourceType::Mssql, native, &src, &tgt),
                    "{native} {}",
                    tgt.label()
                );
            }
        }
    }

    #[test]
    fn a_json_override_over_text_that_can_hold_json_is_read_where_main_read_it() {
        for native in [
            "nvarchar", "varchar", "nchar", "char", "text", "ntext", "xmlx", "udtx",
        ] {
            assert!(
                override_is_read(
                    SourceType::Mssql,
                    native,
                    &RivetType::String,
                    &RivetType::Json
                ),
                "{native}"
            );
        }
        for engine in [SourceType::Postgres, SourceType::Mysql, SourceType::Oracle] {
            for native in ["xml", "udt", "ssvariant"] {
                if native == "xml" && matches!(engine, SourceType::Postgres | SourceType::Oracle) {
                    continue;
                }
                assert_eq!(
                    override_is_read(engine, native, &RivetType::String, &RivetType::Json),
                    override_is_read(engine, "text", &RivetType::String, &RivetType::Json),
                    "{engine:?} {native}"
                );
            }
        }
    }

    #[test]
    fn a_json_refusal_names_the_text_remedy_and_not_the_null_it_never_writes() {
        let text = refusal_message(
            SourceType::Mysql,
            "created",
            "datetime",
            &us_stamp(),
            &RivetType::Json,
        );
        assert_eq!(
            text,
            "column `created` is datetime (read as timestamp(microsecond)) and `columns:` declares it json — Mysql does \
             not convert that pair, and its text is never JSON. Instead: declare `created: text` to deliver the \
             column as text, or remove the override."
        );
    }

    #[test]
    fn a_json_refusal_names_the_text_remedy_only_where_both_cdc_legs_spell_it_alike() {
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        let named = |engine, native: &str, detected: &RivetType| {
            refusal_message(engine, "v", native, detected, &RivetType::Json)
                .contains("declare `v: text`")
        };
        for (native, src) in [
            ("date", RivetType::Date),
            ("time", time),
            ("timestamp", us_stamp()),
            ("timestamptz", ts(TimeUnit::Microsecond, true)),
        ] {
            assert!(
                !named(SourceType::Postgres, native, &src),
                "postgres {native}"
            );
        }
        for (native, src) in [
            ("datetime2", us_stamp()),
            ("datetime2", ts(TimeUnit::Nanosecond, false)),
            ("datetimeoffset", ts(TimeUnit::Microsecond, true)),
            ("datetimeoffset", ts(TimeUnit::Nanosecond, true)),
        ] {
            assert!(!named(SourceType::Mssql, native, &src), "mssql {native}");
        }
        assert!(named(SourceType::Postgres, "uuid", &RivetType::Uuid));
        assert!(named(
            SourceType::Postgres,
            "interval",
            &RivetType::Interval
        ));
        assert!(named(SourceType::Mysql, "datetime", &us_stamp()));
        assert!(named(SourceType::Oracle, "TIMESTAMP", &us_stamp()));
    }

    #[test]
    fn a_json_refusal_over_a_never_json_type_without_the_text_remedy_says_remove_the_override() {
        for (engine, native, src) in [
            (SourceType::Postgres, "date", RivetType::Date),
            (SourceType::Mssql, "datetime2", us_stamp()),
            (
                SourceType::Mssql,
                "datetimeoffset",
                ts(TimeUnit::Microsecond, true),
            ),
        ] {
            let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
            assert!(
                said.ends_with("and its text is never JSON. Instead: remove the override."),
                "{engine:?} {native}: {said}"
            );
            assert!(!said.contains("CAST"), "{engine:?} {native}: {said}");
        }
    }

    #[test]
    fn a_json_refusal_over_a_type_text_cannot_replace_keeps_the_generic_remedy() {
        let text = refusal_message(
            SourceType::Postgres,
            "payload",
            "bytea",
            &RivetType::Binary,
            &RivetType::Json,
        );
        assert_eq!(
            text,
            "column `payload` is bytea (read as binary) and `columns:` declares it json — Postgres does \
             not convert that pair, and writing it as NULL would lose every value. Remove the override, or CAST the \
             column to the declared type in the export's `query:` (a `mode: cdc` export has no `query:`: remove the override)."
        );
    }

    #[test]
    fn a_json_override_over_raw_bytes_or_a_bit_is_refused_on_mysql_and_oracle() {
        let bytes = [
            (SourceType::Mysql, "bit(1)", RivetType::Bool),
            (SourceType::Mysql, "bit", RivetType::Int64),
            (SourceType::Mysql, "bit", RivetType::UInt64),
            (SourceType::Mysql, "binary", RivetType::Binary),
            (SourceType::Mysql, "varbinary", RivetType::Binary),
            (SourceType::Mysql, "blob", RivetType::Binary),
            (SourceType::Mysql, "tinyblob", RivetType::Binary),
            (SourceType::Oracle, "RAW", RivetType::Binary),
            (SourceType::Oracle, "BLOB", RivetType::Binary),
        ];
        for (engine, native, src) in bytes {
            assert!(
                !override_is_read(engine, native, &src, &RivetType::Json),
                "{engine:?} {native} json"
            );
            assert!(
                override_is_read(engine, native, &src, &RivetType::Text),
                "{engine:?} {native} text"
            );
            let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
            assert!(said.contains("and its text is never JSON"), "{said}");
        }
    }

    #[test]
    fn a_json_override_over_bytes_or_a_bit_keeps_its_answer_where_main_gave_it() {
        for (engine, native, src) in [
            (SourceType::Postgres, "bytea", RivetType::Binary),
            (SourceType::Mssql, "varbinary", RivetType::Binary),
            (SourceType::Mssql, "binary", RivetType::Binary),
            (SourceType::Mssql, "image", RivetType::Binary),
            (SourceType::Mssql, "bit", RivetType::Bool),
        ] {
            assert!(
                !override_is_read(engine, native, &src, &RivetType::Json),
                "{engine:?} {native}"
            );
            let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
            assert!(
                said.contains("and writing it as NULL would lose every value"),
                "{engine:?} {native}: {said}"
            );
            assert!(!said.contains("never JSON"), "{engine:?} {native}: {said}");
        }
        for (native, src) in [
            ("varchar", RivetType::String),
            ("text", RivetType::Text),
            ("json", RivetType::Json),
            ("enum", RivetType::String),
        ] {
            assert!(
                override_is_read(SourceType::Mysql, native, &src, &RivetType::Json),
                "mysql {native}"
            );
        }
        assert!(override_is_read(
            SourceType::Oracle,
            "CLOB",
            &RivetType::String,
            &RivetType::Json
        ));
    }

    /// A text remedy is printed for the byte columns no CDC stream reaches or whose legs spell alike, and withheld for a MySQL BIT and an Oracle RAW.
    #[test]
    fn the_text_remedy_is_withheld_only_where_the_cdc_legs_spell_the_text_differently() {
        let remedy = |engine: SourceType, native: &str, src: &RivetType| {
            refusal_message(engine, "v", native, src, &RivetType::Json)
                .contains("declare `v: text` to deliver the column as text")
        };
        assert!(!remedy(SourceType::Mysql, "bit(1)", &RivetType::Bool));
        assert!(!remedy(SourceType::Mysql, "bit(8)", &RivetType::Int64));
        assert!(remedy(SourceType::Mysql, "varbinary", &RivetType::Binary));
        assert!(remedy(SourceType::Mysql, "blob", &RivetType::Binary));
        assert!(!remedy(SourceType::Oracle, "RAW", &RivetType::Binary));
        assert!(remedy(SourceType::Oracle, "BLOB", &RivetType::Binary));
        assert!(remedy(SourceType::Oracle, "LONG RAW", &RivetType::Binary));
        assert!(remedy(SourceType::Mysql, "date", &RivetType::Date));
    }

    /// The CDC routing names bytes on every engine and a bit on MySQL only.
    #[test]
    fn the_cdc_routing_names_bytes_on_every_engine_and_a_bit_on_mysql_only() {
        let m = |native: &str, t: RivetType| {
            crate::types::TypeMapping::from_source(
                &crate::types::SourceColumn::simple("v", native, true),
                t,
            )
        };
        let bytes = m("varbinary", RivetType::Binary);
        let bit = m("bit", RivetType::Bool);
        for engine in [
            Some(SourceType::Mysql),
            Some(SourceType::Oracle),
            Some(SourceType::Mssql),
            Some(SourceType::Postgres),
            Some(SourceType::Mongo),
            None,
        ] {
            assert!(is_never_json_mapping(engine, &bytes), "{engine:?}");
            assert_eq!(
                is_never_json_mapping(engine, &bit),
                engine == Some(SourceType::Mysql),
                "{engine:?} bit"
            );
        }
    }

    fn us_stamp() -> RivetType {
        ts(TimeUnit::Microsecond, false)
    }

    #[test]
    fn mysql_refuses_a_stamp_or_date_override_it_cannot_build() {
        let us = |utc| ts(TimeUnit::Microsecond, utc);
        let ns = |utc| ts(TimeUnit::Nanosecond, utc);
        let refused = [
            ("date", RivetType::Date, RivetType::Int64),
            ("date", RivetType::Date, ns(false)),
            ("datetime", us(false), RivetType::Date),
            ("datetime", us(false), ns(false)),
            ("datetime", us(false), ns(true)),
            ("datetime", us(true), ns(true)),
            ("datetime", us(false), RivetType::Int64),
        ];
        for (native, src, tgt) in refused {
            assert!(
                !override_is_read(SourceType::Mysql, native, &src, &tgt),
                "mysql {native} -> {}",
                tgt.label()
            );
        }
    }

    fn unsupported(native: &str) -> RivetType {
        RivetType::Unsupported {
            native_type: native.into(),
            reason: "no mapping".into(),
        }
    }

    #[test]
    fn mysql_reads_a_spatial_column_as_text_or_bytes_only() {
        let geometry = unsupported("geometry");
        for tgt in [RivetType::Text, RivetType::String, RivetType::Binary] {
            assert!(
                override_is_read(SourceType::Mysql, "geometry", &geometry, &tgt),
                "mysql geometry -> {}",
                tgt.label()
            );
        }
        for tgt in [
            RivetType::Json,
            RivetType::Int64,
            RivetType::Float64,
            RivetType::Bool,
            RivetType::Date,
            RivetType::Uuid,
        ] {
            assert!(
                !override_is_read(SourceType::Mysql, "geometry", &geometry, &tgt),
                "mysql geometry -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn a_spatial_refusal_names_the_wkb_hex_remedy_and_no_other_refusal_does() {
        let geometry = unsupported("geometry");
        let spatial = refusal_message(
            SourceType::Mysql,
            "g",
            "GEOMETRY",
            &geometry,
            &RivetType::Json,
        );
        assert!(
            spatial.contains(
                "Instead: declare `text` (the standard WKB as lowercase hex, the form an \
                 undeclared column has) or `binary` (MySQL's internal bytes), or remove the override."
            ),
            "{spatial}"
        );
        assert!(!spatial.contains("NULL"), "{spatial}");
        for (engine, native, detected) in [
            (SourceType::Mysql, "bigint", RivetType::Int64),
            (SourceType::Mssql, "geometry", unsupported("geometry")),
            (SourceType::Postgres, "geometry", unsupported("geometry")),
        ] {
            let other = refusal_message(engine, "c", native, &detected, &RivetType::Json);
            assert!(
                other.contains("CAST the column"),
                "{engine:?} {native}: {other}"
            );
            assert!(
                !other.contains("lowercase hex"),
                "{engine:?} {native}: {other}"
            );
            assert!(
                other.contains("writing it as NULL would lose every value"),
                "{other}"
            );
        }
    }

    #[test]
    fn a_column_of_no_mapping_that_is_not_mysql_spatial_keeps_the_override_it_was_read_under() {
        let other = unsupported("other");
        assert!(override_is_read(
            SourceType::Mysql,
            "year",
            &other,
            &RivetType::Json
        ));
        assert!(override_is_read(
            SourceType::Mssql,
            "geometry",
            &other,
            &RivetType::Json
        ));
        assert!(override_is_read(
            SourceType::Postgres,
            "geometry",
            &unsupported("geometry"),
            &RivetType::Json
        ));
        assert!(!override_is_read(
            SourceType::Postgres,
            "geometry",
            &unsupported("geometry"),
            &RivetType::Int64
        ));
    }

    #[test]
    fn a_native_name_is_classified_once_whatever_its_case() {
        for native in ["money", "MONEY", "Money4", "smallmoney"] {
            assert!(
                override_is_read(SourceType::Mssql, native, &dec(19, 4), &RivetType::Float64),
                "{native}"
            );
        }
        for native in ["decimal", "moneyx", "xmoney", "money "] {
            assert!(
                !override_is_read(SourceType::Mssql, native, &dec(19, 4), &RivetType::Float64),
                "{native}"
            );
        }
        for native in ["NUMBER(9)", "number(9)", "Number", "numbers"] {
            assert!(
                override_is_read(
                    SourceType::Oracle,
                    native,
                    &RivetType::Int32,
                    &RivetType::Int64
                ),
                "{native}"
            );
        }
        for native in ["INTEGER", "numb", "xnumber"] {
            assert!(
                !override_is_read(
                    SourceType::Oracle,
                    native,
                    &RivetType::Int32,
                    &RivetType::Int64
                ),
                "{native}"
            );
        }
        for native in ["bit", "BIT", "Bit(1)", "bit(64)"] {
            assert!(
                !override_is_read(
                    SourceType::Mysql,
                    native,
                    &RivetType::Int64,
                    &RivetType::Bool
                ),
                "{native}"
            );
            assert!(
                !override_is_read(
                    SourceType::Mysql,
                    native,
                    &RivetType::Bool,
                    &RivetType::Int16
                ),
                "{native}"
            );
        }
        for native in ["bi", "tinyint", "xbit"] {
            assert!(
                override_is_read(
                    SourceType::Mysql,
                    native,
                    &RivetType::Int64,
                    &RivetType::Bool
                ),
                "{native}"
            );
            assert!(
                override_is_read(
                    SourceType::Mysql,
                    native,
                    &RivetType::Bool,
                    &RivetType::Int16
                ),
                "{native}"
            );
        }
    }

    #[test]
    fn a_nanosecond_stamp_is_never_read_as_the_other_zone_on_any_engine() {
        for e in ENGINES {
            let ns = |utc| ts(TimeUnit::Nanosecond, utc);
            assert!(
                !override_is_read(e, "datetime2", &ns(false), &ns(true)),
                "{e:?}"
            );
            assert!(
                !override_is_read(e, "datetime2", &ns(true), &ns(false)),
                "{e:?}"
            );
            assert!(
                override_is_read(e, "datetime2", &ns(false), &ns(false)),
                "{e:?}"
            );
            assert!(
                override_is_read(e, "datetime2", &ns(true), &ns(true)),
                "{e:?}"
            );
        }
    }

    /// Only a PostgreSQL date, time, timestamp or array declared text is a server text projection.
    #[test]
    fn a_server_text_projection_is_postgres_temporal_or_array_declared_text_only() {
        let ts = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let list = RivetType::List {
            inner: Box::new(RivetType::Int32),
        };
        for src in [RivetType::Date, ts.clone(), list] {
            for tgt in [RivetType::String, RivetType::Text] {
                assert!(is_server_text_projection(SourceType::Postgres, &src, &tgt));
                for other in ENGINES.into_iter().filter(|e| *e != SourceType::Postgres) {
                    assert!(!is_server_text_projection(other, &src, &tgt), "{other:?}");
                }
            }
            assert!(!is_server_text_projection(
                SourceType::Postgres,
                &src,
                &RivetType::Json
            ));
        }
        for src in [RivetType::Int32, RivetType::String, RivetType::Uuid] {
            assert!(!is_server_text_projection(
                SourceType::Postgres,
                &src,
                &RivetType::Text
            ));
        }
    }

    /// The first detected column declared text over a PostgreSQL date, time, timestamp or array is named, and nothing else is.
    #[test]
    fn server_text_declared_names_the_first_declared_projection_only() {
        use crate::types::{SourceColumn, TypeMapping};
        let col = |name: &str, native: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, true), t)
        };
        let detected = vec![
            col("id", "int4", RivetType::Int32),
            col("d", "date", RivetType::Date),
            col("t", "timestamp", RivetType::Date),
        ];
        let text = |names: &[&str]| -> ColumnOverrides {
            names
                .iter()
                .map(|n| (n.to_string(), RivetType::String))
                .collect()
        };
        let named = |engine, declared: &ColumnOverrides| {
            server_text_declared(engine, &detected, declared).map(|m| m.column_name.as_str())
        };
        assert_eq!(
            named(SourceType::Postgres, &text(&["id", "t", "d"])),
            Some("d")
        );
        assert_eq!(named(SourceType::Postgres, &text(&["t"])), Some("t"));
        assert_eq!(named(SourceType::Postgres, &text(&["id"])), None);
        assert_eq!(named(SourceType::Postgres, &text(&["absent"])), None);
        assert_eq!(named(SourceType::Postgres, &ColumnOverrides::new()), None);
        assert_eq!(named(SourceType::Mysql, &text(&["d"])), None);
    }
}
