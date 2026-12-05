//! The override compatibility table: for one engine, may a `columns:` override retype a column it did not autodetect.

use super::kind::CommonKind;
use super::{ColumnOverrides, RivetType, TimeUnit};
use crate::error::{Result, codes};

/// The source engine whose override list is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Engine {
    Postgres,
    Mysql,
    Mssql,
    #[cfg_attr(not(feature = "oracle"), allow(dead_code))]
    Oracle,
    Mongo,
}

impl From<crate::config::SourceType> for Engine {
    /// The engine of a configured source type.
    fn from(t: crate::config::SourceType) -> Self {
        use crate::config::SourceType as S;
        match t {
            S::Postgres => Self::Postgres,
            S::Mysql => Self::Mysql,
            S::Mssql => Self::Mssql,
            S::Oracle => Self::Oracle,
            S::Mongo => Self::Mongo,
        }
    }
}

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

fn decimal_fits(engine: Engine, tgt: &RivetType) -> bool {
    match (engine, tgt) {
        (_, RivetType::Decimal { scale, .. }) if *scale < 0 => false,
        (Engine::Mssql | Engine::Oracle, RivetType::Decimal { precision, .. }) => *precision <= 38,
        _ => true,
    }
}

/// The whole numbers a column of `engine` declared `native` and read as `src` holds, as an inclusive range (an Oracle `number(p,0)` holds p digits, a MySQL integer its own size), `None` for a column that is not whole numbers.
fn whole_range(engine: Engine, native: &str, src: &RivetType) -> Option<(i128, i128)> {
    let nines = |digits: u32| 10_i128.checked_pow(digits).map_or(i128::MAX, |n| n - 1);
    let by_type = match src {
        RivetType::Bool => return Some((0, 1)),
        RivetType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        RivetType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        RivetType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        RivetType::UInt64 => (0, u64::MAX.into()),
        RivetType::Decimal {
            precision,
            scale: 0,
        } => (-nines(u32::from(*precision)), nines(u32::from(*precision))),
        _ => return None,
    };
    let native = native.to_ascii_lowercase();
    let by_native = match engine {
        Engine::Oracle => oracle_number_digits(&native).map(|d| (-nines(d), nines(d))),
        Engine::Mysql => mysql_integer_range(&native),
        Engine::Mssql => mssql_integer_range(&native),
        _ => None,
    };
    Some(by_native.unwrap_or(by_type))
}

/// The range of a MySQL integer column by its own name, `None` for any other type.
fn mysql_integer_range(native: &str) -> Option<(i128, i128)> {
    let (name, unsigned) = match native.strip_suffix(" unsigned") {
        Some(name) => (name, true),
        None => (native, false),
    };
    let bits: u32 = match name {
        "tinyint" => 8,
        "smallint" => 16,
        "mediumint" => 24,
        "int" => 32,
        _ => return None,
    };
    Some(if unsigned {
        (0, (1_i128 << bits) - 1)
    } else {
        (-(1_i128 << (bits - 1)), (1_i128 << (bits - 1)) - 1)
    })
}

/// The range of a SQL Server integer column by its own name, `None` for any other type.
fn mssql_integer_range(native: &str) -> Option<(i128, i128)> {
    Some(match native {
        "tinyint" | "int1" => (0, u8::MAX.into()),
        "smallint" | "int2" => (i16::MIN.into(), i16::MAX.into()),
        "int" | "int4" => (i32::MIN.into(), i32::MAX.into()),
        "bigint" | "int8" => (i64::MIN.into(), i64::MAX.into()),
        _ => return None,
    })
}

/// The precision of an Oracle `number(p,0)` native type, `None` for any other.
fn oracle_number_digits(native: &str) -> Option<u32> {
    let inner = native.strip_prefix("number(")?.strip_suffix(')')?;
    let (precision, scale) = inner.split_once(',')?;
    (scale.trim() == "0")
        .then(|| precision.trim().parse().ok())
        .flatten()
}

/// The whole numbers a column declared `tgt` holds exactly, as an inclusive range, `None` for a declaration that no whole number overflows.
fn exact_capacity(tgt: &RivetType) -> Option<(i128, i128)> {
    match tgt {
        RivetType::Bool => Some((0, 1)),
        RivetType::Int16 => Some((i16::MIN.into(), i16::MAX.into())),
        RivetType::Int32 => Some((i32::MIN.into(), i32::MAX.into())),
        RivetType::Int64 => Some((i64::MIN.into(), i64::MAX.into())),
        RivetType::UInt64 => Some((0, u64::MAX.into())),
        RivetType::Float32 => Some((-(1 << 24), 1 << 24)),
        RivetType::Float64 => Some((-(1 << 53), 1 << 53)),
        RivetType::Decimal { precision, scale } => {
            let whole = u32::from(*precision).saturating_sub(u32::try_from(*scale).ok()?);
            let top = 10_i128.checked_pow(whole).map_or(i128::MAX, |n| n - 1);
            Some((-top, top))
        }
        _ => None,
    }
}

/// Whether every value of a decimal column fits a decimal declaration: no digit of the fraction is cut and no digit of the whole part is lost.
fn decimal_holds(src: &RivetType, tgt: &RivetType) -> bool {
    match (src, tgt) {
        (
            RivetType::Decimal {
                precision: p,
                scale: s,
            },
            RivetType::Decimal {
                precision: tp,
                scale: ts,
            },
        ) => ts >= s && i16::from(*tp) - i16::from(*ts) >= i16::from(*p) - i16::from(*s),
        _ => true,
    }
}

/// Whether every value of a `src` column fits a `tgt` declaration: false for a whole number the declaration cannot hold, a decimal rescaled to fewer digits, and a date-time under `date`.
fn holds_every_value(engine: Engine, native: &str, src: &RivetType, tgt: &RivetType) -> bool {
    match (kind_of(src), kind_of(tgt)) {
        (Dec, _) if is_unsized_decimal(native) => true,
        (I64, _) if is_unsized_integer(native) => true,
        (Naive | Utc | NaiveNs | UtcNs, Date) => false,
        (Dec, Dec) => decimal_holds(src, tgt),
        _ => match (whole_range(engine, native, src), exact_capacity(tgt)) {
            (Some((lo, hi)), Some((min, max))) => min <= lo && hi <= max,
            _ => true,
        },
    }
}

/// Whether a `src` column declared `tgt` is refused by its types alone, because some value of the column does not fit the declaration.
pub(crate) fn is_decided_by_type(
    engine: Engine,
    native: &str,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    !holds_every_value(engine, native, src, tgt)
}

/// Whether `native` is a SQL Server decimal read off the wire, whose precision and scale the wire does not carry: its type claims `decimal(38,0)` whatever the column holds.
pub(crate) fn is_unsized_decimal(native: &str) -> bool {
    matches!(
        native.to_ascii_lowercase().as_str(),
        "decimaln" | "numericn"
    )
}

/// Whether `native` is a SQL Server nullable integer read off the wire, whose size the wire does not carry: it is read at 64 bits whether the column is `tinyint`, `smallint`, `int` or `bigint`.
pub(crate) fn is_unsized_integer(native: &str) -> bool {
    native.eq_ignore_ascii_case("intn")
}

/// Whether a pair the table admits still reads the value: any column declared `json` (a PostgreSQL `json` column too, which holds text the sink refuses), a text or binary column parsed to another kind, a SQL Server nullable integer under a decimal, a decimal read as a float, or a date-time at microseconds under a nanosecond timestamp, whose range is 1677 to 2262.
pub(crate) fn reads_values(engine: Engine, native: &str, src: &RivetType, tgt: &RivetType) -> bool {
    let (s, t) = (kind_of(src), kind_of(tgt));
    t == Json && engine == Engine::Postgres && native.eq_ignore_ascii_case("json")
        || src != tgt
            && (t == Json && s != Json
                || match s {
                    Text | Binary => t != Text,
                    I64 => is_unsized_integer(native) && t != Text,
                    Dec => matches!(t, F32 | F64) || is_unsized_decimal(native) && t != Text,
                    Naive | Utc => matches!(t, NaiveNs | UtcNs),
                    _ => false,
                })
}

/// Whether the pair narrows by type alone: a fraction into an integer, or a 64-bit or decimal number into a 32-bit float.
fn narrows(src: &RivetType, t: Kind) -> bool {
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
fn is_xml_document(engine: Engine, native: &str) -> bool {
    match engine {
        Engine::Postgres => is_xml_native(native),
        Engine::Oracle => is_xml_native(native) || native.eq_ignore_ascii_case("object"),
        _ => false,
    }
}

/// Whether a native type is `xml`, a CLR UDT (hex of its bytes) or `sql_variant` (whole: it holds any base type), refused by type, whatever the value.
fn is_opaque_text_native(native: &str) -> bool {
    native_class(native) == Native::OpaqueText
}

/// Whether a MySQL `bit` or a MySQL or Oracle binary column is delivered as raw bytes or a bit pattern, never JSON text.
fn is_never_json_bytes(engine: Engine, native: &str, t: &RivetType) -> bool {
    match engine {
        Engine::Mysql => kind_of(t) == Binary || native_class(native) == Native::Bit,
        Engine::Oracle => kind_of(t) == Binary,
        Engine::Postgres | Engine::Mssql | Engine::Mongo => false,
    }
}

/// Whether a column of `engine` read as `t` under native type `native` delivers text that is never JSON.
fn is_never_json_column(engine: Engine, native: &str, t: &RivetType) -> bool {
    is_never_json_type(t)
        || is_opaque_text_native(native)
        || is_xml_document(engine, native)
        || is_never_json_bytes(engine, native, t)
}

/// Whether a json override over this column mapping is the table's pair on the CDC legs: a never-JSON type, an `xml`, UDT, `sql_variant` or XMLTYPE, bytes on any engine, a MySQL `bit`, or a MySQL `TIME` delivered as duration text.
pub(crate) fn is_never_json_mapping(engine: Option<Engine>, m: &super::TypeMapping) -> bool {
    is_never_json_type(&m.rivet_type)
        || is_opaque_text_native(&m.source_native_type)
        || is_xml_native(&m.source_native_type)
        || (m.rivet_type == RivetType::Binary
            || engine == Some(Engine::Mysql) && native_class(&m.source_native_type) == Native::Bit)
            && seeded!("json-override-skips-bytes-routing", false, true)
        || m.delivery == super::Delivery::Text(super::TextForm::TimeBeyondDay)
}

/// Whether `engine` converts a column it autodetects as `src` (native type `native`) to the overridden `tgt`.
pub(crate) fn override_is_read(
    engine: Engine,
    native: &str,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    let (s, t) = (kind_of(src), kind_of(tgt));
    let class = native_class(native);
    let spatial = engine == Engine::Mysql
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
        && (engine == Engine::Mysql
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
        || s == Unsupported && engine != Engine::Postgres && !spatial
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
    if !decimal_fits(engine, tgt) || narrows(src, t) || !holds_every_value(engine, native, src, tgt)
    {
        return false;
    }
    if seeded!(
        "text-over-a-typed-column-refused",
        t == Text
            && matches!(
                (engine, s),
                (Engine::Postgres, Bool | I16 | I32 | I64) | (Engine::Mssql, I16 | I32 | I64 | Dec)
            ),
        false
    ) {
        return false;
    }
    match engine {
        Engine::Mysql => mysql_reads(class, s, t),
        Engine::Postgres => postgres_reads(s, t),
        Engine::Mssql => mssql_reads(class, s, t),
        Engine::Oracle => oracle_reads(class, s, t),
        Engine::Mongo => s == Json && t == Text,
    }
}

/// The type of `column`: its override when the table reads that pair, a coded refusal when it does not, else the autodetected type.
pub(crate) fn resolve_column(
    engine: Engine,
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
    engine: Engine,
    native: &str,
    src: &RivetType,
) -> bool {
    engine == Engine::Mssql && is_mssql_datetime(src)
        || is_server_text_projection(engine, src, &RivetType::Text)
        || engine == Engine::Mysql && native_class(native) == Native::Bit
        || engine == Engine::Oracle && kind_of(src) == Binary && native.eq_ignore_ascii_case("raw")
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
pub(crate) fn is_server_text_projection(engine: Engine, src: &RivetType, tgt: &RivetType) -> bool {
    engine == Engine::Postgres
        && matches!(kind_of(src), Date | Time | Naive | Utc | List)
        && !is_numeric_list(src)
        && kind_of(tgt) == Text
}

/// Whether `src` is a PostgreSQL `numeric[]`, whose text both CDC legs write as the server prints it.
fn is_numeric_list(src: &RivetType) -> bool {
    match src {
        RivetType::List { inner } => match &**inner {
            RivetType::Decimal { .. } => true,
            RivetType::Unsupported { native_type, .. } => native_type == "numeric",
            _ => false,
        },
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
                Engine::Mssql,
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
    engine: Engine,
    leg: CdcLeg<'_>,
    detected: &[crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Result<()> {
    let declared = match engine {
        Engine::Postgres => server_text_declared(engine, detected, overrides),
        Engine::Mssql => mssql_datetime_text_declared(detected, overrides),
        _ => None,
    };
    if let Some(m) = declared {
        return Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            two_spellings_message(engine, leg, m),
        ));
    }
    match (engine, leg, mssql_unread_text_declared(detected, overrides)) {
        (Engine::Mssql, CdcLeg::Stream, Some(m)) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(
                Engine::Mssql,
                &m.column_name,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            ),
        )),
        _ => Ok(()),
    }
}

/// The refusal text for a text declaration over a column the two CDC legs write in two spellings: the column, its native type, the leg and the remedy.
fn two_spellings_message(engine: Engine, leg: CdcLeg<'_>, m: &crate::types::TypeMapping) -> String {
    let column = &m.column_name;
    let native = match engine {
        Engine::Mssql => mssql_native_label(&m.source_native_type),
        _ => m.source_native_type.as_str(),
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
        (Engine::Mssql, wire @ ("datetime2" | "datetimeoffsetn")) => format!(
            "; if the column holds a value outside {}, declare `{column}: {}` instead, which delivers the full range at microseconds on both",
            crate::types::NANOSECOND_RANGE,
            if wire == "datetimeoffsetn" {
                "timestamp_tz"
            } else {
                "timestamp"
            }
        ),
        _ => String::new(),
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
    engine: Engine,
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

/// The select-list expression of `engine` whose result rivet maps to `target` over the integer or date-time column `column`, `None` where `engine` has no such expression or its cast clips a value in silence.
pub(crate) fn derive_expression(
    engine: Engine,
    column: &str,
    target: &RivetType,
) -> Option<String> {
    let c = column;
    match (engine, target) {
        (Engine::Postgres, RivetType::Bool) => Some(format!("{c} <> 0")),
        (Engine::Mssql, RivetType::Bool) => {
            Some(format!("CAST(CASE WHEN {c} <> 0 THEN 1 ELSE 0 END AS bit)"))
        }
        (Engine::Oracle, RivetType::Bool) => Some(format!(
            "CAST(CASE WHEN {c} <> 0 THEN 1 ELSE 0 END AS BOOLEAN)"
        )),
        (Engine::Postgres, RivetType::Int16) | (Engine::Mssql, RivetType::Int16) => {
            Some(format!("CAST({c} AS smallint)"))
        }
        (Engine::Postgres, RivetType::Int32) => Some(format!("CAST({c} AS integer)")),
        (Engine::Mssql, RivetType::Int32) => Some(format!("CAST({c} AS int)")),
        (Engine::Postgres | Engine::Mssql, RivetType::Int64) => {
            Some(format!("CAST({c} AS bigint)"))
        }
        (Engine::Oracle, RivetType::Int32) => Some(format!("CAST({c} AS NUMBER(9,0))")),
        (Engine::Oracle, RivetType::Int64) => Some(format!("CAST({c} AS NUMBER(18,0))")),
        (Engine::Postgres | Engine::Mysql | Engine::Mssql, RivetType::Date) => {
            Some(format!("CAST({c} AS DATE)"))
        }
        _ => None,
    }
}

/// The remedy for a pair refused because a value may not fit: keep the source's type, declare a decimal that holds every value, or derive the declared type in the query where the engine can.
fn keep_or_derive_remedy(
    engine: Engine,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> String {
    let wide = whole_range(engine, native, detected)
        .filter(|_| !matches!(detected, RivetType::Bool | RivetType::Decimal { .. }))
        .filter(|_| exact_capacity(target).is_some() && *target != RivetType::Bool)
        .map(|(lo, hi)| lo.unsigned_abs().max(hi.unsigned_abs()).to_string().len())
        .map_or(String::new(), |digits| {
            format!(", or declare `decimal({digits},0)`, which holds every value")
        });
    let derive = match derive_expression(engine, column, target) {
        Some(expr) => format!(
            "derive it in the export's `query:` with `{expr} AS {column}`{} (a `mode: cdc` export has no `query:`: remove the override)",
            if engine == Engine::Oracle && *target == RivetType::Bool {
                " (`AS BOOLEAN` needs Oracle 23ai or later)"
            } else {
                ""
            }
        ),
        None => format!(
            "{engine:?} has no query expression that returns that type{}; a `mode: cdc` export has no `query:` either",
            if matches!(
                target,
                RivetType::Float32 | RivetType::Float64 | RivetType::Decimal { .. }
            ) {
                " without rounding"
            } else {
                ""
            }
        ),
    };
    format!("Instead: keep the source's own type (remove the override){wide}; {derive}.")
}

/// The refusal text for a pair the table does not read: names the column, both types and the two remedies.
pub fn refusal_message(
    engine: Engine,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> String {
    let spatial = engine == Engine::Mysql && native_class(native) == Native::Spatial;
    let mysql_time = engine == Engine::Mysql
        && matches!(
            (detected, target),
            (RivetType::Time { .. }, RivetType::Time { .. })
        );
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
        _ if is_decided_by_type(engine, native, detected, target) => {
            keep_or_derive_remedy(engine, column, native, detected, target)
        }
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
    } else if is_decided_by_type(engine, native, detected, target) {
        "and a value of the column may not fit it, which rivet decides by the two types, never by the rows"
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
        for engine in [Engine::Mssql, Engine::Postgres] {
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
            assert!(!override_is_read(Engine::Mysql, "time", &us, &target));
            assert_eq!(
                refusal_message(Engine::Mysql, "c", "time", &us, &target),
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

    const ENGINES: [Engine; 5] = [
        Engine::Postgres,
        Engine::Mysql,
        Engine::Mssql,
        Engine::Oracle,
        Engine::Mongo,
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
                override_is_read(Engine::Postgres, native, &src, &RivetType::String),
                "{native}"
            );
            assert!(
                !override_is_read(Engine::Postgres, native, &src, &RivetType::Json),
                "{native} json"
            );
            assert!(
                !override_is_read(Engine::Postgres, native, &src, &RivetType::Int64),
                "{native} int"
            );
        }
        assert!(!override_is_read(
            Engine::Postgres,
            "date",
            &RivetType::Date,
            &ts(None)
        ));
        assert!(!override_is_read(
            Engine::Postgres,
            "time",
            &time,
            &RivetType::Date
        ));
        assert!(!override_is_read(
            Engine::Mssql,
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
            (Engine::Postgres, "bool", RivetType::Bool),
            (Engine::Postgres, "int2", RivetType::Int16),
            (Engine::Postgres, "int4", RivetType::Int32),
            (Engine::Postgres, "int8", RivetType::Int64),
            (Engine::Postgres, "oid", RivetType::Int64),
            (Engine::Postgres, "rivet_posint", RivetType::Int32),
            (Engine::Mssql, "bigint", RivetType::Int64),
            (Engine::Mssql, "int", RivetType::Int32),
            (Engine::Mssql, "smallint", RivetType::Int16),
            (Engine::Mssql, "tinyint", RivetType::Int16),
            (Engine::Mssql, "decimal", decimal(18, 4)),
            (Engine::Mssql, "money", decimal(19, 4)),
            (Engine::Mssql, "smallmoney", decimal(10, 4)),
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
            (Engine::Postgres, "bytea", RivetType::Binary),
            (Engine::Postgres, "float4", RivetType::Float32),
            (Engine::Postgres, "float8", RivetType::Float64),
            (Engine::Mssql, "bitn", RivetType::Bool),
            (Engine::Mssql, "float8", RivetType::Float64),
            (Engine::Mssql, "float4", RivetType::Float32),
            (Engine::Mssql, "timen", time),
            (Engine::Mssql, "bigbinary", RivetType::Binary),
            (Engine::Mssql, "bigvarbin", RivetType::Binary),
            (Engine::Mssql, "image", RivetType::Binary),
        ];
        for (engine, native, src) in refused {
            assert!(
                !override_is_read(engine, native, &src, &RivetType::String),
                "{engine:?} {native}"
            );
        }
        let neighbours = [
            (
                Engine::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Json,
                false,
            ),
            (
                Engine::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Float64,
                false,
            ),
            (
                Engine::Postgres,
                "int4",
                RivetType::Int32,
                RivetType::Int64,
                true,
            ),
            (
                Engine::Postgres,
                "bool",
                RivetType::Bool,
                RivetType::Int64,
                false,
            ),
            (
                Engine::Postgres,
                "bool",
                RivetType::Bool,
                RivetType::Json,
                false,
            ),
            (
                Engine::Postgres,
                "numeric",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                Engine::Postgres,
                "numeric",
                decimal(18, 4),
                RivetType::Json,
                true,
            ),
            (
                Engine::Mssql,
                "int",
                RivetType::Int32,
                RivetType::Json,
                false,
            ),
            (
                Engine::Mssql,
                "int",
                RivetType::Int32,
                RivetType::Int64,
                false,
            ),
            (Engine::Mssql, "int", RivetType::Int32, decimal(18, 4), true),
            (
                Engine::Mssql,
                "bigint",
                RivetType::Int64,
                decimal(23, 4),
                true,
            ),
            (
                Engine::Mssql,
                "decimal",
                decimal(18, 4),
                RivetType::Json,
                false,
            ),
            (
                Engine::Mssql,
                "decimal",
                decimal(18, 4),
                RivetType::Float64,
                false,
            ),
            (
                Engine::Mssql,
                "money",
                decimal(19, 4),
                RivetType::Float64,
                true,
            ),
            (
                Engine::Mssql,
                "bitn",
                RivetType::Bool,
                RivetType::Int64,
                false,
            ),
            (
                Engine::Mysql,
                "int",
                RivetType::Int32,
                RivetType::String,
                true,
            ),
            (
                Engine::Mysql,
                "decimal",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                Engine::Mysql,
                "double",
                RivetType::Float64,
                RivetType::String,
                true,
            ),
            (
                Engine::Oracle,
                "number",
                decimal(18, 4),
                RivetType::String,
                true,
            ),
            (
                Engine::Oracle,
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
                override_is_read(Engine::Mssql, native, &src, &RivetType::String),
                "{native}"
            );
            assert!(
                !override_is_read(Engine::Mssql, native, &src, &RivetType::Json),
                "{native} json"
            );
            assert!(
                !override_is_read(Engine::Mssql, native, &src, &RivetType::Int64),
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
                    !override_is_read(Engine::Mssql, native, &src, &tgt),
                    "{native} {tgt:?}"
                );
                let err =
                    resolve_column(Engine::Mssql, &one("t", tgt), "t", native, || src.clone())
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
            Engine::Mongo,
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
        let doc = |t: RivetType| override_is_read(Engine::Mongo, "document", &RivetType::Json, &t);
        assert!(doc(RivetType::String));
        assert!(!doc(RivetType::Int64));
        assert!(!override_is_read(
            Engine::Mongo,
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
        assert!(!override_is_read(Engine::Mssql, "decimal", &src, &wide));
        assert!(!override_is_read(Engine::Oracle, "number", &src, &wide));
        assert!(override_is_read(Engine::Postgres, "numeric", &src, &wide));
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
            (Engine::Mysql, "binary", RivetType::Binary, RivetType::Bool),
            (Engine::Mysql, "decimal", dec(18, 0), RivetType::Int64),
            (Engine::Mssql, "decimal", dec(18, 4), dec(38, 10)),
            (
                Engine::Oracle,
                "NUMBER(9)",
                RivetType::Int32,
                RivetType::Int64,
            ),
            (Engine::Oracle, "NUMBER(18)", RivetType::Int64, dec(38, 10)),
            (
                Engine::Mssql,
                "nvarchar",
                RivetType::String,
                RivetType::Uuid,
            ),
            (Engine::Mssql, "int", RivetType::Int32, dec(12, 2)),
            (Engine::Mssql, "bigint", RivetType::Int64, dec(19, 0)),
            (
                Engine::Oracle,
                "BINARY_DOUBLE",
                RivetType::Float64,
                RivetType::Text,
            ),
            (Engine::Mssql, "smallint", RivetType::Int16, dec(10, 2)),
            (Engine::Oracle, "BOOLEAN", RivetType::Bool, RivetType::Text),
            (
                Engine::Oracle,
                "INTERVAL DAY TO SECOND",
                RivetType::Interval,
                RivetType::String,
            ),
            (
                Engine::Oracle,
                "NUMBER(38,10)",
                dec(38, 10),
                RivetType::String,
            ),
            (
                Engine::Postgres,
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
            Engine::Mssql,
            "int",
            &RivetType::Int32,
            &RivetType::Json
        ));
        assert!(!override_is_read(
            Engine::Oracle,
            "RAW",
            &RivetType::Binary,
            &RivetType::Bool
        ));
    }

    /// No engine reads an integer as a flag: only 0 and 1 fit, which no type tells.
    #[test]
    fn an_integer_is_never_read_as_a_flag_on_any_engine() {
        for (native, ty) in [
            ("tinyint", RivetType::Int16),
            ("int", RivetType::Int32),
            ("bigint", RivetType::Int64),
            ("bigint unsigned", RivetType::UInt64),
        ] {
            for engine in ENGINES {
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
            Engine::Mysql,
            "bit",
            &RivetType::Int64,
            &RivetType::Bool
        ));
        assert!(override_is_read(
            Engine::Mysql,
            "bit",
            &RivetType::Bool,
            &RivetType::Bool
        ));
        let cidr = RivetType::Unsupported {
            native_type: "cidr".into(),
            reason: String::new(),
        };
        assert!(!override_is_read(
            Engine::Postgres,
            "cidr",
            &cidr,
            &RivetType::Uuid
        ));
        assert!(!override_is_read(
            Engine::Mysql,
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
                override_is_read(Engine::Mysql, native, &src, &tgt),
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
            Engine::Postgres,
            Engine::Mysql,
            Engine::Mssql,
            Engine::Oracle,
            Engine::Mongo,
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
            Engine::Postgres,
            Engine::Mysql,
            Engine::Mssql,
            Engine::Oracle,
            Engine::Mongo,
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
            Engine::Postgres,
            "my_pair",
            &pair,
            &RivetType::Json
        ));
        assert!(override_is_read(
            Engine::Postgres,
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
                    override_is_read(Engine::Postgres, native, &src, t),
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
            Engine::Postgres,
            "inet",
            &inet,
            &RivetType::Text
        ));
        assert!(override_is_read(
            Engine::Postgres,
            "inet",
            &inet,
            &RivetType::String
        ));
        assert!(!override_is_read(
            Engine::Postgres,
            "inet",
            &inet,
            &RivetType::Uuid
        ));
        assert_eq!(
            refusal_message(Engine::Postgres, "v", "inet", &inet, &RivetType::Json),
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
            (Engine::Postgres, "xml"),
            (Engine::Oracle, "xmltype"),
            (Engine::Oracle, "XMLTYPE"),
            (Engine::Oracle, "object"),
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
                Engine::Oracle,
                "object",
                &RivetType::String,
                &RivetType::Json
            ),
            "an Oracle XMLTYPE re-read as text is still an XML document"
        );
        assert!(
            override_is_read(Engine::Oracle, "clob", &RivetType::String, &RivetType::Json),
            "an Oracle CLOB is not an XML document"
        );
    }

    #[test]
    fn an_xml_refusal_names_the_text_remedy_and_says_its_text_is_never_json() {
        for (engine, native) in [(Engine::Postgres, "xml"), (Engine::Oracle, "xmltype")] {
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
            (Engine::Postgres, "text", RivetType::Text),
            (Engine::Postgres, "varchar", RivetType::String),
            (Engine::Postgres, "jsonb", RivetType::Json),
            (Engine::Mssql, "nvarchar", RivetType::String),
            (Engine::Oracle, "clob", RivetType::Text),
            (Engine::Oracle, "varchar2", RivetType::String),
            (Engine::Mysql, "longtext", RivetType::Text),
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
                !override_is_read(Engine::Mssql, native, &src, &RivetType::Json),
                "{native} json"
            );
            let said = refusal_message(Engine::Mssql, "v", native, &src, &RivetType::Json);
            assert!(said.contains("and its text is never JSON"), "{said}");
            assert!(
                said.contains("declare `v: text` to deliver the column as text"),
                "{said}"
            );
            for tgt in [RivetType::String, RivetType::Text, RivetType::Uuid] {
                assert!(
                    override_is_read(Engine::Mssql, native, &src, &tgt),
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
                override_is_read(Engine::Mssql, native, &RivetType::String, &RivetType::Json),
                "{native}"
            );
        }
        for engine in [Engine::Postgres, Engine::Mysql, Engine::Oracle] {
            for native in ["xml", "udt", "ssvariant"] {
                if native == "xml" && matches!(engine, Engine::Postgres | Engine::Oracle) {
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
            Engine::Mysql,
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
            assert!(!named(Engine::Postgres, native, &src), "postgres {native}");
        }
        for (native, src) in [
            ("datetime2", us_stamp()),
            ("datetime2", ts(TimeUnit::Nanosecond, false)),
            ("datetimeoffset", ts(TimeUnit::Microsecond, true)),
            ("datetimeoffset", ts(TimeUnit::Nanosecond, true)),
        ] {
            assert!(!named(Engine::Mssql, native, &src), "mssql {native}");
        }
        assert!(named(Engine::Postgres, "uuid", &RivetType::Uuid));
        assert!(named(Engine::Postgres, "interval", &RivetType::Interval));
        assert!(named(Engine::Mysql, "datetime", &us_stamp()));
        assert!(named(Engine::Oracle, "TIMESTAMP", &us_stamp()));
    }

    #[test]
    fn a_json_refusal_over_a_never_json_type_without_the_text_remedy_says_remove_the_override() {
        for (engine, native, src) in [
            (Engine::Postgres, "date", RivetType::Date),
            (Engine::Mssql, "datetime2", us_stamp()),
            (
                Engine::Mssql,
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
            Engine::Postgres,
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
            (Engine::Mysql, "bit(1)", RivetType::Bool),
            (Engine::Mysql, "bit", RivetType::Int64),
            (Engine::Mysql, "bit", RivetType::UInt64),
            (Engine::Mysql, "binary", RivetType::Binary),
            (Engine::Mysql, "varbinary", RivetType::Binary),
            (Engine::Mysql, "blob", RivetType::Binary),
            (Engine::Mysql, "tinyblob", RivetType::Binary),
            (Engine::Oracle, "RAW", RivetType::Binary),
            (Engine::Oracle, "BLOB", RivetType::Binary),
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
            (Engine::Postgres, "bytea", RivetType::Binary),
            (Engine::Mssql, "varbinary", RivetType::Binary),
            (Engine::Mssql, "binary", RivetType::Binary),
            (Engine::Mssql, "image", RivetType::Binary),
            (Engine::Mssql, "bit", RivetType::Bool),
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
                override_is_read(Engine::Mysql, native, &src, &RivetType::Json),
                "mysql {native}"
            );
        }
        assert!(override_is_read(
            Engine::Oracle,
            "CLOB",
            &RivetType::String,
            &RivetType::Json
        ));
    }

    /// A text remedy is printed for the byte columns no CDC stream reaches or whose legs spell alike, and withheld for a MySQL BIT and an Oracle RAW.
    #[test]
    fn the_text_remedy_is_withheld_only_where_the_cdc_legs_spell_the_text_differently() {
        let remedy = |engine: Engine, native: &str, src: &RivetType| {
            refusal_message(engine, "v", native, src, &RivetType::Json)
                .contains("declare `v: text` to deliver the column as text")
        };
        assert!(!remedy(Engine::Mysql, "bit(1)", &RivetType::Bool));
        assert!(!remedy(Engine::Mysql, "bit(8)", &RivetType::Int64));
        assert!(remedy(Engine::Mysql, "varbinary", &RivetType::Binary));
        assert!(remedy(Engine::Mysql, "blob", &RivetType::Binary));
        assert!(!remedy(Engine::Oracle, "RAW", &RivetType::Binary));
        assert!(remedy(Engine::Oracle, "BLOB", &RivetType::Binary));
        assert!(remedy(Engine::Oracle, "LONG RAW", &RivetType::Binary));
        assert!(remedy(Engine::Mysql, "date", &RivetType::Date));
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
            Some(Engine::Mysql),
            Some(Engine::Oracle),
            Some(Engine::Mssql),
            Some(Engine::Postgres),
            Some(Engine::Mongo),
            None,
        ] {
            assert!(is_never_json_mapping(engine, &bytes), "{engine:?}");
            assert_eq!(
                is_never_json_mapping(engine, &bit),
                engine == Some(Engine::Mysql),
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
                !override_is_read(Engine::Mysql, native, &src, &tgt),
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
                override_is_read(Engine::Mysql, "geometry", &geometry, &tgt),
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
                !override_is_read(Engine::Mysql, "geometry", &geometry, &tgt),
                "mysql geometry -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn a_spatial_refusal_names_the_wkb_hex_remedy_and_no_other_refusal_does() {
        let geometry = unsupported("geometry");
        let spatial = refusal_message(Engine::Mysql, "g", "GEOMETRY", &geometry, &RivetType::Json);
        assert!(
            spatial.contains(
                "Instead: declare `text` (the standard WKB as lowercase hex, the form an \
                 undeclared column has) or `binary` (MySQL's internal bytes), or remove the override."
            ),
            "{spatial}"
        );
        assert!(!spatial.contains("NULL"), "{spatial}");
        for (engine, native, detected) in [
            (Engine::Mysql, "bigint", RivetType::Int64),
            (Engine::Mssql, "geometry", unsupported("geometry")),
            (Engine::Postgres, "geometry", unsupported("geometry")),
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
            Engine::Mysql,
            "year",
            &other,
            &RivetType::Json
        ));
        assert!(override_is_read(
            Engine::Mssql,
            "geometry",
            &other,
            &RivetType::Json
        ));
        assert!(override_is_read(
            Engine::Postgres,
            "geometry",
            &unsupported("geometry"),
            &RivetType::Json
        ));
        assert!(!override_is_read(
            Engine::Postgres,
            "geometry",
            &unsupported("geometry"),
            &RivetType::Int64
        ));
    }

    #[test]
    fn a_native_name_is_classified_once_whatever_its_case() {
        for native in ["money", "MONEY", "Money4", "smallmoney"] {
            assert!(
                override_is_read(Engine::Mssql, native, &dec(19, 4), &RivetType::Float64),
                "{native}"
            );
        }
        for native in ["decimal", "moneyx", "xmoney", "money "] {
            assert!(
                !override_is_read(Engine::Mssql, native, &dec(19, 4), &RivetType::Float64),
                "{native}"
            );
        }
        for native in ["NUMBER(9)", "number(9)", "Number", "numbers"] {
            assert!(
                override_is_read(Engine::Oracle, native, &RivetType::Int32, &RivetType::Int64),
                "{native}"
            );
        }
        for native in ["INTEGER", "numb", "xnumber"] {
            assert!(
                !override_is_read(Engine::Oracle, native, &RivetType::Int32, &RivetType::Int64),
                "{native}"
            );
        }
        for native in ["bit", "BIT", "Bit(1)", "bit(64)"] {
            assert!(
                !override_is_read(Engine::Mysql, native, &RivetType::Int64, &dec(19, 0)),
                "{native}"
            );
            assert!(
                !override_is_read(Engine::Mysql, native, &RivetType::Bool, &RivetType::Int16),
                "{native}"
            );
        }
        for native in ["bi", "tinyint", "xbit"] {
            assert!(
                override_is_read(Engine::Mysql, native, &RivetType::Int64, &dec(19, 0)),
                "{native}"
            );
            assert!(
                override_is_read(Engine::Mysql, native, &RivetType::Bool, &RivetType::Int16),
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
                assert!(is_server_text_projection(Engine::Postgres, &src, &tgt));
                for other in ENGINES.into_iter().filter(|e| *e != Engine::Postgres) {
                    assert!(!is_server_text_projection(other, &src, &tgt), "{other:?}");
                }
            }
            assert!(!is_server_text_projection(
                Engine::Postgres,
                &src,
                &RivetType::Json
            ));
        }
        for src in [RivetType::Int32, RivetType::String, RivetType::Uuid] {
            assert!(!is_server_text_projection(
                Engine::Postgres,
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
        assert_eq!(named(Engine::Postgres, &text(&["id", "t", "d"])), Some("d"));
        assert_eq!(named(Engine::Postgres, &text(&["t"])), Some("t"));
        assert_eq!(named(Engine::Postgres, &text(&["id"])), None);
        assert_eq!(named(Engine::Postgres, &text(&["absent"])), None);
        assert_eq!(named(Engine::Postgres, &ColumnOverrides::new()), None);
        assert_eq!(named(Engine::Mysql, &text(&["d"])), None);
    }

    fn micros() -> RivetType {
        RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        }
    }

    fn nanos() -> RivetType {
        RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        }
    }

    fn decided(engine: Engine, native: &str, src: &RivetType, tgt: &RivetType) -> bool {
        is_decided_by_type(engine, native, src, tgt)
    }

    /// An integer into a flag or a narrower integer, an unsigned 64-bit into a signed integer and a date-time into a date are decided by type; a pair every value fits is not.
    #[test]
    fn a_pair_some_value_does_not_fit_is_decided_by_type() {
        let ints = [
            RivetType::Int16,
            RivetType::Int32,
            RivetType::Int64,
            RivetType::UInt64,
        ];
        let pg = Engine::Postgres;
        for (i, from) in ints.iter().enumerate() {
            assert!(decided(pg, "n", from, &RivetType::Bool), "{from:?} -> bool");
            assert!(
                !decided(pg, "n", &RivetType::Bool, from),
                "bool -> {from:?}"
            );
            for (j, to) in ints.iter().enumerate() {
                let narrower = j < i
                    || *from == RivetType::UInt64 && *to != RivetType::UInt64
                    || *to == RivetType::UInt64 && *from != RivetType::UInt64;
                assert_eq!(decided(pg, "n", from, to), narrower, "{from:?} -> {to:?}");
            }
        }
        assert!(decided(pg, "n", &micros(), &RivetType::Date));
        assert!(!decided(pg, "n", &RivetType::Date, &micros()));
        assert!(!decided(pg, "n", &RivetType::String, &RivetType::Int64));
    }

    /// An integer under a decimal is decided by the decimal's whole digits, an integer under a float by the float's exact range, the two precisions of a decimal pair by their digits.
    #[test]
    fn an_integer_under_a_decimal_or_a_float_is_decided_by_digits() {
        let pg = Engine::Postgres;
        for (src, digits) in [
            (RivetType::Int16, 5),
            (RivetType::Int32, 10),
            (RivetType::Int64, 19),
            (RivetType::UInt64, 20),
        ] {
            assert!(!decided(pg, "n", &src, &dec(digits, 0)), "{src:?} {digits}");
            assert!(decided(pg, "n", &src, &dec(digits - 1, 0)), "{src:?}");
            assert!(!decided(pg, "n", &src, &dec(digits + 2, 2)), "{src:?}");
            assert!(decided(pg, "n", &src, &dec(digits + 1, 2)), "{src:?}");
        }
        assert!(!decided(pg, "n", &RivetType::Int16, &RivetType::Float32));
        for src in [RivetType::Int32, RivetType::Int64, RivetType::UInt64] {
            assert!(decided(pg, "n", &src, &RivetType::Float32), "{src:?}");
        }
        assert!(!decided(pg, "n", &RivetType::Int32, &RivetType::Float64));
        for src in [RivetType::Int64, RivetType::UInt64] {
            assert!(decided(pg, "n", &src, &RivetType::Float64), "{src:?}");
        }
        assert!(!decided(pg, "n", &dec(10, 2), &dec(12, 4)));
        assert!(decided(pg, "n", &dec(10, 2), &dec(9, 2)));
        assert!(decided(pg, "n", &dec(10, 2), &dec(12, 1)));
        assert!(decided(pg, "n", &dec(10, 2), &dec(11, 4)));
        assert!(!decided(pg, "n", &dec(4, 0), &RivetType::Int16));
        assert!(decided(pg, "n", &dec(5, 0), &RivetType::Int16));
        assert!(!decided(pg, "n", &dec(9, 0), &RivetType::Int32));
        assert!(decided(pg, "n", &dec(10, 0), &RivetType::Int32));
        assert!(!decided(pg, "n", &dec(18, 0), &RivetType::Int64));
        assert!(decided(pg, "n", &dec(19, 0), &RivetType::Int64));
    }

    /// An Oracle `number(p,0)` holds p digits, whatever the width of the type it is read as.
    #[test]
    fn a_native_integer_range_decides_by_its_digits_not_its_width() {
        let ora = |native: &str, src: &RivetType, tgt: &RivetType| {
            override_is_read(Engine::Oracle, native, src, tgt)
        };
        for p in 1..=4 {
            assert!(ora(
                &format!("number({p},0)"),
                &RivetType::Int32,
                &RivetType::Int16
            ));
        }
        assert!(!ora("number(5,0)", &RivetType::Int32, &RivetType::Int16));
        assert!(ora("number(9,0)", &RivetType::Int32, &RivetType::Int32));
        assert!(!ora("number(10,0)", &RivetType::Int64, &RivetType::Int32));
        assert!(ora("number(9,0)", &RivetType::Int32, &RivetType::Int64));
        assert!(ora("number(18,0)", &RivetType::Int64, &RivetType::Int64));
        assert!(ora("number(7,0)", &RivetType::Int32, &RivetType::Float64));
        assert!(!ora("number(19,0)", &dec(19, 0), &RivetType::Int64));
        assert!(!ora("number(38,0)", &dec(38, 0), &RivetType::Int64));
        assert!(ora("number(5,0)", &RivetType::Int32, &RivetType::Float64));
        assert_eq!(oracle_number_digits("number(12,0)"), Some(12));
        assert_eq!(oracle_number_digits("number(12,2)"), None);
        assert_eq!(oracle_number_digits("number"), None);
        assert_eq!(oracle_number_digits("number(x,0)"), None);
    }

    /// Every engine refuses a pair decided by type, whatever the engine's own list says.
    #[test]
    fn no_engine_reads_a_pair_decided_by_type() {
        let sources = [
            (RivetType::Int16, "smallint"),
            (RivetType::Int32, "int"),
            (RivetType::Int64, "bigint"),
            (RivetType::UInt64, "bigint unsigned"),
            (micros(), "timestamp"),
        ];
        let targets = [
            RivetType::Bool,
            RivetType::Int16,
            RivetType::Int32,
            RivetType::Int64,
            RivetType::Float32,
            RivetType::Float64,
            dec(5, 0),
            dec(19, 0),
            RivetType::Date,
        ];
        for engine in ENGINES {
            for (src, native) in &sources {
                for tgt in targets.iter().filter(|t| decided(engine, native, src, t)) {
                    assert!(
                        !override_is_read(engine, native, src, tgt),
                        "{engine:?} {native} -> {tgt:?}"
                    );
                }
            }
        }
    }

    /// The pairs of issue 995 are refused on MySQL, and the pairs every value fits stay read.
    #[test]
    fn mysql_refuses_the_unsigned_bit_and_timestamp_pairs_and_keeps_the_exact_ones() {
        let read = |native, src: RivetType, tgt: RivetType| {
            override_is_read(Engine::Mysql, native, &src, &tgt)
        };
        assert!(!read("bigint unsigned", RivetType::UInt64, RivetType::Bool));
        assert!(!read(
            "bigint unsigned",
            RivetType::UInt64,
            RivetType::Int64
        ));
        assert!(!read("bit", RivetType::UInt64, RivetType::Int64));
        assert!(!read("bit", RivetType::UInt64, RivetType::Int32));
        assert!(!read("int", RivetType::Int32, RivetType::Bool));
        assert!(!read("bigint", RivetType::Int64, RivetType::Float64));
        assert!(!read("bigint", RivetType::Int64, RivetType::Float32));
        assert!(!read("int", RivetType::Int32, RivetType::Float32));
        assert!(!read("bigint", RivetType::Int64, dec(18, 0)));
        assert!(!read("timestamp", micros(), RivetType::Date));
        assert!(read("bit", RivetType::Int64, RivetType::Int64));
        assert!(read("int", RivetType::Int32, RivetType::Int64));
        assert!(read("int", RivetType::Int32, RivetType::Float64));
        assert!(read("smallint", RivetType::Int16, RivetType::Float32));
        assert!(read("bigint", RivetType::Int64, dec(19, 0)));
        assert!(read("bigint unsigned", RivetType::UInt64, dec(20, 0)));
        assert!(read("bigint unsigned", RivetType::UInt64, RivetType::Text));
        assert!(read("tinyint", RivetType::Bool, RivetType::Int64));
    }

    /// Oracle refuses a date-time under `date` by type; PostgreSQL refuses a wider integer under a narrower one.
    #[test]
    fn oracle_postgres_and_mssql_refuse_what_some_value_does_not_fit() {
        let oracle =
            |tgt: RivetType| override_is_read(Engine::Oracle, "timestamp(6)", &micros(), &tgt);
        assert!(!oracle(RivetType::Date));
        assert!(oracle(nanos()));
        assert!(oracle(micros()));
        let pg = |native, src: RivetType, tgt: RivetType| {
            override_is_read(Engine::Postgres, native, &src, &tgt)
        };
        assert!(!pg("int8", RivetType::Int64, RivetType::Int32));
        assert!(!pg("int4", RivetType::Int32, RivetType::Int16));
        assert!(!pg("int8", RivetType::Int64, dec(18, 0)));
        assert!(pg("int4", RivetType::Int32, RivetType::Int64));
        assert!(pg("int2", RivetType::Int16, RivetType::Int32));
        assert!(pg("int8", RivetType::Int64, dec(19, 0)));
        assert!(override_is_read(
            Engine::Mssql,
            "datetime2",
            &micros(),
            &nanos()
        ));
    }

    /// A text or binary column retyped to another kind, a decimal read as a float and a microsecond date-time under a nanosecond one still read the value; every other pair and a decimal pair decided by digits do not.
    #[test]
    fn reads_values_is_a_parse_of_text_or_binary_or_a_decimal_read_as_a_float() {
        assert!(reads_values(
            Engine::Postgres,
            "n",
            &RivetType::String,
            &RivetType::Int64
        ));
        assert!(reads_values(
            Engine::Postgres,
            "n",
            &RivetType::Text,
            &RivetType::Json
        ));
        assert!(reads_values(
            Engine::Postgres,
            "n",
            &RivetType::Binary,
            &RivetType::Uuid
        ));
        assert!(reads_values(
            Engine::Postgres,
            "n",
            &dec(19, 4),
            &RivetType::Float64
        ));
        assert!(!reads_values(Engine::Postgres, "n", &dec(2, 0), &dec(4, 0)));
        assert!(!reads_values(
            Engine::Postgres,
            "n",
            &dec(2, 0),
            &RivetType::Int64
        ));
        assert!(reads_values(
            Engine::Mssql,
            "decimaln",
            &dec(38, 0),
            &RivetType::Int64
        ));
        assert!(reads_values(
            Engine::Mssql,
            "Numericn",
            &dec(38, 0),
            &dec(10, 2)
        ));
        assert!(!reads_values(
            Engine::Mssql,
            "decimaln",
            &dec(38, 0),
            &RivetType::Text
        ));
        assert!(!decided(
            Engine::Mssql,
            "decimaln",
            &dec(38, 0),
            &dec(10, 2)
        ));
        assert!(!decided(
            Engine::Mssql,
            "numericn",
            &dec(38, 0),
            &RivetType::Int32
        ));
        assert!(decided(Engine::Mssql, "decimal", &dec(38, 0), &dec(10, 2)));
        assert!(!reads_values(Engine::Postgres, "n", &dec(2, 2), &dec(2, 2)));
        assert!(!reads_values(
            Engine::Postgres,
            "n",
            &dec(2, 2),
            &RivetType::Text
        ));
        assert!(!reads_values(
            Engine::Postgres,
            "n",
            &RivetType::String,
            &RivetType::Text
        ));
        assert!(!reads_values(
            Engine::Postgres,
            "n",
            &RivetType::Int64,
            &RivetType::Int32
        ));
        assert!(!reads_values(
            Engine::Postgres,
            "n",
            &micros(),
            &RivetType::Date
        ));
        assert!(reads_values(Engine::Postgres, "n", &micros(), &nanos()));
        assert!(!reads_values(Engine::Postgres, "n", &nanos(), &nanos()));
    }

    /// A column of any kind but `json` declared `json` is read per value, the pair of a PostgreSQL enum or unmapped type, a MySQL enum and an Oracle double; a PostgreSQL `json` column declared `json` is too, a MySQL or Oracle one, which validate on write, is not.
    #[test]
    fn every_column_declared_json_but_a_json_one_is_read_per_value() {
        let unmapped = RivetType::Unsupported {
            native_type: "tsrange".into(),
            reason: "no mapping".into(),
        };
        let json = RivetType::Json;
        assert!(reads_values(
            Engine::Postgres,
            "enum",
            &RivetType::Enum,
            &json
        ));
        assert!(reads_values(Engine::Postgres, "tsrange", &unmapped, &json));
        assert!(reads_values(
            Engine::Postgres,
            "binary_double",
            &RivetType::Float64,
            &json
        ));
        assert!(reads_values(
            Engine::Postgres,
            "numeric",
            &dec(38, 0),
            &json
        ));
        assert!(!reads_values(Engine::Postgres, "jsonb", &json, &json));
        assert!(reads_values(Engine::Postgres, "json", &json, &json));
        for engine in [Engine::Mysql, Engine::Oracle, Engine::Mssql, Engine::Mongo] {
            assert!(!reads_values(engine, "json", &json, &json), "{engine:?}");
            assert!(!reads_values(engine, "JSON", &json, &json), "{engine:?}");
        }
        assert!(!reads_values(
            Engine::Postgres,
            "enum",
            &RivetType::Enum,
            &RivetType::Text
        ));
    }

    /// A SQL Server integer is judged by its own size: a nullable one (read at 64 bits) too when the catalog named it, and per value when it did not.
    #[test]
    fn a_sql_server_integer_is_judged_by_its_own_size_or_per_value() {
        let own =
            |native: &str, tgt: RivetType| decided(Engine::Mssql, native, &RivetType::Int64, &tgt);
        assert!(!own("int", dec(12, 2)));
        assert!(own("int", dec(9, 0)));
        assert!(!own("smallint", dec(7, 2)));
        assert!(own("smallint", dec(4, 0)));
        assert!(!own("tinyint", dec(5, 2)));
        assert!(own("tinyint", dec(2, 0)));
        assert!(own("bigint", dec(18, 0)));
        assert!(!own("bigint", dec(19, 0)));
        assert!(!own("intn", dec(2, 0)));
        assert!(reads_values(
            Engine::Mssql,
            "intn",
            &RivetType::Int64,
            &dec(2, 0)
        ));
        assert!(!reads_values(
            Engine::Mssql,
            "int",
            &RivetType::Int64,
            &dec(2, 0)
        ));
        assert!(!reads_values(
            Engine::Mssql,
            "intn",
            &RivetType::Int64,
            &RivetType::Text
        ));
        for tgt in [
            RivetType::Bool,
            RivetType::Int16,
            RivetType::Int32,
            RivetType::Float64,
        ] {
            assert!(!decided(Engine::Mssql, "intn", &RivetType::Int64, &tgt));
            assert!(
                reads_values(Engine::Mssql, "intn", &RivetType::Int64, &tgt),
                "{tgt:?}"
            );
        }
        let tiny = decided(Engine::Mssql, "int1", &RivetType::Int16, &dec(3, 0));
        assert!(!tiny);
        let refused = refusal_message(Engine::Mssql, "c", "tinyint", &RivetType::Int64, &dec(2, 0));
        assert!(refused.contains("declare `decimal(3,0)`"), "{refused}");
    }

    /// A MySQL integer is judged by its own size, not the width rivet reads it at: an unsigned or medium integer is delivered under every type that holds its range and refused under every one that does not.
    #[test]
    fn a_mysql_integer_is_judged_by_its_own_size() {
        let int = |native: &str, src: RivetType, tgt: RivetType| {
            override_is_read(Engine::Mysql, native, &src, &tgt)
        };
        let (i16_, i32_, i64_) = (RivetType::Int16, RivetType::Int32, RivetType::Int64);
        assert!(int("int unsigned", i64_.clone(), RivetType::Float64));
        assert!(!int("int unsigned", i64_.clone(), RivetType::Float32));
        assert!(!int("int unsigned", i64_.clone(), i32_.clone()));
        assert!(int("mediumint unsigned", i64_.clone(), i32_.clone()));
        assert!(int("mediumint unsigned", i64_.clone(), RivetType::Float32));
        assert!(!int("mediumint unsigned", i64_.clone(), i16_.clone()));
        assert!(int("mediumint", i32_.clone(), RivetType::Float32));
        assert!(!int("mediumint", i32_.clone(), i16_.clone()));
        assert!(int("smallint unsigned", i32_.clone(), RivetType::Float32));
        assert!(!int("smallint unsigned", i32_.clone(), i16_.clone()));
        assert!(int("smallint", i16_.clone(), RivetType::Float32));
        assert!(!int("int", i32_.clone(), RivetType::Float32));
        assert!(int("int", i32_, RivetType::Float64));
        assert!(!int("bigint", i64_, RivetType::Float64));
    }

    /// The Oracle flag remedy says which release has the type it names.
    #[test]
    fn the_oracle_flag_remedy_names_the_release_that_has_boolean() {
        let said = refusal_message(
            Engine::Oracle,
            "c",
            "number(1,0)",
            &RivetType::Int32,
            &RivetType::Bool,
        );
        assert!(said.contains("AS BOOLEAN"), "{said}");
        assert!(said.contains("Oracle 23ai or later"), "{said}");
        let pg = refusal_message(
            Engine::Postgres,
            "c",
            "int4",
            &RivetType::Int32,
            &RivetType::Bool,
        );
        assert!(!pg.contains("23ai"), "{pg}");
    }

    /// The expression an engine derives a flag, an integer or a date with is the one its own server checks and rivet maps to the declared type.
    #[test]
    fn derive_expression_names_the_engines_checked_cast() {
        let d = |engine, target: RivetType| derive_expression(engine, "c", &target);
        assert_eq!(d(Engine::Postgres, RivetType::Bool).unwrap(), "c <> 0");
        assert_eq!(
            d(Engine::Mssql, RivetType::Bool).unwrap(),
            "CAST(CASE WHEN c <> 0 THEN 1 ELSE 0 END AS bit)"
        );
        assert_eq!(
            d(Engine::Oracle, RivetType::Bool).unwrap(),
            "CAST(CASE WHEN c <> 0 THEN 1 ELSE 0 END AS BOOLEAN)"
        );
        assert_eq!(d(Engine::Mysql, RivetType::Bool), None);
        for (engine, int16, int32, int64) in [
            (
                Engine::Postgres,
                Some("CAST(c AS smallint)"),
                Some("CAST(c AS integer)"),
                Some("CAST(c AS bigint)"),
            ),
            (
                Engine::Mssql,
                Some("CAST(c AS smallint)"),
                Some("CAST(c AS int)"),
                Some("CAST(c AS bigint)"),
            ),
            (
                Engine::Oracle,
                None,
                Some("CAST(c AS NUMBER(9,0))"),
                Some("CAST(c AS NUMBER(18,0))"),
            ),
            (Engine::Mysql, None, None, None),
        ] {
            assert_eq!(d(engine, RivetType::Int16).as_deref(), int16, "{engine:?}");
            assert_eq!(d(engine, RivetType::Int32).as_deref(), int32, "{engine:?}");
            assert_eq!(d(engine, RivetType::Int64).as_deref(), int64, "{engine:?}");
        }
        for engine in [Engine::Postgres, Engine::Mysql, Engine::Mssql] {
            assert_eq!(
                d(engine, RivetType::Date).as_deref(),
                Some("CAST(c AS DATE)")
            );
        }
        assert_eq!(d(Engine::Oracle, RivetType::Date), None);
        assert_eq!(d(Engine::Postgres, RivetType::Float64), None);
    }

    /// The refusal of a pair decided by type names an engine's own remedies, each of which the table reads or the engine's query yields.
    #[test]
    fn the_refusal_of_a_pair_decided_by_type_names_the_engines_remedies() {
        let said = |engine, native, src: RivetType, tgt: RivetType| {
            refusal_message(engine, "c", native, &src, &tgt)
        };
        let my = said(
            Engine::Mysql,
            "bigint unsigned",
            RivetType::UInt64,
            RivetType::Bool,
        );
        assert!(
            my.contains("keep the source's own type (remove the override)"),
            "{my}"
        );
        assert!(my.contains("never by the rows"), "{my}");
        assert!(my.contains("Mysql has no query expression"), "{my}");
        assert!(!my.contains("<> 0"), "{my}");
        assert!(!my.contains("decimal(20,0)"), "{my}");
        let my_int = said(
            Engine::Mysql,
            "bigint unsigned",
            RivetType::UInt64,
            RivetType::Int64,
        );
        assert!(my_int.contains("declare `decimal(20,0)`"), "{my_int}");
        let pg = said(Engine::Postgres, "int4", RivetType::Int32, RivetType::Bool);
        assert!(pg.contains("`c <> 0 AS c`"), "{pg}");
        let ms = said(Engine::Mssql, "int", RivetType::Int32, RivetType::Bool);
        assert!(
            ms.contains("`CAST(CASE WHEN c <> 0 THEN 1 ELSE 0 END AS bit) AS c`"),
            "{ms}"
        );
        let ms_int = said(Engine::Mssql, "bigint", RivetType::Int64, RivetType::Int32);
        assert!(ms_int.contains("`CAST(c AS int) AS c`"), "{ms_int}");
        assert!(ms_int.contains("declare `decimal(19,0)`"), "{ms_int}");
        let ora = said(Engine::Oracle, "timestamp(6)", micros(), RivetType::Date);
        assert!(ora.contains("Oracle has no query expression"), "{ora}");
        let date = said(Engine::Mysql, "timestamp", micros(), RivetType::Date);
        assert!(date.contains("`CAST(c AS DATE) AS c`"), "{date}");
        assert!(
            date.contains("a `mode: cdc` export has no `query:`"),
            "{date}"
        );
        let float = said(
            Engine::Mysql,
            "bigint",
            RivetType::Int64,
            RivetType::Float64,
        );
        assert!(float.contains("declare `decimal(19,0)`"), "{float}");
        assert!(
            float.contains("no query expression that returns that type without rounding"),
            "{float}"
        );
        assert!(
            !my.contains("without rounding"),
            "a flag is not a rounding: {my}"
        );
        let other = said(
            Engine::Mysql,
            "double",
            RivetType::Float64,
            RivetType::Float32,
        );
        assert!(!other.contains("keep the source's own type"), "{other}");
    }

    /// The decimal a refusal names holds every value of the source, and each engine reads that decimal over the source.
    #[test]
    fn the_decimal_a_refusal_names_is_read_by_every_engine_that_reads_the_source() {
        for (engine, native, src, digits) in [
            (Engine::Mysql, "bigint", RivetType::Int64, 19),
            (Engine::Mysql, "bigint unsigned", RivetType::UInt64, 20),
            (Engine::Mysql, "int", RivetType::Int32, 10),
            (Engine::Postgres, "int8", RivetType::Int64, 19),
            (Engine::Mssql, "bigint", RivetType::Int64, 19),
            (Engine::Mssql, "int", RivetType::Int32, 10),
            (Engine::Oracle, "number(9,0)", RivetType::Int32, 9),
            (Engine::Oracle, "number(18,0)", RivetType::Int64, 18),
        ] {
            let said = refusal_message(engine, "c", native, &src, &RivetType::Float32);
            assert!(
                said.contains(&format!("declare `decimal({digits},0)`")),
                "{engine:?} {native}: {said}"
            );
            assert!(
                override_is_read(engine, native, &src, &dec(digits, 0)),
                "{engine:?} {native}"
            );
        }
    }

    /// `resolve_column` refuses a pair decided by type with the table's code, and passes the pair every value fits.
    #[test]
    fn resolve_column_refuses_a_pair_decided_by_type_by_code() {
        let err = resolve_column(
            Engine::Mysql,
            &one("c", RivetType::Bool),
            "c",
            "bigint unsigned",
            || RivetType::UInt64,
        )
        .unwrap_err();
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id)
        );
        let kept = resolve_column(
            Engine::Mysql,
            &one("c", RivetType::Int64),
            "c",
            "int",
            || RivetType::Int32,
        )
        .unwrap();
        assert_eq!(kept, RivetType::Int64);
    }
}
