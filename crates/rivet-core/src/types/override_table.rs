//! The override compatibility table: for one engine, may a `columns:` override retype a column it did not autodetect.

use super::engine_types::EngineTypes;
use super::kind::CommonKind;
use super::{ColumnOverrides, RivetType, TimeUnit};
use crate::engine::SourceType;
use crate::error::{Result, codes};

/// The kind of a `RivetType` as an engine's override table reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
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

/// The kinds a column that already holds text is read as.
pub const TEXTS: &[Kind] = &[Text, Json];

/// Whether a native type is a `bit`, of any width.
pub fn is_bit_native(native: &str) -> bool {
    native.to_ascii_lowercase().starts_with("bit")
}

/// Whether `tgt` is not a decimal, or one the engine's converter builds.
fn decimal_fits(types: &dyn EngineTypes, tgt: &RivetType) -> bool {
    let RivetType::Decimal { precision, scale } = tgt else {
        return true;
    };
    *scale >= 0
        && types
            .decimal_ceiling()
            .is_none_or(|ceiling| *precision <= ceiling)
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
pub const PG_COMPOSITE_REASON: &str = "no Rivet mapping for this PostgreSQL composite type";

/// The reason a PostgreSQL type with no Arrow mapping carries; the never-JSON names are read only under it.
pub const PG_UNMAPPED_REASON: &str = "no Rivet mapping for this PostgreSQL type";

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
pub fn is_xml_native(native: &str) -> bool {
    matches!(native.to_ascii_lowercase().as_str(), "xml" | "xmltype")
}

/// Whether a native type is `xml`, a CLR UDT (hex of its bytes) or `sql_variant` (whole: it holds any base type), refused by type, whatever the value.
pub fn is_opaque_text_native(native: &str) -> bool {
    matches!(
        native.to_ascii_lowercase().as_str(),
        "xml" | "udt" | "ssvariant"
    )
}

/// Whether a column read as `t` under native type `native` delivers text that is never JSON.
fn is_never_json_column(types: &dyn EngineTypes, native: &str, t: &RivetType) -> bool {
    is_never_json_type(t)
        || is_opaque_text_native(native)
        || types.is_xml_document(native)
        || types.is_never_json_bytes(native, t)
}

/// Whether a json override over this column mapping is the table's pair on the CDC legs: a never-JSON type, an `xml`, UDT, `sql_variant` or XMLTYPE, bytes on any engine, a MySQL `bit`, or a MySQL `TIME` delivered as duration text.
pub fn is_never_json_mapping(types: &dyn EngineTypes, m: &super::TypeMapping) -> bool {
    is_never_json_type(&m.rivet_type)
        || is_opaque_text_native(&m.source_native_type)
        || is_xml_native(&m.source_native_type)
        || (m.rivet_type == RivetType::Binary
            || types.is_never_json_bytes(&m.source_native_type, &m.rivet_type))
            && seeded!("json-override-skips-bytes-routing", false, true)
        || m.delivery == super::Delivery::Text(super::TextForm::TimeBeyondDay)
}

/// Whether the engine converts a column it autodetects as `src` (native type `native`) to the overridden `tgt`.
pub fn override_is_read(
    types: &dyn EngineTypes,
    native: &str,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    let (s, t) = (kind_of(src), kind_of(tgt));
    if t == Json
        && (is_never_json_native(src)
            || types.is_xml_document(native) && seeded!("json-override-over-xml-read", false, true))
    {
        return false;
    }
    if s == Time
        && t == Time
        && (types.refuses_time_over_time()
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
    if src == tgt || s == Unsupported && types.reads_unmapped(native) || s == t && !matches!(s, Dec)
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
        t == Json && types.is_never_json_bytes(native, src),
        false
    ) {
        return true;
    }
    if !decimal_fits(types, tgt) || narrows(src, t) {
        return false;
    }
    types.reads(native, s, t)
}

/// The type of `column`: its override when the table reads that pair, a coded refusal when it does not, else the autodetected type.
pub fn resolve_column(
    types: &dyn EngineTypes,
    overrides: &ColumnOverrides,
    column: &str,
    native: &str,
    autodetect: impl FnOnce() -> RivetType,
) -> Result<RivetType> {
    let detected = autodetect();
    match overrides.get(column) {
        None => Ok(detected),
        Some(target) if override_is_read(types, native, &detected, target) => Ok(target.clone()),
        Some(target) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(types, column, native, &detected, target),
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
        || engine == SourceType::Mysql && is_bit_native(native)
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
    types: &dyn EngineTypes,
    detected: &'a [crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Option<&'a crate::types::TypeMapping> {
    detected.iter().find(|m| {
        matches!(kind_of(&m.rivet_type), Date | Uuid)
            && overrides
                .get(&m.column_name)
                .is_some_and(|target| kind_of(target) == Text)
            && !override_is_read(
                types,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            )
    })
}

/// The CDC leg that raises a text-declaration refusal: the baseline leg of the named export, or the change stream.
#[derive(Clone, Copy)]
pub enum CdcLeg<'a> {
    Baseline(&'a str),
    Stream,
}

/// The coded refusal when `overrides` declares text over a column of `detected` that the two CDC legs of the engine spell differently; the one text the baseline guards and the stream share.
pub fn refuse_cdc_text_declaration(
    types: &dyn EngineTypes,
    leg: CdcLeg<'_>,
    detected: &[crate::types::TypeMapping],
    overrides: &ColumnOverrides,
) -> Result<()> {
    let engine = types.source_type();
    let declared = match engine {
        SourceType::Postgres => server_text_declared(engine, detected, overrides),
        SourceType::Mssql => mssql_datetime_text_declared(detected, overrides),
        SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => None,
    };
    if let Some(m) = declared {
        return Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            two_spellings_message(types, leg, m),
        ));
    }
    match (
        engine,
        leg,
        mssql_unread_text_declared(types, detected, overrides),
    ) {
        (SourceType::Mssql, CdcLeg::Stream, Some(m)) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(
                types,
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
    types: &dyn EngineTypes,
    leg: CdcLeg<'_>,
    m: &crate::types::TypeMapping,
) -> String {
    let engine = types.source_type();
    let column = &m.column_name;
    let native = types.native_label(&m.source_native_type);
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

/// Whether `overrides` declares any column text, the only declaration a server-rendered column can conflict with.
pub fn declares_text(overrides: &ColumnOverrides) -> bool {
    overrides.values().any(|target| kind_of(target) == Text)
}

/// The first of `detected` that `overrides` declares text and the batch reader delivers as the server's own text.
pub fn server_text_declared<'a>(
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
pub(crate) fn refusal_message(
    types: &dyn EngineTypes,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> String {
    let (consequence, remedy) = match types.own_refusal(native, detected, target) {
        Some((consequence, remedy)) => (consequence, remedy.to_string()),
        None => shared_refusal(types, column, native, detected, target),
    };
    format!(
        "column `{column}` is {native} (read as {}) and `columns:` declares it {} — {:?} does \
         not convert that pair, {consequence}. {remedy}",
        detected.label(),
        target.label(),
        types.source_type(),
    )
}

/// The consequence and the remedy of a refused pair for which the engine states none of its own.
fn shared_refusal(
    types: &dyn EngineTypes,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> (&'static str, String) {
    #[expect(clippy::wildcard_enum_match_arm)]
    let remedy = match target {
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
            if is_never_json_column(types, native, detected)
                && override_is_read(types, native, detected, &RivetType::Text)
                && seeded!(
                    "json-override-text-remedy-ignores-cdc-leg",
                    true,
                    !text_differs_between_the_cdc_legs(types.source_type(), native, detected)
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
    let consequence =
        if matches!(target, RivetType::Json) && is_never_json_column(types, native, detected) {
            "and its text is never JSON"
        } else {
            "and writing it as NULL would lose every value"
        };
    (consequence, remedy)
}

#[cfg(test)]
mod tests {
    use super::super::engine_types::UnreadTypes;
    use super::*;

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
            mssql_unread_text_declared(&UnreadTypes(SourceType::Mssql), detected, &declared)
                .map(|m| m.column_name.clone())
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
    fn the_text_remedy_names_the_column_and_the_override() {
        assert_eq!(
            text_remedy("seen_at"),
            "Declare `seen_at: text` under `columns:` and rivet delivers the server's own text for every row, or project the column in the export's `query:`."
        );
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

    fn unmapped(native: &str) -> RivetType {
        RivetType::Unsupported {
            native_type: native.into(),
            reason: PG_UNMAPPED_REASON.into(),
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
            assert!(
                is_never_json_mapping(&ReadsAll, &mapping(native, t)),
                "{native}"
            );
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
                !is_never_json_mapping(&ReadsAll, &mapping(native, t)),
                "{native}"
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

    /// An engine whose table reads every pair, so only the shared guards can refuse one.
    struct ReadsAll;

    impl EngineTypes for ReadsAll {
        fn source_type(&self) -> SourceType {
            SourceType::Postgres
        }

        fn reads(&self, _native: &str, _src: Kind, _tgt: Kind) -> bool {
            true
        }

        fn reads_unmapped(&self, _native: &str) -> bool {
            true
        }

        fn refuses_time_over_time(&self) -> bool {
            false
        }

        fn decimal_ceiling(&self) -> Option<u8> {
            None
        }

        fn is_never_json_bytes(&self, _native: &str, _t: &RivetType) -> bool {
            false
        }

        fn is_xml_document(&self, _native: &str) -> bool {
            false
        }

        fn own_refusal(
            &self,
            _native: &str,
            _detected: &RivetType,
            _target: &RivetType,
        ) -> Option<(&'static str, &'static str)> {
            None
        }

        fn native_label<'a>(&self, native: &'a str) -> &'a str {
            native
        }
    }

    #[test]
    fn an_unmapped_type_whose_text_is_never_json_is_not_read_as_json_whatever_the_table_says() {
        for native in NEVER_JSON_NATIVE {
            let src = unmapped(native);
            assert!(
                !override_is_read(&ReadsAll, native, &src, &RivetType::Json),
                "{native} -> json"
            );
            assert!(is_never_json_type(&src), "{native}");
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
            &ReadsAll,
            "my_pair",
            &pair,
            &RivetType::Json
        ));
        assert!(!is_never_json_type(&unmapped("my_pair")));
    }

    #[test]
    fn an_unmapped_type_whose_text_can_be_json_is_not_classified_as_never_json() {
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
            assert!(!is_never_json_type(&unmapped(native)), "{native}");
        }
    }

    /// A refused nanosecond declaration names the microsecond type of its own zone to declare instead.
    #[test]
    fn a_refused_nanosecond_declaration_names_the_microsecond_type_to_declare() {
        let types = UnreadTypes(SourceType::Mysql);
        for (timezone, us) in [(None, "timestamp"), (Some("UTC"), "timestamp_tz")] {
            let ns = RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: timezone.map(str::to_string),
            };
            let said = refusal_message(&types, "c", "datetime", &RivetType::Date, &ns);
            assert!(
                said.ends_with(&format!(
                    "Instead: declare `{us}` (microseconds), or remove the override."
                )),
                "{said}"
            );
        }
    }
}
