//! The override compatibility table: for one engine, may a `columns:` override retype a column it did not autodetect.

use crate::error::{Result, codes};
use crate::types::engine_types::EngineTypes;
use crate::types::kind::CommonKind;
use crate::types::{ColumnOverrides, RivetType, TimeUnit, TypeMapping};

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

use Kind::{
    Binary, Bool, Date, Dec, Enum, F32, F64, I16, I32, I64, Interval, Json, List, Naive, NaiveNs,
    Text, Time, U64, Unsupported, Utc, UtcNs, Uuid,
};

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

/// The kind of `t`.
pub fn kind_of(t: &RivetType) -> Kind {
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
        RivetType::List { .. } | RivetType::PlainList { .. } => List,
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
    match src {
        RivetType::Decimal { scale, .. } => *scale > 0 && matches!(t, I16 | I32 | I64) || t == F32,
        RivetType::Float64 => t == F32,
        RivetType::Bool
        | RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Float32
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
        | RivetType::PlainList { .. }
        | RivetType::Unsupported { .. } => false,
    }
}

/// Whether a column of this kind delivers text that is never JSON: a date, a time, a stamp, a uuid, an interval, or an array, whose `{1,2}` is no JSON array.
fn is_never_json(s: Kind) -> bool {
    matches!(
        s,
        Date | Time | Naive | Utc | NaiveNs | UtcNs | Uuid | Interval | List
    )
}

/// The PostgreSQL types with no Arrow mapping whose server text is the value's own JSON: a number, a text type that can hold a document, an extended statistic, a pgvector.
const JSON_TEXT_NATIVE: &[&str] = &[
    "numeric",
    "xid",
    "xid8",
    "cid",
    "char",
    "citext",
    "refcursor",
    "unknown",
    "pg_ndistinct",
    "pg_dependencies",
    "vector",
    "halfvec",
];

/// The reason a PostgreSQL composite type carries: its server text is `(a,b)`, never JSON, whatever the type is named.
pub const PG_COMPOSITE_REASON: &str = "no Rivet mapping for this PostgreSQL composite type";

/// The reason a PostgreSQL type with no Arrow mapping carries; the names whose text can be JSON are read only under it.
pub const PG_UNMAPPED_REASON: &str = "no Rivet mapping for this PostgreSQL type";

/// Whether `t` is a PostgreSQL type no Rivet mapping covers whose server text is not the value's JSON: every one but `JSON_TEXT_NATIVE`, a range whose `[1,5]` parses as an array and a bit string whose `101` parses as a number included.
fn is_never_json_native(t: &RivetType) -> bool {
    matches!(t, RivetType::Unsupported { native_type, reason }
        if reason == PG_COMPOSITE_REASON
            || reason == PG_UNMAPPED_REASON && !JSON_TEXT_NATIVE.contains(&native_type.as_str()))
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
pub fn is_never_json_mapping(types: &dyn EngineTypes, m: &TypeMapping) -> bool {
    is_never_json_type(&m.rivet_type)
        || is_opaque_text_native(&m.source_native_type)
        || is_xml_native(&m.source_native_type)
        || (m.rivet_type == RivetType::Binary
            || types.is_never_json_bytes(&m.source_native_type, &m.rivet_type))
            && seeded!("json-override-skips-bytes-routing", false, true)
        || m.delivery == crate::types::Delivery::Text(crate::types::TextForm::TimeBeyondDay)
}

/// Whether the engine converts a column it autodetects as `src` (native type `native`) to the overridden `tgt`.
pub fn override_is_read(
    types: &dyn EngineTypes,
    native: &str,
    src: &RivetType,
    tgt: &RivetType,
) -> bool {
    let (s, t) = (kind_of(src), kind_of(tgt));
    if t == List {
        return s == List && crate::types::rivet_type_to_arrow(src).is_some();
    }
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

/// The type a column read as `detected` has under its declaration `target`: a `list` keeps the element type of the source column.
pub fn declared_type(detected: &RivetType, target: &RivetType) -> RivetType {
    match (detected, target) {
        (
            RivetType::List { inner } | RivetType::PlainList { inner },
            RivetType::PlainList { .. },
        ) => seeded!(
            "plain-list-declaration-ignored",
            target.clone(),
            RivetType::PlainList {
                inner: inner.clone()
            }
        ),
        (_, _) => target.clone(),
    }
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
        Some(target) if override_is_read(types, native, &detected, target) => {
            Ok(declared_type(&detected, target))
        }
        Some(target) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(types, column, native, &detected, target),
        )),
    }
}

/// The override table's refusal of text over a column the engine's batch reader does not convert, raised for a change stream whose shared builder would write it.
pub fn refuse_unread_stream_text(
    types: &dyn EngineTypes,
    detected: &[TypeMapping],
    overrides: &ColumnOverrides,
) -> Result<()> {
    let unread = |m: &TypeMapping| {
        types.stream_refuses_unread_text(&m.rivet_type)
            && !override_is_read(
                types,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            )
    };
    match first_declared_text(detected, overrides, unread) {
        Some(m) => Err(crate::error::coded(
            codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
            refusal_message(
                types,
                &m.column_name,
                &m.source_native_type,
                &m.rivet_type,
                &RivetType::Text,
            ),
        )),
        None => Ok(()),
    }
}

/// The names of the columns `overrides` declares text.
pub fn columns_declared_text(overrides: &ColumnOverrides) -> std::collections::BTreeSet<String> {
    overrides
        .iter()
        .filter(|(_, target)| kind_of(target) == Text)
        .map(|(column, _)| column.clone())
        .collect()
}

/// The first of `detected` that `overrides` declares text and `picks` holds for.
pub fn first_declared_text<'a>(
    detected: &'a [TypeMapping],
    overrides: &ColumnOverrides,
    picks: impl Fn(&TypeMapping) -> bool,
) -> Option<&'a TypeMapping> {
    detected.iter().find(|m| {
        overrides
            .get(&m.column_name)
            .is_some_and(|target| kind_of(target) == Text)
            && picks(m)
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
        declared_label(target),
        types.engine_name(),
    )
}

/// The type a declaration names, in the word `columns:` has for it where the label would show an element type.
fn declared_label(target: &RivetType) -> String {
    match matches!(target, RivetType::PlainList { .. }) {
        true => "list".to_string(),
        false => target.label(),
    }
}

/// The consequence and the remedy of a refused pair for which the engine states none of its own.
fn shared_refusal(
    types: &dyn EngineTypes,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> (&'static str, String) {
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
        RivetType::PlainList { .. } => {
            "`list` is for an array column rivet reads as a list: remove the override.".to_string()
        }
        RivetType::Json
            if is_never_json_column(types, native, detected)
                && override_is_read(types, native, detected, &RivetType::Text) =>
        {
            format!(
            "Instead: declare `{column}: text` to deliver the column as text, or remove the override."
        )
        }
        RivetType::Json if is_never_json_type(detected) => "Instead: remove the override.".to_string(),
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
        | RivetType::Unsupported { .. } => "Remove the override, or CAST the column to the declared type in the export's `query:` \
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
    use crate::engine::SourceType;
    use crate::types::engine_types::{EngineTypes, UnreadTypes};
    use crate::types::kind::CommonKind;
    use crate::types::override_table::{
        JSON_TEXT_NATIVE, Kind, PG_COMPOSITE_REASON, PG_UNMAPPED_REASON, columns_declared_text,
        first_declared_text, is_never_json_mapping, is_never_json_type, override_is_read,
        refusal_message, refuse_unread_stream_text, resolve_column, shared_refusal, text_remedy,
    };
    use crate::types::{ColumnOverrides, RivetType, TimeUnit, TypeMapping};

    /// Only the columns whose target is text are named.
    #[test]
    fn columns_declared_text_names_only_a_text_target() {
        let all = ColumnOverrides::from([
            ("a".to_string(), RivetType::Int64),
            ("b".to_string(), RivetType::String),
            ("c".to_string(), RivetType::Text),
        ]);
        assert!(columns_declared_text(&all).iter().eq(["b", "c"]));
        assert!(columns_declared_text(&ColumnOverrides::new()).is_empty());
    }

    /// A `list` declaration keeps the element type of a source list and is refused by its own word over any other column, a list of an unread element included.
    #[test]
    fn a_list_declaration_takes_a_read_list_alone() {
        let types = UnreadTypes(SourceType::Postgres);
        let all = one("c", crate::types::parse_type_str("list").unwrap());
        let of = |t: RivetType| resolve_column(&types, &all, "c", "native", || t);
        let boxed = |t: RivetType| Box::new(t);
        for inner in [RivetType::Int32, RivetType::Uuid] {
            let plain = RivetType::PlainList {
                inner: boxed(inner.clone()),
            };
            let list = RivetType::List {
                inner: boxed(inner),
            };
            assert_eq!(of(list).unwrap(), plain);
        }
        let unread = RivetType::List {
            inner: boxed(unmapped("numeric")),
        };
        for other in [RivetType::Int32, RivetType::Text, unmapped("point"), unread] {
            let err = of(other.clone()).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
            let said = format!("{err:#}");
            assert!(
                said.contains("`columns:` declares it list")
                    && said.contains("is for an array column rivet reads as a list"),
                "{other:?}: {said}"
            );
        }
    }

    fn one(column: &str, t: RivetType) -> ColumnOverrides {
        ColumnOverrides::from([(column.to_string(), t)])
    }

    fn mapping(column: &str, native: &str, t: RivetType) -> crate::types::TypeMapping {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple(column, native, true),
            t,
        )
    }

    #[test]
    fn the_text_remedy_names_the_column_and_the_override() {
        assert_eq!(
            text_remedy("seen_at"),
            "Declare `seen_at: text` under `columns:` and rivet delivers the server's own text for every row, or project the column in the export's `query:`."
        );
    }

    const NEVER_JSON: &[&str] = &[
        "inet",
        "int4range",
        "numrange",
        "tsrange",
        "tstzrange",
        "nummultirange",
        "bit",
        "varbit",
        "jsonpath",
        "regclass",
        "ltree",
        "a_type_no_page_names",
    ];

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
            for native in NEVER_JSON {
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

    /// An engine whose table reads every pair, so only the shared guards can refuse one.
    #[derive(Debug)]
    struct ReadsAll;

    impl EngineTypes for ReadsAll {
        fn engine_name(&self) -> &dyn std::fmt::Debug {
            self
        }

        fn common_kinds(&self) -> Vec<CommonKind> {
            Vec::new()
        }

        fn native_types(&self) -> Vec<String> {
            Vec::new()
        }

        fn cdc_common_kinds(&self) -> Vec<CommonKind> {
            vec![]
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

        fn stream_refuses_unread_text(&self, _src: &RivetType) -> bool {
            false
        }

        fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
            None
        }

        fn keeps_values(&self, from: &str, to: &str) -> bool {
            from == to
        }

        fn stopped_delete(&self, _columns: &[TypeMapping]) -> Option<String> {
            None
        }
    }

    /// An engine that reads a column whose native name says so and refuses an unread date under text on its stream.
    #[derive(Debug)]
    struct RefusesDates;

    impl EngineTypes for RefusesDates {
        fn engine_name(&self) -> &dyn std::fmt::Debug {
            self
        }

        fn common_kinds(&self) -> Vec<CommonKind> {
            Vec::new()
        }

        fn native_types(&self) -> Vec<String> {
            Vec::new()
        }

        fn cdc_common_kinds(&self) -> Vec<CommonKind> {
            vec![]
        }

        fn reads(&self, native: &str, _src: Kind, _tgt: Kind) -> bool {
            native.ends_with("read")
        }

        fn reads_unmapped(&self, _native: &str) -> bool {
            false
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

        fn stream_refuses_unread_text(&self, src: &RivetType) -> bool {
            matches!(src, RivetType::Date)
        }

        fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
            None
        }

        fn keeps_values(&self, from: &str, to: &str) -> bool {
            from == to
        }

        fn stopped_delete(&self, _columns: &[TypeMapping]) -> Option<String> {
            None
        }
    }

    /// The first column declared text that the pick holds for is named; a column not declared, declared another type or not picked is not.
    #[test]
    fn the_first_declared_text_column_the_pick_holds_for_is_named() {
        let detected = [
            mapping("id", "int4", RivetType::Int32),
            mapping("d", "date", RivetType::Date),
            mapping("t", "date", RivetType::Date),
        ];
        let text = |names: &[&str]| -> ColumnOverrides {
            names
                .iter()
                .map(|n| (n.to_string(), RivetType::String))
                .collect()
        };
        let named = |declared: &ColumnOverrides| {
            first_declared_text(&detected, declared, |m| m.source_native_type == "date")
                .map(|m| m.column_name.as_str())
        };
        assert_eq!(named(&text(&["id", "t", "d"])), Some("d"));
        assert_eq!(named(&text(&["t"])), Some("t"));
        assert_eq!(named(&one("d", RivetType::Text)), Some("d"));
        assert_eq!(named(&one("d", RivetType::Int64)), None);
        assert_eq!(named(&text(&["id"])), None);
        assert_eq!(named(&text(&["absent"])), None);
        assert_eq!(named(&ColumnOverrides::new()), None);
    }

    /// A stream refuses text by the table's code and sentence only over a type the engine names and only where the table does not read it.
    #[test]
    fn a_stream_refuses_text_over_an_unread_column_the_engine_names() {
        let refusal = |native: &str, src: RivetType, target: RivetType| {
            let detected = [mapping("v", native, src)];
            refuse_unread_stream_text(&RefusesDates, &detected, &one("v", target))
                .err()
                .map(|e| {
                    crate::error::assert_coded(&e, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
                    format!("{e:#}")
                })
        };
        let said = refusal("date", RivetType::Date, RivetType::String).unwrap();
        assert!(
            said.contains("RefusesDates does not convert that pair"),
            "{said}"
        );
        assert_eq!(refusal("read", RivetType::Date, RivetType::Text), None);
        assert_eq!(refusal("int", RivetType::Int32, RivetType::Text), None);
        assert_eq!(refusal("date", RivetType::Date, RivetType::Int64), None);
    }

    /// A json refusal over a never-JSON column offers `declare text` where the table reads the column as text.
    #[test]
    fn the_text_remedy_follows_what_the_table_reads() {
        for (native, offered) in [("read", true), ("unread-not", false)] {
            let said = refusal_message(
                &RefusesDates,
                "v",
                native,
                &RivetType::Date,
                &RivetType::Json,
            );
            assert_eq!(
                said.contains("declare `v: text` to deliver"),
                offered,
                "{native}: {said}"
            );
        }
    }

    #[test]
    fn an_unmapped_type_whose_text_is_never_json_is_not_read_as_json_whatever_the_table_says() {
        for native in NEVER_JSON {
            let src = unmapped(native);
            assert!(
                !override_is_read(&ReadsAll, native, &src, &RivetType::Json),
                "{native} -> json"
            );
            assert!(is_never_json_type(&src), "{native}");
        }
    }

    /// A refused `json` over a type that never holds JSON offers no CAST; over any other type it does.
    #[test]
    fn a_refused_json_override_names_the_remedy_that_can_work() {
        let remedy = |native: &str| {
            let src = unmapped(native);
            shared_refusal(
                &UnreadTypes(SourceType::Postgres),
                "c",
                native,
                &src,
                &RivetType::Json,
            )
            .1
        };
        assert_eq!(remedy(NEVER_JSON[0]), "Instead: remove the override.");
        assert!(remedy("xid").contains("CAST the column"));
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
    }

    #[test]
    fn an_unmapped_type_whose_text_can_be_json_is_not_classified_as_never_json() {
        for native in JSON_TEXT_NATIVE {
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
