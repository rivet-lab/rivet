//! What PostgreSQL knows about its own column types, as the override table asks it.

use crate::answer::{Answer, Evidence, Fact};
use crate::config::SourceType;
use crate::source::postgres::arrow_convert;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, TEXTS, is_xml_native, kind_of};
use crate::types::{EngineTypes, OrderBreak, RivetType, TypeMapping};

use crate::source::postgres::PostgresEngine;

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

/// The types that print the number of a catalog object as its name, which the server compares with no number.
const OBJECT_NAME_TYPES: [&str; 11] = [
    "regclass",
    "regcollation",
    "regconfig",
    "regdictionary",
    "regnamespace",
    "regoper",
    "regoperator",
    "regproc",
    "regprocedure",
    "regrole",
    "regtype",
];

/// The reason a PostgreSQL composite type carries: its server text is `(a,b)`, never JSON, whatever the type is named.
pub(super) const PG_COMPOSITE_REASON: &str = "no Rivet mapping for this PostgreSQL composite type";

/// The reason a PostgreSQL type with no Arrow mapping carries; the names whose text can be JSON are read only under it.
pub(super) const PG_UNMAPPED_REASON: &str = "no Rivet mapping for this PostgreSQL type";

impl EngineTypes for PostgresEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Postgres
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        arrow_convert::common_kinds()
    }

    fn seek_order(&self, mapping: &TypeMapping) -> Answer<(), OrderBreak> {
        let composite = matches!(&mapping.rivet_type,
            RivetType::Unsupported { reason, .. } if reason == PG_COMPOSITE_REASON);
        let named_object = OBJECT_NAME_TYPES.contains(&mapping.source_native_type.as_str());
        if (composite || named_object) && seeded!("pg-unread-cursor-text-admitted", false, true) {
            return Answer::refuted(OrderBreak::NotReadBack);
        }
        Answer::proven((), Evidence::Fact(Fact::SortsAsItCompares))
    }

    fn declares_types(&self) -> bool {
        true
    }

    fn native_types(&self) -> Vec<String> {
        arrow_convert::native_types()
    }

    fn cdc_common_kinds(&self) -> Vec<CommonKind> {
        self.common_kinds()
    }

    fn reads(&self, native: &str, src: Kind, tgt: Kind) -> bool {
        if seeded!(
            "text-over-a-typed-column-refused",
            tgt == Kind::Text && matches!(src, Kind::Bool | Kind::I16 | Kind::I32 | Kind::I64),
            false
        ) {
            return false;
        }
        postgres_reads(src, tgt) || is_untyped_numeric(native, src) && tgt == Kind::Dec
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

    fn is_never_json_unmapped(&self, t: &RivetType) -> bool {
        is_never_json_unmapped(t)
    }

    fn is_xml_document(&self, native: &str) -> bool {
        is_xml_native(native)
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
        Some(is_server_text)
    }

    fn keeps_values(&self, from: &str, to: &str) -> bool {
        from == to
    }

    fn stopped_delete(&self, _columns: &[TypeMapping]) -> Option<String> {
        None
    }
}

/// Whether `t` is a PostgreSQL type no Rivet mapping covers whose server text is not the value's JSON: every one but `JSON_TEXT_NATIVE`, a range whose `[1,5]` parses as an array and a bit string whose `101` parses as a number included.
fn is_never_json_unmapped(t: &RivetType) -> bool {
    matches!(t, RivetType::Unsupported { native_type, reason }
        if reason == PG_COMPOSITE_REASON
            || reason == PG_UNMAPPED_REASON && !JSON_TEXT_NATIVE.contains(&native_type.as_str()))
        && seeded!("unmapped-never-json-read-as-json", false, true)
}

/// Whether the batch reader delivers a `src` column declared text as the server's own text, which a change stream renders in its own form.
fn is_server_text(src: &RivetType) -> bool {
    matches!(
        kind_of(src),
        Kind::Date | Kind::Time | Kind::Naive | Kind::Utc | Kind::List
    ) && !is_numeric_list(src)
}

/// Whether `src` is a PostgreSQL `numeric[]`, whose text both CDC legs write as the server prints it.
fn is_numeric_list(src: &RivetType) -> bool {
    let RivetType::List { inner } = src else {
        return false;
    };
    if let RivetType::Unsupported { native_type, .. } = &**inner {
        return native_type == "numeric";
    }
    matches!(&**inner, RivetType::Decimal { .. })
}

/// Whether a column is a `numeric` whose precision no catalog told: declared without one, or an expression of a `query:`.
fn is_untyped_numeric(native: &str, src: Kind) -> bool {
    native == "numeric"
        && src == Kind::Unsupported
        && seeded!("decimal-over-an-untyped-numeric-refused", false, true)
}

/// The kinds a PostgreSQL column of kind `src` is read as.
fn postgres_reads(src: Kind, tgt: Kind) -> bool {
    use Kind::{
        Binary, Bool, Date, Dec, Enum, F32, F64, I16, I32, I64, Interval, Json, List, Naive,
        NaiveNs, Text, Time, U64, Unsupported, Utc, UtcNs, Uuid,
    };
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
        U64 | F32 | F64 | NaiveNs | UtcNs | Binary => &[],
    };
    allowed.contains(&tgt)
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::PostgresEngine;
    use crate::source::postgres::engine_types::{
        JSON_TEXT_NATIVE, PG_COMPOSITE_REASON, PG_UNMAPPED_REASON,
    };
    use crate::types::override_table::{override_is_read, resolve_column};
    use crate::types::{ColumnOverrides, EngineTypes, RivetType};

    /// The text of the refusal `resolve_column` raises for a pair the table does not read.
    fn refusal_message(
        types: &dyn EngineTypes,
        column: &str,
        native: &str,
        detected: &RivetType,
        target: &RivetType,
    ) -> String {
        let overrides = ColumnOverrides::from([(column.to_string(), target.clone())]);
        resolve_column(types, &overrides, column, native, || detected.clone())
            .unwrap_err()
            .to_string()
    }

    fn unmapped(native: &str) -> RivetType {
        RivetType::Unsupported {
            native_type: native.into(),
            reason: PG_UNMAPPED_REASON.into(),
        }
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

    /// An unmapped type is never JSON unless its text can hold a document, and it is not read as json.
    #[test]
    fn an_unmapped_type_is_never_json_unless_its_text_can_be_a_document() {
        for (natives, never) in [(NEVER_JSON, true), (JSON_TEXT_NATIVE, false)] {
            for native in natives {
                let src = unmapped(native);
                assert_eq!(
                    PostgresEngine.is_never_json_unmapped(&src),
                    never,
                    "{native}"
                );
                let read = override_is_read(&PostgresEngine, native, &src, &RivetType::Json);
                assert_eq!(read, !never, "{native} -> json");
            }
        }
    }

    /// A never-JSON name under a reason that is not PostgreSQL's own is not classified.
    #[test]
    fn a_never_json_name_under_another_reason_is_not_classified() {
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
                assert!(
                    !PostgresEngine.is_never_json_unmapped(&src),
                    "{native} under `{reason}`"
                );
            }
        }
    }

    #[test]
    fn an_unmapped_never_json_type_still_reads_as_text_and_its_json_refusal_names_that_remedy() {
        let inet = unmapped("inet");
        assert!(override_is_read(
            &PostgresEngine,
            "inet",
            &inet,
            &RivetType::Text
        ));
        assert!(override_is_read(
            &PostgresEngine,
            "inet",
            &inet,
            &RivetType::String
        ));
        assert!(!override_is_read(
            &PostgresEngine,
            "inet",
            &inet,
            &RivetType::Uuid
        ));
        assert_eq!(
            refusal_message(&PostgresEngine, "v", "inet", &inet, &RivetType::Json),
            "column `v` is inet (read as unsupported(inet)) and `columns:` declares it json — Postgres does not convert that pair, and its text is never JSON. Instead: declare `v: text` to deliver the column as text, or remove the override."
        );
    }

    /// A composite and the name of a catalog object are no cursor, whoever named the type; every other type sorts as it compares.
    #[test]
    fn a_cursor_text_the_server_does_not_read_back_is_refused() {
        use crate::types::{SourceColumn, TypeMapping};
        let unmapped = |native: &str, reason: &str| RivetType::Unsupported {
            native_type: native.into(),
            reason: reason.into(),
        };
        for (native, read, sorted) in [
            ("my_pair", unmapped("my_pair", PG_COMPOSITE_REASON), false),
            ("regclass", unmapped("regclass", PG_UNMAPPED_REASON), false),
            ("inet", unmapped("inet", PG_UNMAPPED_REASON), true),
            ("my_status", RivetType::Enum, true),
        ] {
            let column = SourceColumn::simple("k", native, false);
            let mapping = TypeMapping::from_source(&column, read);
            let told = PostgresEngine.seek_order(&mapping).settle(|no| no);
            assert_eq!(told.is_ok(), sorted, "{native}");
        }
    }

    #[test]
    fn a_json_refusal_over_a_type_text_cannot_replace_keeps_the_generic_remedy() {
        let text = refusal_message(
            &PostgresEngine,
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
    fn a_composite_reads_as_text_and_not_as_json() {
        let pair = RivetType::Unsupported {
            native_type: "my_pair".into(),
            reason: PG_COMPOSITE_REASON.into(),
        };
        assert!(PostgresEngine.is_never_json_unmapped(&pair));
        assert!(!override_is_read(
            &PostgresEngine,
            "my_pair",
            &pair,
            &RivetType::Json
        ));
        assert!(override_is_read(
            &PostgresEngine,
            "my_pair",
            &pair,
            &RivetType::Text
        ));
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
            "xid", "xid8", "cid", "char", "citext", "unknown", "numeric", "vector",
        ] {
            let src = unmapped(native);
            for t in &pairs {
                let want = matches!(t, RivetType::Text | RivetType::String | RivetType::Json);
                assert_eq!(
                    override_is_read(&PostgresEngine, native, &src, t),
                    want,
                    "{native} -> {}",
                    t.label()
                );
            }
        }
    }

    /// A `numeric` of no known precision reads as any decimal of a scale from zero up, and as no other number; no other unmapped type reads as a decimal.
    #[test]
    fn an_untyped_numeric_reads_as_a_declared_decimal_only() {
        let decimal = |precision, scale| RivetType::Decimal { precision, scale };
        let numeric = unmapped("numeric");
        let reads = |native: &str, t: &RivetType| {
            override_is_read(&PostgresEngine, native, &unmapped(native), t)
        };
        for t in [decimal(10, 2), decimal(38, 18), decimal(50, 10)] {
            assert_eq!(
                resolve_column(
                    &PostgresEngine,
                    &ColumnOverrides::from([("v".into(), t.clone())]),
                    "v",
                    "numeric",
                    || numeric.clone()
                )
                .unwrap(),
                t
            );
        }
        for t in [decimal(5, -2), RivetType::Int64, RivetType::Float64] {
            assert!(!reads("numeric", &t), "numeric -> {}", t.label());
        }
        for native in ["money", "_numeric", "inet"] {
            assert!(!reads(native, &decimal(10, 2)), "{native}");
        }
    }

    /// PostgreSQL reads no unmapped column under any override and names `xml` as an XML document.
    #[test]
    fn postgres_states_its_column_facts() {
        let types = PostgresEngine;
        assert_eq!(format!("{:?}", types.engine_name()), "Postgres");
        assert!(!types.reads_unmapped("x"));
        assert!(!types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), None);
        assert!(!types.is_never_json_bytes("bytea", &RivetType::Binary));
        assert!(types.is_xml_document("XML"));
        assert_eq!(
            types.own_refusal("time", &RivetType::Date, &RivetType::Json),
            None
        );
        assert_eq!(types.native_label("datetimen"), "datetimen");
    }

    /// A PostgreSQL timestamp of `unit` with no zone.
    fn stamp(unit: crate::types::TimeUnit) -> RivetType {
        RivetType::Timestamp {
            unit,
            timezone: None,
        }
    }

    /// A PostgreSQL array of `inner`.
    fn list_of(inner: RivetType) -> RivetType {
        RivetType::List {
            inner: Box::new(inner),
        }
    }

    /// A date, time, timestamp or non-numeric array declared text is unordered as a cursor, nothing else is, and the stream refuses none of them itself.
    #[test]
    fn a_server_rendered_column_is_refused_as_a_text_cursor_and_not_by_the_stream() {
        use crate::types::TimeUnit;
        let unordered = PostgresEngine.unordered_text_cursor().unwrap();
        assert_eq!(PostgresEngine.stopped_delete(&[]), None);
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        for src in [
            RivetType::Date,
            time,
            stamp(TimeUnit::Microsecond),
            list_of(RivetType::Int32),
        ] {
            assert!(!PostgresEngine.stream_refuses_unread_text(&src), "{src:?}");
            assert!(unordered(&src), "{src:?}");
        }
        let numeric = RivetType::Decimal {
            precision: 10,
            scale: 2,
        };
        let unmapped_numeric = RivetType::Unsupported {
            native_type: "numeric".into(),
            reason: String::new(),
        };
        for src in [
            RivetType::Int32,
            RivetType::String,
            RivetType::Uuid,
            stamp(TimeUnit::Nanosecond),
            list_of(numeric),
            list_of(unmapped_numeric),
        ] {
            assert!(!PostgresEngine.stream_refuses_unread_text(&src), "{src:?}");
            assert!(!unordered(&src), "{src:?}");
        }
    }

    /// A scalar the engine reads and an array of one are named, a vector by its elements; an unmapped type, an array of one and an array of arrays are not.
    #[test]
    fn the_native_types_are_the_ones_a_column_is_delivered_from() {
        let named = PostgresEngine.native_types();
        let holds = |t: &&str| named.iter().any(|n| n == t);
        let delivered = [
            "bool",
            "numeric",
            "oid",
            "name",
            "_name",
            "_numeric",
            "_oid",
            "int2vector",
            "oidvector",
        ];
        assert_eq!(
            delivered.iter().filter(|t| holds(t)).count(),
            delivered.len(),
            "{named:?}"
        );
        let refused = [
            "inet",
            "_inet",
            "_int2vector",
            "_oidvector",
            "record",
            "int4range",
        ];
        assert_eq!(refused.iter().filter(|t| holds(t)).count(), 0, "{named:?}");
    }
}
