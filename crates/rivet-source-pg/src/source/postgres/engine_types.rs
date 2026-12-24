//! What PostgreSQL knows about its own column types, as the override table asks it.

use crate::config::SourceType;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, TEXTS, declares_text, is_xml_native, kind_of};
use crate::types::{CdcText, ColumnOverrides, EngineTypes, RivetType};

use super::PostgresEngine;

impl EngineTypes for PostgresEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Postgres
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        super::arrow_convert::common_kinds()
    }

    fn reads(&self, _native: &str, src: Kind, tgt: Kind) -> bool {
        if seeded!(
            "text-over-a-typed-column-refused",
            tgt == Kind::Text && matches!(src, Kind::Bool | Kind::I16 | Kind::I32 | Kind::I64),
            false
        ) {
            return false;
        }
        postgres_reads(src, tgt)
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

    fn cdc_text(&self, _native: &str, src: &RivetType) -> CdcText {
        if is_server_text(src) {
            CdcText::Refused
        } else {
            CdcText::Alike
        }
    }

    fn guards_cdc_baseline_text(&self, overrides: &ColumnOverrides) -> bool {
        declares_text(overrides) && seeded!("cdc-leg-text-declaration", false, true)
    }

    fn full_range_declaration(&self, _native: &str) -> Option<&'static str> {
        None
    }

    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
        Some(is_server_text)
    }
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

/// The kinds a PostgreSQL column of kind `src` is read as.
fn postgres_reads(src: Kind, tgt: Kind) -> bool {
    use Kind::*;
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
    use super::*;
    use crate::types::ColumnOverrides;
    use crate::types::override_table::{
        PG_COMPOSITE_REASON, PG_UNMAPPED_REASON, override_is_read, resolve_column,
    };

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

    /// A date, time, timestamp or non-numeric array declared text is refused on the CDC legs and unordered as a cursor, and nothing else is.
    #[test]
    fn a_server_rendered_column_is_refused_on_the_cdc_legs_and_as_a_text_cursor() {
        use crate::types::TimeUnit;
        let unordered = PostgresEngine.unordered_text_cursor().unwrap();
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        for src in [
            RivetType::Date,
            time,
            stamp(TimeUnit::Microsecond),
            list_of(RivetType::Int32),
        ] {
            assert_eq!(
                PostgresEngine.cdc_text("x", &src),
                CdcText::Refused,
                "{src:?}"
            );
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
            assert_eq!(
                PostgresEngine.cdc_text("x", &src),
                CdcText::Alike,
                "{src:?}"
            );
            assert!(!unordered(&src), "{src:?}");
        }
        let declared = |t| ColumnOverrides::from([("c".to_string(), t)]);
        assert!(PostgresEngine.guards_cdc_baseline_text(&declared(RivetType::Text)));
        assert!(!PostgresEngine.guards_cdc_baseline_text(&declared(RivetType::Int64)));
        assert!(!PostgresEngine.guards_cdc_baseline_text(&ColumnOverrides::new()));
        assert_eq!(PostgresEngine.full_range_declaration("timestamp"), None);
    }
}
