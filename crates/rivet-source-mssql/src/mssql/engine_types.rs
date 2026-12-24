//! What SQL Server knows about its own column types, as the override table asks it.

use crate::config::SourceType;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, declares_text, is_opaque_text_native, kind_of};
use crate::types::{CdcText, ColumnOverrides, EngineTypes, RivetType};

use super::MssqlEngine;

const STAMPS: &[Kind] = &[Kind::Naive, Kind::Utc];
const STAMPS_NS: &[Kind] = &[Kind::Naive, Kind::Utc, Kind::NaiveNs, Kind::UtcNs];
/// The wire types finer than a microsecond, each with the type that holds its full range.
const FINE_STAMPS: &[(&str, &str)] = &[
    ("datetime2", "timestamp"),
    ("datetimeoffsetn", "timestamp_tz"),
];

impl EngineTypes for MssqlEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Mssql
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        super::arrow_convert::common_kinds()
    }

    fn reads(&self, native: &str, src: Kind, tgt: Kind) -> bool {
        if seeded!(
            "text-over-a-typed-column-refused",
            tgt == Kind::Text && matches!(src, Kind::I16 | Kind::I32 | Kind::I64 | Kind::Dec),
            false
        ) {
            return false;
        }
        mssql_reads(native, src, tgt)
    }

    fn reads_unmapped(&self, _native: &str) -> bool {
        true
    }

    fn refuses_time_over_time(&self) -> bool {
        false
    }

    fn decimal_ceiling(&self) -> Option<u8> {
        Some(38)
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
        match native {
            "datetimeoffsetn" => "datetimeoffset",
            "datetimen" => "datetime or smalldatetime",
            "datetime4" => "smalldatetime",
            other => other,
        }
    }

    fn cdc_text(&self, _native: &str, src: &RivetType) -> CdcText {
        let kind = kind_of(src);
        if matches!(kind, Kind::Naive | Kind::Utc | Kind::NaiveNs | Kind::UtcNs) {
            CdcText::Refused
        } else if matches!(kind, Kind::Date | Kind::Uuid) {
            CdcText::RefusedIfUnread
        } else {
            CdcText::Alike
        }
    }

    fn guards_cdc_baseline_text(&self, overrides: &ColumnOverrides) -> bool {
        declares_text(overrides) && seeded!("cdc-leg-mssql-datetime-text", false, true)
    }

    fn full_range_declaration(&self, native: &str) -> Option<&'static str> {
        FINE_STAMPS
            .iter()
            .find(|(wire, _)| *wire == native)
            .map(|(_, microseconds)| *microseconds)
    }

    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
        None
    }
}

/// Whether a native type is one of the money types.
fn is_money(native: &str) -> bool {
    matches!(
        native.to_ascii_lowercase().as_str(),
        "money" | "money4" | "smallmoney"
    )
}

/// The kinds a SQL Server column of kind `src` is read as.
fn mssql_reads(native: &str, src: Kind, tgt: Kind) -> bool {
    use Kind::*;
    let allowed: &[Kind] = match src {
        Dec if is_money(native) => &[Dec, F64, Text],
        Dec => &[Dec, Text],
        I16 | I32 => &[Dec, Text],
        I64 => &[I64, Dec, Text],
        Text if is_opaque_text_native(native)
            && seeded!("mssql-opaque-text-json-read", false, true) =>
        {
            &[Text, Uuid]
        }
        Text => &[Text, Json, Uuid],
        Naive if seeded!("mssql-text-over-datetime-refused", true, false) => STAMPS_NS,
        Utc if seeded!("mssql-text-over-datetime-refused", true, false) => STAMPS,
        Naive => &[Naive, Utc, NaiveNs, UtcNs, Text],
        Utc => &[Naive, Utc, Text],
        Bool | U64 | F32 | F64 | Date | Time | NaiveNs | UtcNs | Json | Enum | Interval | Uuid
        | Binary | List | Unsupported => &[],
    };
    allowed.contains(&tgt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::codes;
    use crate::types::override_table::{override_is_read, resolve_column};
    use crate::types::{ColumnOverrides, TimeUnit};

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

    fn one(column: &str, t: RivetType) -> ColumnOverrides {
        ColumnOverrides::from([(column.to_string(), t)])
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
                override_is_read(&MssqlEngine, native, &src, &RivetType::String),
                "{native}"
            );
            assert!(
                !override_is_read(&MssqlEngine, native, &src, &RivetType::Json),
                "{native} json"
            );
            assert!(
                !override_is_read(&MssqlEngine, native, &src, &RivetType::Int64),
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
                    !override_is_read(&MssqlEngine, native, &src, &tgt),
                    "{native} {tgt:?}"
                );
                let err = resolve_column(&MssqlEngine, &one("t", tgt), "t", native, || src.clone())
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
    fn sql_server_refuses_json_over_xml_a_clr_udt_and_a_sql_variant_and_names_the_text_remedy() {
        for native in ["xml", "udt", "ssvariant", "XML", "Udt"] {
            let src = RivetType::String;
            assert!(
                !override_is_read(&MssqlEngine, native, &src, &RivetType::Json),
                "{native} json"
            );
            let said = refusal_message(&MssqlEngine, "v", native, &src, &RivetType::Json);
            assert!(said.contains("and its text is never JSON"), "{said}");
            assert!(
                said.contains("declare `v: text` to deliver the column as text"),
                "{said}"
            );
            for tgt in [RivetType::String, RivetType::Text, RivetType::Uuid] {
                assert!(
                    override_is_read(&MssqlEngine, native, &src, &tgt),
                    "{native} {}",
                    tgt.label()
                );
            }
        }
    }

    /// A refusal spells a SQL Server wire label as the DDL type the column was declared with.
    #[test]
    fn a_wire_label_is_spelled_as_the_ddl_type() {
        for (wire, said) in [
            ("datetimeoffsetn", "datetimeoffset"),
            ("datetimen", "datetime or smalldatetime"),
            ("datetime4", "smalldatetime"),
            ("datetime2", "datetime2"),
        ] {
            assert_eq!(MssqlEngine.native_label(wire), said);
        }
    }

    /// SQL Server caps a decimal at 38 digits and claims no byte, XML or own-refusal fact.
    #[test]
    fn sql_server_states_its_column_facts() {
        let types = MssqlEngine;
        assert_eq!(format!("{:?}", types.engine_name()), "Mssql");
        assert!(types.reads_unmapped("x"));
        assert!(!types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), Some(38));
        assert!(!types.is_never_json_bytes("varbinary", &RivetType::Binary));
        assert!(!types.is_xml_document("xml"));
        assert_eq!(
            types.own_refusal("time", &RivetType::Date, &RivetType::Json),
            None
        );
    }

    /// A date-time declared text is refused on both CDC legs, a date or uniqueidentifier by the stream where the table does not read it, and only the fine types name a full-range declaration.
    #[test]
    fn sql_server_states_how_its_change_stream_writes_a_declared_text() {
        let stamp = |unit| RivetType::Timestamp {
            unit,
            timezone: None,
        };
        let text = |src: &RivetType| MssqlEngine.cdc_text("x", src);
        for unit in [TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            assert_eq!(text(&stamp(unit)), CdcText::Refused);
        }
        let zoned = RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: Some("UTC".into()),
        };
        assert_eq!(text(&zoned), CdcText::Refused);
        for src in [RivetType::Date, RivetType::Uuid] {
            assert_eq!(text(&src), CdcText::RefusedIfUnread, "{src:?}");
        }
        for src in [RivetType::Int32, RivetType::String, RivetType::Float64] {
            assert_eq!(text(&src), CdcText::Alike, "{src:?}");
        }
        let declared = |t| ColumnOverrides::from([("c".to_string(), t)]);
        assert!(MssqlEngine.guards_cdc_baseline_text(&declared(RivetType::Text)));
        assert!(!MssqlEngine.guards_cdc_baseline_text(&declared(RivetType::Int64)));
        assert!(!MssqlEngine.guards_cdc_baseline_text(&ColumnOverrides::new()));
        assert!(MssqlEngine.unordered_text_cursor().is_none());
        for (native, us) in [
            ("datetime2", Some("timestamp")),
            ("datetimeoffsetn", Some("timestamp_tz")),
            ("datetimen", None),
            ("datetime4", None),
        ] {
            assert_eq!(MssqlEngine.full_range_declaration(native), us, "{native}");
        }
    }
}
