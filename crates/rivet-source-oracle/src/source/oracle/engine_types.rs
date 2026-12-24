//! What Oracle knows about its own column types, as the override table asks it.

use crate::config::SourceType;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, TEXTS, is_xml_native, kind_of};
use crate::types::{CdcText, ColumnOverrides, EngineTypes, RivetType};

use super::OracleEngine;

impl EngineTypes for OracleEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Oracle
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        super::arrow_convert::common_kinds()
    }

    fn reads(&self, native: &str, src: Kind, tgt: Kind) -> bool {
        oracle_reads(native, src, tgt)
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

    fn is_never_json_bytes(&self, _native: &str, t: &RivetType) -> bool {
        *t == RivetType::Binary
    }

    fn is_xml_document(&self, native: &str) -> bool {
        is_xml_native(native) || native.eq_ignore_ascii_case("object")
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

    fn cdc_text(&self, native: &str, src: &RivetType) -> CdcText {
        if kind_of(src) == Kind::Binary && native.eq_ignore_ascii_case("raw") {
            CdcText::Differs
        } else {
            CdcText::Alike
        }
    }

    fn guards_cdc_baseline_text(&self, _overrides: &ColumnOverrides) -> bool {
        false
    }

    fn full_range_declaration(&self, _native: &str) -> Option<&'static str> {
        None
    }

    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
        None
    }
}

/// Whether a native type is a `NUMBER`, of any precision.
fn is_number(native: &str) -> bool {
    native.to_ascii_lowercase().starts_with("number")
}

/// The kinds an Oracle column of kind `src` is read as.
fn oracle_reads(native: &str, src: Kind, tgt: Kind) -> bool {
    use Kind::*;
    if is_number(native) {
        return matches!(tgt, I16 | I32 | I64 | F64 | Dec | Text | Json);
    }
    let allowed: &[Kind] = match src {
        F32 => &[F32, F64, Text, Json],
        F64 => &[F64, Text, Json],
        Text | Bool => TEXTS,
        Interval => &[Text],
        Naive | Utc => &[Naive, Utc, NaiveNs, UtcNs, Date, Text],
        Binary => &[Binary, Uuid, Text],
        I16 | I32 | I64 | U64 | Dec | Date | Time | NaiveNs | UtcNs | Json | Enum | Uuid | List
        | Unsupported => &[],
    };
    allowed.contains(&tgt)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Oracle caps a decimal at 38 digits, keeps binary bytes out of JSON and names XMLTYPE and object as XML.
    #[test]
    fn oracle_states_its_column_facts() {
        let types = OracleEngine;
        assert_eq!(format!("{:?}", types.engine_name()), "Oracle");
        assert!(types.reads_unmapped("x"));
        assert!(!types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), Some(38));
        assert!(types.is_never_json_bytes("RAW", &RivetType::Binary));
        assert!(!types.is_never_json_bytes("CLOB", &RivetType::String));
        for native in ["xml", "XMLTYPE", "object", "OBJECT"] {
            assert!(types.is_xml_document(native), "{native}");
        }
        assert!(!types.is_xml_document("clob"));
        assert_eq!(
            types.own_refusal("DATE", &RivetType::Date, &RivetType::Json),
            None
        );
        assert_eq!(types.native_label("datetimen"), "datetimen");
    }

    /// Only a `RAW` is spelled otherwise by the Oracle change stream, and no leg refuses a text declaration.
    #[test]
    fn only_an_oracle_raw_is_spelled_otherwise_on_the_change_stream() {
        let types = OracleEngine;
        for native in ["raw", "RAW"] {
            assert_eq!(
                types.cdc_text(native, &RivetType::Binary),
                CdcText::Differs,
                "{native}"
            );
        }
        for (native, src) in [("BLOB", RivetType::Binary), ("RAW", RivetType::String)] {
            assert_eq!(types.cdc_text(native, &src), CdcText::Alike, "{native}");
        }
        let text = ColumnOverrides::from([("c".to_string(), RivetType::Text)]);
        assert!(!types.guards_cdc_baseline_text(&text));
        assert_eq!(types.full_range_declaration("TIMESTAMP(9)"), None);
        assert!(types.unordered_text_cursor().is_none());
    }
}
