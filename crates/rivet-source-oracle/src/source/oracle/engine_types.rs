//! What Oracle knows about its own column types, as the override table asks it.

use crate::answer::Answer;
use crate::config::SourceType;
use crate::source::oracle::arrow_convert;
use crate::source::oracle::cdc;
use crate::source::oracle::column_alters;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, TEXTS, is_xml_native};
use crate::types::{EngineTypes, OrderBreak, RivetType, TypeMapping, listed_order};

use crate::source::oracle::OracleEngine;

impl EngineTypes for OracleEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Oracle
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        arrow_convert::common_kinds()
    }

    fn seek_order(&self, mapping: &TypeMapping) -> Answer<(), OrderBreak> {
        listed_order(self, mapping)
    }

    fn declares_types(&self) -> bool {
        true
    }

    fn native_types(&self) -> Vec<String> {
        arrow_convert::native_types()
    }

    fn cdc_common_kinds(&self) -> Vec<CommonKind> {
        cdc::cell::common_kinds()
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

    fn is_never_json_unmapped(&self, _t: &RivetType) -> bool {
        false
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

    fn stream_refuses_unread_text(&self, _src: &RivetType) -> bool {
        false
    }

    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
        None
    }

    fn keeps_values(&self, from: &str, to: &str) -> bool {
        from == to || column_alters::keeps_values(from, to)
    }

    fn stopped_delete(&self, _columns: &[TypeMapping]) -> Option<String> {
        None
    }
}

/// Whether a native type is a `NUMBER`, of any precision.
fn is_number(native: &str) -> bool {
    native.to_ascii_lowercase().starts_with("number")
}

/// The kinds an Oracle column of kind `src` is read as.
fn oracle_reads(native: &str, src: Kind, tgt: Kind) -> bool {
    use Kind::{
        Binary, Bool, Date, Dec, Enum, F32, F64, I16, I32, I64, Interval, Json, List, Naive,
        NaiveNs, Text, Time, U64, Unsupported, Utc, UtcNs, Uuid,
    };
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
    use crate::source::oracle::OracleEngine;
    use crate::types::{EngineTypes, RivetType};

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

    /// The stream raises no refusal of its own for a text declaration.
    #[test]
    fn an_oracle_stream_raises_no_text_refusal_of_its_own() {
        for src in [RivetType::Date, RivetType::Uuid, RivetType::Binary] {
            assert!(!OracleEngine.stream_refuses_unread_text(&src), "{src:?}");
        }
        assert!(OracleEngine.unordered_text_cursor().is_none());
        assert_eq!(OracleEngine.stopped_delete(&[]), None);
    }

    /// The native types Oracle delivers, named as a mapping reports them.
    #[test]
    fn the_native_types_are_the_ones_a_column_is_delivered_from() {
        assert_eq!(
            OracleEngine.native_types(),
            [
                "binary_double",
                "binary_float",
                "blob",
                "boolean",
                "char",
                "clob",
                "date",
                "interval_ds",
                "interval_ym",
                "json",
                "long",
                "long_raw",
                "nchar",
                "nclob",
                "number",
                "nvarchar",
                "object",
                "raw",
                "rowid",
                "timestamp",
                "timestamp_ltz",
                "timestamp_tz",
                "urowid",
                "varchar",
                "vector",
            ]
        );
    }
}
