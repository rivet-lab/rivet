//! What MongoDB knows about its own column types, as the override table asks it.

use crate::answer::Answer;
use crate::config::SourceType;
use crate::types::kind::CommonKind;
use crate::types::override_table::Kind;
use crate::types::{EngineTypes, OrderBreak, RivetType, TypeMapping, listed_order};

use crate::source::mongo::MongoEngine;

impl EngineTypes for MongoEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Mongo
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        Vec::new()
    }

    fn seek_order(&self, mapping: &TypeMapping) -> Answer<(), OrderBreak> {
        listed_order(self, mapping)
    }

    fn declares_types(&self) -> bool {
        false
    }

    fn native_types(&self) -> Vec<String> {
        vec![]
    }

    fn cdc_common_kinds(&self) -> Vec<CommonKind> {
        vec![]
    }

    fn reads(&self, _native: &str, src: Kind, tgt: Kind) -> bool {
        src == Kind::Json && tgt == Kind::Text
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

    fn is_never_json_unmapped(&self, _t: &RivetType) -> bool {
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

#[cfg(test)]
mod tests {
    use crate::error::codes;
    use crate::source::mongo::MongoEngine;
    use crate::types::override_table::{override_is_read, resolve_column};
    use crate::types::{ColumnOverrides, EngineTypes, RivetType};

    fn one(column: &str, t: RivetType) -> ColumnOverrides {
        ColumnOverrides::from([(column.to_string(), t)])
    }

    #[test]
    fn an_unread_pair_is_refused_with_the_wire_code_and_names_column_and_both_types() {
        let err = resolve_column(
            &MongoEngine,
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
        let doc = |t: RivetType| override_is_read(&MongoEngine, "document", &RivetType::Json, &t);
        assert!(doc(RivetType::String));
        assert!(!doc(RivetType::Int64));
        assert!(!override_is_read(
            &MongoEngine,
            "objectid",
            &RivetType::String,
            &RivetType::Json
        ));
    }

    /// MongoDB claims no engine fact beyond its one document pair, and passes a column no type covers.
    #[test]
    fn mongo_states_its_column_facts() {
        let types = MongoEngine;
        assert_eq!(format!("{:?}", types.engine_name()), "Mongo");
        assert_eq!(MongoEngine.native_types(), Vec::<String>::new());
        assert!(types.reads_unmapped("x"));
        assert!(!types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), None);
        assert!(!types.is_never_json_bytes("binData", &RivetType::Binary));
        assert!(!types.is_xml_document("xml"));
        assert_eq!(
            types.own_refusal("time", &RivetType::Date, &RivetType::Json),
            None
        );
        assert_eq!(types.native_label("datetimen"), "datetimen");
        assert!(!types.stream_refuses_unread_text(&RivetType::Uuid));
        assert!(types.unordered_text_cursor().is_none());
        assert_eq!(types.stopped_delete(&[]), None);
    }
}
