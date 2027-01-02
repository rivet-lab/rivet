//! What the override table asks of one source engine (ADR-0042): each engine answers in its own crate.

use crate::answer::{Answer, Evidence, Fact, Why};
use crate::engine::SourceType;
use crate::types::kind::CommonKind;
use crate::types::override_table::Kind;
use crate::types::{RivetType, TypeMapping};

/// What one source engine knows about its own column types.
pub trait EngineTypes: Sync {
    /// The engine's name as a refusal prints it.
    fn engine_name(&self) -> &dyn std::fmt::Debug;

    /// The common kinds some column of this engine is read as, in declaration order.
    fn common_kinds(&self) -> Vec<CommonKind>;

    /// The names of the native types this engine delivers by default, as a mapping reports them; empty for an engine with no typed column.
    fn native_types(&self) -> Vec<String>;

    /// Whether the server sorts a column read as `mapping` by the relation it compares the text of a cursor by; the cause of a no continues the column's name.
    fn seek_order(&self, mapping: &TypeMapping) -> Answer<(), OrderBreak>;

    /// Whether the source declares a type for each column; where it does not, a source type is what the values of the moment tell.
    fn declares_types(&self) -> bool;

    /// The common kinds a column the change stream captures is read as; every kind of the engine unless its stream refuses some column types.
    fn cdc_common_kinds(&self) -> Vec<CommonKind>;

    /// Whether the batch converter turns a column of kind `src`, declared `native`, into kind `tgt`.
    fn reads(&self, native: &str, src: Kind, tgt: Kind) -> bool;

    /// Whether a column declared `native` that no Rivet type covers is read under any override.
    fn reads_unmapped(&self, native: &str) -> bool;

    /// Whether a time override over a time column is refused whatever the units.
    fn refuses_time_over_time(&self) -> bool;

    /// The widest decimal precision the converter builds; `None` when it has no ceiling.
    fn decimal_ceiling(&self) -> Option<u8>;

    /// Whether a column read as `t` under `native` is delivered as raw bytes or a bit pattern, never JSON text.
    fn is_never_json_bytes(&self, native: &str, t: &RivetType) -> bool;

    /// Whether `t` is a type of this engine no Rivet mapping covers whose server text is never JSON.
    fn is_never_json_unmapped(&self, t: &RivetType) -> bool;

    /// Whether a column declared `native` is an XML document.
    fn is_xml_document(&self, native: &str) -> bool;

    /// The consequence and the remedy a refusal states when the engine's own replace the shared ones.
    fn own_refusal(
        &self,
        native: &str,
        detected: &RivetType,
        target: &RivetType,
    ) -> Option<(&'static str, &'static str)>;

    /// The name the native type `native` has in a refusal.
    fn native_label<'a>(&self, native: &'a str) -> &'a str;

    /// Whether the change stream itself raises the override table's refusal of text over a column autodetected as `src`, a pair the shared CDC builder would write.
    fn stream_refuses_unread_text(&self, src: &RivetType) -> bool;

    /// The test of a column whose declared text does not sort in its value order; `None` when the engine has no such column.
    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool>;

    /// Whether the server kept every value as it was when a column declared `from` was altered to `to`; `false` where the engine does not prove it.
    fn keeps_values(&self, from: &str, to: &str) -> bool;

    /// Why the change stream stops at a delete in a table of `columns`, whose deleted row holds no value of some, with the way out; `None` when it reads every delete.
    fn stopped_delete(&self, columns: &[TypeMapping]) -> Option<String>;
}

/// Why the order of a column of some type is not the order of the values a run stores of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderBreak {
    /// The server does not read the printed value back as a value of the type.
    NotReadBack,
}

impl std::fmt::Display for OrderBreak {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotReadBack => {
                "has a type whose printed value the server does not read back to compare with"
            }
        })
    }
}

/// The order of a type `types` delivers, which the live walk over the type ledger holds against the comparison; any other type is not known.
pub fn listed_order(types: &dyn EngineTypes, mapping: &TypeMapping) -> Answer<(), OrderBreak> {
    let base = |native: &str| {
        let base = native.split_once('(').map_or(native, |(base, _)| base);
        base.trim().to_ascii_lowercase()
    };
    let native = base(&mapping.source_native_type);
    let listed = types
        .native_types()
        .iter()
        .any(|known| base(known) == native);
    if listed || seeded!("cursor-type-not-listed-read-as-ordered", true, false) {
        Answer::proven((), Evidence::Fact(Fact::SortsAsItCompares))
    } else {
        Answer::unknown(Why::NotListed(mapping.source_native_type.clone()))
    }
}

/// The type facts of an engine whose reader this build or test does not hold: no pair is read.
pub struct UnreadTypes(pub SourceType);

impl EngineTypes for UnreadTypes {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &self.0
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        Vec::new()
    }

    fn seek_order(&self, _mapping: &TypeMapping) -> Answer<(), OrderBreak> {
        Answer::proven((), Evidence::Fact(Fact::SortsAsItCompares))
    }

    fn declares_types(&self) -> bool {
        true
    }

    fn native_types(&self) -> Vec<String> {
        vec![]
    }

    fn cdc_common_kinds(&self) -> Vec<CommonKind> {
        vec![]
    }

    fn reads(&self, _native: &str, _src: Kind, _tgt: Kind) -> bool {
        false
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
    use crate::engine::SourceType;
    use crate::types::RivetType;
    use crate::types::engine_types::{EngineTypes, UnreadTypes};
    use crate::types::override_table::Kind;

    /// An unread engine reads no pair, claims no engine fact and labels a native type as it is written.
    #[test]
    fn an_unread_engine_reads_nothing_and_claims_nothing() {
        let types = UnreadTypes(SourceType::Oracle);
        assert_eq!(format!("{:?}", types.engine_name()), "Oracle");
        assert_eq!(types.native_types(), Vec::<String>::new());
        assert!(!types.reads("number", Kind::I32, Kind::I64));
        assert!(!types.reads_unmapped("x"));
        assert!(!types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), None);
        assert!(!types.is_never_json_bytes("raw", &RivetType::Binary));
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
