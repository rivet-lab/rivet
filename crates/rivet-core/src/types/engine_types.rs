//! What the override table asks of one source engine (ADR-0042): each engine answers in its own crate.

use super::RivetType;
use super::override_table::Kind;
use crate::engine::SourceType;

/// What one source engine knows about its own column types.
pub trait EngineTypes: Sync {
    /// The engine that answers.
    fn source_type(&self) -> SourceType;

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
}

/// The type facts of an engine whose reader this build or test does not hold: no pair is read.
pub struct UnreadTypes(pub SourceType);

impl EngineTypes for UnreadTypes {
    fn source_type(&self) -> SourceType {
        self.0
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

#[cfg(test)]
mod tests {
    use super::*;

    /// An unread engine reads no pair, claims no engine fact and labels a native type as it is written.
    #[test]
    fn an_unread_engine_reads_nothing_and_claims_nothing() {
        let types = UnreadTypes(SourceType::Oracle);
        assert_eq!(types.source_type(), SourceType::Oracle);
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
    }
}
