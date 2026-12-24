//! What the override table asks of one source engine (ADR-0042): each engine answers in its own crate.

use super::kind::CommonKind;
use super::override_table::Kind;
use super::{ColumnOverrides, RivetType};
use crate::engine::SourceType;

/// What one source engine knows about its own column types.
pub trait EngineTypes: Sync {
    /// The engine's name as a refusal prints it.
    fn engine_name(&self) -> &dyn std::fmt::Debug;

    /// The common kinds some column of this engine is read as, in declaration order.
    fn common_kinds(&self) -> Vec<CommonKind>;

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

    /// How the change stream writes a column declared `native`, autodetected `src` and overridden to text.
    fn cdc_text(&self, native: &str, src: &RivetType) -> CdcText;

    /// Whether a CDC baseline leg declaring `overrides` is checked against the source before it runs.
    fn guards_cdc_baseline_text(&self, overrides: &ColumnOverrides) -> bool;

    /// The microsecond type to declare where a `native` column holds a value past the nanosecond range; `None` when none applies.
    fn full_range_declaration(&self, native: &str) -> Option<&'static str>;

    /// The test of a column whose declared text does not sort in its value order; `None` when the engine has no such column.
    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool>;
}

/// How the change stream writes a column declared text, against the text a batch export delivers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CdcText {
    /// The two legs write one spelling, or the override table decides the pair.
    Alike,
    /// The two spellings differ and a CDC leg admits the declaration.
    Differs,
    /// The two spellings differ and the declaration is refused on a baseline leg and on a stream.
    Refused,
    /// A stream writes its own form even where the override table refuses the pair, so it raises that refusal itself.
    RefusedIfUnread,
}

impl CdcText {
    /// Whether a declaration of text is refused on a baseline leg and on a stream.
    pub fn is_refused(self) -> bool {
        match self {
            Self::Refused => true,
            Self::Alike | Self::Differs | Self::RefusedIfUnread => false,
        }
    }

    /// Whether a stream raises the override table's refusal of the pair itself.
    pub fn is_refused_if_unread(self) -> bool {
        match self {
            Self::RefusedIfUnread => true,
            Self::Alike | Self::Differs | Self::Refused => false,
        }
    }

    /// Whether the two CDC legs spell the declared text differently.
    pub fn legs_differ(self) -> bool {
        match self {
            Self::Differs | Self::Refused => true,
            Self::Alike | Self::RefusedIfUnread => false,
        }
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

    fn cdc_text(&self, _native: &str, _src: &RivetType) -> CdcText {
        CdcText::Alike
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

#[cfg(test)]
mod tests {
    use super::*;

    /// An unread engine reads no pair, claims no engine fact and labels a native type as it is written.
    #[test]
    fn an_unread_engine_reads_nothing_and_claims_nothing() {
        let types = UnreadTypes(SourceType::Oracle);
        assert_eq!(format!("{:?}", types.engine_name()), "Oracle");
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
        assert_eq!(types.cdc_text("raw", &RivetType::Binary), CdcText::Alike);
        assert!(!types.guards_cdc_baseline_text(&ColumnOverrides::from([(
            "c".to_string(),
            RivetType::Text,
        )])));
        assert_eq!(types.full_range_declaration("datetime2"), None);
        assert!(types.unordered_text_cursor().is_none());
    }

    /// Each answer of the CDC text verdict holds for exactly its verdicts.
    #[test]
    fn each_cdc_text_answer_holds_on_exactly_its_verdicts() {
        use super::CdcText::{Alike, Differs, Refused, RefusedIfUnread};
        let all = [Alike, Differs, Refused, RefusedIfUnread];
        let holding =
            |f: fn(super::CdcText) -> bool| all.into_iter().filter(|v| f(*v)).collect::<Vec<_>>();
        assert_eq!(holding(super::CdcText::is_refused), [Refused]);
        assert_eq!(
            holding(super::CdcText::is_refused_if_unread),
            [RefusedIfUnread]
        );
        assert_eq!(holding(super::CdcText::legs_differ), [Differs, Refused]);
    }
}
