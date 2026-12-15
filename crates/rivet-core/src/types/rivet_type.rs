//! Rivet's canonical internal type system.
//!
//! See `rivet_roadmap.md` §Epic 14 (type safety). §5 — Type Mapping Pipeline, §6
//! ("Internal Type System"). Every database driver maps its native column
//! metadata into a [`RivetType`] *first*, then a single function maps
//! [`RivetType`] to `arrow::DataType`. This is the architectural fix for the
//! status-quo `DB type → Arrow type` shortcut that silently degrades types
//! to `Utf8` (roadmap §5 "incorrect pipeline").
//!
//! Three invariants enforced by this enum:
//!
//! 1. **No silent precision loss** — `Decimal { precision, scale }` carries
//!    the declared precision/scale; constructing one without a known
//!    precision is impossible by construction. Unbounded numeric columns
//!    therefore *must* go through [`RivetType::Unsupported`] or be resolved
//!    by `TypePolicy::decimal.unbounded` (Chunk 4).
//! 2. **No silent timezone loss** — `Timestamp { unit, timezone }` makes the
//!    timezone explicit; `timezone: None` means "no timezone semantics" and
//!    is *not* the same as `Some("UTC")`.
//! 3. **No silent fallback to string** — anything Rivet can't safely map is
//!    represented as [`RivetType::Unsupported`] with a reason string, so
//!    the type-policy layer can decide whether to fail / warn / fallback.
//!
//! `serde::Serialize` is implemented so the type-report CLI (Chunk 5) can
//! emit a stable JSON shape.

use serde::{Deserialize, Serialize};

/// Time-resolution unit for [`RivetType::Time`] / [`RivetType::Timestamp`].
///
/// Mirrors `arrow::datatypes::TimeUnit` but lives in the Rivet type system
/// so we don't leak Arrow as a public API surface and so the type-report
/// CLI can serialize the value without depending on Arrow's types.
// Only `Microsecond` is produced by current drivers; the remaining variants
// are live once ADBC / other drivers are added (roadmap §4).
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl TimeUnit {
    /// Stable lowercase string label for persistence and reports.
    #[allow(dead_code)]
    pub fn label(self) -> &'static str {
        match self {
            TimeUnit::Second => "second",
            TimeUnit::Millisecond => "millisecond",
            TimeUnit::Microsecond => "microsecond",
            TimeUnit::Nanosecond => "nanosecond",
        }
    }
}

crate::engine::enum_with_variant_names! {
    /// Canonical Rivet type: every source column maps into exactly one variant before any `arrow::DataType` is read.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    pub enum RivetType {
        /// Boolean.
        Bool,

        /// Signed 16-bit integer.
        Int16,
        /// Signed 32-bit integer.
        Int32,
        /// Signed 64-bit integer.
        Int64,
        /// Unsigned 64-bit integer (MySQL `bigint unsigned`); BigQuery has no unsigned 64.
        UInt64,

        /// IEEE-754 32-bit float.
        Float32,
        /// IEEE-754 64-bit float.
        Float64,

        /// Fixed-precision decimal; scale is signed because PostgreSQL `numeric` allows a negative one.
        Decimal {
            /// Total number of significant digits.
            precision: u8,
            /// Digits to the right of the decimal point.
            scale: i8,
        },

        /// Calendar date.
        Date,

        /// Time-of-day with the given resolution.
        Time { unit: TimeUnit },

        /// Timestamp; `timezone: None` is a wall-clock value, `Some("UTC")` a UTC-normalised one.
        Timestamp {
            unit: TimeUnit,
            timezone: Option<String>,
        },

        /// Variable-length string.
        String,
        /// Long-form text, kept apart from `String` so the type report shows what the source declared.
        Text,
        /// Variable-length binary.
        Binary,

        /// JSON or JSONB, stored as `Utf8` with `logical=json` metadata.
        Json,
        /// UUID, stored as `Utf8` with `logical=uuid` metadata.
        Uuid,

        /// Database enum type, stored as `Utf8` with `logical=enum` metadata.
        Enum,

        /// Time interval, stored as an ISO 8601 duration string.
        Interval,

        /// One-dimensional array of a scalar Rivet type, stored as Arrow `List`.
        List { inner: Box<RivetType> },

        /// A type the driver knows and Rivet has no safe mapping for; carries what the refusal message needs.
        Unsupported { native_type: String, reason: String },
    }
}

impl RivetType {
    /// Stable lowercase string label for persistence and human-readable
    /// reports. Round-trippable with the JSON shape of the variant when
    /// applicable (e.g. `decimal(18,2)`, `timestamp_tz(microsecond,UTC)`).
    /// Used by the type-report CLI (Chunk 5).
    #[allow(dead_code)]
    pub fn label(&self) -> String {
        match self {
            RivetType::Bool => "bool".into(),
            RivetType::Int16 => "int16".into(),
            RivetType::Int32 => "int32".into(),
            RivetType::Int64 => "int64".into(),
            RivetType::UInt64 => "uint64".into(),
            RivetType::Float32 => "float32".into(),
            RivetType::Float64 => "float64".into(),
            RivetType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            RivetType::Date => "date".into(),
            RivetType::Time { unit } => format!("time({})", unit.label()),
            RivetType::Timestamp {
                unit,
                timezone: None,
            } => format!("timestamp({})", unit.label()),
            RivetType::Timestamp {
                unit,
                timezone: Some(tz),
            } => format!("timestamp_tz({},{tz})", unit.label()),
            RivetType::String => "string".into(),
            RivetType::Text => "text".into(),
            RivetType::Binary => "binary".into(),
            RivetType::Json => "json".into(),
            RivetType::Uuid => "uuid".into(),
            RivetType::Enum => "enum".into(),
            RivetType::Interval => "interval".into(),
            RivetType::List { inner } => format!("list<{}>", inner.label()),
            RivetType::Unsupported { native_type, .. } => format!("unsupported({native_type})"),
        }
    }

    /// True for the `Unsupported` variant — convenience for the strict-mode
    /// gate so callers don't have to `matches!()` everywhere.
    #[allow(dead_code)]
    pub(crate) fn is_unsupported(&self) -> bool {
        #[expect(clippy::wildcard_enum_match_arm)]
        match self {
            RivetType::Unsupported { .. } => true,
            // A list of an unsupported element is itself unsupported — the run
            // can't build the field. Keep consistent with `derive_fidelity`.
            RivetType::List { inner } => inner.is_unsupported(),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_includes_decimal_precision_and_scale() {
        assert_eq!(
            RivetType::Decimal {
                precision: 18,
                scale: 2,
            }
            .label(),
            "decimal(18,2)"
        );
    }

    #[test]
    fn label_distinguishes_timestamp_with_and_without_timezone() {
        let naive = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let tz = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        };
        assert_eq!(naive.label(), "timestamp(microsecond)");
        assert_eq!(tz.label(), "timestamp_tz(microsecond,UTC)");
        assert_ne!(naive, tz, "tz=None and tz=Some(\"UTC\") must NOT be equal");
    }

    #[test]
    fn unsupported_carries_actionable_context() {
        let t = RivetType::Unsupported {
            native_type: "interval".into(),
            reason: "Arrow Interval mapping not implemented yet".into(),
        };
        assert!(t.is_unsupported());
        assert_eq!(t.label(), "unsupported(interval)");
    }

    #[test]
    fn json_serialization_uses_kind_tag() {
        let t = RivetType::Decimal {
            precision: 10,
            scale: 3,
        };
        let json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&t).expect("serialize")).expect("parse");
        assert_eq!(json["kind"], "decimal");
        assert_eq!(json["precision"], 10);
        assert_eq!(json["scale"], 3);
    }

    #[test]
    fn time_unit_labels_are_stable() {
        assert_eq!(TimeUnit::Second.label(), "second");
        assert_eq!(TimeUnit::Millisecond.label(), "millisecond");
        assert_eq!(TimeUnit::Microsecond.label(), "microsecond");
        assert_eq!(TimeUnit::Nanosecond.label(), "nanosecond");
    }
}
