//! Rivet's canonical type system: what cannot be mapped safely is `Unsupported`, never a silent string.

use serde::{Deserialize, Serialize};

/// Time-resolution unit for [`RivetType::Time`] / [`RivetType::Timestamp`].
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

crate::enum_with_variant_names! {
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
    /// Stable lowercase label for persistence and reports, e.g. `decimal(18,2)`, `timestamp_tz(microsecond,UTC)`.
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

    /// True for `Unsupported` and for a list of an unsupported element.
    #[allow(dead_code)]
    pub(crate) fn is_unsupported(&self) -> bool {
        #[expect(clippy::wildcard_enum_match_arm)]
        match self {
            RivetType::Unsupported { .. } => true,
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
