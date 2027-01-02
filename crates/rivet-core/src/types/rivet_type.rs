//! Rivet's canonical type system: what cannot be mapped safely is `Unsupported`, never a silent string.

use serde::{Deserialize, Serialize};

/// Time-resolution unit for [`RivetType::Time`] / [`RivetType::Timestamp`].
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
    pub fn label(self) -> &'static str {
        match self {
            TimeUnit::Second => "second",
            TimeUnit::Millisecond => "millisecond",
            TimeUnit::Microsecond => "microsecond",
            TimeUnit::Nanosecond => "nanosecond",
        }
    }
}

/// What the values of a type are, whatever their width, precision or unit.
#[derive(Debug, PartialEq, Eq)]
enum ValueKind {
    Bool,
    Number,
    Date,
    TimeOfDay,
    WallClock,
    Instant,
    Text,
    Bytes,
    Uuid,
    Interval,
    List(Box<ValueKind>),
    Unknown,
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
        /// The same array under a `columns:` declaration of `list`: its Parquet element has the standard name, which BigQuery loads as `ARRAY<T>`.
        PlainList { inner: Box<RivetType> },

        /// A type the driver knows and Rivet has no safe mapping for; carries what the refusal message needs.
        Unsupported { native_type: String, reason: String },
    }
}

impl RivetType {
    /// Stable lowercase label for persistence and reports, e.g. `decimal(18,2)`, `timestamp_tz(microsecond,UTC)`.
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
            RivetType::PlainList { inner } => format!("plain_list<{}>", inner.label()),
            RivetType::Unsupported { native_type, .. } => format!("unsupported({native_type})"),
        }
    }

    /// The kind of value this type holds.
    fn kind(&self) -> ValueKind {
        match self {
            RivetType::Bool => ValueKind::Bool,
            RivetType::Int16
            | RivetType::Int32
            | RivetType::Int64
            | RivetType::UInt64
            | RivetType::Float32
            | RivetType::Float64
            | RivetType::Decimal { .. } => ValueKind::Number,
            RivetType::Date => ValueKind::Date,
            RivetType::Time { .. } => ValueKind::TimeOfDay,
            RivetType::Timestamp { timezone: None, .. } => ValueKind::WallClock,
            RivetType::Timestamp {
                timezone: Some(_), ..
            } => ValueKind::Instant,
            RivetType::String | RivetType::Text | RivetType::Json | RivetType::Enum => {
                ValueKind::Text
            }
            RivetType::Binary => ValueKind::Bytes,
            RivetType::Uuid => ValueKind::Uuid,
            RivetType::Interval => ValueKind::Interval,
            RivetType::List { inner } | RivetType::PlainList { inner } => {
                ValueKind::List(Box::new(inner.kind()))
            }
            RivetType::Unsupported { .. } => ValueKind::Unknown,
        }
    }

    /// Whether a stored value of this type stands beside one of `now` as the same kind of value.
    pub fn is_kind_of(&self, now: &RivetType) -> bool {
        self == now || (self.kind() != ValueKind::Unknown && self.kind() == now.kind())
    }

    /// The digits an integer or a decimal may have before and after the point.
    fn digits(&self) -> Option<(i16, i16)> {
        match self {
            RivetType::Int16 => Some((5, 0)),
            RivetType::Int32 => Some((10, 0)),
            RivetType::Int64 => Some((19, 0)),
            RivetType::UInt64 => Some((20, 0)),
            RivetType::Decimal { precision, scale } => {
                let (precision, scale) = (i16::from(*precision), i16::from(*scale));
                Some((precision.checked_sub(scale)?, scale))
            }
            RivetType::Bool
            | RivetType::Float32
            | RivetType::Float64
            | RivetType::Date
            | RivetType::Time { .. }
            | RivetType::Timestamp { .. }
            | RivetType::String
            | RivetType::Text
            | RivetType::Binary
            | RivetType::Json
            | RivetType::Uuid
            | RivetType::Enum
            | RivetType::Interval
            | RivetType::List { .. }
            | RivetType::PlainList { .. }
            | RivetType::Unsupported { .. } => None,
        }
    }

    /// Whether every value a file holds under this type is the same value read as `now`, whatever warehouse reads it; the two forms of a list hold equal values, and a warehouse that tells them apart checks the files itself.
    pub fn reads_equal_as(&self, now: &RivetType) -> bool {
        use RivetType::{
            Decimal, Enum, Float32, Float64, Int16, Int32, Int64, Json, List, PlainList, String,
            Text, Timestamp, UInt64,
        };
        match (self, now) {
            (Int16, Int32 | Int64 | Float64) | (Int32, Int64 | Float64) => true,
            (Float32, Float64) => true,
            (Int16 | Int32 | Int64 | UInt64, String | Text) => true,
            (String | Text | Json | Enum, String | Text | Json | Enum) => true,
            (Int16 | Int32 | Int64 | UInt64 | Decimal { .. }, Decimal { .. }) => {
                match (self.digits(), now.digits()) {
                    (Some((whole, part)), Some((now_whole, now_part))) => {
                        whole <= now_whole && part <= now_part
                    }
                    (_, _) => false,
                }
            }
            (Timestamp { unit, .. }, Timestamp { unit: now_unit, .. }) => {
                unit == now_unit && self.kind() == now.kind()
            }
            (
                List { inner } | PlainList { inner },
                List { inner: now } | PlainList { inner: now },
            ) => inner.reads_equal_as(now),
            (_, _) => self == now,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::rivet_type::{RivetType, TimeUnit};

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

    /// A decimal of `precision` digits, `scale` of them after the point.
    fn decimal(precision: u8, scale: i8) -> RivetType {
        RivetType::Decimal { precision, scale }
    }

    /// A timestamp of `unit`, zoned when `timezone` names one.
    fn stamp(unit: TimeUnit, timezone: Option<&str>) -> RivetType {
        RivetType::Timestamp {
            unit,
            timezone: timezone.map(Into::into),
        }
    }

    /// A list of `inner`.
    fn list(inner: RivetType) -> RivetType {
        RivetType::List {
            inner: Box::new(inner),
        }
    }

    /// A list of `inner` under a `list` declaration.
    fn plain(inner: RivetType) -> RivetType {
        RivetType::PlainList {
            inner: Box::new(inner),
        }
    }

    /// One of each type, the time types at every unit, and a list of each in both forms.
    fn every_type() -> Vec<RivetType> {
        use TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
        let mut all = vec![
            RivetType::Bool,
            RivetType::Int16,
            RivetType::Int32,
            RivetType::Int64,
            RivetType::UInt64,
            RivetType::Float32,
            RivetType::Float64,
            decimal(10, 2),
            RivetType::Date,
            RivetType::String,
            RivetType::Text,
            RivetType::Binary,
            RivetType::Json,
            RivetType::Uuid,
            RivetType::Enum,
            RivetType::Interval,
            RivetType::Unsupported {
                native_type: "box".into(),
                reason: "none".into(),
            },
        ];
        for unit in [Second, Millisecond, Microsecond, Nanosecond] {
            all.push(RivetType::Time { unit });
            all.extend([stamp(unit, None), stamp(unit, Some("UTC"))]);
        }
        let lists: Vec<RivetType> = all.iter().cloned().map(list).collect();
        let plain_lists: Vec<RivetType> = all.iter().cloned().map(plain).collect();
        all.extend(plain_lists);
        all.extend(lists);
        all
    }

    /// Of every ordered pair of different types only these read equal.
    #[test]
    fn only_a_wider_number_and_another_text_read_equal() {
        use RivetType::{Enum, Float32, Float64, Int16, Int32, Int64, Json, String, Text, UInt64};
        let text = [String, Text, Json, Enum];
        let mut equal = vec![
            (Int16, Int32),
            (Int16, Int64),
            (Int16, Float64),
            (Int32, Int64),
            (Int32, Float64),
            (Float32, Float64),
        ];
        for n in [Int16, Int32, Int64, UInt64] {
            equal.extend([(n.clone(), String), (n, Text)]);
        }
        for was in &text {
            let others = text.iter().filter(|now| *now != was);
            equal.extend(others.map(|now| (was.clone(), now.clone())));
        }
        equal.push((Int16, decimal(10, 2)));
        let all = every_type();
        let same = every_type().into_iter().map(|t| (t.clone(), t));
        let pairs: Vec<_> = equal.iter().cloned().chain(same).collect();
        let forms: [fn(RivetType) -> RivetType; 2] = [list, plain];
        let mut of_lists = Vec::new();
        for (a, b) in forms.iter().flat_map(|a| forms.iter().map(move |b| (a, b))) {
            of_lists.extend(
                pairs
                    .iter()
                    .map(|(was, now)| (a(was.clone()), b(now.clone()))),
            );
        }
        equal.extend(of_lists);
        for was in &all {
            for now in &all {
                let want = was == now || equal.contains(&(was.clone(), now.clone()));
                assert_eq!(
                    was.reads_equal_as(now),
                    want,
                    "{} as {}",
                    was.label(),
                    now.label()
                );
            }
        }
    }

    /// A number reads equal as a decimal with room for its digits on both sides of the point, and not with one digit less.
    #[test]
    fn a_number_reads_equal_as_a_decimal_that_holds_its_digits() {
        for (was, now, want) in [
            (decimal(10, 2), decimal(14, 4), true),
            (decimal(38, 2), decimal(45, 4), true),
            (decimal(10, 2), decimal(11, 3), true),
            (decimal(10, 2), decimal(10, 3), false),
            (decimal(10, 2), decimal(12, 1), false),
            (decimal(5, -2), decimal(7, 0), true),
            (RivetType::Int16, decimal(5, 0), true),
            (RivetType::Int16, decimal(4, 0), false),
            (RivetType::Int32, decimal(12, 2), true),
            (RivetType::Int32, decimal(11, 2), false),
            (RivetType::Int64, decimal(19, 0), true),
            (RivetType::Int64, decimal(18, 0), false),
            (RivetType::UInt64, decimal(20, 0), true),
            (RivetType::UInt64, decimal(19, 0), false),
            (decimal(4, 0), RivetType::Int32, false),
        ] {
            assert_eq!(
                was.reads_equal_as(&now),
                want,
                "{} as {}",
                was.label(),
                now.label()
            );
        }
    }

    /// Stored numbers stay numbers at any width and stored text stays text; bytes, intervals and zoned times are told from the types one warehouse column may also hold.
    #[test]
    fn a_kind_outlives_a_width_and_not_a_meaning() {
        let us = TimeUnit::Microsecond;
        for (was, now, want) in [
            (RivetType::Int64, RivetType::Int32, true),
            (decimal(18, 6), decimal(10, 2), true),
            (stamp(TimeUnit::Nanosecond, None), stamp(us, None), true),
            (stamp(us, Some("UTC")), stamp(us, Some("+00:00")), true),
            (RivetType::Json, RivetType::Text, true),
            (stamp(us, None), stamp(us, Some("UTC")), false),
            (RivetType::Binary, RivetType::Text, false),
            (RivetType::Interval, RivetType::Text, false),
            (RivetType::Time { unit: us }, decimal(18, 6), false),
            (RivetType::Uuid, RivetType::Binary, false),
            (list(RivetType::Binary), list(RivetType::Text), false),
            (list(RivetType::Int32), list(RivetType::Int64), true),
            (list(RivetType::Int32), plain(RivetType::Int64), true),
            (plain(RivetType::Binary), list(RivetType::Text), false),
        ] {
            assert_eq!(
                was.is_kind_of(&now),
                want,
                "{} {}",
                was.label(),
                now.label()
            );
            assert_eq!(
                now.is_kind_of(&was),
                want,
                "{} {}",
                now.label(),
                was.label()
            );
        }
        let unknown = |native: &str| RivetType::Unsupported {
            native_type: native.into(),
            reason: "none".into(),
        };
        assert!(unknown("box").is_kind_of(&unknown("box")));
        assert!(!unknown("box").is_kind_of(&unknown("path")));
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
