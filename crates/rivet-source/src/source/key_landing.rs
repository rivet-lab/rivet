//! How a column lands in the file, against what a key or an order needs of it.

use crate::types::{Delivery, RivetType, TimeUnit, TypeMapping};

/// How a column lands in the file, against what a key or an order needs of it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KeyLanding {
    #[default]
    Exact,
    NumberAsText,
    FinerThanMicrosecond,
}

impl KeyLanding {
    /// The landing of one resolved mapping; `finer` is the catalog fact that the source declares the column finer than a microsecond.
    pub fn of(m: &TypeMapping, finer: bool) -> Self {
        match &m.rivet_type {
            RivetType::String | RivetType::Text | RivetType::Unsupported { .. }
                if seeded!(
                    "load-key-landed-type-not-admitted",
                    false,
                    orders_as_number(&m.source_native_type)
                ) =>
            {
                Self::NumberAsText
            }
            RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                ..
            } if m.delivery == Delivery::Native
                && seeded!("load-key-landed-type-not-admitted", false, finer) =>
            {
                Self::FinerThanMicrosecond
            }
            RivetType::Bool
            | RivetType::Int16
            | RivetType::Int32
            | RivetType::Int64
            | RivetType::UInt64
            | RivetType::Float32
            | RivetType::Float64
            | RivetType::Decimal { .. }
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
            | RivetType::Unsupported { .. } => Self::Exact,
        }
    }
}

/// Whether the source type orders by value (numbers, intervals), which its text form does not.
fn orders_as_number(native: &str) -> bool {
    let lower = native.trim().to_ascii_lowercase();
    let head = lower
        .split(|c: char| c == '(' || c.is_whitespace())
        .next()
        .unwrap_or("");
    matches!(
        head,
        "number"
            | "numeric"
            | "decimal"
            | "dec"
            | "float"
            | "double"
            | "real"
            | "int"
            | "integer"
            | "bigint"
            | "smallint"
            | "tinyint"
            | "mediumint"
            | "int2"
            | "int4"
            | "int8"
            | "float4"
            | "float8"
            | "money"
            | "smallmoney"
            | "serial"
            | "bigserial"
            | "smallserial"
            | "binary_float"
            | "binary_double"
            | "interval"
    )
}
