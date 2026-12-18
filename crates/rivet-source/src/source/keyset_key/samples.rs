use crate::types::{RivetType, SourceColumn, TimeUnit as U, TypeMapping};

/// The mapping of a column named `k` delivered as `rivet_type`.
pub fn mapping_of(rivet_type: RivetType) -> TypeMapping {
    TypeMapping::from_source(&SourceColumn::simple("k", "native", false), rivet_type)
}

/// A sample of every Rivet type, with the precision, scale and zone variants the seam tells apart.
pub fn rivet_type_samples() -> Vec<RivetType> {
    let ts = |unit, tz: Option<&str>| RivetType::Timestamp {
        unit,
        timezone: tz.map(Into::into),
    };
    vec![
        RivetType::Bool,
        RivetType::Int16,
        RivetType::Int32,
        RivetType::Int64,
        RivetType::UInt64,
        RivetType::Float32,
        RivetType::Float64,
        RivetType::Decimal {
            precision: 18,
            scale: 0,
        },
        RivetType::Decimal {
            precision: 30,
            scale: 4,
        },
        RivetType::Date,
        RivetType::Time {
            unit: U::Microsecond,
        },
        RivetType::Time {
            unit: U::Nanosecond,
        },
        ts(U::Second, None),
        ts(U::Millisecond, None),
        ts(U::Microsecond, None),
        ts(U::Microsecond, Some("UTC")),
        ts(U::Nanosecond, None),
        ts(U::Nanosecond, Some("UTC")),
        RivetType::String,
        RivetType::Text,
        RivetType::Binary,
        RivetType::Json,
        RivetType::Uuid,
        RivetType::Enum,
        RivetType::Interval,
        RivetType::List {
            inner: Box::new(RivetType::Int32),
        },
        RivetType::Unsupported {
            native_type: "geometry".into(),
            reason: "no mapping".into(),
        },
    ]
}
