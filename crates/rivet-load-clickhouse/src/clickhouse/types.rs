//! The type and the default a column is declared with, and the type its Parquet part is read as.

use crate::clickhouse::warehouse::literal;
use crate::types::FillValue;
use crate::types::target::{ChType, TargetColumnSpec, TargetType};

/// The native type a spec lands as: `Nullable(T)` unless it is a key column or a container.
pub(super) fn column_type(spec: &TargetColumnSpec, not_null: bool) -> String {
    typed(spec, not_null, landed_type)
}

/// The type a spec's Parquet column is read as: `column_type`, with a UUID as its 16 bytes.
pub(super) fn file_column_type(spec: &TargetColumnSpec, not_null: bool) -> String {
    typed(spec, not_null, file_type)
}

/// A spec's declared type through `land`, wrapped as `column_type` documents.
fn typed(spec: &TargetColumnSpec, not_null: bool, land: fn(&ChType) -> ChType) -> String {
    #[expect(clippy::wildcard_enum_match_arm)]
    let t = match &spec.target_type {
        TargetType::ClickHouse(t) => TargetType::ClickHouse(land(t)),
        other => other.clone(),
    };
    if not_null || matches!(t, TargetType::ClickHouse(ChType::Array(_))) {
        t.to_string()
    } else {
        format!("Nullable({t})")
    }
}

/// What a column's default follows in its declaration.
pub(super) const DEFAULT: &str = " DEFAULT ";

/// ` DEFAULT …` for a column whose value in the rows written without it is known.
pub(super) fn default_clause(spec: &TargetColumnSpec) -> String {
    match (&spec.fill, &spec.target_type) {
        (Some(fill), TargetType::ClickHouse(t)) => {
            format!("{DEFAULT}{}", fill_sql(fill, &landed_type(t)))
        }
        _ => String::new(),
    }
}

/// `fill` as an expression of type `t`, which the server refuses when it is none.
fn fill_sql(fill: &FillValue, t: &ChType) -> String {
    let cast = |value: String| format!("CAST({value}, {})", literal(&t.to_string()));
    match (fill, t) {
        (FillValue::Null, _) => "NULL".to_string(),
        (FillValue::Text(text), ChType::Decimal64(_)) => cast(literal(
            &seconds_of_day(text).unwrap_or_else(|| text.clone()),
        )),
        (FillValue::Text(text), _) => cast(literal(text)),
        (FillValue::Hex(hex), ChType::Uuid) => {
            format!(
                "toUUID(UUIDNumToString({}))",
                fill_sql(&FillValue::Hex(hex.clone()), &ChType::FixedString16)
            )
        }
        (FillValue::Hex(hex), _) => cast(format!("unhex({})", literal(hex))),
        (FillValue::List(items), _) => {
            let item = if let ChType::Array(item) = t { item } else { t };
            let items: Vec<String> = items.iter().map(|i| fill_sql(i, item)).collect();
            cast(format!("[{}]", items.join(", ")))
        }
    }
}

/// `HH:MM:SS[.fraction]` as the seconds of the day, the number a time column lands as.
fn seconds_of_day(time: &str) -> Option<String> {
    let (whole, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let seconds = whole.split(':').try_fold(0_u32, |sum, part| {
        sum.checked_mul(60)?.checked_add(part.parse().ok()?)
    })?;
    Some(format!("{seconds}.{fraction}"))
}

/// A resolved type with JSON, also as an Array element, replaced by what it lands as.
fn landed_type(t: &ChType) -> ChType {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Json => ChType::String,
        ChType::Uuid => seeded!(
            "clickhouse-uuid-lands-as-bytes",
            ChType::FixedString16,
            ChType::Uuid
        ),
        ChType::Array(inner) => ChType::Array(Box::new(landed_type(inner))),
        other => other.clone(),
    }
}

/// `landed_type` with a UUID, also as an Array element, as the 16 bytes a Parquet reader sees.
fn file_type(t: &ChType) -> ChType {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Uuid => ChType::FixedString16,
        ChType::Array(inner) => ChType::Array(Box::new(file_type(inner))),
        other => landed_type(other),
    }
}

/// How many `Array`s wrap the UUID of a resolved type, or `None` when it holds no UUID.
pub(super) fn uuid_depth(t: &ChType) -> Option<usize> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Uuid => Some(0),
        ChType::Array(inner) => uuid_depth(inner).map(|d| d + 1),
        _ => None,
    }
}

/// The expression turning `expr`, `depth` arrays of 16-byte values, into native UUIDs.
pub(super) fn uuid_from_bytes(expr: &str, depth: usize) -> String {
    if depth == 0 {
        return format!("toUUID(UUIDNumToString({expr}))");
    }
    let item = format!("x{depth}");
    format!(
        "arrayMap({item} -> {}, {expr})",
        uuid_from_bytes(&item, depth - 1)
    )
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::test_support::{list, spec};
    use crate::clickhouse::types::{DEFAULT, default_clause};
    use crate::types::{FillValue, RivetType};

    /// Each kind of value is spelled as the type its column lands as.
    #[test]
    fn a_fill_is_spelled_as_its_columns_type() {
        let text = |t: &str| FillValue::Text(t.into());
        for (fill, ty, want) in [
            (text("it's"), RivetType::String, r"CAST('it\'s', 'String')"),
            (
                text("12:34:56.5"),
                RivetType::Time {
                    unit: crate::types::TimeUnit::Microsecond,
                },
                "CAST('45296.5', 'Decimal64(6)')",
            ),
            (
                FillValue::Hex("00ff".into()),
                RivetType::Binary,
                "CAST(unhex('00ff'), 'String')",
            ),
            (
                FillValue::Hex("aa".into()),
                RivetType::Uuid,
                "toUUID(UUIDNumToString(CAST(unhex('aa'), 'FixedString(16)')))",
            ),
            (
                FillValue::List(vec![text("1"), FillValue::Null]),
                list(RivetType::Int32),
                "CAST([CAST('1', 'Int32'), NULL], 'Array(Nullable(Int32))')",
            ),
        ] {
            let mut s = spec("c", ty);
            s.fill = Some(fill);
            assert_eq!(default_clause(&s), format!("{DEFAULT}{want}"));
        }
        assert_eq!(default_clause(&spec("c", RivetType::Int32)), "");
    }
}
