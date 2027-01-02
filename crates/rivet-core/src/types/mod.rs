//! Rivet's internal type system (planning layer, no I/O): source column to `RivetType` to policy to Arrow field.

#[cfg(any(test, feature = "testkit"))]
pub(crate) mod characterization;
mod column_signs;
mod cursor;
pub(crate) mod decimal;
mod delivery;
pub(crate) mod engine_types;
mod fidelity;
mod fill;
pub(crate) mod ident;
mod key_type;
pub(crate) mod kind;
#[cfg(any(test, feature = "testkit"))]
mod kind_doc;
mod mapping;
pub(crate) mod narrowing;
mod outcome;
pub(crate) mod override_table;
pub use engine_types::{EngineTypes, OrderBreak, UnreadTypes, listed_order};
mod override_type;
pub(crate) mod policy;
mod rivet_type;
mod source_column;
pub(crate) mod target;

pub use column_signs::ColumnSigns;
pub use cursor::CursorState;
pub use delivery::{
    Delivery, TextForm, decimal_plain, hex_bytes, is_zoned_timestamp_label, iso_timestamp_nanos,
    iso8601_duration, mysql_datetime_text, oracle_fields_text, oracle_timestamp_text,
    time_beyond_day, uuid36,
};
pub use fidelity::TypeFidelity;
pub use fill::FillValue;
pub use key_type::{KEY_OF_MANY_TYPES, key_type_native, untold_key_column, with_key_types};
pub use mapping::{
    META_TEXT_FORM, TypeMapping, build_arrow_field, derive_fidelity, rivet_type_to_arrow,
};
pub use outcome::TargetOutcome;
pub use override_table::resolve_column;
pub use override_table::text_remedy;
pub use override_type::{parse_column_overrides, parse_type_str};
pub use override_type::{
    refuse_cursor_case_miss, refuse_override_case_miss, refuse_override_of_no_column,
};
pub use policy::plan_columns;
pub use rivet_type::{RivetType, TimeUnit};
pub use source_column::SourceColumn;

/// Per-export column type overrides from the `columns:` map of `rivet.yaml` (column name to declared [`RivetType`]), passed to the `export` method of the source trait.
pub type ColumnOverrides = std::collections::BTreeMap<String, RivetType>;

/// Microseconds in one day: an Arrow/Parquet `Time64` holds `[0, MICROS_PER_DAY)`.
pub const MICROS_PER_DAY: i64 = 86_400_000_000;

/// True when `us` is a time of day an Arrow/Parquet `Time64` can hold.
pub fn is_time_of_day(us: i64) -> bool {
    (0..MICROS_PER_DAY).contains(&us)
}

/// The dates a nanosecond timestamp holds, in the words of every refusal of a value outside them.
pub const NANOSECOND_RANGE: &str = "1677-09-21..2262-04-11";

/// Nanoseconds since the Unix epoch of `dt` read as UTC, or the coded refusal naming `label` and `column` and ending with `text_scope` when `dt` is outside Arrow's 1677-09-21..2262-04-11.
pub fn timestamp_nanos_or_refuse(
    dt: chrono::NaiveDateTime,
    label: &'static str,
    text_scope: &'static str,
    column: &str,
) -> anyhow::Result<i64> {
    dt.and_utc().timestamp_nanos_opt().ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "{}: column `{column}` holds {dt}, outside the nanosecond timestamp range \
                 ({NANOSECOND_RANGE}) its nanosecond type (a sub-microsecond column, or a \
                 `timestamp_ns` / `timestamp_tz_ns` override) delivers, and writing it as NULL would \
                 lose the value. Declare `{column}: text` under `columns:` and rivet delivers the \
                 server's own text for every row. Declare the column `timestamp` (microseconds, \
                 full range) or `timestamp_tz` in `columns:` instead, or CAST it in the export's \
                 `query:`.{}",
                label,
                text_scope
            ),
        )
    })
}

/// Narrow an override map to one table: a bare key applies to every table, a qualified key (`orders.amount`) to its own and wins.
pub fn overrides_for_table<V: Clone>(
    all: &std::collections::BTreeMap<String, V>,
    table: &str,
) -> std::collections::BTreeMap<String, V> {
    let bare = all.iter().filter(|(k, _)| !k.contains('.'));
    let mut out: std::collections::BTreeMap<String, V> =
        bare.map(|(k, v)| (k.clone(), v.clone())).collect();
    out.extend(all.iter().filter_map(|(k, v)| {
        let (t, col) = k.split_once('.')?;
        (t == table).then(|| (col.to_string(), v.clone()))
    }));
    out
}

/// A table name without its schema part.
pub(crate) fn bare_table(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// The overrides that apply to one resolution unit, its schema part stripped; `None` (a `query:` export) passes the map whole.
pub fn overrides_for_unit<V: Clone>(
    all: &std::collections::BTreeMap<String, V>,
    unit_table: Option<&str>,
) -> std::collections::BTreeMap<String, V> {
    match unit_table {
        Some(t) => overrides_for_table(all, bare_table(t)),
        None => all.clone(),
    }
}

#[cfg(test)]
mod tests {
    use crate::types::fidelity::TypeFidelity;
    use crate::types::mapping::{
        TypeMapping, build_arrow_field, derive_fidelity, rivet_type_to_arrow,
    };
    use crate::types::rivet_type::{RivetType, TimeUnit};
    use crate::types::source_column::SourceColumn;
    use crate::types::{
        ColumnOverrides, is_time_of_day, overrides_for_table, timestamp_nanos_or_refuse,
    };

    #[test]
    fn overrides_for_table_bare_applies_qualified_wins_foreign_excluded() {
        let mut all = ColumnOverrides::new();
        all.insert("v".into(), RivetType::Text);
        all.insert("orders.v".into(), RivetType::Int64);
        all.insert("ghost.v".into(), RivetType::Bool);

        let orders = overrides_for_table(&all, "orders");
        assert_eq!(orders.get("v"), Some(&RivetType::Int64), "qualified wins");
        let users = overrides_for_table(&all, "users");
        assert_eq!(users.get("v"), Some(&RivetType::Text), "bare fallback");
        assert_eq!(users.len(), 1, "foreign-qualified keys never leak");
    }

    #[test]
    fn is_time_of_day_is_the_half_open_day() {
        assert!(is_time_of_day(0));
        assert!(is_time_of_day(86_399_999_999));
        assert!(!is_time_of_day(86_400_000_000));
        assert!(!is_time_of_day(-1));
    }

    use crate::types::mapping::{META_FIDELITY, META_LOGICAL_TYPE, META_NATIVE_TYPE};
    use arrow::datatypes::DataType;

    /// A PostgreSQL `payments` table maps to the schema of the roadmap's "Definition of Done".
    #[test]
    fn end_to_end_payments_schema_matches_definition_of_done() {
        let cols: Vec<(SourceColumn, RivetType)> = vec![
            (
                SourceColumn::simple("id", "bigint", false),
                RivetType::Int64,
            ),
            (
                SourceColumn::decimal("amount", "numeric", false, 18, 2),
                RivetType::Decimal {
                    precision: 18,
                    scale: 2,
                },
            ),
            (
                SourceColumn::simple("created_at", "timestamptz", false),
                RivetType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                },
            ),
            (
                SourceColumn::simple("payload", "jsonb", true),
                RivetType::Json,
            ),
        ];

        let mappings: Vec<TypeMapping> = cols
            .into_iter()
            .map(|(s, t)| TypeMapping::from_source(&s, t))
            .collect();

        assert_eq!(mappings[0].fidelity, TypeFidelity::Exact);
        assert_eq!(mappings[1].fidelity, TypeFidelity::Exact);
        assert_eq!(mappings[2].fidelity, TypeFidelity::Exact);
        assert_eq!(mappings[3].fidelity, TypeFidelity::LogicalString);

        assert_eq!(mappings[0].arrow_type, Some(DataType::Int64));
        assert_eq!(mappings[1].arrow_type, Some(DataType::Decimal128(18, 2)));
        assert!(matches!(
            mappings[2].arrow_type,
            Some(DataType::Timestamp(_, Some(_)))
        ));
        assert_eq!(mappings[3].arrow_type, Some(DataType::Utf8));

        let amount_field = build_arrow_field(&mappings[1]).expect("amount");
        assert_eq!(
            amount_field
                .metadata()
                .get(META_NATIVE_TYPE)
                .map(String::as_str),
            Some("numeric")
        );
        assert_eq!(
            amount_field
                .metadata()
                .get(META_FIDELITY)
                .map(String::as_str),
            Some("exact")
        );

        let payload_field = build_arrow_field(&mappings[3]).expect("payload");
        assert_eq!(
            payload_field
                .metadata()
                .get(META_LOGICAL_TYPE)
                .map(String::as_str),
            Some("json")
        );
    }

    /// Keep `rivet_type_to_arrow` / `derive_fidelity` re-exports live for `tests/type_roundtrip` contract tests and downstream tooling.
    #[test]
    fn mapping_helpers_reexported_for_contract_tests() {
        let dec = RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        assert!(matches!(
            rivet_type_to_arrow(&dec),
            Some(DataType::Decimal128(18, 2))
        ));
        assert_eq!(derive_fidelity(&dec), TypeFidelity::Exact);
    }

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32, sec: u32, ns: u32) -> chrono::NaiveDateTime {
        chrono::NaiveDate::from_ymd_opt(y, mo, d)
            .unwrap()
            .and_hms_nano_opt(h, mi, sec, ns)
            .unwrap()
    }

    /// The refusal starts with the caller's label, names the column and its remedies, and ends with the caller's text scope.
    #[test]
    fn the_nanosecond_refusal_is_the_callers_label_the_column_the_remedies_and_the_callers_scope() {
        let err =
            timestamp_nanos_or_refuse(at(2300, 1, 1, 0, 0, 0, 0), "enginex", " Scope.", "event_ts")
                .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert_eq!(
            format!("{err:#}"),
            "enginex: column `event_ts` holds 2300-01-01 00:00:00, outside the nanosecond timestamp range (1677-09-21..2262-04-11) its nanosecond type (a sub-microsecond column, or a `timestamp_ns` / `timestamp_tz_ns` override) delivers, and writing it as NULL would lose the value. Declare `event_ts: text` under `columns:` and rivet delivers the server's own text for every row. Declare the column `timestamp` (microseconds, full range) or `timestamp_tz` in `columns:` instead, or CAST it in the export's `query:`. Scope."
        );
    }

    #[test]
    fn nanoseconds_hold_both_representable_ends_and_refuse_one_past_each() {
        let (min, max) = (
            at(1677, 9, 21, 0, 12, 43, 145_224_192),
            at(2262, 4, 11, 23, 47, 16, 854_775_807),
        );
        assert_eq!(
            timestamp_nanos_or_refuse(min, "e", "", "c").unwrap(),
            i64::MIN
        );
        assert_eq!(
            timestamp_nanos_or_refuse(max, "e", "", "c").unwrap(),
            i64::MAX
        );
        assert_eq!(
            timestamp_nanos_or_refuse(at(1970, 1, 1, 0, 0, 1, 123_456_700), "e", "", "c").unwrap(),
            1_123_456_700
        );
        for past in [
            min - chrono::TimeDelta::nanoseconds(1),
            max + chrono::TimeDelta::nanoseconds(1),
            at(1600, 1, 1, 0, 0, 0, 0),
            at(2300, 1, 1, 0, 0, 0, 0),
            at(9999, 12, 31, 23, 59, 59, 999_999_900),
            at(1, 1, 1, 0, 0, 0, 0),
        ] {
            let err = timestamp_nanos_or_refuse(past, "e", "", "event_ts").unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
            let text = format!("{err:#}");
            assert!(
                text.starts_with("e: column `event_ts` holds ") && text.ends_with("`query:`."),
                "{text}"
            );
        }
    }
}
