//! The key admission seam of every read that seeks: which columns a keyset page and an incremental cursor can advance past.

use arrow::datatypes::{DataType, TimeUnit as ArrowUnit};

use crate::answer::Answer;
use crate::config::SourceType;
use crate::config::capability::{EngineCapabilities as _, KeyForm, UnorderedKey};
use crate::error::Result;
use crate::source::ExportRequest;
use crate::sql::dialect::{SqlEngine, uuid_text_in_any_case_sql};
use crate::types::override_table::{Kind, kind_of};
use crate::types::{Delivery, EngineTypes, OrderBreak, RivetType, TextForm, TimeUnit, TypeMapping};

/// The fractional-second digits a microsecond timestamp keeps.
pub const MICROSECOND_DIGITS: i32 = 6;

/// What the catalog declares a column holds beyond the type the driver delivers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wider {
    FinerTimestamp,
    InexactNumber,
}

/// Whether the keyset cursor pages one column or a tuple of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyShape {
    Single,
    Composite,
}

/// Whether an array of `data_type` is a type the cursor renderer reads.
pub fn cursor_renders(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::Date32
            | DataType::FixedSizeBinary(16)
            | DataType::Timestamp(ArrowUnit::Microsecond | ArrowUnit::Nanosecond, _)
    )
}

/// The entry of `source` that names the column of `mapping` as one the server sorts by another relation than it compares the cursor by; `coalesced` when the seek reads it through `COALESCE`.
fn unordered_key(
    source: SourceType,
    mapping: &TypeMapping,
    coalesced: bool,
) -> Option<&'static UnorderedKey> {
    if seeded!("seek-key-order-unchecked", true, false) {
        return None;
    }
    let native = native_base(&mapping.source_native_type);
    source.keyset_rules().unordered_keys.iter().find(|key| {
        key.natives.iter().any(|n| n.eq_ignore_ascii_case(native))
            && match key.form {
                KeyForm::Any => true,
                KeyForm::Bare => !coalesced,
                KeyForm::DeclaredText => mapping.arrow_type == Some(DataType::Utf8),
            }
    })
}

/// What a key or cursor column holds that `columns:` declares another type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held {
    Text,
    Bytes,
    /// A boolean declared text, read through `COALESCE`.
    Bool,
}

impl Held {
    /// Why the server sorts the column otherwise than it compares the cursor.
    pub fn cause(self) -> &'static str {
        match self {
            Held::Text => {
                "holds text that `columns:` declares another type, and the server sorts it as the text"
            }
            Held::Bytes => {
                "holds bytes that `columns:` declares another type, and the server sorts it as the bytes"
            }
            Held::Bool => {
                "holds a boolean that `columns:` declares text, which the server does not compare as that text"
            }
        }
    }
}

/// The kind the server sorts `stored` by: a number of no declared precision is one, though it arrives as text or unmapped.
fn sorted_kind(stored: &TypeMapping) -> Kind {
    let named_number = stored.source_native_type.eq_ignore_ascii_case("numeric");
    if named_number || matches!(stored.delivery, Delivery::Text(TextForm::DecimalPlain)) {
        return Kind::Dec;
    }
    kind_of(&stored.rivet_type)
}

/// What a column held as `stored`, delivered as `declared`, holds when it hands the cursor a value the server sorts by another relation, uuid text left to [`UuidKey`]; `coalesced` when the seek reads it through `COALESCE`.
fn declared_refusal(stored: &TypeMapping, declared: &TypeMapping, coalesced: bool) -> Option<Held> {
    let (stored, declared) = (sorted_kind(stored), kind_of(&declared.rivet_type));
    let uuid_text = (stored, declared) == (Kind::Text, Kind::Uuid);
    if stored == declared || uuid_text || seeded!("seek-key-declared-type-unchecked", true, false) {
        return None;
    }
    let text = matches!(declared, Kind::Text | Kind::Json | Kind::Enum);
    match stored {
        Kind::Text | Kind::Json | Kind::Enum | Kind::Unsupported if !text => Some(Held::Text),
        Kind::Binary if !text || coalesced => Some(Held::Bytes),
        Kind::Bool if text && coalesced => Some(Held::Bool),
        Kind::Text
        | Kind::Json
        | Kind::Enum
        | Kind::Unsupported
        | Kind::Binary
        | Kind::Bool
        | Kind::I16
        | Kind::I32
        | Kind::I64
        | Kind::U64
        | Kind::Dec
        | Kind::F32
        | Kind::F64
        | Kind::Date
        | Kind::Time
        | Kind::Naive
        | Kind::Utc
        | Kind::NaiveNs
        | Kind::UtcNs
        | Kind::Interval
        | Kind::Uuid
        | Kind::List => None,
    }
}

/// A uuid column a read seeks by, and whether the server compares its text the same in any case.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UuidKey {
    column: String,
    any_case: bool,
}

/// The columns `request` seeks by that `columns:` declares `uuid`; `ask` puts the question how the server compares the text of each.
pub fn uuid_keys(
    engine: SqlEngine,
    request: &ExportRequest<'_>,
    mut ask: impl FnMut(&str) -> Result<Option<String>>,
) -> Result<Vec<UuidKey>> {
    let query = request.catalog_hint_query.unwrap_or(request.query);
    let declared = request.column_overrides.iter();
    declared
        .filter(|(_, t)| **t == RivetType::Uuid)
        .map(|(name, _)| name.rsplit('.').next().unwrap_or(name))
        .filter_map(|column| request.sought(column))
        .map(|column| {
            let sql = uuid_text_in_any_case_sql(engine, column, query);
            Ok(UuidKey {
                column: column.to_string(),
                any_case: ask(&sql)?.as_deref() == Some("yes"),
            })
        })
        .collect()
}

impl UuidKey {
    /// The place of the column in `schema`.
    pub fn place(&self, schema: &arrow::datatypes::Schema) -> Option<usize> {
        let named = |f: &arrow::datatypes::FieldRef| f.name().eq_ignore_ascii_case(&self.column);
        schema.fields().iter().position(named)
    }

    /// Refuses `text`, a value of the column the server does not sort as the uuid it is read as.
    pub fn refuse_unsorted(&self, text: &[u8]) -> Result<()> {
        let hyphenated = text.len() == uuid::fmt::Hyphenated::LENGTH;
        let sorted = hyphenated && (self.any_case || !text.iter().any(u8::is_ascii_uppercase));
        if seeded!("seek-uuid-text-form-unchecked", true, sorted) {
            return Ok(());
        }
        let column = &self.column;
        let form = if hyphenated {
            "a uuid in upper case, which this column's collation sorts apart from the lower case"
        } else {
            "not the 36 characters of a uuid with its hyphens"
        };
        crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "column '{column}' is the key or cursor of this read, is declared uuid in `columns:` \
             and holds {:?}, {form}; the server sorts the text, so the run could pass rows it \
             never delivers. Write every value in lower case with its hyphens, or read the column \
             a second time in `query:`, as `{column} AS {column}_text`, and use `{column}_text` \
             as the key or cursor",
            String::from_utf8_lossy(text)
        )
    }
}

/// The mapping of `column` in `mappings`, its name as written before the same name in another case.
fn mapping_named<'a>(mappings: &'a [TypeMapping], column: &str) -> Option<&'a TypeMapping> {
    let exact = mappings.iter().find(|m| m.column_name == column);
    exact.or_else(|| {
        mappings
            .iter()
            .find(|m| m.column_name.eq_ignore_ascii_case(column))
    })
}

/// The cause a column cannot be split into days, whose bounds are compared with it, or `None` when it can; a JSON text is compared as its text.
pub fn day_split_refusal(source: SourceType, mapping: &TypeMapping) -> Option<&'static str> {
    unordered_key(source, mapping, true)
        .filter(|_| mapping.rivet_type != RivetType::Json)
        .map(|key| key.cause)
}

/// Why a column cannot be an incremental cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorRefusal {
    /// The server sorts it by another relation than it compares the cursor by: the cause and the way on.
    Unordered(&'static UnorderedKey),
    /// `columns:` declares it a type the server does not sort it by.
    Declared(Held),
    /// The server does not compare it with the text the cursor holds.
    Unread(OrderBreak),
    /// The cursor cannot hold a value of it.
    Unrendered(String),
}

/// Whether the server sorts the column of `mapping` by the relation it compares an incremental cursor by, read bare or through `COALESCE`; `stored` holds the columns under their own types.
pub fn cursor_order(
    source: SourceType,
    types: &dyn EngineTypes,
    mapping: &TypeMapping,
    stored: &[TypeMapping],
    coalesced: bool,
) -> Answer<(), CursorRefusal> {
    if let Some(refusal) = cursor_refusal(source, mapping, stored, coalesced) {
        return Answer::refuted(refusal);
    }
    types.seek_order(mapping).map_cause(CursorRefusal::Unread)
}

/// The name of a native type without its length.
fn native_base(native: &str) -> &str {
    let base = native.split_once('(').map_or(native, |(base, _)| base);
    base.trim()
}

/// The cause a column cannot be an incremental cursor, read bare or through `COALESCE`, or `None` when it can; `stored` holds the columns under their own types.
fn cursor_refusal(
    source: SourceType,
    mapping: &TypeMapping,
    stored: &[TypeMapping],
    coalesced: bool,
) -> Option<CursorRefusal> {
    if let Some(key) = unordered_key(source, mapping, coalesced) {
        return Some(CursorRefusal::Unordered(key));
    }
    if let Some(held) = mapping_named(stored, &mapping.column_name)
        .and_then(|own| declared_refusal(own, mapping, coalesced))
    {
        return Some(CursorRefusal::Declared(held));
    }
    match &mapping.arrow_type {
        Some(t) if cursor_renders(t) => None,
        Some(t) => Some(CursorRefusal::Unrendered(format!(
            "lands as {t}, a type the cursor cannot render"
        ))),
        None => Some(CursorRefusal::Unrendered(
            "has no type the cursor can render".to_string(),
        )),
    }
}

/// The cause a column cannot key a keyset seek, or `None` when the cursor reads it and re-binds it exactly.
pub fn keyset_key_refusal(
    source: SourceType,
    mapping: &TypeMapping,
    wider: Option<Wider>,
    shape: KeyShape,
) -> Option<&'static str> {
    let rules = source.keyset_rules();
    if let Some(key) = unordered_key(source, mapping, false) {
        return Some(key.cause);
    }
    if let Some(catalog) = rules.catalog_fact_refusals
        && seeded!(
            "keyset-key-oracle-override-lifts-the-catalog-fact",
            matches!(mapping.delivery, Delivery::Text(_)),
            true
        )
    {
        match (wider, shape) {
            (Some(Wider::FinerTimestamp), _) => return Some(catalog.finer_timestamp),
            (Some(Wider::InexactNumber), KeyShape::Single) => return Some(catalog.inexact_number),
            (Some(Wider::InexactNumber), _)
                if seeded!("keyset-key-refuses-what-main-paged-correctly", true, false) =>
            {
                return Some(catalog.inexact_number);
            }
            _ => {}
        }
    }
    let exact_number_text = rules.exact_number_text_keys
        && seeded!("keyset-key-oracle-exact-number-refused", false, true)
        && matches!(mapping.delivery, Delivery::Text(TextForm::DecimalPlain));
    if !exact_number_text && !matches!(mapping.delivery, Delivery::Native) {
        return Some("is delivered as text, which does not sort as the stored value");
    }
    match &mapping.rivet_type {
        RivetType::Float32 | RivetType::Float64 => rules.binary_float_refusal,
        RivetType::Int16
        | RivetType::Int32
        | RivetType::Int64
        | RivetType::UInt64
        | RivetType::Date
        | RivetType::String
        | RivetType::Text
        | RivetType::Enum
        | RivetType::Uuid => None,
        RivetType::Decimal { scale: 0, .. } if rules.whole_decimal_keys => None,
        RivetType::Decimal { .. } => {
            Some("is a decimal, which the cursor cannot advance past exactly")
        }
        RivetType::Timestamp {
            timezone: Some(_), ..
        } if rules.zoned_timestamp_refusal.is_some() => rules.zoned_timestamp_refusal,
        RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            ..
        } if seeded!("keyset-key-type-unchecked", false, true)
            && wider == Some(Wider::FinerTimestamp) =>
        {
            Some(
                "carries more than 6 fractional-second digits, which the microsecond cursor truncates",
            )
        }
        RivetType::Timestamp {
            unit: TimeUnit::Microsecond | TimeUnit::Nanosecond,
            ..
        } => None,
        RivetType::Timestamp { .. } => Some("is a timestamp unit the cursor cannot render"),
        RivetType::Bool | RivetType::Time { .. } | RivetType::Binary
            if seeded!("keyset-key-type-unchecked", true, false) =>
        {
            None
        }
        RivetType::Bool => Some("is a boolean, which the cursor cannot render"),
        RivetType::Time { .. } => Some("is a time of day, which the cursor cannot render"),
        RivetType::Binary => Some("is binary, which the cursor cannot render"),
        RivetType::Json
            if rules.json_keys
                && seeded!("keyset-key-refuses-what-main-paged-correctly", false, true) =>
        {
            None
        }
        RivetType::Json => Some("is JSON, which does not sort as text"),
        RivetType::Interval => Some("is an interval, which does not sort as text"),
        RivetType::List { .. } => Some("is an array, which the cursor cannot render"),
        RivetType::Unsupported { .. } => Some("has a type rivet does not read"),
    }
}

/// The cause `column`, as the engine delivers it in `mappings` and holds it in `stored`, cannot key a keyset seek; `None` when it can.
pub fn column_refusal(
    source: SourceType,
    mappings: &[TypeMapping],
    stored: &[TypeMapping],
    declared_wider: &[(String, Wider)],
    shape: KeyShape,
    column: &str,
) -> Option<&'static str> {
    let Some(mapping) = mapping_named(mappings, column) else {
        return Some("is not among the columns the export delivers");
    };
    let wider = declared_wider
        .iter()
        .find(|(c, _)| c.eq_ignore_ascii_case(column))
        .map(|(_, kind)| *kind);
    mapping_named(stored, column)
        .and_then(|own| declared_refusal(own, mapping, false))
        .map(Held::cause)
        .or_else(|| keyset_key_refusal(source, mapping, wider, shape))
}

/// Samples the offline tests that sweep every Rivet type share.
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod samples;

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    /// The Oracle refusal text for a timestamp finer than a microsecond, as the operator reads it.
    const ORACLE_FINER_TIMESTAMP: &str = "is a TIMESTAMP with more than 6 fractional-second digits, which the cursor cannot advance past exactly whatever type `columns:` delivers it as";

    /// The Oracle refusal text for a number with a scale or a float, as the operator reads it.
    const ORACLE_INEXACT_NUMBER: &str = "is a NUMBER with a scale or a FLOAT, which the cursor cannot advance past exactly whatever type `columns:` delivers it as";
    use crate::config::SourceType;
    use crate::config::capability::EngineCapabilities as _;
    use crate::source::keyset_key::{
        CursorRefusal, KeyShape, Wider, column_refusal, cursor_refusal, keyset_key_refusal,
        samples, uuid_keys,
    };
    use crate::types::{RivetType, SourceColumn, TextForm, TimeUnit, TypeMapping};

    const ENGINES: [SourceType; 4] = [
        SourceType::Postgres,
        SourceType::Mysql,
        SourceType::Mssql,
        SourceType::Oracle,
    ];

    fn named(name: &str, rivet_type: RivetType) -> TypeMapping {
        TypeMapping::from_source(&SourceColumn::simple(name, "native", false), rivet_type)
    }

    fn single(source: SourceType, mapping: &TypeMapping) -> Option<&'static str> {
        keyset_key_refusal(source, mapping, None, KeyShape::Single)
    }

    /// The uuid columns a read seeks by are its cursor, fallback and key parts, and their text is the 36 characters with hyphens.
    #[test]
    fn uuid_text_a_read_seeks_by_has_its_hyphens() {
        use arrow::datatypes::{DataType, Field, Schema};
        let plan = crate::source::cursor_plan::IncrementalCursorPlan {
            primary_column: "A".into(),
            fallback_column: Some("b".into()),
            mode: crate::config::IncrementalCursorMode::Coalesce,
            settle: None,
        };
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let declared = ["x", "a", "b", "C"].map(|c| (c.to_string(), RivetType::Uuid));
        let none = crate::types::ColumnOverrides::from(declared);
        let asked = crate::sql::Statement::in_test("q");
        let plain = crate::source::ExportRequest::unwrapped(&asked, &tuning, &none);
        let rest = ["c".to_string()];
        let seeks = crate::source::ExportRequest {
            incremental: Some(&plan),
            key_rest: &rest,
            ..plain
        };
        let uuid = |name: &str| Field::new(name, DataType::FixedSizeBinary(16), true);
        let text = Field::new("t", DataType::Utf8, true);
        let schema = Schema::new(vec![uuid("x"), uuid("a"), uuid("b"), text, uuid("c")]);
        let asked = |answer: &'static str| {
            let answer = move |_: &str| Ok(Some(answer.to_string()));
            uuid_keys(SqlEngine::Mysql, &seeks, answer).unwrap()
        };
        let (any, own) = (asked("yes"), asked("no"));
        let mut places: Vec<_> = any.iter().map(|k| k.place(&schema)).collect();
        places.sort_unstable();
        assert_eq!(places, [Some(1), Some(2), Some(4)]);
        let silent = |_: &str| unreachable!("no uuid is sought");
        assert!(
            uuid_keys(SqlEngine::Mysql, &plain, silent)
                .unwrap()
                .is_empty()
        );
        let id = "550e8400-e29b-41d4-a716-446655440000";
        let upper = id.to_uppercase();
        assert!(any[0].refuse_unsorted(id.as_bytes()).is_ok());
        assert!(any[0].refuse_unsorted(upper.as_bytes()).is_ok());
        assert!(own[0].refuse_unsorted(id.as_bytes()).is_ok());
        let stop = "RIVET_SOURCE_VALUE_UNREPRESENTABLE";
        let apart = own[0].refuse_unsorted(upper.as_bytes()).unwrap_err();
        crate::error::assert_coded(&apart, stop, 5);
        assert!(apart.to_string().contains("in upper case"), "{apart}");
        for other in [format!("{{{id}}}"), id.replace('-', ""), format!("{id} ")] {
            let err = any[0].refuse_unsorted(other.as_bytes()).unwrap_err();
            crate::error::assert_coded(&err, stop, 5);
            assert!(err.to_string().contains("not the 36 characters"), "{err}");
        }
    }

    /// A zone-carrying timestamp keys a seek everywhere except Oracle.
    #[test]
    fn a_zoned_timestamp_is_refused_on_oracle_alone() {
        let zoned = samples::mapping_of(RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        });
        let seconds = samples::mapping_of(RivetType::Timestamp {
            unit: TimeUnit::Second,
            timezone: Some("UTC".into()),
        });
        for source in [SourceType::Postgres, SourceType::Mysql, SourceType::Mssql] {
            assert_eq!(single(source, &zoned), None, "{source:?}");
            assert_eq!(
                single(source, &seconds),
                Some("is a timestamp unit the cursor cannot render"),
                "{source:?}"
            );
        }
        assert_eq!(
            single(SourceType::Oracle, &zoned),
            Some("is a timestamp with a time zone, which is not a keyset key on Oracle")
        );
    }

    /// A binary float keys a seek everywhere except Oracle.
    #[test]
    fn a_binary_float_is_refused_on_oracle_alone() {
        for rivet_type in [RivetType::Float32, RivetType::Float64] {
            let float = samples::mapping_of(rivet_type);
            for source in SourceType::ALL
                .into_iter()
                .filter(|s| *s != SourceType::Oracle)
            {
                assert_eq!(single(source, &float), None, "{source:?}");
            }
            assert_eq!(
                single(SourceType::Oracle, &float),
                Some("is a binary float, which is not a keyset key on Oracle")
            );
        }
    }

    /// A whole-number decimal keys a seek on Oracle alone; a scaled one never does.
    #[test]
    fn a_whole_number_decimal_keys_a_seek_on_oracle_alone() {
        let whole = samples::mapping_of(RivetType::Decimal {
            precision: 18,
            scale: 0,
        });
        let scaled = samples::mapping_of(RivetType::Decimal {
            precision: 18,
            scale: 2,
        });
        for source in [SourceType::Postgres, SourceType::Mysql, SourceType::Mssql] {
            assert!(single(source, &whole).is_some(), "{source:?}");
        }
        for source in ENGINES {
            assert!(single(source, &scaled).is_some(), "{source:?}");
        }
        assert_eq!(single(SourceType::Oracle, &whole), None);
    }

    /// A NUMBER held as exact decimal text keys a seek on Oracle alone; other text forms never do.
    #[test]
    fn a_number_held_as_exact_text_keys_a_seek_on_oracle_alone() {
        let exact = samples::mapping_of(RivetType::String).with_text(TextForm::DecimalPlain);
        let instant = samples::mapping_of(RivetType::String).with_text(TextForm::IsoTimestampNanos);
        let duration = samples::mapping_of(RivetType::String).with_text(TextForm::Iso8601Duration);
        assert_eq!(single(SourceType::Oracle, &exact), None);
        for source in [SourceType::Postgres, SourceType::Mysql, SourceType::Mssql] {
            assert_eq!(
                single(source, &exact),
                Some("is delivered as text, which does not sort as the stored value"),
                "{source:?}"
            );
        }
        for text in [&instant, &duration] {
            assert_eq!(
                single(SourceType::Oracle, text),
                Some("is delivered as text, which does not sort as the stored value")
            );
        }
    }

    /// An Oracle column the catalog declares wider is refused whatever type `columns:` delivers it as.
    #[test]
    fn an_oracle_column_the_catalog_declares_wider_is_refused_whatever_it_is_delivered_as() {
        let deliveries = [
            samples::mapping_of(RivetType::String).with_text(TextForm::DecimalPlain),
            samples::mapping_of(RivetType::Int64),
            samples::mapping_of(RivetType::String),
            samples::mapping_of(RivetType::Float64),
            samples::mapping_of(RivetType::Decimal {
                precision: 18,
                scale: 0,
            }),
            samples::mapping_of(RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            }),
            samples::mapping_of(RivetType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            }),
        ];
        for mapping in &deliveries {
            let finer = keyset_key_refusal(
                SourceType::Oracle,
                mapping,
                Some(Wider::FinerTimestamp),
                KeyShape::Single,
            );
            assert_eq!(finer, Some(ORACLE_FINER_TIMESTAMP), "{mapping:?}");
            let composite = keyset_key_refusal(
                SourceType::Oracle,
                mapping,
                Some(Wider::FinerTimestamp),
                KeyShape::Composite,
            );
            assert_eq!(composite, Some(ORACLE_FINER_TIMESTAMP), "{mapping:?}");
            let inexact = keyset_key_refusal(
                SourceType::Oracle,
                mapping,
                Some(Wider::InexactNumber),
                KeyShape::Single,
            );
            assert_eq!(inexact, Some(ORACLE_INEXACT_NUMBER), "{mapping:?}");
        }
    }

    /// A composite Oracle key ignores the inexact-number fact, as main did.
    #[test]
    fn an_inexact_oracle_number_is_refused_as_a_single_key_alone() {
        let exact = samples::mapping_of(RivetType::String).with_text(TextForm::DecimalPlain);
        assert_eq!(
            keyset_key_refusal(
                SourceType::Oracle,
                &exact,
                Some(Wider::InexactNumber),
                KeyShape::Composite
            ),
            None
        );
    }

    /// Outside Oracle the finer-timestamp fact refuses a microsecond delivery and admits a nanosecond one.
    #[test]
    fn a_finer_timestamp_is_admitted_in_nanoseconds_outside_oracle() {
        let ts = |unit| {
            samples::mapping_of(RivetType::Timestamp {
                unit,
                timezone: None,
            })
        };
        for source in [SourceType::Postgres, SourceType::Mysql, SourceType::Mssql] {
            let wider = Some(Wider::FinerTimestamp);
            assert_eq!(
                keyset_key_refusal(source, &ts(TimeUnit::Microsecond), wider, KeyShape::Single),
                Some(
                    "carries more than 6 fractional-second digits, which the microsecond cursor truncates"
                ),
                "{source:?}"
            );
            assert_eq!(
                keyset_key_refusal(source, &ts(TimeUnit::Nanosecond), wider, KeyShape::Single),
                None,
                "{source:?}"
            );
        }
    }

    /// JSON keys a seek on PostgreSQL alone, where jsonb has its own btree order the server applies to both sides.
    #[test]
    fn json_keys_a_seek_on_postgres_alone() {
        let json = samples::mapping_of(RivetType::Json);
        assert_eq!(single(SourceType::Postgres, &json), None);
        for source in [SourceType::Mysql, SourceType::Mssql, SourceType::Oracle] {
            assert_eq!(
                single(source, &json),
                Some("is JSON, which does not sort as text"),
                "{source:?}"
            );
        }
    }

    /// The column is found by its own name, then by its name in any case, and is absent otherwise.
    #[test]
    fn a_column_is_looked_up_by_name_then_by_case_then_refused_when_absent() {
        let mappings = [
            named("flag", RivetType::Bool),
            named("id", RivetType::Int64),
        ];
        let find = |column| {
            column_refusal(
                SourceType::Postgres,
                &mappings,
                &[],
                &[],
                KeyShape::Single,
                column,
            )
        };
        assert_eq!(find("id"), None);
        assert_eq!(find("ID"), None);
        assert_eq!(
            find("flag"),
            Some("is a boolean, which the cursor cannot render")
        );
        assert_eq!(
            find("missing"),
            Some("is not among the columns the export delivers")
        );
    }

    /// The catalog fact is matched to the column by name in any case.
    #[test]
    fn the_catalog_fact_is_matched_to_the_column_in_any_case() {
        let mappings = [named("K", RivetType::Int64)];
        let wider = [("k".to_string(), Wider::InexactNumber)];
        assert_eq!(
            column_refusal(
                SourceType::Oracle,
                &mappings,
                &[],
                &wider,
                KeyShape::Single,
                "K"
            ),
            Some(ORACLE_INEXACT_NUMBER)
        );
    }

    /// The mapping of a column declared `native` and delivered as `rivet_type`.
    fn native(native: &str, rivet_type: RivetType) -> TypeMapping {
        TypeMapping::from_source(&SourceColumn::simple("k", native, false), rivet_type)
    }

    /// Whether a page refuses the column, a bare cursor does and a coalesced one does.
    fn refused(source: SourceType, mapping: &TypeMapping) -> (bool, bool, bool) {
        let cursor = |coalesced| {
            matches!(
                cursor_refusal(source, mapping, &[], coalesced),
                Some(CursorRefusal::Unordered(_))
            )
        };
        (
            single(source, mapping).is_some(),
            cursor(false),
            cursor(true),
        )
    }

    /// A type the server sorts otherwise than it compares is refused to a page and to a cursor alike, whatever `columns:` delivers it as.
    #[test]
    fn a_type_sorted_otherwise_than_compared_is_refused_to_a_page_and_a_cursor_alike() {
        let (mysql, mssql) = (SourceType::Mysql, SourceType::Mssql);
        for (source, name, delivered, want) in [
            (mysql, "enum", RivetType::Enum, (true, true, false)),
            (mysql, "set", RivetType::Text, (true, true, false)),
            (mysql, "bit", RivetType::Int64, (true, true, true)),
            (mysql, "BIT(8)", RivetType::UInt64, (true, true, true)),
            (mysql, "float", RivetType::String, (true, true, true)),
            (mysql, "float", RivetType::Float32, (false, false, false)),
            (mysql, "double", RivetType::String, (false, false, false)),
            (mysql, "json", RivetType::Json, (true, true, true)),
            (mysql, "json", RivetType::Text, (true, true, true)),
            (mssql, "ssvariant", RivetType::String, (true, true, true)),
            (mssql, "udt", RivetType::String, (true, true, true)),
            (mssql, "bit", RivetType::Int64, (false, false, false)),
            (
                SourceType::Postgres,
                "enum",
                RivetType::Enum,
                (false, false, false),
            ),
        ] {
            let mapping = native(name, delivered.clone());
            assert_eq!(
                refused(source, &mapping),
                want,
                "{source:?} {name} {delivered:?}"
            );
        }
    }

    /// Every type a keyset page admits is one an incremental cursor admits: the page's list is the cursor's, narrowed.
    #[test]
    fn a_key_a_page_admits_is_a_cursor_an_export_admits() {
        for source in ENGINES {
            let natives = source
                .keyset_rules()
                .unordered_keys
                .iter()
                .flat_map(|k| k.natives)
                .chain(&["native"]);
            for name in natives {
                for rivet_type in samples::rivet_type_samples() {
                    let mapping = native(name, rivet_type.clone());
                    if single(source, &mapping).is_none() {
                        let cursor = cursor_refusal(source, &mapping, &[], false);
                        assert_eq!(cursor, None, "{source:?} {name} {rivet_type:?}");
                    }
                }
            }
        }
    }

    /// A column `columns:` declares a type the server does not sort it by is refused to a page and to a cursor; one whose delivered value keeps the order is admitted.
    #[test]
    fn a_column_declared_out_of_its_own_order_is_refused_to_a_page_and_a_cursor() {
        let ts = || RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let dec = || RivetType::Decimal {
            precision: 18,
            scale: 2,
        };
        let opaque = || RivetType::Unsupported {
            native_type: "n".into(),
            reason: "r".into(),
        };
        let (text, bytes) = ("holds text", "holds bytes");
        for (stored, declared, bare, coalesced) in [
            (RivetType::Text, ts(), Some(text), Some(text)),
            (RivetType::String, RivetType::Date, Some(text), Some(text)),
            (RivetType::Text, RivetType::Int64, Some(text), Some(text)),
            (RivetType::Text, RivetType::Uuid, None, None),
            (RivetType::Json, RivetType::Int64, Some(text), Some(text)),
            (RivetType::Enum, RivetType::Int64, Some(text), Some(text)),
            (opaque(), RivetType::Int64, Some(text), Some(text)),
            (opaque(), RivetType::Text, None, None),
            (RivetType::Binary, RivetType::Uuid, Some(bytes), Some(bytes)),
            (RivetType::Binary, RivetType::Text, None, Some(bytes)),
            (
                RivetType::Bool,
                RivetType::Text,
                None,
                Some("holds a boolean"),
            ),
            (RivetType::Int64, RivetType::Float64, None, None),
            (RivetType::UInt64, RivetType::Float64, None, None),
            (dec(), RivetType::Float64, None, None),
            (RivetType::Int32, RivetType::Float64, None, None),
            (RivetType::Int64, RivetType::Int32, None, None),
            (RivetType::Int64, RivetType::Text, None, None),
            (RivetType::Date, ts(), None, None),
            (ts(), ts(), None, None),
        ] {
            let own = [native("n", stored.clone())];
            let out = [native("n", declared.clone())];
            for source in ENGINES {
                let case = format!("{source:?} {stored:?} as {declared:?}");
                for (is_coalesced, want) in [(false, bare), (true, coalesced)] {
                    let got = cursor_refusal(source, &out[0], &own, is_coalesced);
                    match want {
                        Some(cause) => assert!(
                            matches!(got, Some(CursorRefusal::Declared(held)) if held.cause().starts_with(cause)),
                            "{case}: {got:?}"
                        ),
                        None => assert_eq!(got, None, "{case}"),
                    }
                }
                let page = |stored: &[TypeMapping]| {
                    column_refusal(source, &out, stored, &[], KeyShape::Single, "K")
                };
                match bare {
                    Some(cause) => assert!(page(&own).unwrap().starts_with(cause), "{case}"),
                    None => assert_eq!(page(&own), page(&[]), "{case}"),
                }
            }
        }
    }

    /// Bytes that `columns:` declares nothing else are refused as bytes, not as a declared type.
    #[test]
    fn a_column_declared_its_own_kind_is_no_declared_refusal() {
        let bytes = [native("n", RivetType::Binary)];
        for source in ENGINES {
            let got = cursor_refusal(source, &bytes[0], &bytes, false);
            assert!(
                matches!(got, Some(CursorRefusal::Unrendered(_))),
                "{source:?}: {got:?}"
            );
        }
    }

    /// A number of no declared precision, which arrives as text or unmapped, is sorted as a number: declared one, it is admitted.
    #[test]
    fn a_number_of_no_precision_declared_a_number_is_admitted() {
        let unmapped = RivetType::Unsupported {
            native_type: "numeric".into(),
            reason: "unmapped".into(),
        };
        let plain = native("number", RivetType::String).with_text(TextForm::DecimalPlain);
        let whole = RivetType::Decimal {
            precision: 38,
            scale: 0,
        };
        for own in [native("numeric", unmapped), plain] {
            for declared in [RivetType::Int64, whole.clone()] {
                let out = native(&own.source_native_type, declared);
                for coalesced in [false, true] {
                    let got = cursor_refusal(
                        SourceType::Oracle,
                        &out,
                        std::slice::from_ref(&own),
                        coalesced,
                    );
                    assert_eq!(got, None, "{own:?}");
                }
                let page = column_refusal(
                    SourceType::Oracle,
                    std::slice::from_ref(&out),
                    std::slice::from_ref(&own),
                    &[],
                    KeyShape::Single,
                    "k",
                );
                assert_eq!(page, None, "{own:?}");
            }
        }
    }
}
