//! Iceberg's partition transforms over Arrow columns: which partition each row of a batch is in.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{OrCode as _, Result};
use arrow::array::{
    Array, ArrayRef, AsArray as _, BinaryArray, Decimal128Array, Int32Array, Int64Array,
    RecordBatch, StringArray, UInt64Array,
};
use arrow::compute::{cast, take_record_batch};
use arrow::datatypes::{DataType, Decimal128Type, Int32Type, Int64Type, TimeUnit};
use arrow::row::{RowConverter, SortField};
use serde_json::{Map, Value, json};

use crate::config::load::Granularity;
use crate::error::codes;
use crate::source::partition_bucket::bucket_of;

/// Parquet footer key under which the writer records the one partition a part holds.
pub const PARTITION_KEY: &str = "rivet.partition";

/// What a partition value is made of a column's value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Transform {
    Identity,
    Time(Granularity),
    Bucket(i32),
    Truncate(i32),
    Void,
}

/// One partition field.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionField {
    pub column: String,
    pub transform: Transform,
}

/// How a table's rows are laid out in partitions.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionLayout {
    pub fields: Vec<PartitionField>,
    /// Whether a load leaves a file of several partitions to the next compaction.
    pub later: bool,
}

/// The rows of one partition in a batch.
#[derive(Debug, Clone)]
pub struct Group {
    /// The partition values as bytes that are equal when the values are.
    pub key: Box<[u8]>,
    /// The partition values by field name.
    pub record: Map<String, Value>,
    pub rows: RecordBatch,
}

/// The refusal of a partitioning rivet cannot make.
fn unsupported<T>(what: &str) -> Result<T> {
    rivet_bail!(
        codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
        "`partition`: {what}"
    )
}

impl Transform {
    /// The transform as the Iceberg specification spells it.
    pub fn name(self) -> String {
        match self {
            Transform::Identity => "identity".to_string(),
            Transform::Time(g) => g.as_str().to_string(),
            Transform::Bucket(n) => format!("bucket[{n}]"),
            Transform::Truncate(w) => format!("truncate[{w}]"),
            Transform::Void => "void".to_string(),
        }
    }

    /// The transform the specification's spelling `name` names.
    pub fn named(name: &str) -> Option<Self> {
        let sized = |kind: &str| {
            let n = name
                .strip_prefix(kind)?
                .strip_prefix('[')?
                .strip_suffix(']')?;
            n.parse::<i32>().ok().filter(|n| *n > 0)
        };
        Some(match name {
            "identity" => Transform::Identity,
            "void" => Transform::Void,
            "hour" => Transform::Time(Granularity::Hour),
            "day" => Transform::Time(Granularity::Day),
            "month" => Transform::Time(Granularity::Month),
            "year" => Transform::Time(Granularity::Year),
            _ => match (sized("bucket"), sized("truncate")) {
                (Some(n), _) => Transform::Bucket(n),
                (None, Some(w)) => Transform::Truncate(w),
                (None, None) => return None,
            },
        })
    }
}

impl PartitionField {
    /// The field's name in the table.
    pub fn name(&self) -> String {
        match self.transform {
            Transform::Identity => self.column.clone(),
            Transform::Time(g) => format!("{}_{}", self.column, g.as_str()),
            Transform::Bucket(_) => format!("{}_bucket", self.column),
            Transform::Truncate(_) => format!("{}_trunc", self.column),
            Transform::Void => format!("{}_null", self.column),
        }
    }

    /// The field as [`PartitionLayout::parse`] reads it.
    pub fn text(&self) -> String {
        let of = &self.column;
        match self.transform {
            Transform::Bucket(n) => format!("bucket({n}, {of})"),
            Transform::Truncate(w) => format!("truncate({w}, {of})"),
            Transform::Identity | Transform::Time(_) | Transform::Void => {
                format!("{}({of})", self.transform.name())
            }
        }
    }

    /// Whether equal partition values of the lowest and the highest value mean one partition.
    pub fn keeps_order(&self) -> bool {
        !matches!(self.transform, Transform::Bucket(_))
    }

    /// The partition value of every row of `column`.
    fn apply(&self, column: &ArrayRef) -> Result<ArrayRef> {
        let ty = column.data_type().clone();
        let whole = || whole(column);
        let nothing = |t: DataType| arrow::array::new_null_array(&t, column.len());
        let bytes = matches!(ty, DataType::Binary | DataType::LargeBinary);
        Ok(match (self.transform, &ty) {
            (Transform::Void, DataType::Int64 | DataType::Timestamp(..) | DataType::Time64(_)) => {
                nothing(DataType::Int64)
            }
            (Transform::Void, t) if t.is_signed_integer() || *t == DataType::Date32 => {
                nothing(DataType::Int32)
            }
            (Transform::Void, _) => nothing(ty.clone()),
            (Transform::Identity, DataType::Decimal128(..) | DataType::FixedSizeBinary(_)) => {
                Arc::clone(column)
            }
            (Transform::Identity, _) if bytes => {
                cast(column, &DataType::Binary).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?
            }
            (Transform::Bucket(n), DataType::Decimal128(..)) => {
                let of = |v: i128| (murmur3(shortest(&v.to_be_bytes())) & i32::MAX) % n;
                let values = column.as_primitive::<Decimal128Type>().iter();
                Arc::new(values.map(|v| v.map(of)).collect::<Int32Array>())
            }
            (Transform::Bucket(n), DataType::FixedSizeBinary(_)) => {
                let values = column.as_fixed_size_binary().iter();
                let of = |v: &[u8]| (murmur3(v) & i32::MAX) % n;
                Arc::new(values.map(|v| v.map(of)).collect::<Int32Array>())
            }
            (Transform::Bucket(n), _) if bytes => {
                let same = cast(column, &DataType::Binary);
                let same = same.or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
                let of = |v: &[u8]| (murmur3(v) & i32::MAX) % n;
                let values = same.as_binary::<i32>().iter();
                Arc::new(values.map(|v| v.map(of)).collect::<Int32Array>())
            }
            (Transform::Truncate(w), DataType::Decimal128(p, s)) => {
                let w = i128::from(w);
                let values = column.as_primitive::<Decimal128Type>().iter();
                let cut: Decimal128Array = values.map(|v| v.map(|v| v - v.rem_euclid(w))).collect();
                let typed = cut.with_precision_and_scale(*p, *s);
                Arc::new(typed.or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?)
            }
            (Transform::Truncate(w), _) if bytes => {
                let most = usize::try_from(w).or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
                let same = cast(column, &DataType::Binary);
                let same = same.or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
                let of = |v: Option<&[u8]>| v.map(|v| v.get(..most).unwrap_or(v).to_vec());
                let values = same.as_binary::<i32>().iter();
                Arc::new(values.map(of).collect::<BinaryArray>())
            }
            (Transform::Time(g), DataType::Date32 | DataType::Timestamp(..)) => {
                let per = units(&ty)?;
                if per == 0 && g == Granularity::Hour {
                    return unsupported("a date has no hours");
                }
                let of = |v: i64| bucket(v, per, g);
                let held = whole()?;
                let values = held.iter().map(|v| v.map(of).transpose());
                Arc::new(values.collect::<Result<Int32Array>>()?)
            }
            (
                Transform::Identity,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Date32,
            ) => cast(column, &DataType::Int32).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?,
            (
                Transform::Identity,
                DataType::Int64 | DataType::Timestamp(..) | DataType::Time64(_),
            ) => Arc::new(whole()?),
            (Transform::Identity, DataType::Boolean) => Arc::clone(column),
            (Transform::Identity, DataType::Utf8 | DataType::LargeUtf8) => {
                cast(column, &DataType::Utf8).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?
            }
            (Transform::Bucket(n), DataType::Utf8 | DataType::LargeUtf8) => {
                let text = text(column)?;
                let of = |v: &str| (murmur3(v.as_bytes()) & i32::MAX) % n;
                Arc::new(text.iter().map(|v| v.map(of)).collect::<Int32Array>())
            }
            (Transform::Bucket(n), t)
                if t.is_signed_integer()
                    || units(t).is_ok()
                    || matches!(t, DataType::Time64(_)) =>
            {
                let nanos = matches!(t, DataType::Timestamp(TimeUnit::Nanosecond, _));
                let of = |v: i64| {
                    let v = if nanos { v.div_euclid(1000) } else { v };
                    (murmur3(&v.to_le_bytes()) & i32::MAX) % n
                };
                Arc::new(whole()?.iter().map(|v| v.map(of)).collect::<Int32Array>())
            }
            (Transform::Truncate(w), DataType::Utf8 | DataType::LargeUtf8) => {
                let most = usize::try_from(w).or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
                let of = |v: &str| v.chars().take(most).collect::<String>();
                Arc::new(
                    text(column)?
                        .iter()
                        .map(|v| v.map(of))
                        .collect::<StringArray>(),
                )
            }
            (Transform::Truncate(w), t) if t.is_signed_integer() => {
                let w = i64::from(w);
                let cut: Int64Array = whole()?
                    .iter()
                    .map(|v| v.map(|v| v - v.rem_euclid(w)))
                    .collect();
                if *t == DataType::Int64 {
                    Arc::new(cut)
                } else {
                    cast(&cut, &DataType::Int32).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?
                }
            }
            (t, ty) => return unsupported(&format!("`{}` of `{}` ({ty})", t.name(), self.column)),
        })
    }
}

/// The stored units in a second of a date (0) or timestamp type.
fn units(ty: &DataType) -> Result<i64> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match ty {
        DataType::Date32 => Ok(0),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(1_000_000),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(1_000_000_000),
        _ => unsupported("the column is no date or timestamp"),
    }
}

/// The Iceberg time bucket of the stored value `v`, counted from 1970.
fn bucket(v: i64, per: i64, granularity: Granularity) -> Result<i32> {
    let secs = match per {
        0 => v * 86_400,
        per => v.div_euclid(per),
    };
    let bucket = bucket_of(secs, granularity);
    let since = match granularity {
        Granularity::Hour | Granularity::Day => bucket,
        Granularity::Month => bucket - 1970 * 12,
        Granularity::Year => bucket - 1970,
    };
    i32::try_from(since).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)
}

/// An integer, date or timestamp column as 64-bit integers.
pub fn whole(column: &ArrayRef) -> Result<Int64Array> {
    let days = if *column.data_type() == DataType::Date32 {
        cast(column, &DataType::Int32)
    } else {
        Ok(Arc::clone(column))
    };
    let same = days
        .and_then(|c| cast(&c, &DataType::Int64))
        .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
    Ok(same.as_primitive::<Int64Type>().clone())
}

/// A text column.
fn text(column: &ArrayRef) -> Result<StringArray> {
    let same = cast(column, &DataType::Utf8).or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
    Ok(same.as_string::<i32>().clone())
}

/// The 32-bit Murmur3 hash of `bytes` with seed 0, as the specification's bucket transform takes it.
fn murmur3(bytes: &[u8]) -> i32 {
    let mix = |k: u32| {
        k.wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    };
    let mut h: u32 = 0;
    let (words, tail) = bytes.as_chunks::<4>();
    for word in words {
        h = (h ^ mix(u32::from_le_bytes(*word)))
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    if !tail.is_empty() {
        let last = tail
            .iter()
            .rev()
            .fold(0_u32, |k, b| (k << 8) | u32::from(*b));
        h ^= mix(last);
    }
    h ^= u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    h = (h ^ (h >> 16)).wrapping_mul(0x85eb_ca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2_ae35);
    (h ^ (h >> 16)).cast_signed()
}

/// `bytes` as a text with a character for each of them.
fn characters(bytes: &[u8]) -> Value {
    Value::String(bytes.iter().map(|b| char::from(*b)).collect())
}

/// The fewest of the big-endian `bytes` that hold the same signed number.
fn shortest(bytes: &[u8]) -> &[u8] {
    let mut held = bytes;
    while let Some((first, rest)) = held.split_first() {
        let sign = match rest.first() {
            Some(next) if next & 0x80 == 0 => 0,
            Some(_) => 0xff,
            None => break,
        };
        if *first != sign {
            break;
        }
        held = rest;
    }
    held
}

/// The value of `column` in row `i` as the partition record holds it.
fn cell(column: &ArrayRef, i: usize) -> Value {
    if column.is_null(i) {
        return Value::Null;
    }
    #[expect(clippy::wildcard_enum_match_arm)]
    match column.data_type() {
        DataType::Int32 => json!(column.as_primitive::<Int32Type>().value(i)),
        DataType::Int64 => json!(column.as_primitive::<Int64Type>().value(i)),
        DataType::Boolean => json!(column.as_boolean().value(i)),
        DataType::Utf8 => json!(column.as_string::<i32>().value(i)),
        DataType::Binary => characters(column.as_binary::<i32>().value(i)),
        DataType::FixedSizeBinary(_) => characters(column.as_fixed_size_binary().value(i)),
        DataType::Decimal128(..) => characters(shortest(
            &column
                .as_primitive::<Decimal128Type>()
                .value(i)
                .to_be_bytes(),
        )),
        _ => Value::Null,
    }
}

impl PartitionLayout {
    /// The layout of `text`: fields such as `country`, `day(at)`, `bucket(16, id)`, `truncate(4, zip)`, a column alone taking `granularity` when there is one.
    pub fn parse(text: &str, granularity: Option<Granularity>) -> Result<Self> {
        let (text, later) = match text.trim().strip_suffix(" later") {
            Some(rest) => (rest, true),
            None => (text.trim(), false),
        };
        let mut fields = Vec::new();
        let mut rest = text;
        while !rest.trim().is_empty() {
            let end = match (rest.find('('), rest.find(',')) {
                (Some(open), Some(comma)) if open < comma => rest.find(')').map(|at| at + 1),
                (_, comma) => comma,
            };
            let (one, left) = rest
                .split_at_checked(end.unwrap_or(rest.len()))
                .unwrap_or((rest, ""));
            rest = left.trim_start().trim_start_matches(',');
            fields.push(field_of(one.trim(), granularity)?);
        }
        if fields.is_empty() {
            return unsupported("it names no column");
        }
        Ok(Self { fields, later })
    }

    /// The columns the layout reads.
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|f| f.column.as_str())
    }

    /// The layout as one text that is equal only for an equal partitioning.
    pub fn signature(&self) -> String {
        let fields = self
            .fields
            .iter()
            .map(|f| format!("{}({})", f.transform.name(), f.column));
        fields.collect::<Vec<_>>().join(",")
    }

    /// The footer note of a part whose rows are all in the partition `record`.
    pub fn note(&self, record: &Map<String, Value>) -> String {
        json!({"by": self.signature(), "in": record}).to_string()
    }

    /// The partition the footer note `note` names, `None` for one of another partitioning.
    pub fn noted(&self, note: &str) -> Option<Map<String, Value>> {
        let note: Value = serde_json::from_str(note).ok()?;
        let same = note.get("by").and_then(Value::as_str) == Some(self.signature().as_str());
        note.get("in")
            .and_then(Value::as_object)
            .filter(|_| same)
            .cloned()
    }

    /// The rows of `batch` by partition.
    pub fn groups(&self, batch: &RecordBatch) -> Result<Vec<Group>> {
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }
        let mut columns = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let Some(c) = batch.column_by_name(&field.column) else {
                return unsupported(&format!("the files have no column `{}`", field.column));
            };
            columns.push(field.apply(c)?);
        }
        let sorts = columns
            .iter()
            .map(|c| SortField::new(c.data_type().clone()));
        let rows = RowConverter::new(sorts.collect())
            .and_then(|c| c.convert_columns(&columns))
            .or_code(&codes::LOAD_COLUMN_TYPE_UNSUPPORTED)?;
        let mut found: HashMap<&[u8], usize> = HashMap::new();
        let mut members: Vec<(usize, Vec<u64>)> = Vec::new();
        let keys: Vec<_> = rows.iter().collect();
        let mut last: Option<(&[u8], usize)> = None;
        for (i, (key, at)) in keys.iter().zip(0_u64..).enumerate() {
            let key = key_bytes(key);
            let group = match last {
                Some((was, group)) if was == key => group,
                _ => *found.entry(key).or_insert_with(|| {
                    members.push((i, Vec::new()));
                    members.len() - 1
                }),
            };
            last = Some((key, group));
            if let Some((_, rows)) = members.get_mut(group) {
                rows.push(at);
            }
        }
        let record = |i: usize| {
            let named = self.fields.iter().map(PartitionField::name);
            named
                .zip(columns.iter().map(|c| cell(c, i)))
                .collect::<Map<_, _>>()
        };
        let key = |i: usize| keys.get(i).map(|k| key_bytes(k).into()).unwrap_or_default();
        if let [(first, _)] = members.as_slice() {
            return Ok(vec![Group {
                key: key(*first),
                record: record(*first),
                rows: batch.clone(),
            }]);
        }
        let order = UInt64Array::from_iter_values(members.iter().flat_map(|(_, r)| r).copied());
        let sorted = take_record_batch(batch, &order).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        let mut from = 0;
        let groups = members.iter().map(|(first, rows)| {
            let part = sorted.slice(from, rows.len());
            from += rows.len();
            Group {
                key: key(*first),
                record: record(*first),
                rows: part,
            }
        });
        Ok(groups.collect())
    }
}

/// The bytes of the key `row`.
fn key_bytes<'a>(row: &'a arrow::row::Row<'_>) -> &'a [u8] {
    row.as_ref()
}

/// The field the text `one` names.
fn field_of(one: &str, granularity: Option<Granularity>) -> Result<PartitionField> {
    let Some((kind, inner)) = one.strip_suffix(')').and_then(|s| s.split_once('(')) else {
        let transform = granularity.map_or(Transform::Identity, Transform::Time);
        return Ok(PartitionField {
            column: one.to_string(),
            transform,
        });
    };
    let (spelled, column) = match inner.split_once(',') {
        Some((n, column)) => (format!("{}[{}]", kind.trim(), n.trim()), column),
        None => (kind.trim().to_string(), inner),
    };
    match Transform::named(&spelled) {
        Some(transform) => Ok(PartitionField {
            column: column.trim().to_string(),
            transform,
        }),
        None => unsupported(&format!("there is no transform `{one}`")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BooleanArray, Date32Array, Int64Array, RecordBatch, StringArray,
        TimestampMicrosecondArray,
    };

    use crate::partition_layout::{PartitionLayout, murmur3, shortest};

    /// The hashes are those of the specification's appendix B.
    #[test]
    fn the_hash_is_the_specifications() {
        assert_eq!(murmur3(&34_i64.to_le_bytes()), 2_017_239_379);
        assert_eq!(murmur3(b"iceberg"), 1_210_000_089);
        assert_eq!(murmur3(&17_486_i64.to_le_bytes()), -653_330_422);
        assert_eq!(
            murmur3(&1_510_871_468_000_000_i64.to_le_bytes()),
            -2_047_944_441
        );
        assert_eq!(murmur3(&[0, 1, 2, 3]), -188_683_207);
        assert_eq!(murmur3(shortest(&1420_i128.to_be_bytes())), -500_754_589);
        assert_eq!(murmur3(&81_068_000_000_i64.to_le_bytes()), -662_762_989);
        assert_eq!(
            murmur3(&1_510_871_468_000_001_i64.to_le_bytes()),
            -1_207_196_810
        );
        let uuid = 0xf79c_3e09_677c_4bbd_a479_3f34_9cb7_85e7_u128;
        assert_eq!(murmur3(&uuid.to_be_bytes()), 1_488_055_340);
    }

    /// Every transform gives each row its partition, NULL one of its own, and no row is lost.
    #[test]
    fn rows_are_grouped_by_every_transform() {
        let at =
            TimestampMicrosecondArray::from(vec![Some(-1), Some(0), None, Some(86_400_000_000)]);
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(vec![-1, 1, 11, 12]))),
            ("at", Arc::new(at)),
            ("d", Arc::new(Date32Array::from(vec![-1, 0, 31, 366]))),
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some("añb"),
                    Some("añc"),
                    None,
                    Some("b"),
                ])),
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(true),
                    Some(false),
                ])),
            ),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(n, c)| (n, c, true)),
        )
        .unwrap();
        for (text, want) in [
            (
                "day(at)",
                r#"{"at_day":-1}x1 {"at_day":0}x1 {"at_day":null}x1 {"at_day":1}x1"#,
            ),
            (
                "month(d)",
                r#"{"d_month":-1}x1 {"d_month":0}x1 {"d_month":1}x1 {"d_month":12}x1"#,
            ),
            (
                "year(d)",
                r#"{"d_year":-1}x1 {"d_year":0}x2 {"d_year":1}x1"#,
            ),
            (
                "truncate(10, id)",
                r#"{"id_trunc":-10}x1 {"id_trunc":0}x1 {"id_trunc":10}x2"#,
            ),
            (
                "truncate(2, s)",
                r#"{"s_trunc":"añ"}x2 {"s_trunc":null}x1 {"s_trunc":"b"}x1"#,
            ),
            ("b", r#"{"b":true}x2 {"b":null}x1 {"b":false}x1"#),
            (
                "b, year(d)",
                r#"{"b":true,"d_year":-1}x1 {"b":null,"d_year":0}x1 {"b":true,"d_year":0}x1 {"b":false,"d_year":1}x1"#,
            ),
        ] {
            let layout = PartitionLayout::parse(text, None).unwrap();
            let groups = layout.groups(&batch).unwrap();
            let got = groups.iter().map(|g| {
                assert_eq!(
                    layout.noted(&layout.note(&g.record)).as_ref(),
                    Some(&g.record)
                );
                format!(
                    "{}x{}",
                    serde_json::Value::Object(g.record.clone()),
                    g.rows.num_rows()
                )
            });
            assert_eq!(got.collect::<Vec<_>>().join(" "), want, "{text}");
        }
    }
}
