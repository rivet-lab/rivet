//! Cursor value extraction from Arrow batches.

use arrow::array::Array;
use arrow::array::{
    Date32Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, StringArray, TimestampMicrosecondArray, TimestampNanosecondArray, UInt64Array,
};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use chrono::Datelike;

use crate::config::SourceType;

/// Return the last row's value of `cursor_column` as a normalized string.
pub(crate) fn extract_last_cursor_value(
    batch: &RecordBatch,
    cursor_column: &str,
    schema: &SchemaRef,
    source: SourceType,
) -> Option<String> {
    extract_cursor_value_at(batch, cursor_column, schema, true, source)
}

/// First NON-NULL cursor value of the batch.
pub(crate) fn extract_first_cursor_value(
    batch: &RecordBatch,
    cursor_column: &str,
    schema: &SchemaRef,
    source: SourceType,
) -> Option<String> {
    seeded!(
        "first-cursor-value-is-a-constant",
        {
            let _ = extract_cursor_value_at(batch, cursor_column, schema, false, source);
            Some("xyzzy".into())
        },
        extract_cursor_value_at(batch, cursor_column, schema, false, source)
    )
}

fn extract_cursor_value_at(
    batch: &RecordBatch,
    cursor_column: &str,
    schema: &SchemaRef,
    from_end: bool,
    source: SourceType,
) -> Option<String> {
    let col_idx = schema.index_of(cursor_column).ok()?;
    let array = batch.column(col_idx);

    let last_row = if from_end {
        (0..batch.num_rows()).rev().find(|&i| !array.is_null(i))?
    } else {
        (0..batch.num_rows()).find(|&i| !array.is_null(i))?
    };
    render_cursor_value(array, last_row, source)
}

/// The last (or first) row's composite key as a JSON array of its column values; `None` when any is unreadable.
pub(crate) fn extract_key_tuple(
    batch: &RecordBatch,
    columns: &[&str],
    schema: &SchemaRef,
    from_end: bool,
    source: SourceType,
) -> Option<String> {
    let row = if from_end {
        batch.num_rows().checked_sub(1)?
    } else {
        (batch.num_rows() > 0).then_some(0)?
    };
    let values = columns
        .iter()
        .map(|c| {
            let array = batch.column(schema.index_of(c).ok()?);
            (!array.is_null(row)).then(|| render_cursor_value(array, row, source))?
        })
        .collect::<Option<Vec<String>>>()?;
    serde_json::to_string(&values).ok()
}

/// A PostgreSQL date or timestamp before year 1 in the `BC` text the server reads back; `None` for a year from 1 or any other engine.
fn bc_year_text(
    source: SourceType,
    date: chrono::NaiveDate,
    clock: Option<&str>,
) -> Option<String> {
    if date.year() > 0 {
        return None;
    }
    let (y, m, d) = (1 - date.year(), date.month(), date.day());
    match (source, clock) {
        (SourceType::Postgres, None) => Some(format!("{y:04}-{m:02}-{d:02} BC")),
        (SourceType::Postgres, Some(c)) => Some(format!("{y:04}-{m:02}-{d:02} {c} BC")),
        _ => None,
    }
}

/// A date or timestamp of `dt` as text: the engine's own BC form before year 1, chrono's ISO text otherwise.
fn instant_text(source: SourceType, dt: chrono::NaiveDateTime, fraction_digits: u8) -> String {
    let clock = match fraction_digits {
        9 => dt.format("%H:%M:%S%.9f"),
        _ => dt.format("%H:%M:%S%.6f"),
    }
    .to_string();
    seeded!(
        "keyset-far-year-seek-literal",
        None,
        bc_year_text(source, dt.date(), Some(&clock))
    )
    .unwrap_or_else(|| format!("{}T{clock}", dt.date()))
}

/// The value at `last_row` of a cursor-typed array as a normalized string in the form `source` reads back; `None` for an unsupported type.
fn render_cursor_value(
    array: &arrow::array::ArrayRef,
    last_row: usize,
    source: SourceType,
) -> Option<String> {
    match array.data_type() {
        DataType::Int16 => Some(
            array
                .as_any()
                .downcast_ref::<Int16Array>()?
                .value(last_row)
                .to_string(),
        ),
        DataType::Int32 => Some(
            array
                .as_any()
                .downcast_ref::<Int32Array>()?
                .value(last_row)
                .to_string(),
        ),
        DataType::Int64 => Some(
            array
                .as_any()
                .downcast_ref::<Int64Array>()?
                .value(last_row)
                .to_string(),
        ),
        DataType::UInt64 => Some(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()?
                .value(last_row)
                .to_string(),
        ),
        DataType::Float32 => Some(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .map(|a| f64::from(a.value(last_row)))?
                .to_string(),
        ),
        DataType::Float64 => Some(
            array
                .as_any()
                .downcast_ref::<Float64Array>()?
                .value(last_row)
                .to_string(),
        ),
        DataType::Decimal128(_, _) => Some(
            array
                .as_any()
                .downcast_ref::<arrow::array::Decimal128Array>()?
                .value_as_string(last_row),
        ),
        DataType::Utf8 => {
            let text = array
                .as_any()
                .downcast_ref::<StringArray>()?
                .value(last_row);
            Some(seeded!(
                "keyset-text-key-read-as-date",
                chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                    .map(|dt| (dt.date(), Some(dt.format("%H:%M:%S%.6f").to_string())))
                    .or_else(|_| {
                        chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").map(|date| (date, None))
                    })
                    .ok()
                    .and_then(|(date, clock)| bc_year_text(source, date, clock.as_deref()))
                    .unwrap_or_else(|| text.to_string()),
                text.to_string()
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()?
                .value(last_row);
            let secs = micros.div_euclid(1_000_000);
            let nsecs = u32::try_from(micros.rem_euclid(1_000_000) * 1_000).ok()?;
            let dt = chrono::DateTime::from_timestamp(secs, nsecs)?;
            Some(instant_text(source, dt.naive_utc(), 6))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let nanos = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()?
                .value(last_row);
            let secs = nanos.div_euclid(1_000_000_000);
            let nsecs = u32::try_from(nanos.rem_euclid(1_000_000_000)).ok()?;
            let dt = chrono::DateTime::from_timestamp(secs, nsecs)?;
            Some(instant_text(source, dt.naive_utc(), 9))
        }
        DataType::Date32 => {
            let days = array
                .as_any()
                .downcast_ref::<Date32Array>()?
                .value(last_row);
            let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?
                + chrono::Duration::days(i64::from(days));
            Some(
                seeded!(
                    "keyset-far-year-seek-literal",
                    None,
                    bc_year_text(source, date, None)
                )
                .unwrap_or_else(|| date.to_string()),
            )
        }
        DataType::FixedSizeBinary(16) => {
            let bytes = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()?
                .value(last_row);
            if bytes.len() != 16 {
                log::warn!(
                    "cursor extract: FixedSizeBinary slice was {} bytes, expected 16",
                    bytes.len()
                );
                return None;
            }
            Some(format!(
                "{:02x}{:02x}{:02x}{:02x}-\
                 {:02x}{:02x}-\
                 {:02x}{:02x}-\
                 {:02x}{:02x}-\
                 {:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                bytes[0],
                bytes[1],
                bytes[2],
                bytes[3],
                bytes[4],
                bytes[5],
                bytes[6],
                bytes[7],
                bytes[8],
                bytes[9],
                bytes[10],
                bytes[11],
                bytes[12],
                bytes[13],
                bytes[14],
                bytes[15],
            ))
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::Float16
        | DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Map(_, _)
        | DataType::RunEndEncoded(_, _) => {
            log::warn!(
                "incremental cursor: column type {:?} cannot be rendered as a cursor value, so the cursor was not advanced",
                array.data_type()
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    use crate::plan::cursor_admission::cursor_renders;
    use crate::source::keyset_key::samples;

    /// `cursor_renders` holds for a delivered type exactly when the renderer reads a value of it.
    #[test]
    fn cursor_renders_is_the_set_the_renderer_reads() {
        for rivet_type in samples::rivet_type_samples() {
            let Some(data_type) = samples::mapping_of(rivet_type.clone()).arrow_type else {
                continue;
            };
            let array = new_null_array(&data_type, 1);
            assert_eq!(
                cursor_renders(&data_type),
                render_cursor_value(&array, 0, SourceType::Mysql).is_some(),
                "{rivet_type:?} lands as {data_type:?}"
            );
        }
    }

    /// The first cursor value is the first non-null row's value, byte for byte for a text key, and absent when there is none or no such column.
    #[test]
    fn the_first_cursor_value_is_the_first_non_null_value_of_the_column() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("k", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![None, Some(7), Some(9)])),
                Arc::new(StringArray::from(vec![
                    Some("-0001-04-26"),
                    Some("2024-01-02"),
                    Some("z"),
                ])),
                Arc::new(Int64Array::from(vec![None::<i64>, None, None])),
            ],
        )
        .unwrap();
        let first = |column: &str| {
            extract_first_cursor_value(&batch, column, &schema, SourceType::Postgres)
        };
        assert_eq!(first("id"), Some("7".to_string()));
        assert_eq!(first("k"), Some("-0001-04-26".to_string()));
        assert_eq!(first("n"), None);
        assert_eq!(first("missing"), None);
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Postgres),
            Some("9".to_string())
        );
    }

    /// A composite key cursor is the JSON tuple of the last (or first) row, and absent on a null.
    #[test]
    fn key_tuple_is_the_json_tuple_of_one_row() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("kind", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a\"b"), Some("z")])),
            ],
        )
        .unwrap();
        assert_eq!(
            extract_key_tuple(&batch, &["id", "kind"], &schema, true, SourceType::Mysql),
            Some(r#"["2","z"]"#.into())
        );
        assert_eq!(
            extract_key_tuple(&batch, &["id", "kind"], &schema, false, SourceType::Mysql),
            Some(r#"["1","a\"b"]"#.into())
        );
        let nulls = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        assert_eq!(
            extract_key_tuple(&nulls, &["id", "kind"], &schema, true, SourceType::Mysql),
            None
        );
        assert_eq!(
            extract_key_tuple(
                &batch.slice(0, 0),
                &["id", "kind"],
                &schema,
                true,
                SourceType::Mysql
            ),
            None
        );
        assert_eq!(
            extract_key_tuple(
                &batch.slice(0, 0),
                &["id", "kind"],
                &schema,
                false,
                SourceType::Mysql
            ),
            None
        );
    }

    #[test]
    fn cursor_int64() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![10, 20, 30]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("30".into())
        );
    }

    #[test]
    fn cursor_decimal_past_i64_is_exact_text() {
        let dt = DataType::Decimal128(38, 0);
        let schema = Arc::new(Schema::new(vec![Field::new("id", dt.clone(), false)]));
        let big: i128 = 12_345_678_901_234_567_890_123;
        let arr = Decimal128Array::from(vec![1, big]).with_data_type(dt);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)]).unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("12345678901234567890123".into())
        );
    }

    #[test]
    fn cursor_float32_renders_the_exact_widened_value() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Float32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float32Array::from(vec![0.05f32, 0.1f32]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "k", &schema, SourceType::Mysql),
            Some("0.10000000149011612".into()),
            "MySQL compares FLOAT with a string as DOUBLE; the bound must equal the widened row"
        );
    }

    #[test]
    fn cursor_int32() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![100, 200]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("200".into())
        );
    }

    #[test]
    fn cursor_int16() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int16, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int16Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("3".into())
        );
    }

    #[test]
    fn cursor_unsigned_integers_field_bug() {
        let big = u64::MAX - 5;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1, big]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some(big.to_string())
        );
    }

    #[test]
    fn cursor_float64() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "score",
            DataType::Float64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![1.5, 2.7]))],
        )
        .unwrap();
        let val = extract_last_cursor_value(&batch, "score", &schema, SourceType::Mysql).unwrap();
        assert!(val.starts_with("2.7"), "got: {val}");
    }

    #[test]
    fn cursor_utf8() {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["aaa", "zzz"]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "key", &schema, SourceType::Mysql),
            Some("zzz".into())
        );
    }

    #[test]
    fn cursor_timestamp_microsecond() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        let micros = 1_700_000_000_000_000i64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampMicrosecondArray::from(vec![micros]))],
        )
        .unwrap();
        let val = extract_last_cursor_value(&batch, "ts", &schema, SourceType::Mysql).unwrap();
        assert!(
            val.starts_with("2023-11-14T22:13:20"),
            "unexpected ts: {val}"
        );
    }

    #[test]
    fn cursor_timestamp_nanosecond_keeps_full_precision() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let nanos = 1_700_000_000_123_456_700i64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampNanosecondArray::from(vec![nanos]))],
        )
        .unwrap();
        let val = extract_last_cursor_value(&batch, "ts", &schema, SourceType::Mysql).unwrap();
        assert_eq!(
            val, "2023-11-14T22:13:20.123456700",
            "ns precision lost: {val}"
        );
    }

    #[test]
    fn cursor_date32() {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, false)]));
        let days = 19723i32;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Date32Array::from(vec![days]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "d", &schema, SourceType::Mysql),
            Some("2024-01-01".into())
        );
    }

    /// Days since 1970-01-01 of the proleptic Gregorian date `y-m-d`.
    fn days_of(y: i32, m: u32, d: u32) -> i32 {
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        (chrono::NaiveDate::from_ymd_opt(y, m, d).unwrap() - epoch).num_days() as i32
    }

    fn render_date(source: SourceType, days: i32) -> Option<String> {
        render_cursor_value(&(Arc::new(Date32Array::from(vec![days])) as _), 0, source)
    }

    fn render_micros(source: SourceType, y: i32, m: u32, d: u32, us: u32) -> Option<String> {
        let dt = chrono::NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_micro_opt(1, 2, 3, us)
            .unwrap();
        let micros = dt.and_utc().timestamp_micros();
        render_cursor_value(
            &(Arc::new(TimestampMicrosecondArray::from(vec![micros])) as _),
            0,
            source,
        )
    }

    fn render_nanos(source: SourceType, y: i32, m: u32, d: u32) -> Option<String> {
        let dt = chrono::NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_nano_opt(1, 2, 3, 123_456_789)
            .unwrap();
        let nanos = dt.and_utc().timestamp_nanos_opt().unwrap();
        render_cursor_value(
            &(Arc::new(TimestampNanosecondArray::from(vec![nanos])) as _),
            0,
            source,
        )
    }

    /// A PostgreSQL date or timestamp before year 1 is spelled the way the server reads it back.
    #[test]
    fn a_bc_date_key_renders_in_the_form_its_engine_parses() {
        let bc = days_of(-1, 4, 26);
        let year_zero = days_of(0, 1, 1);
        assert_eq!(
            render_date(SourceType::Postgres, bc).unwrap(),
            "0002-04-26 BC"
        );
        assert_eq!(
            render_date(SourceType::Postgres, year_zero).unwrap(),
            "0001-01-01 BC"
        );
        assert_eq!(
            render_micros(SourceType::Postgres, -1, 4, 26, 456).unwrap(),
            "0002-04-26 01:02:03.000456 BC"
        );
    }

    /// Every other date and timestamp, and a BC one on any engine but PostgreSQL, renders exactly as it did before the dialect was a parameter.
    #[test]
    fn dates_next_to_year_one_render_as_they_did() {
        let every = [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ];
        for source in every {
            for (y, m, d) in [(1, 1, 1), (1970, 1, 1), (2024, 2, 29), (9999, 12, 31)] {
                assert_eq!(
                    render_date(source, days_of(y, m, d)).unwrap(),
                    chrono::NaiveDate::from_ymd_opt(y, m, d)
                        .unwrap()
                        .to_string(),
                    "{source:?} {y}-{m}-{d}"
                );
                assert_eq!(
                    render_micros(source, y, m, d, 456).unwrap(),
                    format!("{y:04}-{m:02}-{d:02}T01:02:03.000456"),
                    "{source:?} {y}-{m}-{d}"
                );
            }
        }
        for source in every {
            for (y, m, d) in [(1970, 1, 1), (2024, 2, 29)] {
                assert_eq!(
                    render_nanos(source, y, m, d).unwrap(),
                    format!("{y:04}-{m:02}-{d:02}T01:02:03.123456789"),
                    "{source:?} {y}-{m}-{d}"
                );
            }
        }
        for source in [SourceType::Mysql, SourceType::Mssql, SourceType::Oracle] {
            assert_eq!(
                render_date(source, days_of(-1, 4, 26)).unwrap(),
                "-0001-04-26"
            );
            assert_eq!(render_date(source, days_of(0, 1, 1)).unwrap(), "0000-01-01");
            assert_eq!(
                render_micros(source, -1, 4, 26, 456).unwrap(),
                "-0001-04-26T01:02:03.000456"
            );
        }
    }

    /// A text key is delivered byte for byte on every engine, whatever it looks like.
    #[test]
    fn a_text_key_that_reads_as_a_date_renders_verbatim() {
        let texts = [
            "-0001-04-26",
            "0000-01-01",
            "-0001-04-26T00:00:00.000000",
            "0000-01-01T00:00:00.000000",
            "0002-04-26 BC",
            "2024-01-01",
            "abc",
            "O'Brien",
            "",
        ];
        for source in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ] {
            for text in texts {
                let array: arrow::array::ArrayRef = Arc::new(StringArray::from(vec![text]));
                assert_eq!(
                    render_cursor_value(&array, 0, source).as_deref(),
                    Some(text),
                    "{source:?} {text:?}"
                );
            }
        }
    }

    #[test]
    fn cursor_fixed_size_binary_16_decodes_to_canonical_uuid_string() {
        use arrow::array::FixedSizeBinaryArray;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::FixedSizeBinary(16),
            false,
        )]));
        let bytes: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x0a];
        let arr = FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes.to_vec())).unwrap();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)]).unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("00000000-0000-0000-0000-00000000000a".into())
        );
    }

    #[test]
    fn cursor_fixed_size_binary_wrong_length_returns_none() {
        use arrow::array::FixedSizeBinaryArray;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::FixedSizeBinary(8),
            false,
        )]));
        let arr =
            FixedSizeBinaryArray::try_from_iter(std::iter::once(vec![1u8, 2, 3, 4, 5, 6, 7, 8]))
                .unwrap();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)]).unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            None
        );
    }

    /// A NULL in the last row must not hide the value above it.
    #[test]
    fn cursor_null_last_row_uses_the_last_non_null() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("1".to_string())
        );
    }

    /// Several trailing NULLs are the realistic shape.
    #[test]
    fn cursor_many_trailing_nulls_still_find_the_maximum() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(7),
                None,
                None,
                None,
            ]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            Some("7".to_string())
        );
    }

    /// The control: a batch with NOTHING readable genuinely says nothing, and must still report None so the caller keeps the mark it already has rather than inventing one.
    #[test]
    fn cursor_all_null_batch_reports_nothing() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![None, None]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            None
        );
    }

    #[test]
    fn cursor_missing_column_returns_none() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "nonexistent", &schema, SourceType::Mysql),
            None
        );
    }

    #[test]
    fn cursor_empty_batch_returns_none() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(Vec::<i64>::new()))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "id", &schema, SourceType::Mysql),
            None
        );
    }

    #[test]
    fn cursor_unsupported_type_returns_none() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "bin",
            DataType::Binary,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(BinaryArray::from(vec![b"hello".as_slice()]))],
        )
        .unwrap();
        assert_eq!(
            extract_last_cursor_value(&batch, "bin", &schema, SourceType::Mysql),
            None
        );
    }

    use crate::source::keyset_key::samples::{mapping_of, rivet_type_samples};

    /// Every type the keyset seam admits has a cursor arm; the renderable types it still refuses are named.
    #[test]
    fn a_key_the_seam_admits_is_a_key_the_cursor_renders() {
        use crate::source::keyset_key::{KeyShape, keyset_key_refusal};
        use crate::types::RivetType;
        let renderable_but_refused = |source: SourceType, t: &RivetType| match t {
            RivetType::Json => source != SourceType::Postgres,
            RivetType::Interval => true,
            RivetType::Decimal { scale, .. } => source != SourceType::Oracle || *scale != 0,
            RivetType::Float32 | RivetType::Float64 => source == SourceType::Oracle,
            RivetType::Timestamp {
                timezone: Some(_), ..
            } => source == SourceType::Oracle,
            RivetType::Enum => source == SourceType::Mysql,
            _ => false,
        };
        for source in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ] {
            for t in rivet_type_samples() {
                let m = mapping_of(t.clone());
                let rendered = m.arrow_type.as_ref().and_then(|dt| {
                    let array = arrow::array::new_null_array(dt, 1);
                    render_cursor_value(&array, 0, source)
                });
                match keyset_key_refusal(source, &m, None, KeyShape::Single) {
                    None => assert!(
                        rendered.is_some(),
                        "{source:?} admits {t:?} as a keyset key but the cursor cannot render it"
                    ),
                    Some(cause) => assert!(
                        rendered.is_none() || renderable_but_refused(source, &t),
                        "{source:?} refuses {t:?} ({cause}) though the cursor renders it and no reason is recorded"
                    ),
                }
            }
        }
    }
}
