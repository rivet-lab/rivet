//! What a CSV file holds for a column of every `CommonKind`: its exact text, and its neighbours in place.

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};

use crate::format::Format as _;
use crate::types::kind::CommonKind;
use crate::types::rivet_type_to_arrow;

/// A field as the file spells it and as a CSV reader hands it back.
type Written = (&'static str, &'static str);

/// A field whose text needs no quotes.
const fn bare(text: &'static str) -> Written {
    (text, text)
}

/// A column of `kind` that ends in a NULL, and the fields the file must hold for the values before it.
fn column_of(kind: CommonKind) -> (ArrayRef, Vec<Written>) {
    let stamps =
        || TimestampMicrosecondArray::from(vec![Some(-1), Some(1_700_000_000_123_456), None]);
    match kind {
        CommonKind::Bool => (
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            vec![bare("true"), bare("false")],
        ),
        CommonKind::I16 => (
            Arc::new(Int16Array::from(vec![Some(i16::MIN), Some(i16::MAX), None])),
            vec![bare("-32768"), bare("32767")],
        ),
        CommonKind::I32 => (
            Arc::new(Int32Array::from(vec![Some(i32::MIN), Some(i32::MAX), None])),
            vec![bare("-2147483648"), bare("2147483647")],
        ),
        CommonKind::I64 => (
            Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX), None])),
            vec![bare("-9223372036854775808"), bare("9223372036854775807")],
        ),
        CommonKind::F32 => (
            Arc::new(Float32Array::from(vec![Some(-1.5), Some(0.1), None])),
            vec![bare("-1.5"), bare("0.1")],
        ),
        CommonKind::F64 => (
            Arc::new(Float64Array::from(vec![Some(-0.25), Some(0.1), None])),
            vec![bare("-0.25"), bare("0.1")],
        ),
        CommonKind::Dec => (
            Arc::new(
                Decimal128Array::from(vec![Some(-5), Some(99_999_999_999_999_999_999), None])
                    .with_precision_and_scale(20, 2)
                    .unwrap(),
            ),
            vec![bare("-0.05"), bare("999999999999999999.99")],
        ),
        CommonKind::Date => (
            Arc::new(Date32Array::from(vec![Some(-1), Some(19_675), None])),
            vec![bare("1969-12-31"), bare("2023-11-14")],
        ),
        CommonKind::Naive => (
            Arc::new(stamps()),
            vec![
                bare("1969-12-31T23:59:59.999999"),
                bare("2023-11-14T22:13:20.123456"),
            ],
        ),
        CommonKind::Utc => (
            Arc::new(stamps().with_timezone("UTC")),
            vec![
                bare("1969-12-31T23:59:59.999999Z"),
                bare("2023-11-14T22:13:20.123456Z"),
            ],
        ),
        CommonKind::Text => (
            Arc::new(StringArray::from(vec![
                Some("a,b"),
                Some("say \"hi\""),
                Some("two\nlines\r"),
                Some(""),
                Some("=1+1"),
                None,
            ])),
            vec![
                ("\"a,b\"", "a,b"),
                ("\"say \"\"hi\"\"\"", "say \"hi\""),
                ("\"two\nlines\r\"", "two\nlines\r"),
                ("\"\"", ""),
                bare("=1+1"),
            ],
        ),
        CommonKind::Binary => (
            Arc::new(BinaryArray::from_opt_vec(vec![
                Some(b",\"\n\xff"),
                Some(b""),
                None,
            ])),
            vec![bare("2c220aff"), ("\"\"", "")],
        ),
        CommonKind::Json => (
            Arc::new(StringArray::from(vec![
                Some("{\"k\": [1, null]}"),
                Some("null"),
                None,
            ])),
            vec![
                ("\"{\"\"k\"\": [1, null]}\"", "{\"k\": [1, null]}"),
                bare("null"),
            ],
        ),
        CommonKind::Time => (
            Arc::new(Time64MicrosecondArray::from(vec![
                Some(0),
                Some(86_399_999_999),
                None,
            ])),
            vec![bare("00:00:00.000000"), bare("23:59:59.999999")],
        ),
        CommonKind::Uuid => (
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    [
                        Some(*b"U\x0e\x84\0\xe2\x9b\x41\xd4\xa7\x16\x44fUD\0\0"),
                        None,
                    ]
                    .into_iter(),
                    16,
                )
                .unwrap(),
            ),
            vec![bare("550e8400-e29b-41d4-a716-446655440000")],
        ),
        CommonKind::Interval => (
            Arc::new(StringArray::from(vec![Some("P1Y2M3DT4H5M6.5S"), None])),
            vec![bare("P1Y2M3DT4H5M6.5S")],
        ),
    }
}

/// A writer into a buffer the test still holds after the format writer took it.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Write for Shared {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The file rivet writes for `column` between the row number and a constant.
fn file_of(column: ArrayRef) -> String {
    let rows = i32::try_from(column.len()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int32, false),
        Field::new("v", column.data_type().clone(), true),
        Field::new("after", DataType::Int32, false),
    ]));
    let around: [ArrayRef; 2] = [
        Arc::new(Int32Array::from_iter_values(0..rows)),
        Arc::new(Int32Array::from_iter_values((0..rows).map(|_| 7))),
    ];
    let [n, after] = around;
    let batch = RecordBatch::try_new(schema.clone(), vec![n, column, after]).unwrap();
    let out = Shared::default();
    let mut writer = crate::format::csv::CsvFormat
        .create_writer(&schema, Box::new(out.clone()))
        .unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
    let bytes = out.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

/// The column of every kind has the arrow type rivet delivers the kind as.
#[test]
fn the_column_of_every_kind_has_the_type_it_is_delivered_as() {
    for kind in CommonKind::ALL {
        let (column, fields) = column_of(kind);
        assert_eq!(column.len(), fields.len() + 1, "{kind:?}");
        assert_eq!(column.null_count(), 1, "{kind:?}");
        if let Some(t) = kind.rivet_type() {
            let delivered = rivet_type_to_arrow(&t);
            assert_eq!(Some(column.data_type()), delivered.as_ref(), "{kind:?}");
        }
    }
}

/// Every kind is written as its exact text, and its NULL as the bare empty field.
#[test]
fn a_value_of_every_common_kind_is_its_exact_text_and_a_null_the_bare_empty_field() {
    for kind in CommonKind::ALL {
        let (column, fields) = column_of(kind);
        let mut want = String::from("n,v,after\n");
        for (n, spelled) in fields.iter().map(|f| f.0).chain([""]).enumerate() {
            want += &format!("{n},{spelled},7\n");
        }
        assert_eq!(file_of(column), want, "{kind:?}");
    }
}

/// A CSV reader that is not rivet's finds the value of every kind in its own column, one record per row.
#[test]
fn a_value_of_every_common_kind_leaves_its_neighbours_in_place() {
    for kind in CommonKind::ALL {
        let (column, fields) = column_of(kind);
        let file = file_of(column);
        let read: Vec<Vec<String>> = csv::Reader::from_reader(file.as_bytes())
            .records()
            .map(|r| r.unwrap().iter().map(Into::into).collect())
            .collect();
        let want: Vec<Vec<String>> = fields
            .iter()
            .map(|f| f.1)
            .chain([""])
            .enumerate()
            .map(|(n, v)| vec![n.to_string(), v.to_string(), "7".to_string()])
            .collect();
        assert_eq!(read, want, "{kind:?}");
    }
}
