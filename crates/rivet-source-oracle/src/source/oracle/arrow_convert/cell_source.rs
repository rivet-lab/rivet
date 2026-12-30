//! The second read of every Oracle cell, compared with the column built from it.

use std::borrow::Cow;
use std::cell::OnceCell;
use std::fmt::Write as _;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Schema, SchemaRef, i256};
use oracledb::{OracleNumber, OracleTimestamp, Row};

use crate::error::{Result, codes};
use crate::source::oracle::Ora as _;
use crate::source::oracle::arrow_convert::{
    Stamp, chrono_year, flagged_empty, interval_iso, is_iso_nanos_field, timestamp_iso_nanos,
    timestamp_text, upper_hex,
};
use crate::source::oracle::kind::OraKind;
use crate::source::value_checksum::{self, CellSource, ListElem};

/// A cell as the driver decoded it.
#[derive(Clone)]
pub(super) enum Cell<'a> {
    Number(OracleNumber),
    Float(f32),
    Double(f64),
    Flag(bool),
    Stamp(Stamp),
    /// An interval in the ISO 8601 text it is delivered as.
    Interval(String),
    Text(&'a str),
    Bytes(&'a [u8]),
}

/// The rows a batch was built from, cell by cell in the order of its columns.
pub(super) trait Cells {
    /// The cell of a column in a row; `None` is NULL.
    fn cell(&self, col: usize, row: usize) -> Result<Option<Cell<'_>>>;
}

/// The rows the driver fetched.
pub(super) struct FetchedCells<'a> {
    rows: &'a [Row],
    /// Where each column of the batch sits in a row, its kind there, and the flag that tells its empty LOB from NULL.
    columns: Vec<(usize, OraKind, Option<usize>)>,
}

impl<'a> FetchedCells<'a> {
    /// The cells of `rows`, column `i` of the batch at `row_index[i]`.
    pub(super) fn of(rows: &'a [Row], row_index: &[usize], flags: &[Option<usize>]) -> Self {
        let kind = |at: usize| {
            let meta = rows.first().and_then(|r| r.columns().get(at));
            meta.map_or(OraKind::Other, OraKind::of)
        };
        let columns = row_index
            .iter()
            .enumerate()
            .map(|(i, at)| (*at, kind(*at), flags.get(i).copied().flatten()))
            .collect();
        Self { rows, columns }
    }
}

impl Cells for FetchedCells<'_> {
    fn cell(&self, col: usize, row: usize) -> Result<Option<Cell<'_>>> {
        let (Some(row), Some(column)) = (self.rows.get(row), self.columns.get(col)) else {
            return Ok(None);
        };
        let (at, kind, flag) = *column;
        Ok(match kind {
            OraKind::Number => row.get::<Option<_>>(at).ora()?.map(Cell::Number),
            OraKind::BinaryFloat => row.get::<Option<_>>(at).ora()?.map(Cell::Float),
            OraKind::BinaryDouble => row.get::<Option<_>>(at).ora()?.map(Cell::Double),
            OraKind::Boolean => row.get::<Option<_>>(at).ora()?.map(Cell::Flag),
            OraKind::Date | OraKind::Timestamp | OraKind::TimestampTz | OraKind::TimestampLtz => {
                let instant = row.get::<Option<OracleTimestamp>>(at).ora()?;
                instant.map(|t| Cell::Stamp(Stamp::of(&t)))
            }
            OraKind::IntervalDs | OraKind::IntervalYm => {
                let name = row.columns().get(at).map_or("", |meta| meta.name());
                interval_iso(row, at, kind, name)?.map(Cell::Interval)
            }
            OraKind::Raw | OraKind::Blob => match row.get::<Option<_>>(at).ora()? {
                Some(bytes) => Some(Cell::Bytes(bytes)),
                None => flagged_empty(row, flag)?.then_some(Cell::Bytes(&[])),
            },
            OraKind::Text
            | OraKind::Clob
            | OraKind::Rowid
            | OraKind::Json
            | OraKind::Object
            | OraKind::Vector
            | OraKind::Other => match row.get::<Option<_>>(at).ora()? {
                Some(text) => Some(Cell::Text(text)),
                None => flagged_empty(row, flag)?.then_some(Cell::Text("")),
            },
        })
    }
}

/// The plain text of a NUMBER, held without an allocation.
struct Digits {
    text: [u8; 192],
    len: usize,
}

impl std::fmt::Write for Digits {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        let room = self.text.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        room.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

impl Digits {
    /// The digits of `n`.
    fn of(n: &OracleNumber) -> Option<Self> {
        let mut digits = Self {
            text: [0; 192],
            len: 0,
        };
        write!(digits, "{n}").ok()?;
        Some(digits)
    }

    /// The digits as text.
    fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(self.text.get(..self.len)?).ok()
    }

    /// The number as `T` reads it.
    fn parse<T: std::str::FromStr>(&self) -> Option<T> {
        self.as_str()?.parse().ok()
    }

    /// The number as a whole count of `10^-scale`; `None` when it is not one.
    fn scaled(&self, scale: i8) -> Option<i128> {
        let (mut units, mut decimals, mut after_point) = (0i128, 0i32, false);
        let text = self.as_str()?;
        for digit in text.bytes().filter(|b| *b != b'-') {
            if digit == b'.' {
                after_point = true;
                continue;
            }
            units = units.checked_mul(10)?;
            units = units.checked_add(i128::from(digit.checked_sub(b'0')?))?;
            decimals += i32::from(after_point);
        }
        let shift = i32::from(scale) - decimals;
        let power = 10i128.checked_pow(shift.unsigned_abs())?;
        let units = if shift.is_negative() {
            (units.checked_rem(power)? == 0).then_some(units.checked_div(power)?)?
        } else {
            units.checked_mul(power)?
        };
        Some(if text.starts_with('-') { -units } else { units })
    }
}

/// Microseconds since the Unix epoch by the arithmetic of the Gregorian calendar, which shares nothing with the builder's own way.
fn epoch_micros(t: &Stamp) -> i64 {
    let month = i64::from(t.month);
    let year = i64::from(chrono_year(i32::from(t.year))) - i64::from(month <= 2);
    let (era, of_era) = (year.div_euclid(400), year.rem_euclid(400));
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + i64::from(t.day) - 1;
    let days = era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468;
    let seconds =
        days * 86_400 + i64::from(t.hour) * 3_600 + i64::from(t.minute) * 60 + i64::from(t.second);
    seconds * 1_000_000 + i64::from(t.nanoseconds / 1_000)
}

/// The rows of a batch as the value checksum reads them.
pub(super) struct OracleCellSource<'a, C> {
    cells: C,
    rows: usize,
    schema: &'a SchemaRef,
    /// For a column delivered as nanosecond text, whether it is zoned.
    iso_nanos: Vec<Option<bool>>,
    /// The first cell that could not be read as the type of its column, which no NULL may stand for.
    failed: OnceCell<anyhow::Error>,
}

impl<'a, C: Cells> OracleCellSource<'a, C> {
    /// The cells of a batch of `rows` rows and of `schema`, whose columns the server calls `native`.
    pub(super) fn new(cells: C, rows: usize, schema: &'a SchemaRef, native: &[String]) -> Self {
        let zoned = |i: usize| {
            let label = native.get(i);
            label.is_some_and(|n| crate::types::is_zoned_timestamp_label(n))
        };
        let iso_nanos = Schema::fields(schema)
            .iter()
            .enumerate()
            .map(|(i, f)| is_iso_nanos_field(f).then(|| zoned(i)))
            .collect();
        Self {
            cells,
            rows,
            schema,
            iso_nanos,
            failed: OnceCell::new(),
        }
    }

    /// Refuses `batch` when a column of it holds another value than the cells do.
    pub(super) fn verify(self, batch: &RecordBatch) -> Result<()> {
        let source = value_checksum::source_checksums(self.schema, &self);
        if let Some(failed) = self.failed.into_inner() {
            return Err(failed);
        }
        let built = value_checksum::arrow_batch_checksums(batch);
        value_checksum::verify(&source, &built, self.schema)
    }

    /// A cell read by `as_built`; one that is not NULL and has no such value fails the batch.
    fn value<'c, T>(
        &'c self,
        col: usize,
        row: usize,
        as_built: impl FnOnce(Cell<'c>) -> Option<T>,
    ) -> Option<T> {
        let cell = match self.cells.cell(col, row) {
            Ok(cell) => cell?,
            Err(unread) => {
                self.failed.get_or_init(|| unread);
                return None;
            }
        };
        let value = as_built(cell);
        if value.is_none() {
            self.failed.get_or_init(|| {
                let name = self.schema.fields().get(col).map_or("", |f| f.name());
                crate::error::coded(
                    codes::INTERNAL_VALUE_CONVERTER,
                    format!(
                        "oracle: column {name}: a value does not read again as the type its \
                         column was built as"
                    ),
                )
            });
        }
        value
    }

    /// A NUMBER cell read from its digits.
    fn number<T>(
        &self,
        col: usize,
        row: usize,
        read: impl FnOnce(&Digits) -> Option<T>,
    ) -> Option<T> {
        self.value(col, row, |cell| match cell {
            Cell::Number(n) => read(&Digits::of(&n)?),
            Cell::Float(_)
            | Cell::Double(_)
            | Cell::Flag(_)
            | Cell::Stamp(_)
            | Cell::Interval(_)
            | Cell::Text(_)
            | Cell::Bytes(_) => None,
        })
    }

    /// An instant read from its microseconds.
    fn micros<T>(&self, col: usize, row: usize, read: impl FnOnce(i64) -> Option<T>) -> Option<T> {
        self.value(col, row, |cell| match cell {
            Cell::Stamp(t) => read(epoch_micros(&t)),
            Cell::Number(_)
            | Cell::Float(_)
            | Cell::Double(_)
            | Cell::Flag(_)
            | Cell::Interval(_)
            | Cell::Text(_)
            | Cell::Bytes(_) => None,
        })
    }
}

impl<C: Cells> CellSource for OracleCellSource<'_, C> {
    fn num_rows(&self) -> usize {
        self.rows
    }

    fn int16(&self, col: usize, row: usize) -> Option<i16> {
        self.number(col, row, Digits::parse)
    }

    fn int32(&self, col: usize, row: usize) -> Option<i32> {
        self.number(col, row, Digits::parse)
    }

    fn int64(&self, col: usize, row: usize) -> Option<i64> {
        self.number(col, row, Digits::parse)
    }

    fn uint64(&self, col: usize, row: usize) -> Option<u64> {
        self.value(col, row, |_| None)
    }

    fn float32(&self, col: usize, row: usize) -> Option<f32> {
        self.value(col, row, |cell| match cell {
            Cell::Float(v) => Some(v),
            Cell::Number(n) => Digits::of(&n)?.parse(),
            Cell::Double(_)
            | Cell::Flag(_)
            | Cell::Stamp(_)
            | Cell::Interval(_)
            | Cell::Text(_)
            | Cell::Bytes(_) => None,
        })
    }

    fn float64(&self, col: usize, row: usize) -> Option<f64> {
        self.value(col, row, |cell| match cell {
            Cell::Double(v) => Some(v),
            Cell::Float(v) => Some(f64::from(v)),
            Cell::Number(n) => Digits::of(&n)?.parse(),
            Cell::Flag(_) | Cell::Stamp(_) | Cell::Interval(_) | Cell::Text(_) | Cell::Bytes(_) => {
                None
            }
        })
    }

    fn decimal128(&self, col: usize, row: usize, scale: i8) -> Option<i128> {
        self.number(col, row, |digits| digits.scaled(scale))
    }

    fn date32(&self, col: usize, row: usize) -> Option<i32> {
        self.micros(col, row, |micros| {
            i32::try_from(micros.div_euclid(86_400_000_000)).ok()
        })
    }

    fn ts_micros(&self, col: usize, row: usize) -> Option<i64> {
        self.micros(col, row, Some)
    }

    fn boolean(&self, col: usize, row: usize) -> Option<bool> {
        self.value(col, row, |cell| match cell {
            Cell::Flag(v) => Some(v),
            Cell::Number(_)
            | Cell::Float(_)
            | Cell::Double(_)
            | Cell::Stamp(_)
            | Cell::Interval(_)
            | Cell::Text(_)
            | Cell::Bytes(_) => None,
        })
    }

    fn utf8(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        self.value(col, row, |cell| {
            let text = match cell {
                Cell::Text(t) => return Some(Cow::Borrowed(t.as_bytes())),
                Cell::Number(n) => Digits::of(&n)?.as_str()?.to_string(),
                Cell::Float(v) => v.to_string(),
                Cell::Double(v) => v.to_string(),
                Cell::Flag(v) => v.to_string(),
                Cell::Stamp(t) => match self.iso_nanos.get(col).copied().flatten() {
                    Some(zoned) => timestamp_iso_nanos(&t, zoned).ok()?,
                    None => timestamp_text(&t),
                },
                Cell::Interval(iso) => iso,
                Cell::Bytes(b) => upper_hex(b),
            };
            Some(Cow::Owned(text.into_bytes()))
        })
    }

    fn binary(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        self.value(col, row, |cell| match cell {
            Cell::Bytes(b) => Some(Cow::Borrowed(b)),
            Cell::Number(_)
            | Cell::Float(_)
            | Cell::Double(_)
            | Cell::Flag(_)
            | Cell::Stamp(_)
            | Cell::Interval(_)
            | Cell::Text(_) => None,
        })
    }

    fn time64_micros(&self, col: usize, row: usize) -> Option<i64> {
        self.value(col, row, |_| None)
    }

    fn fixed_binary(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        self.binary(col, row)
    }

    fn decimal256(&self, col: usize, row: usize, _scale: i8) -> Option<i256> {
        self.value(col, row, |_| None)
    }

    fn list(&self, col: usize, row: usize, _elem: &DataType) -> Option<Vec<ListElem>> {
        self.value(col, row, |_| None)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
        Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

    use crate::source::oracle::arrow_convert::cell_source::{
        Cell, Cells, Digits, OracleCellSource, epoch_micros,
    };
    use crate::source::oracle::arrow_convert::{Stamp, timestamp_micros};
    use crate::types::{META_TEXT_FORM, TextForm};

    /// The code of a batch that holds another value than its cells.
    const CHANGED: Option<&str> = Some("RIVET_INTERNAL_VALUE_CONVERTER");

    /// One column of cells given by hand, a NULL after them.
    struct Column(Vec<Cell<'static>>);

    impl Cells for Column {
        fn cell(&self, _col: usize, row: usize) -> crate::error::Result<Option<Cell<'_>>> {
            Ok(self.0.get(row).cloned())
        }
    }

    /// A NUMBER cell of the value `text` names.
    fn number(text: &str) -> Cell<'static> {
        Cell::Number(text.parse().expect("a NUMBER"))
    }

    /// The schema of one column `C`.
    fn schema_of(field: Field) -> SchemaRef {
        Arc::new(Schema::new(vec![field]))
    }

    /// The code `cells` are refused by beside `built`, or `None` when both hold the same values.
    fn refusal(cells: &[Cell<'static>], built: &ArrayRef, native: &str) -> Option<&'static str> {
        let mut field = Field::new("C", built.data_type().clone(), true);
        if native.starts_with("timestamp") {
            let form = TextForm::IsoTimestampNanos.label().to_string();
            field = field.with_metadata([(META_TEXT_FORM.to_string(), form)].into());
        }
        let schema = schema_of(field);
        let batch = RecordBatch::try_new(schema.clone(), vec![built.clone()]).expect("a batch");
        let native = [native.to_string()];
        let source =
            OracleCellSource::new(Column(cells.to_vec()), cells.len() + 1, &schema, &native);
        let refused = source.verify(&batch).err()?;
        Some(crate::error::error_code(&refused).expect("a coded refusal"))
    }

    /// Each case passes beside its own values and is refused beside the other ones.
    fn told_apart(cases: &[(Vec<Cell<'static>>, &str, ArrayRef, ArrayRef)]) {
        for (i, (cells, native, own, other)) in cases.iter().enumerate() {
            assert_eq!(
                refusal(cells, own, native),
                None,
                "case {i}: its own values"
            );
            assert_eq!(
                refusal(cells, other, native),
                CHANGED,
                "case {i}: other values"
            );
        }
    }

    /// The instant the timestamp cases hold.
    const NOON: Stamp = Stamp {
        year: 2024,
        month: 2,
        day: 29,
        hour: 12,
        minute: 30,
        second: 15,
        nanoseconds: 123_456_789,
    };

    #[test]
    fn a_column_of_numbers_or_instants_is_refused_beside_another_value() {
        let decimals = |v: [i128; 2]| -> ArrayRef {
            let a = Decimal128Array::from(vec![Some(v[0]), Some(v[1]), None]);
            Arc::new(a.with_precision_and_scale(12, 2).expect("decimal(12,2)"))
        };
        let shorts = |v: i16| -> ArrayRef { Arc::new(Int16Array::from(vec![Some(v), None])) };
        let ints = |v: i32| -> ArrayRef { Arc::new(Int32Array::from(vec![Some(v), None])) };
        let longs = |v| -> ArrayRef { Arc::new(Int64Array::from(vec![v, None])) };
        let floats =
            |v: f32| -> ArrayRef { Arc::new(Float32Array::from(vec![Some(1.5), Some(v), None])) };
        let doubles = |v: [f64; 3]| -> ArrayRef {
            let cells = v.into_iter().map(Some).chain([None]);
            Arc::new(cells.collect::<Float64Array>())
        };
        let flags = |v: bool| -> ArrayRef { Arc::new(BooleanArray::from(vec![Some(v), None])) };
        let instants =
            |v: i64| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![Some(v), None])) };
        let days = |v: i32| -> ArrayRef { Arc::new(Date32Array::from(vec![Some(v), None])) };
        let micros = 1_709_209_815_123_456;
        told_apart(&[
            (vec![number("-7")], "", shorts(-7), shorts(7)),
            (vec![number("70000")], "", ints(70_000), ints(70_001)),
            (
                vec![number("9000000000")],
                "",
                longs(Some(9_000_000_000)),
                longs(None),
            ),
            (
                vec![number("-10.5"), number("0.07")],
                "",
                decimals([-1050, 7]),
                decimals([-1050, 70]),
            ),
            (
                vec![Cell::Float(1.5), number("0.5")],
                "",
                floats(0.5),
                floats(0.25),
            ),
            (
                vec![Cell::Double(1.5), Cell::Float(0.5), number("2.25")],
                "",
                doubles([1.5, 0.5, 2.25]),
                doubles([1.5, 0.5, 2.5]),
            ),
            (vec![Cell::Flag(true)], "", flags(true), flags(false)),
            (
                vec![Cell::Stamp(NOON)],
                "",
                instants(micros),
                instants(micros + 1),
            ),
            (
                vec![Cell::Stamp(Stamp::new(1969, 12, 31, 23, 0, 0, 0))],
                "",
                days(-1),
                days(0),
            ),
        ]);
    }

    #[test]
    fn a_column_of_text_or_bytes_is_refused_beside_another_value() {
        let texts = |v: &str| -> ArrayRef { Arc::new(StringArray::from(vec![Some(v), None])) };
        let blobs = |v: &[u8]| -> ArrayRef { Arc::new(BinaryArray::from(vec![Some(v), None])) };
        let raws = |v: [u8; 2]| -> ArrayRef {
            let cells = [Some(v), None].into_iter();
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(cells, 2).expect("raw(2)"),
            )
        };
        let null = || -> ArrayRef { Arc::new(StringArray::from(vec![None::<&str>, None])) };
        let day = vec![Cell::Interval("P1D".to_string())];
        let noon = "2024-02-29T12:30:15.123456789";
        let noon_utc = "2024-02-29T12:30:15.123456789Z";
        told_apart(&[
            (vec![Cell::Bytes(&[1, 2])], "", blobs(&[1, 2]), blobs(&[1])),
            (vec![Cell::Bytes(&[1, 2])], "", raws([1, 2]), raws([2, 1])),
            (vec![Cell::Text("a")], "", texts("a"), texts("b")),
            (vec![Cell::Text("")], "", texts(""), null()),
            (vec![number("1.50")], "", texts("1.5"), texts("1.50")),
            (vec![Cell::Float(1.5)], "", texts("1.5"), texts("1")),
            (vec![Cell::Double(2.5)], "", texts("2.5"), texts("2")),
            (vec![Cell::Flag(true)], "", texts("true"), texts("false")),
            (day, "", texts("P1D"), texts("P2D")),
            (
                vec![Cell::Bytes(&[10, 255])],
                "",
                texts("0AFF"),
                texts("0aff"),
            ),
            (
                vec![Cell::Stamp(NOON)],
                "date",
                texts(noon),
                texts(noon_utc),
            ),
            (
                vec![Cell::Stamp(NOON)],
                "timestamp(9)",
                texts(noon),
                texts(noon_utc),
            ),
            (
                vec![Cell::Stamp(NOON)],
                "timestamp_tz(9)",
                texts(noon_utc),
                texts(noon),
            ),
        ]);
    }

    #[test]
    fn a_value_that_does_not_read_as_its_column_is_refused_even_beside_a_null() {
        let null = |of: &DataType| arrow::array::new_null_array(of, 2);
        let text = [Cell::Text("1")];
        for of in [
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128(5, 0),
            DataType::Decimal256(50, 0),
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Boolean,
            DataType::Binary,
            DataType::FixedSizeBinary(2),
            DataType::new_list(DataType::Utf8, true),
        ] {
            assert_eq!(refusal(&text, &null(&of), ""), CHANGED, "{of}");
            assert_eq!(refusal(&[], &null(&of).slice(0, 1), ""), None, "{of}");
        }
        let too_large = [number("40000")];
        assert_eq!(refusal(&too_large, &null(&DataType::Int16), ""), CHANGED);
    }

    /// Cells the driver cannot read.
    struct Unreadable;

    impl Cells for Unreadable {
        fn cell(&self, _col: usize, _row: usize) -> crate::error::Result<Option<Cell<'_>>> {
            let code = crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE;
            Err(crate::error::coded(code, "the driver's words".to_string()))
        }
    }

    #[test]
    fn a_cell_the_driver_cannot_read_again_is_its_refusal_never_a_null() {
        let schema = schema_of(Field::new("C", DataType::Utf8, true));
        let null = arrow::array::new_null_array(&DataType::Utf8, 1);
        let batch = RecordBatch::try_new(schema.clone(), vec![null]).expect("a batch");
        let source = OracleCellSource::new(Unreadable, 1, &schema, &[]);
        let refused = source.verify(&batch).expect_err("refused");
        assert!(refused.to_string().contains("the driver's words"));
    }

    #[test]
    fn a_number_is_a_count_of_its_scale_or_none() {
        let scaled = |text: &str, scale| {
            let n = text.parse().expect("a NUMBER");
            Digits::of(&n).expect("its digits").scaled(scale)
        };
        let nines = "99999999999999999999999999999999999999";
        assert_eq!(scaled("-12.34", 2), Some(-1234));
        assert_eq!(scaled("12.34", 4), Some(123_400));
        assert_eq!(scaled("0", 2), Some(0));
        assert_eq!(scaled("1200", -2), Some(12));
        assert_eq!(scaled("1250", -2), None, "not whole hundreds");
        assert_eq!(scaled("12.34", 1), None, "a digit past the scale");
        assert_eq!(scaled(nines, 0), nines.parse().ok());
        assert_eq!(scaled(nines, 3), None, "past 128 bits");
    }

    #[test]
    fn the_digits_of_the_longest_numbers_fit() {
        let tail = "1234567890123456789012345678901234567";
        let least = format!("-0.{}{tail}", "0".repeat(129));
        let most = format!("-{tail}{}", "0".repeat(88));
        for text in [least, most] {
            let n = text.parse().expect("a NUMBER");
            let digits = Digits::of(&n).expect("room for every digit");
            assert_eq!(digits.as_str(), Some(n.to_string().as_str()));
        }
    }

    #[test]
    fn the_calendar_agrees_with_the_builders_on_every_month_and_on_both_sides_of_year_one() {
        for year in [
            -4712, -401, -5, -4, -1, 1, 4, 100, 400, 1582, 1900, 1969, 1970, 2000, 2024, 9999,
        ] {
            for month in 1..=12 {
                for day in [1, 28] {
                    let t = Stamp::new(year, month, day, 23, 59, 58, 999_999_999);
                    let built = timestamp_micros(&t).expect("an instant");
                    assert_eq!(epoch_micros(&t), built, "{t}");
                }
            }
        }
        assert_eq!(epoch_micros(&NOON), 1_709_209_815_123_456);
    }
}
