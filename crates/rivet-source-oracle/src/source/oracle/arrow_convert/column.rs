//! One column of the rows Oracle sent as an Arrow array.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder,
    StringBuilder,
};
use arrow::datatypes::{ArrowPrimitiveType, Float64Type};
use oracledb::Row;

use crate::error::{Result, codes};
use crate::source::oracle::Ora as _;
use crate::source::oracle::arrow_convert::{
    append_raw_of_width, built, flagged_empty, integer, interval_iso, number_cell, number_f64,
    timestamp_cell, timestamp_nanos, timestamp_text, upper_hex,
};
use crate::source::oracle::kind::OraKind;
use crate::source::{primitive_column, value_within_ceiling};
use crate::types::decimal::decimal_str_to_scaled_i128;

/// The cells of one column, and the Arrow type they are read as.
pub(super) struct ColumnCells<'a> {
    pub(super) rows: &'a [Row],
    pub(super) idx: usize,
    pub(super) name: &'a str,
    pub(super) max_value_bytes: Option<usize>,
    /// The column that says whether an empty LOB is NULL.
    pub(super) empty_flag: Option<usize>,
    /// Whether the column is a `TIMESTAMP WITH LOCAL TIME ZONE`.
    pub(super) ltz: bool,
}

impl ColumnCells<'_> {
    /// The digits of a NUMBER cell.
    pub(super) fn number(&self, r: &Row) -> Result<Option<String>> {
        number_cell(r, self.idx, self.name)
    }

    /// The kind of the column on the wire.
    pub(super) fn kind(&self) -> OraKind {
        let meta = self.rows.first().and_then(|r| r.columns().get(self.idx));
        meta.map_or(OraKind::Other, OraKind::of)
    }

    /// A column of whole numbers.
    pub(super) fn integers<T: ArrowPrimitiveType>(&self) -> Result<ArrayRef>
    where
        T::Native: std::str::FromStr,
    {
        let ints = primitive_column::<T, _>(self.rows, |r| {
            let digits = self.number(r)?;
            digits.map(|s| integer(self.name, &s)).transpose()
        })?;
        Ok(Arc::new(ints))
    }

    /// A `decimal(p, s)` column.
    pub(super) fn decimals(&self, p: u8, s: i8) -> Result<ArrayRef> {
        let b = Decimal128Builder::with_capacity(self.rows.len());
        let mut b = built(b.with_precision_and_scale(p, s))?;
        for r in self.rows {
            match self.number(r)? {
                Some(text) => {
                    b.append_value(decimal_str_to_scaled_i128(&text, s).ok_or_else(|| {
                        crate::error::coded(
                            codes::SOURCE_VALUE_UNREPRESENTABLE,
                            format!(
                                "oracle: {} = {text} does not fit decimal({p},{s})",
                                self.name
                            ),
                        )
                    })?)
                }
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A float8 column, read from a BINARY_FLOAT, a NUMBER or a BINARY_DOUBLE.
    pub(super) fn doubles(&self) -> Result<ArrayRef> {
        let kind = self.kind();
        let doubles = primitive_column::<Float64Type, _>(self.rows, |r| {
            if matches!(kind, OraKind::BinaryFloat) {
                return Ok(r.get::<Option<f32>>(self.idx).ora()?.map(f64::from));
            }
            if matches!(kind, OraKind::Number) {
                let digits = self.number(r)?;
                return digits.map(|text| number_f64(self.name, &text)).transpose();
            }
            r.get(self.idx).ora()
        })?;
        Ok(Arc::new(doubles))
    }

    /// A BOOLEAN column.
    pub(super) fn flags(&self) -> Result<ArrayRef> {
        let mut b = BooleanBuilder::with_capacity(self.rows.len());
        for r in self.rows {
            b.append_option(r.get::<Option<bool>>(self.idx).ora()?);
        }
        Ok(Arc::new(b.finish()))
    }

    /// The instant of a cell in nanoseconds, refused where 64 bits do not hold it.
    pub(super) fn nanos(&self, r: &Row) -> Result<Option<i64>> {
        let name = self.name;
        let Some(t) = timestamp_cell(r, self.idx, name, self.ltz)? else {
            return Ok(None);
        };
        Ok(seeded!(
            "mssql-ns-override-out-of-range-null",
            timestamp_nanos(&t, name).ok(),
            Some(timestamp_nanos(&t, name)?)
        ))
    }

    /// A RAW column of `width` bytes.
    pub(super) fn raws(&self, width: i32) -> Result<ArrayRef> {
        let mut b = FixedSizeBinaryBuilder::with_capacity(self.rows.len(), width);
        for r in self.rows {
            match r.get::<Option<Vec<u8>>>(self.idx).ora()? {
                Some(v) => append_raw_of_width(&mut b, &v, width, self.name)?,
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A column of raw bytes, an empty LOB told from NULL by its flag.
    pub(super) fn bytes(&self) -> Result<ArrayRef> {
        let mut b = BinaryBuilder::with_capacity(self.rows.len(), 0);
        for r in self.rows {
            match r.get::<Option<Vec<u8>>>(self.idx).ora()? {
                Some(v) => {
                    value_within_ceiling(self.name, v.len(), self.max_value_bytes)?;
                    b.append_value(v);
                }
                None if flagged_empty(r, self.empty_flag)? => b.append_value(b""),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A text column, an empty LOB told from NULL by its flag.
    pub(super) fn texts(&self) -> Result<ArrayRef> {
        let kind = self.kind();
        let mut b = StringBuilder::with_capacity(self.rows.len(), 0);
        for r in self.rows {
            match self.text(r, kind)? {
                Some(v) => {
                    value_within_ceiling(self.name, v.len(), self.max_value_bytes)?;
                    b.append_value(v);
                }
                None if flagged_empty(r, self.empty_flag)? => b.append_value(""),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// The text of a cell of `kind`.
    pub(super) fn text(&self, r: &Row, kind: OraKind) -> Result<Option<String>> {
        let idx = self.idx;
        Ok(match kind {
            OraKind::Number => self.number(r)?,
            OraKind::IntervalDs | OraKind::IntervalYm => interval_iso(r, idx, kind, self.name)?,
            OraKind::Date | OraKind::Timestamp => {
                timestamp_cell(r, idx, self.name, self.ltz)?.map(|t| timestamp_text(&t))
            }
            OraKind::BinaryFloat => r.get::<Option<f32>>(idx).ora()?.map(|v| v.to_string()),
            OraKind::BinaryDouble => r.get::<Option<f64>>(idx).ora()?.map(|v| v.to_string()),
            OraKind::Boolean => r.get::<Option<bool>>(idx).ora()?.map(|v| v.to_string()),
            OraKind::Raw | OraKind::Blob => {
                r.get::<Option<Vec<u8>>>(idx).ora()?.map(|v| upper_hex(&v))
            }
            OraKind::TimestampTz
            | OraKind::TimestampLtz
            | OraKind::Text
            | OraKind::Clob
            | OraKind::Rowid
            | OraKind::Json
            | OraKind::Object
            | OraKind::Vector
            | OraKind::Other => r.get(idx).ora()?,
        })
    }
}
