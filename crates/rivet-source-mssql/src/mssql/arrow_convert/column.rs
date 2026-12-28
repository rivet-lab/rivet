//! One column of a SQL Server result set as an Arrow array.

use std::sync::Arc;

use anyhow::Context as _;
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder,
    StringBuilder,
};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Float64Type};
use chrono::{NaiveDateTime, NaiveTime, Timelike as _};
use tiberius::{ColumnData, FromSql, Row};

use crate::error::{Result, codes};
use crate::mssql::arrow_convert::{
    binary_cell, built, cell, cell_mismatch, cell_nanos_or_refuse, cell_text, cell_type_name,
    decimal_cell, is_money, is_null_cell, naive_micros, numeric_to_decimal_string, numeric_to_f64,
    utc_instant, uuid_cell, wire_type,
};
use crate::source::{primitive_column, value_within_ceiling};
use crate::types::RivetType;

/// The cells of one column, and the Arrow type they are read as.
pub(super) struct ColumnCells<'a> {
    pub(super) rows: &'a [Row],
    pub(super) idx: usize,
    pub(super) name: &'a str,
    pub(super) target: &'a DataType,
    pub(super) declared: Option<&'a RivetType>,
    pub(super) max_value_bytes: Option<usize>,
}

/// The NULL of a number, a flag, a text, bytes or a GUID.
fn is_scalar_null(c: &ColumnData<'_>) -> bool {
    matches!(
        c,
        ColumnData::U8(None)
            | ColumnData::I16(None)
            | ColumnData::I32(None)
            | ColumnData::I64(None)
            | ColumnData::F32(None)
            | ColumnData::F64(None)
            | ColumnData::Bit(None)
            | ColumnData::String(None)
            | ColumnData::Binary(None)
            | ColumnData::Guid(None)
            | ColumnData::Numeric(None)
    )
}

/// The value of a cell of variant `$kind`, `None` for any other cell.
macro_rules! of_kind {
    ($kind:ident) => {
        |c| {
            let ColumnData::$kind(v) = c else {
                return Ok(None);
            };
            Ok(*v)
        }
    };
}
pub(super) use of_kind;

impl ColumnCells<'_> {
    /// An array of what `read` makes of each cell; a cell it does not read is NULL or refused.
    pub(super) fn primitive<T: ArrowPrimitiveType>(
        &self,
        read: impl Fn(&ColumnData<'static>) -> Result<Option<T::Native>>,
    ) -> Result<ArrayRef> {
        let array =
            primitive_column::<T, _>(self.rows, |row| self.scalar(cell(row, self.idx), &read))?;
        Ok(Arc::new(array))
    }

    /// What `read` makes of `cell`: `None` for the NULL of a scalar, a refusal for any other cell it does not read.
    pub(super) fn scalar<V>(
        &self,
        cell: Option<&ColumnData<'static>>,
        read: impl Fn(&ColumnData<'static>) -> Result<Option<V>>,
    ) -> Result<Option<V>> {
        let Some(c) = cell else { return Ok(None) };
        match read(c)? {
            Some(v) => Ok(Some(v)),
            None if is_scalar_null(c) => Ok(None),
            None => Err(self.mismatch(cell, "")),
        }
    }

    /// The refusal of `cell` under this column's type.
    pub(super) fn mismatch(&self, cell: Option<&ColumnData<'_>>, detail: &str) -> anyhow::Error {
        cell_mismatch(self.declared, self.name, self.target, cell, detail)
    }

    /// The driver's own reading of a row's cell as `T`, refused by code where it has none.
    pub(super) fn got<'r, T: FromSql<'r>>(&self, row: &'r Row) -> Result<Option<T>> {
        row.try_get(self.idx)
            .map_err(|e| self.mismatch(cell(row, self.idx), &e.to_string()))
    }

    /// A `bit` column.
    pub(super) fn flags(&self) -> Result<ArrayRef> {
        let mut b = BooleanBuilder::with_capacity(self.rows.len());
        for row in self.rows {
            b.append_option(self.scalar(cell(row, self.idx), of_kind!(Bit))?);
        }
        Ok(Arc::new(b.finish()))
    }

    /// A float8 column: an f64 cell as is, a MONEY cell as its double when the double prints back the same digits.
    pub(super) fn floats(&self) -> Result<ArrayRef> {
        let money = wire_type(self.rows, self.idx).is_some_and(is_money);
        self.primitive::<Float64Type>(|c| {
            if let ColumnData::F64(v) = c {
                return Ok(*v);
            }
            let ColumnData::Numeric(Some(n)) = c else {
                return Ok(None);
            };
            if !money {
                return Ok(None);
            }
            let text = numeric_to_decimal_string(n.value(), n.scale());
            let exact = crate::types::decimal::exact_f64_of_text(self.name, &text)?;
            Ok(Some(exact.unwrap_or_else(|| numeric_to_f64(n))))
        })
    }

    /// A text column of values SQL Server has no text for: rivet prints them.
    pub(super) fn rendered(&self) -> Result<ArrayRef> {
        let mut b = StringBuilder::new();
        for row in self.rows {
            let c = cell(row, self.idx);
            match c.and_then(cell_text) {
                Some(s) => {
                    value_within_ceiling(self.name, s.len(), self.max_value_bytes)?;
                    b.append_value(s);
                }
                None if c.is_none_or(is_null_cell) => b.append_null(),
                None => crate::rivet_bail!(
                    codes::SOURCE_VALUE_UNREPRESENTABLE,
                    "mssql: column `{}` holds a {c:?} value with no text rendering",
                    self.name
                ),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A text column sent as text.
    pub(super) fn texts(&self) -> Result<ArrayRef> {
        let column = self.name;
        let mut b = StringBuilder::new();
        for row in self.rows {
            match cell(row, self.idx) {
                Some(ColumnData::String(Some(s))) => {
                    value_within_ceiling(column, s.len(), self.max_value_bytes)?;
                    b.append_value(s.as_ref());
                }
                Some(other) if !is_null_cell(other) => crate::rivet_bail!(
                    codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                    "column `{column}` is declared text (`columns: {column}: string`) but SQL \
                     Server sends it as {} — rivet does not convert it, and writing it as NULL \
                     would lose every value. Remove the `string` override: rivet reads this \
                     type natively. (A server-side CAST to nvarchar rounds float, money and \
                     datetime.)",
                    cell_type_name(other)
                ),
                Some(_) | None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A column of raw bytes.
    pub(super) fn bytes(&self) -> Result<ArrayRef> {
        let mut b = BinaryBuilder::new();
        for row in self.rows {
            match binary_cell(cell(row, self.idx), self.name)? {
                Some(bytes) => {
                    value_within_ceiling(self.name, bytes.len(), self.max_value_bytes)?;
                    b.append_value(bytes);
                }
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A `uniqueidentifier` column.
    pub(super) fn uuids(&self) -> Result<ArrayRef> {
        let mut b = FixedSizeBinaryBuilder::with_capacity(self.rows.len(), 16);
        for row in self.rows {
            match uuid_cell(cell(row, self.idx), self.name)? {
                Some(bytes) => built(b.append_value(bytes))?,
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A decimal column at `scale`, a negative scale read as 0.
    pub(super) fn decimals(&self, scale: i8) -> Result<ArrayRef> {
        let scale = u8::try_from(scale).unwrap_or(0);
        let mut b =
            Decimal128Builder::with_capacity(self.rows.len()).with_data_type(self.target.clone());
        for (r, row) in self.rows.iter().enumerate() {
            b.append_option(
                decimal_cell(cell(row, self.idx), scale, self.name)
                    .with_context(|| format!("mssql decimal column {} row {r}", self.idx))?,
            );
        }
        Ok(Arc::new(b.finish()))
    }

    /// The instant of a cell in microseconds, a zoned one in UTC.
    pub(super) fn micros(&self, row: &Row) -> Result<Option<i64>> {
        let legacy = matches!(cell(row, self.idx), Some(ColumnData::DateTime(_)));
        if let Ok(naive) = row.try_get::<NaiveDateTime, _>(self.idx) {
            return Ok(naive.map(|dt| naive_micros(dt, legacy)));
        }
        let zoned: Option<chrono::DateTime<chrono::FixedOffset>> = self.got(row)?;
        Ok(zoned.map(|dt| dt.timestamp_micros()))
    }

    /// The instant of a cell in nanoseconds, refused where 64 bits do not hold it.
    pub(super) fn nanos(&self, row: &Row) -> Result<Option<i64>> {
        let (idx, name) = (self.idx, self.name);
        let Some(dt) = utc_instant(row, idx, self.declared, name, self.target)? else {
            return Ok(None);
        };
        Ok(seeded!(
            "mssql-ns-override-out-of-range-null",
            dt.and_utc().timestamp_nanos_opt(),
            Some(cell_nanos_or_refuse(row, idx, dt, name)?)
        ))
    }

    /// The time of day of a cell in units of `per_second`, whatever is finer dropped.
    pub(super) fn time(&self, row: &Row, per_second: i64) -> Result<Option<i64>> {
        let t: Option<NaiveTime> = self.got(row)?;
        Ok(t.map(|t| {
            i64::from(t.num_seconds_from_midnight()) * per_second
                + i64::from(t.nanosecond()) / (1_000_000_000 / per_second)
        }))
    }
}
