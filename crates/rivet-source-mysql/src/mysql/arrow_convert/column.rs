//! One column of a MySQL result set as an Arrow array.

use std::sync::Arc;

use anyhow::OrCode as _;
use arrow::array::{Array, BinaryBuilder, FixedSizeBinaryBuilder, PrimitiveArray, StringBuilder};
use arrow::datatypes::{ArrowPrimitiveType, DataType};
use mysql::Value;

use crate::error::{Result, codes};
use crate::mysql::arrow_convert::{
    bytes_to_str, date_of, date_text, datetime_of, exact_f64, float_of_bytes, int64_from_bytes,
    is_zero_date, narrow, null_or_refuse, text_of, uint64_from_bytes, unparsed,
};
use crate::source::{primitive_column, value_within_ceiling};
use crate::types::decimal::whole_int_text;

/// The cells of one column, and the Arrow type they are read as.
pub(super) struct Column<'a> {
    pub(super) rows: &'a [mysql::Row],
    pub(super) idx: usize,
    pub(super) name: &'a str,
    pub(super) target: &'a DataType,
    pub(super) is_bit: bool,
    pub(super) max_value_bytes: Option<usize>,
}

impl Column<'_> {
    /// An array of what `read` makes of each cell; a cell it knows no reading for is NULL or refused.
    pub(super) fn primitive<T: ArrowPrimitiveType>(
        &self,
        read: impl Fn(&Value) -> Option<Result<T::Native>>,
    ) -> Result<Arc<dyn Array>> {
        let array = self.options::<T>(|cell| match cell.and_then(&read) {
            Some(value) => value.map(Some),
            None => {
                null_or_refuse(self.name, self.target, cell)?;
                Ok(None)
            }
        })?;
        Ok(Arc::new(array))
    }

    /// An array of what `read` makes of each cell, NULL where it says `None`.
    pub(super) fn options<T: ArrowPrimitiveType>(
        &self,
        read: impl Fn(Option<&Value>) -> Result<Option<T::Native>>,
    ) -> Result<PrimitiveArray<T>> {
        primitive_column(self.rows, |row| read(row.as_ref(self.idx)))
    }

    /// A 16-bit or 32-bit integer, `None` for a cell of another kind.
    pub(super) fn whole<N: TryFrom<i128>>(&self, v: &Value, sql: &str) -> Result<Option<N>> {
        Ok(Some(match v {
            Value::Int(v) => narrow(*v, sql)?,
            Value::UInt(v) => narrow(*v, sql)?,
            Value::Bytes(bv) => match whole_int_text(bv) {
                Some(v) => narrow(v, sql)?,
                None => unparsed(self.name, sql, bv)?,
            },
            Value::NULL
            | Value::Float(_)
            | Value::Double(_)
            | Value::Date(..)
            | Value::Time(..) => return Ok(None),
        }))
    }

    /// A 64-bit integer, `None` for a cell of another kind.
    pub(super) fn int64(&self, v: &Value) -> Result<Option<i64>> {
        Ok(Some(match v {
            Value::Int(v) => *v,
            Value::UInt(v) => narrow(*v, "bigint")?,
            Value::Bytes(bv) => match int64_from_bytes(bv, self.is_bit)? {
                Some(v) => v,
                None => unparsed(self.name, "bigint", bv)?,
            },
            Value::NULL
            | Value::Float(_)
            | Value::Double(_)
            | Value::Date(..)
            | Value::Time(..) => return Ok(None),
        }))
    }

    /// An unsigned 64-bit integer, `None` for a negative one and for a cell of another kind.
    pub(super) fn uint64(&self, v: &Value) -> Result<Option<u64>> {
        Ok(match v {
            Value::UInt(v) => Some(*v),
            Value::Int(v) => u64::try_from(*v).ok(),
            Value::Bytes(bv) => Some(uint64_from_bytes(self.name, bv, self.is_bit)?),
            Value::NULL
            | Value::Float(_)
            | Value::Double(_)
            | Value::Date(..)
            | Value::Time(..) => None,
        })
    }

    /// The integer a float column was sent, unless the reading that nulls it is seeded.
    pub(super) fn int_under_float(v: &Value) -> Option<i128> {
        let whole = match v {
            Value::Int(v) => i128::from(*v),
            Value::UInt(v) => i128::from(*v),
            Value::NULL
            | Value::Bytes(_)
            | Value::Float(_)
            | Value::Double(_)
            | Value::Date(..)
            | Value::Time(..) => return None,
        };
        seeded!("mysql-override-unread-value-nulled", None, Some(whole))
    }

    /// A float8, `None` for a cell of another kind.
    pub(super) fn float64(&self, v: &Value) -> Result<Option<f64>> {
        Ok(Some(match v {
            Value::Float(v) => f64::from(*v),
            Value::Double(v) => *v,
            Value::Bytes(bv) => float_of_bytes(self.name, bv)?,
            whole @ (Value::Int(_) | Value::UInt(_)) => match Self::int_under_float(whole) {
                Some(v) => exact_f64(v, self.name)?,
                None => return Ok(None),
            },
            Value::NULL | Value::Date(..) | Value::Time(..) => return Ok(None),
        }))
    }

    /// The date of a cell, `None` for NULL and for a zero date.
    pub(super) fn date(&self, cell: Option<&Value>) -> Result<Option<chrono::NaiveDate>> {
        match cell {
            Some(Value::Date(y, m, d, _, _, _, _)) => Ok(date_of(*y, *m, *d)),
            Some(Value::Bytes(bv)) => self.parsed(bv, "date", |s| {
                let day = s.split(' ').next().unwrap_or(s);
                chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()
            }),
            other => {
                null_or_refuse(self.name, self.target, other)?;
                Ok(None)
            }
        }
    }

    /// The instant of a cell, `None` for NULL and for a zero or partial date.
    pub(super) fn datetime(&self, cell: Option<&Value>) -> Result<Option<chrono::NaiveDateTime>> {
        match cell {
            Some(Value::Date(y, mo, d, h, mi, s, us)) => {
                Ok(datetime_of(*y, *mo, *d, *h, *mi, *s, *us))
            }
            Some(Value::Bytes(bv)) => self.parsed(bv, "timestamp", |s| {
                chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").ok()
            }),
            other => {
                null_or_refuse(self.name, self.target, other)?;
                Ok(None)
            }
        }
    }

    /// What `parse` reads from a text cell, `None` for a zero date, a refusal for any other text it does not read.
    pub(super) fn parsed<T>(
        &self,
        bv: &[u8],
        sql: &str,
        parse: impl Fn(&str) -> Option<T>,
    ) -> Result<Option<T>> {
        let parsed = bytes_to_str(bv).and_then(parse);
        if parsed.is_none() && !is_zero_date(bv) {
            return unparsed(self.name, sql, bv);
        }
        Ok(parsed)
    }

    /// A text column: every kind of cell prints, except a TIME.
    pub(super) fn texts(&self) -> Result<Arc<dyn Array>> {
        let mut b = StringBuilder::with_capacity(self.rows.len(), self.rows.len() * 32);
        for row in self.rows {
            match row.as_ref(self.idx) {
                Some(Value::Bytes(bv)) => {
                    value_within_ceiling(self.name, bv.len(), self.max_value_bytes)?;
                    b.append_value(text_of(self.name, bv)?.as_ref());
                }
                Some(Value::Int(v)) => b.append_value(v.to_string()),
                Some(Value::UInt(v)) => b.append_value(v.to_string()),
                Some(Value::Float(v)) => b.append_value(v.to_string()),
                Some(Value::Double(v)) => b.append_value(v.to_string()),
                Some(Value::Date(y, m, d, h, mi, s, us)) => {
                    b.append_value(date_text(*y, [*m, *d, *h, *mi, *s], *us));
                }
                other => {
                    null_or_refuse(self.name, self.target, other)?;
                    b.append_null();
                }
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A column of raw bytes.
    pub(super) fn bytes(&self) -> Result<Arc<dyn Array>> {
        let mut b = BinaryBuilder::with_capacity(self.rows.len(), self.rows.len() * 64);
        for row in self.rows {
            match row.as_ref(self.idx) {
                Some(Value::Bytes(bv)) => {
                    value_within_ceiling(self.name, bv.len(), self.max_value_bytes)?;
                    b.append_value(bv);
                }
                other => {
                    null_or_refuse(self.name, self.target, other)?;
                    b.append_null();
                }
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// A column of UUIDs, sent as 16 bytes or as text.
    pub(super) fn uuids(&self) -> Result<Arc<dyn Array>> {
        let mut b = FixedSizeBinaryBuilder::with_capacity(self.rows.len(), 16);
        for row in self.rows {
            match self.uuid(row.as_ref(self.idx))? {
                Some(u) => b
                    .append_value(u.as_bytes())
                    .or_code(&codes::INTERNAL_TYPE_BUILDER)?,
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    }

    /// The UUID of a cell, `None` for NULL.
    pub(super) fn uuid(&self, cell: Option<&Value>) -> Result<Option<uuid::Uuid>> {
        let column = self.name;
        match cell {
            Some(Value::Bytes(bv)) => {
                let read = uuid::Uuid::from_slice(bv).ok().or_else(|| {
                    bytes_to_str(bv).and_then(|s| uuid::Uuid::parse_str(s.trim()).ok())
                });
                match read {
                    Some(u) => Ok(Some(u)),
                    None => crate::rivet_bail!(
                        codes::SOURCE_VALUE_UNREPRESENTABLE,
                        "column `{column}` is declared uuid by a `columns:` override but \
                         holds {:?}, which is not a uuid — rivet refuses rather than \
                         writing NULL. Fix the value, or remove the override.",
                        String::from_utf8_lossy(bv)
                    ),
                }
            }
            None | Some(Value::NULL) => Ok(None),
            Some(other) => crate::rivet_bail!(
                codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                "column `{column}` is declared uuid by a `columns:` override but MySQL \
                 sends {other:?} — rivet does not convert it, and writing it as NULL \
                 would lose every value. Remove the override."
            ),
        }
    }
}
