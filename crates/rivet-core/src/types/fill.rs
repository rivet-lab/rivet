//! A column value as text, for a reader that has only the column's type.

use crate::error::codes;
use anyhow::OrCode as _;
use serde::{Deserialize, Serialize};

/// A value as text a reader casts to the column's type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillValue {
    Null,
    Text(String),
    /// Bytes in lower-case hex.
    Hex(String),
    List(Vec<FillValue>),
}

impl FillValue {
    /// The value at `row` of `column`, as text without a session's formats.
    pub fn of(column: &dyn arrow::array::Array, row: usize) -> crate::error::Result<Self> {
        use arrow::array::AsArray as _;
        use arrow::util::display::{ArrayFormatter, FormatOptions};
        const STAMP: &str = "%Y-%m-%d %H:%M:%S%.f";
        if column.is_null(row) {
            return Ok(Self::Null);
        }
        let hex = |bytes: &[u8]| Ok(Self::Hex(crate::types::hex_bytes(bytes)));
        if let Some(cells) = column.as_binary_opt::<i32>() {
            return hex(cells.value(row));
        }
        if let Some(cells) = column.as_binary_opt::<i64>() {
            return hex(cells.value(row));
        }
        if let Some(cells) = column.as_fixed_size_binary_opt() {
            return hex(cells.value(row));
        }
        if let Some(cells) = column.as_list_opt::<i32>() {
            let items = cells.value(row);
            let items = (0..items.len()).map(|i| Self::of(items.as_ref(), i));
            return Ok(Self::List(items.collect::<crate::error::Result<_>>()?));
        }
        let format = FormatOptions::new()
            .with_timestamp_format(Some(STAMP))
            .with_timestamp_tz_format(Some(STAMP));
        let cells =
            ArrayFormatter::try_new(column, &format).or_code(&codes::INTERNAL_VALUE_CONVERTER)?;
        Ok(Self::Text(
            cells
                .value(row)
                .try_to_string()
                .or_code(&codes::INTERNAL_VALUE_CONVERTER)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::types::fill::FillValue;
    use arrow::array::*;

    /// Text without a session's formats, bytes as hex of any width, a list item by item, and NULL.
    #[test]
    fn a_value_is_text_a_reader_can_cast() {
        let text = |t: &str| FillValue::Text(t.into());
        let hex = |t: &str| FillValue::Hex(t.into());
        let list = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>([Some([
            Some(1),
            None,
        ])]);
        let fixed = FixedSizeBinaryArray::try_from_iter([[0u8, 255]].into_iter()).unwrap();
        let stamps = TimestampMicrosecondArray::from(vec![1_500_000]);
        let columns: [(ArrayRef, FillValue); 8] = [
            (std::sync::Arc::new(Int32Array::from(vec![7])), text("7")),
            (
                std::sync::Arc::new(StringArray::from(vec!["a b"])),
                text("a b"),
            ),
            (
                std::sync::Arc::new(BinaryArray::from(vec![&[1u8, 171][..]])),
                hex("01ab"),
            ),
            (
                std::sync::Arc::new(LargeBinaryArray::from(vec![&[2u8][..]])),
                hex("02"),
            ),
            (std::sync::Arc::new(fixed), hex("00ff")),
            (
                std::sync::Arc::new(stamps.with_timezone("UTC")),
                text("1970-01-01 00:00:01.500"),
            ),
            (
                std::sync::Arc::new(list),
                FillValue::List(vec![text("1"), FillValue::Null]),
            ),
            (
                std::sync::Arc::new(Int32Array::from(vec![None])),
                FillValue::Null,
            ),
        ];
        for (column, want) in columns {
            assert_eq!(FillValue::of(column.as_ref(), 0).unwrap(), want);
        }
    }
}
