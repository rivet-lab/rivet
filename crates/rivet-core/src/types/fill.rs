//! A column value as text, for a reader that has only the column's type.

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
        use arrow::datatypes::DataType;
        use arrow::util::display::{ArrayFormatter, FormatOptions};
        const STAMP: &str = "%Y-%m-%d %H:%M:%S%.f";
        if column.is_null(row) {
            return Ok(Self::Null);
        }
        #[expect(clippy::wildcard_enum_match_arm)]
        Ok(match column.data_type() {
            DataType::Binary => Self::Hex(crate::types::hex_bytes(
                column.as_binary::<i32>().value(row),
            )),
            DataType::LargeBinary => Self::Hex(crate::types::hex_bytes(
                column.as_binary::<i64>().value(row),
            )),
            DataType::FixedSizeBinary(_) => Self::Hex(crate::types::hex_bytes(
                column.as_fixed_size_binary().value(row),
            )),
            DataType::List(_) => {
                let items = column.as_list::<i32>().value(row);
                let items = (0..items.len()).map(|i| Self::of(items.as_ref(), i));
                Self::List(items.collect::<crate::error::Result<_>>()?)
            }
            _ => {
                let format = FormatOptions::new()
                    .with_timestamp_format(Some(STAMP))
                    .with_timestamp_tz_format(Some(STAMP));
                let cells = ArrayFormatter::try_new(column, &format)?;
                Self::Text(cells.value(row).try_to_string()?)
            }
        })
    }
}
