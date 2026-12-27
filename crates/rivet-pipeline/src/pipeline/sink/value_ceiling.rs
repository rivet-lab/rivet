//! The ceiling one cell is held to.

use arrow::record_batch::RecordBatch;

use crate::error::Result;

/// Hard per-value guard (OPT-1): abort with `RIVET_SOURCE_VALUE_TOO_LARGE` when a single variable-length cell exceeds `limit`.
pub(super) fn check_value_ceiling(batch: &RecordBatch, limit: Option<usize>) -> Result<()> {
    use arrow::array::{BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
    use arrow::datatypes::DataType;

    let Some(limit) = limit else {
        return Ok(());
    };
    let schema = batch.schema();
    for (idx, field) in schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        let per_byte = hex_digits_per_byte(field);
        #[expect(clippy::wildcard_enum_match_arm)]
        let over: Option<usize> = match field.data_type() {
            DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().and_then(|a| {
                a.iter()
                    .flatten()
                    .map(|s| s.len() / per_byte)
                    .find(|&n| n > limit)
            }),
            DataType::LargeUtf8 => col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .and_then(|a| {
                    a.iter()
                        .flatten()
                        .map(|s| s.len() / per_byte)
                        .find(|&n| n > limit)
                }),
            DataType::Binary => col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .and_then(|a| a.iter().flatten().map(|b| b.len()).find(|&n| n > limit)),
            DataType::LargeBinary => col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .and_then(|a| a.iter().flatten().map(|b| b.len()).find(|&n| n > limit)),
            _ => None,
        };
        #[expect(clippy::as_conversions)]
        if let Some(value_bytes) = over {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_TOO_LARGE,
                "column '{}' has a single value of {:.1} MB, exceeding the \
                 per-value ceiling of {} MB. One oversized cell can OOM the process regardless of \
                 batch size. Raise `tuning.max_value_mb` (or set it to 0 to disable the guard) if \
                 this value is expected.",
                field.name(),
                value_bytes as f64 / (1024.0 * 1024.0),
                limit / (1024 * 1024),
            );
        }
    }
    Ok(())
}

/// Digits a value of this field takes per source byte: 2 for hex WKB text, so the ceiling reads the bytes the source held, 1 otherwise.
pub(super) fn hex_digits_per_byte(field: &arrow::datatypes::Field) -> usize {
    match field.metadata().get(crate::types::META_TEXT_FORM) {
        Some(form)
            if form == crate::types::TextForm::HexWkb.label()
                && seeded!("mysql-spatial-ceiling-on-hex", false, true) =>
        {
            2
        }
        _ => 1,
    }
}
