//! The ceiling one cell is held to.

use arrow::array::{ArrayRef, AsArray as _};
use arrow::record_batch::RecordBatch;

use crate::error::Result;

/// Hard per-value guard (OPT-1): abort with `RIVET_SOURCE_VALUE_TOO_LARGE` when a single variable-length cell exceeds `limit`.
pub(super) fn check_value_ceiling(batch: &RecordBatch, limit: Option<usize>) -> Result<()> {
    let Some(limit) = limit else {
        return Ok(());
    };
    let schema = batch.schema();
    for (idx, field) in schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        let per_byte = hex_digits_per_byte(field);
        let over = value_lengths(col)
            .map(|n| n / per_byte)
            .find(|&n| n > limit);
        if let Some(value_bytes) = over {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_TOO_LARGE,
                "column '{}' has a single value of {:.1} MB, exceeding the \
                 per-value ceiling of {} MB. One oversized cell can OOM the process regardless of \
                 batch size. Raise `tuning.max_value_mb` (or set it to 0 to disable the guard) if \
                 this value is expected.",
                field.name(),
                megabytes(value_bytes),
                limit / (1024 * 1024),
            );
        }
    }
    Ok(())
}

/// `bytes` in megabytes, exact to the byte.
fn megabytes(bytes: usize) -> f64 {
    const MB: usize = 1024 * 1024;
    let float = |n: usize| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    float(bytes / MB) + float(bytes % MB) / float(MB)
}

/// The byte length of every value of a text or binary column, nothing for a column of another type.
pub(super) fn value_lengths(col: &ArrayRef) -> impl Iterator<Item = usize> {
    let text = col.as_string_opt::<i32>().into_iter().flatten();
    let large_text = col.as_string_opt::<i64>().into_iter().flatten();
    let binary = col.as_binary_opt::<i32>().into_iter().flatten();
    let large_binary = col.as_binary_opt::<i64>().into_iter().flatten();
    let texts = text.chain(large_text).flatten().map(str::len);
    texts.chain(binary.chain(large_binary).flatten().map(<[u8]>::len))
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
