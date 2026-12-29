//! What a run says of the zero or partial dates it wrote as NULL.

use crate::config::SourceType;

/// The per-column counts of zero or partial date cells written as NULL, as `col=n` joined by commas.
pub(crate) fn zero_date_counts(cells: &[(String, u64)]) -> String {
    cells
        .iter()
        .map(|(c, n)| format!("{c}={n}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The warning for `n` zero or partial date cells of `column` an `engine` source held, written as NULL.
pub(crate) fn zero_date_warning(engine: SourceType, column: &str, n: u64) -> String {
    let engine = engine.product_name();
    format!("column `{column}`: {n} {engine} zero or partial date value(s) written as NULL")
}
