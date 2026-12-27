//! What is said of MySQL values outside its reader: the flag rule and the zero-date NULL wording.

/// The one flag rule: 0 is false, 1 is true, any other number is no flag.
pub fn flag_bool(v: i128) -> Option<bool> {
    (0..=1).contains(&v).then_some(v == 1)
}

/// The per-column counts of zero or partial date cells written as NULL, as `col=n` joined by commas.
pub fn zero_date_counts(cells: &[(String, u64)]) -> String {
    cells
        .iter()
        .map(|(c, n)| format!("{c}={n}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The warning for `n` zero or partial date cells of `column` written as NULL.
pub fn zero_date_warning(column: &str, n: u64) -> String {
    format!("column `{column}`: {n} MySQL zero or partial date value(s) written as NULL")
}
