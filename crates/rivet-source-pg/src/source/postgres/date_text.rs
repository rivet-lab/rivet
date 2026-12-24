//! PostgreSQL date text as chrono reads it.

/// A PostgreSQL date text with its year as chrono parses it: signed and astronomical for a `BC` date and for a year past 9999, else unchanged.
pub(super) fn signed_year(text: &str) -> std::borrow::Cow<'_, str> {
    let (date, bc) = match text.strip_suffix(" BC") {
        Some(t) => (t, true),
        None => (text, false),
    };
    let parts = date
        .split_once('-')
        .and_then(|(y, rest)| Some((y.len(), y.parse::<i32>().ok()?, rest)));
    match parts {
        Some((digits, year, rest))
            if (bc || digits > 4) && seeded!("pg-cdc-far-year-refused", false, true) =>
        {
            let year = if bc { 1 - year } else { year };
            format!("{year:+05}-{rest}").into()
        }
        _ => text.into(),
    }
}
