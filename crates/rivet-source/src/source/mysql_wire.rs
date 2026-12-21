//! MySQL wire values the MySQL reader and the shared CDC cell fix both read: the flag rule, the spatial type names, the internal geometry bytes, the TIME refusal wording and the zero-date NULL wording.

/// The one flag rule: 0 is false, 1 is true, any other number is no flag.
pub(crate) fn flag_bool(v: i128) -> Option<bool> {
    (0..=1).contains(&v).then_some(v == 1)
}

/// Whether MySQL names a column type `native` one of its spatial types.
pub(crate) fn is_spatial_native(native: &str) -> bool {
    matches!(
        native.to_ascii_lowercase().as_str(),
        "geometry"
            | "point"
            | "linestring"
            | "polygon"
            | "multipoint"
            | "multilinestring"
            | "multipolygon"
            | "geomcollection"
            | "geometrycollection"
    )
}

/// The lowercase hex of the standard WKB inside a MySQL internal geometry value (4-byte little-endian SRID, then WKB); the reason in words, ending in `remedy` for an SRID, when the value cannot be delivered as that form.
pub(crate) fn wkb_hex_of_internal(
    internal: &[u8],
    remedy: &str,
) -> std::result::Result<String, String> {
    let (srid, wkb) = match internal {
        [a, b, c, d, wkb @ ..] => (u32::from_le_bytes([*a, *b, *c, *d]), wkb),
        _ => {
            return Err(format!(
                "a spatial value of {} byte(s) is shorter than MySQL's 4-byte SRID prefix; rivet refuses rather than writing NULL",
                internal.len()
            ));
        }
    };
    if srid != 0 && seeded!("mysql-spatial-srid-dropped", false, true) {
        return Err(format!(
            "a spatial value has SRID {srid}, which the hex_wkb form cannot carry (WKB holds no SRID, and a geographic SRS stores its axes in the other order than ST_AsBinary writes them); rivet refuses rather than delivering coordinates without their SRS. {remedy}"
        ));
    }
    let well_formed =
        wkb.len() >= 5 && wkb[0] == 1 && (1..=7).contains(&wkb[1]) && wkb[2..5] == [0, 0, 0];
    if !well_formed {
        return Err(format!(
            "a spatial value does not hold little-endian WKB after its SRID (starts {}); rivet refuses rather than writing NULL",
            crate::types::hex_bytes(&wkb[..wkb.len().min(5)])
        ));
    }
    Ok(crate::types::hex_bytes(seeded!(
        "mysql-spatial-srid-prefix-kept",
        internal,
        wkb
    )))
}

/// The MySQL wording (batch and CDC) for a TIME outside one day, without a remedy.
pub(crate) fn time_outside_day(us: i64) -> String {
    format!(
        "mysql: TIME {} is outside 00:00..24:00, which a Parquet TIME cannot hold (MySQL TIME is a \
         duration up to 838:59:59).",
        fmt_micros_as_time(us)
    )
}

/// `[-]H:MM:SS.ffffff` for a message.
fn fmt_micros_as_time(us: i64) -> String {
    let (sign, a) = if us.is_negative() {
        ("-", -us)
    } else {
        ("", us)
    };
    let s = a / 1_000_000;
    format!(
        "{sign}{}:{:02}:{:02}.{:06}",
        s / 3600,
        s / 60 % 60,
        s % 60,
        a % 1_000_000
    )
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
