//! Which added columns hold a value in rows the redo has no change for, and the value.

use crate::error::Result;
use crate::source::catalog::Filled;
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::value::decode_hex;
use crate::source::oracle::cdc::cell::{ColKind, decode};
use crate::source::oracle::{OracleSource, column_grants};
use crate::sql::TableName;

/// The columns among `added` of `table` that earlier rows hold a value of: the stored value where the server kept one the login may read, else no value for a column with a default.
pub(super) fn filled_without_a_change(
    src: &mut OracleSource,
    table: TableName<'_>,
    added: &[String],
) -> Result<Vec<Filled>> {
    let readable = column_grants::answered(
        src.conn
            .query("SELECT colnum FROM sys.ecol$ WHERE 1 = 0", &[]),
    )?;
    let rows = src.query_rows(&columns_sql(table, readable))?;
    let mut filled = Vec::new();
    for row in rows {
        let cell = |i: usize| row.get(i).and_then(Option::as_deref);
        let Some(column) = cell(0).filter(|c| added.iter().any(|a| a == c)) else {
            continue;
        };
        let stored = cell(2);
        if stored.is_none() && readable && defaults_to_null(src, table, column)? {
            continue;
        }
        filled.push(Filled {
            column: column.to_string(),
            value: stored.and_then(|text| stored_value(cell(1)?, text, cell(3))),
        });
    }
    Ok(filled)
}

/// The columns of `table` with a default or a stored value: the name, the type, the value the server keeps for the rows older than the column, as its text or its bytes in hex, and the spaces that pad a CHAR.
fn columns_sql(table: TableName<'_>, readable: bool) -> String {
    let (owner, table) = crate::sql::oracle_catalog_preds(table);
    let catalog = format!(
        "FROM all_tab_cols c WHERE c.owner = {owner} AND c.table_name = {table} AND c.hidden_column = 'NO'"
    );
    if !readable {
        return format!(
            "SELECT c.column_name, c.data_type, CAST(NULL AS VARCHAR2(1)), CAST(NULL AS VARCHAR2(1)) \
             {catalog} AND c.default_length IS NOT NULL"
        );
    }
    let stored = format!(
        "SELECT c.column_name, c.data_type, c.char_used, c.char_length, c.data_length, \
                CASE WHEN DBMS_LOB.GETLENGTH(e.binarydefval) <= 2000 \
                     THEN DBMS_LOB.SUBSTR(e.binarydefval, 2000, 1) END AS raw_value \
           FROM all_tab_cols c \
           JOIN all_objects o ON o.owner = c.owner AND o.object_name = c.table_name \
                             AND o.object_type = 'TABLE' \
           LEFT JOIN sys.ecol$ e ON e.tabobj# = o.object_id AND e.colnum = c.internal_column_id \
          WHERE c.owner = {owner} AND c.table_name = {table} AND c.hidden_column = 'NO' \
            AND (c.default_length IS NOT NULL OR e.colnum IS NOT NULL)"
    );
    format!(
        "SELECT column_name, data_type, value, \
                CASE WHEN data_type NOT IN ('CHAR', 'NCHAR') THEN NULL \
                     WHEN char_used = 'B' THEN TO_CHAR(data_length - LENGTHB(value)) \
                     ELSE TO_CHAR(char_length - LENGTH(value)) END \
           FROM (SELECT column_name, data_type, char_used, char_length, data_length, \
                        CASE WHEN data_type IN ('NUMBER', 'FLOAT') \
                             THEN TO_CHAR(UTL_RAW.CAST_TO_NUMBER(raw_value), 'TM9', \
                                          'NLS_NUMERIC_CHARACTERS=''.,''') \
                             WHEN data_type IN ('VARCHAR2', 'CHAR') \
                             THEN UTL_RAW.CAST_TO_VARCHAR2(raw_value) \
                             WHEN data_type IN ('NVARCHAR2', 'NCHAR') \
                             THEN TO_CHAR(UTL_RAW.CAST_TO_NVARCHAR2(raw_value)) \
                             ELSE RAWTOHEX(raw_value) END AS value \
                   FROM ({stored}))"
    )
}

/// Whether the default of `column` is NULL itself, which leaves nothing in earlier rows.
fn defaults_to_null(src: &mut OracleSource, table: TableName<'_>, column: &str) -> Result<bool> {
    let (owner, table) = crate::sql::oracle_catalog_preds(table);
    let sql = format!(
        "SELECT data_default FROM all_tab_columns \
         WHERE owner = {owner} AND table_name = {table} AND column_name = '{}'",
        column.replace('\'', "''")
    );
    let default = src
        .query_rows(&sql)?
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten())
        .unwrap_or_default();
    Ok(["NULL", "''"]
        .iter()
        .any(|n| default.trim().eq_ignore_ascii_case(n)))
}

/// The stream's cell for a stored value of a column of `data_type`, `pad` spaces short of its CHAR.
fn stored_value(data_type: &str, text: &str, pad: Option<&str>) -> Option<RivetValue> {
    let kind = ColKind::of(data_type)?;
    if kind.is_unprinted() {
        return None;
    }
    let text = match kind {
        ColKind::Float => return sorted_float(&decode_hex(text)?),
        ColKind::Single => return sorted_single(&decode_hex(text)?),
        ColKind::Date | ColKind::Timestamp => stamp_text(&decode_hex(text)?)?,
        ColKind::TimestampTz => format!("{} +00:00", stamp_text(&decode_hex(text)?)?),
        ColKind::Text => {
            let spaces = pad.map_or(Some(0), |p| p.parse().ok())?;
            format!("{text}{}", " ".repeat(spaces))
        }
        ColKind::IntervalYm => stored_interval_ym(&decode_hex(text)?)?,
        ColKind::IntervalDs => stored_interval_ds(&decode_hex(text)?)?,
        ColKind::Number
        | ColKind::Raw
        | ColKind::Rowid
        | ColKind::StampText
        | ColKind::StampTzText
        | ColKind::RawText
        | ColKind::SingleText
        | ColKind::Clob
        | ColKind::Blob
        | ColKind::BlobText
        | ColKind::Json
        | ColKind::Bool
        | ColKind::BoolText => text.to_string(),
    };
    decode(kind, &text).ok()
}

/// Oracle's bytes of a date as the mining session prints it: century and year of an era that starts at 100, month, day, the time one ahead, and the nanoseconds of a timestamp; `None` before year 1.
fn stamp_text(raw: &[u8]) -> Option<String> {
    let at = |i: usize, less: u8| raw.get(i)?.checked_sub(less).map(u32::from);
    let year = at(0, 100)?.checked_mul(100)?.checked_add(at(1, 100)?)?;
    let nanos = match raw.get(7..11) {
        Some(n) => u32::from_be_bytes(n.try_into().ok()?),
        None => 0,
    };
    let day = chrono::NaiveDate::from_ymd_opt(year.try_into().ok()?, at(2, 0)?, at(3, 0)?)?;
    let stamp = day.and_hms_nano_opt(at(4, 1)?, at(5, 1)?, at(6, 1)?, nanos)?;
    Some(crate::types::iso_timestamp_nanos(stamp, false))
}

/// Oracle's four bytes of an interval's field, which count from -2^31.
fn interval_field(raw: &[u8]) -> Option<i64> {
    let stored = u32::from_be_bytes(raw.try_into().ok()?);
    i64::from(stored).checked_sub(1 << 31)
}

/// `fields` without their sign, and the sign of the interval they make.
fn unsigned_fields<const N: usize>(fields: [i64; N]) -> (char, [u64; N]) {
    let negative = fields.iter().any(|f| f.is_negative());
    (
        if negative { '-' } else { '+' },
        fields.map(i64::unsigned_abs),
    )
}

/// Oracle's bytes of an INTERVAL YEAR TO MONTH as LogMiner prints it: the years and the months, 60 ahead.
fn stored_interval_ym(raw: &[u8]) -> Option<String> {
    let (years, months) = raw.split_at_checked(4)?;
    let &[months] = months else { return None };
    let fields = [interval_field(years)?, i64::from(months) - 60];
    let (sign, [years, months]) = unsigned_fields(fields);
    Some(format!("{sign}{years}-{months}"))
}

/// Oracle's bytes of an INTERVAL DAY TO SECOND as LogMiner prints it: the days, the clock 60 ahead and the nanoseconds.
fn stored_interval_ds(raw: &[u8]) -> Option<String> {
    let (days, rest) = raw.split_at_checked(4)?;
    let (&[h, mi, s], nanos) = rest.split_first_chunk::<3>()?;
    let clock = |b: u8| i64::from(b) - 60;
    let fields = [
        interval_field(days)?,
        clock(h),
        clock(mi),
        clock(s),
        interval_field(nanos)?,
    ];
    let (sign, [days, h, mi, s, nanos]) = unsigned_fields(fields);
    Some(format!("{sign}{days} {h}:{mi}:{s}.{nanos:09}"))
}

/// A BINARY_DOUBLE as Oracle keeps it, its bits turned so that the bytes sort.
fn sorted_float(raw: &[u8]) -> Option<RivetValue> {
    let bits = u64::from_be_bytes(raw.try_into().ok()?);
    let positive = bits >> 63 == 1;
    Some(RivetValue::Float(f64::from_bits(if positive {
        bits ^ (1 << 63)
    } else {
        !bits
    })))
}

/// A BINARY_FLOAT as Oracle keeps it, its bits turned so that the bytes sort.
fn sorted_single(raw: &[u8]) -> Option<RivetValue> {
    let bits = u32::from_be_bytes(raw.try_into().ok()?);
    let positive = bits >> 31 == 1;
    Some(RivetValue::Float(f64::from(f32::from_bits(if positive {
        bits ^ (1 << 31)
    } else {
        !bits
    }))))
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::oracle::added_columns::stored_value;

    /// The bytes Oracle 23ai shows in `sys.ecol$` read as the value the column was added with.
    #[test]
    fn a_stored_value_reads_as_the_declared_default() {
        let at = |h: u32, nanos: u32| {
            chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
                .and_then(|d| d.and_hms_nano_opt(h, 4, 5, nanos))
                .map(RivetValue::DateTime)
        };
        let text = |t: &str| Some(RivetValue::Bytes(t.as_bytes().to_vec()));
        for (data_type, stored, pad, want) in [
            ("NUMBER", "-7.25", None, text("-7.25")),
            ("NUMBER", "7", None, Some(RivetValue::Int(7))),
            ("CHAR", "ab", Some("3"), text("ab   ")),
            ("VARCHAR2", "ab", None, text("ab")),
            (
                "TIMESTAMP(9)",
                "787C0102040506075BCD15",
                None,
                at(3, 123_456_789),
            ),
            (
                "TIMESTAMP(3) WITH TIME ZONE",
                "787C01020105061DCD6500173C",
                None,
                at(0, 500_000_000),
            ),
            ("DATE", "787C0102040506", None, at(3, 0)),
            ("DATE", "3564010101", None, None),
            ("RAW", "00FF", None, Some(RivetValue::Bytes(vec![0, 255]))),
            (
                "BINARY_FLOAT",
                "BFC00000",
                None,
                Some(RivetValue::Float(1.5)),
            ),
            (
                "BINARY_FLOAT",
                "403FFFFF",
                None,
                Some(RivetValue::Float(-1.5)),
            ),
            (
                "BINARY_DOUBLE",
                "BFF8000000000000",
                None,
                Some(RivetValue::Float(1.5)),
            ),
            (
                "BINARY_DOUBLE",
                "4046666666666665",
                None,
                Some(RivetValue::Float(-0.1)),
            ),
            (
                "INTERVAL YEAR(3) TO MONTH",
                "7FFFFFF439",
                None,
                text("P-12Y-3M"),
            ),
            (
                "INTERVAL DAY(9) TO SECOND(9)",
                "80000007403F3E9DCD6500",
                None,
                text("P7DT4H3M2.500000S"),
            ),
            (
                "INTERVAL DAY(3) TO SECOND(9)",
                "7FFFFFFB38393A78A432EB",
                None,
                text("P-5DT-4H-3M-2.123456789S"),
            ),
            ("INTERVAL DAY(3) TO SECOND(9)", "7FFFFFFB38", None, None),
            ("INTERVAL YEAR(3) TO MONTH", "7FFFFFF43939", None, None),
            ("ROWID", "00011DEC010000970000", None, None),
            ("CLOB", "0078", None, None),
            ("BOOLEAN", "01", None, None),
            ("BLOB", "00FF", None, None),
        ] {
            assert_eq!(
                stored_value(data_type, stored, pad),
                want,
                "{data_type} {stored}"
            );
        }
    }
}
