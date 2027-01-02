//! A printed value as rivet delivers it, spelled as the batch export spells it.

use crate::error::{Result, codes};
use crate::source::cdc::value::{CellFix, CellRefusal, RivetValue, WireLabels, decode_hex};
use crate::source::postgres::td_line::utf8_len;
use crate::source::postgres::{arrow_convert, date_text};
use anyhow::OrCode as _;
use arrow::datatypes::DataType;

/// What a PostgreSQL change stream does to a captured cell: a uuid in a text column printed as the server prints it, and a printed array of `numeric` read as a list where its column is one.
pub(crate) const CELL_RULES: crate::source::cdc::value::CellRules =
    crate::source::cdc::value::CellRules {
        fix: fix_of,
        reprints: |native| native.eq_ignore_ascii_case("uuid"),
        text: server_text,
        text_is_utf8: false,
    };

/// The fix of the cells of a column built as `built_as`.
fn fix_of(
    _event: &crate::source::cdc::ChangeEvent,
    _column: &crate::types::TypeMapping,
    built_as: &DataType,
) -> Option<Box<dyn CellFix>> {
    if is_decimal_list(built_as) {
        return Some(Box::new(NumericArray));
    }
    None
}

/// Whether a column is built as a list of decimals.
fn is_decimal_list(built_as: &DataType) -> bool {
    matches!(built_as, DataType::List(item) if matches!(item.data_type(), DataType::Decimal128(..)))
}

/// Reads the server's text of a `numeric` array, which carries no scale, for a column the catalog gives one.
struct NumericArray;

impl CellFix for NumericArray {
    /// The elements of a printed one-dimensional array; any other cell stays for the list builder to refuse.
    fn apply_cell(
        &self,
        _row: usize,
        v: &RivetValue,
        _wire: Option<&WireLabels>,
        _table: &str,
    ) -> std::result::Result<RivetValue, CellRefusal> {
        let listed = if let RivetValue::Bytes(text) = v {
            std::str::from_utf8(text).ok().and_then(numeric_elements)
        } else {
            None
        };
        Ok(listed.map_or_else(|| v.clone(), RivetValue::Array))
    }

    /// A `numeric` array holds no date.
    fn nulled_a_date(&self, _input: &RivetValue, _out: &RivetValue) -> bool {
        false
    }
}

/// The elements of a one-dimensional `numeric` array the server printed, its own lower bound left out.
fn numeric_elements(text: &str) -> Option<Vec<RivetValue>> {
    let unbounded = text.trim_start_matches(|c| c != '{');
    parse_pg_array_literal("numeric", unbounded)
}

/// The 16 bytes of a uuid as the server prints them, every other cell untouched.
fn server_text(v: crate::source::cdc::value::RivetValue) -> crate::source::cdc::value::RivetValue {
    match v {
        RivetValue::Bytes(b) => match <[u8; 16]>::try_from(b.as_slice()) {
            Ok(u) => seeded!(
                "cdc-uuid-text-one-spelling",
                RivetValue::Bytes(b),
                RivetValue::Bytes(crate::types::uuid36(&u).into_bytes())
            ),
            Err(_) => RivetValue::Bytes(b),
        },
        v @ (RivetValue::Null
        | RivetValue::Bool(_)
        | RivetValue::Int(_)
        | RivetValue::UInt(_)
        | RivetValue::Float(_)
        | RivetValue::DateTime(_)
        | RivetValue::TimeMicros(_)
        | RivetValue::TimeNanos(_)
        | RivetValue::Array(_)) => v,
    }
}

/// Whether batch delivers an array of this catalog type as the server's text, which CDC then keeps as the raw literal.
pub(super) fn array_is_server_text(oid: u32, elem_typtype: &str) -> bool {
    let server_text = match postgres::types::Type::from_oid(oid) {
        Some(t) => arrow_convert::pg_server_text(&t),
        None => elem_typtype != "e",
    };
    server_text && !seeded!("cdc-array-text-parsed-as-list", true, false)
}

/// Map a `test_decoding` `(type, value)` to a typed [`RivetValue`].
pub(super) fn map_pg_value(typ: &str, val: &str, quoted: bool) -> Option<RivetValue> {
    if !quoted && val == "null" {
        return Some(RivetValue::Null);
    }
    if let Some(inner) = typ.strip_suffix("[]") {
        if !array_elem_is_listed(inner) {
            return Some(RivetValue::Bytes(val.as_bytes().to_vec()));
        }
        return Some(parse_pg_array_literal(inner, val).map_or_else(
            || RivetValue::Bytes(val.as_bytes().to_vec()),
            RivetValue::Array,
        ));
    }
    if is_vector(typ) && seeded!("pg-cdc-vector-refused", false, true) {
        let items = val
            .split_whitespace()
            .map(|n| n.parse().ok().map(RivetValue::Int));
        return items.collect::<Option<_>>().map(RivetValue::Array);
    }
    let t = typ;
    if t == "integer" || t == "bigint" || t == "smallint" || t == "oid" {
        return val.parse::<i64>().ok().map(RivetValue::Int);
    }
    if t == "boolean" {
        return seeded!(
            "cdc-boolean-text-defaults-to-false",
            Some(RivetValue::Bool(val == "t" || val == "true")),
            pg_bool_text(val).map(RivetValue::Bool)
        );
    }
    if t == "double precision" || t == "real" {
        return val.parse::<f64>().ok().map(RivetValue::Float);
    }
    if t.starts_with("timestamp") {
        return parse_pg_timestamp(val);
    }
    if t == "time" || t == "time without time zone" {
        return parse_pg_time_micros(val).map(RivetValue::TimeMicros);
    }
    if t == "interval" {
        return Some(
            parse_pg_interval(val)
                .map(|(months, days, us)| {
                    RivetValue::Bytes(
                        crate::source::interval_iso::pg_interval_to_iso8601(months, days, us)
                            .into_bytes(),
                    )
                })
                .unwrap_or_else(|| RivetValue::Bytes(val.as_bytes().to_vec())),
        );
    }
    if t == "date" {
        return chrono::NaiveDate::parse_from_str(&date_text::signed_year(val), "%Y-%m-%d")
            .ok()
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map(RivetValue::DateTime);
    }
    if t == "uuid" {
        return decode_hex(&val.replace('-', ""))
            .filter(|b| b.len() == 16)
            .map(RivetValue::Bytes);
    }
    if t == "bit" || t == "bit varying" {
        return seeded!(
            "cdc-bit-literal-delivered-as-server-text",
            Some(val),
            val.strip_prefix("B'").and_then(|v| v.strip_suffix('\''))
        )
        .map(|bits| RivetValue::Bytes(bits.as_bytes().to_vec()));
    }
    if t == "bytea" {
        let hex = val.strip_prefix("\\x").and_then(decode_hex);
        return seeded!(
            "cdc-bytea-non-hex-delivered-as-text",
            Some(RivetValue::Bytes(
                hex.unwrap_or_else(|| val.as_bytes().to_vec())
            )),
            hex.map(RivetValue::Bytes)
        );
    }
    Some(RivetValue::Bytes(val.as_bytes().to_vec()))
}

/// The columns a catalog read lists as `[name, value, oid, type label, element typtype]`, `value` the server's text of the one value its unwritten rows hold and null when each row has its own.
pub(in crate::source::postgres) fn held_defaults(
    json: &str,
) -> Result<Vec<crate::source::catalog::Filled>> {
    type Listed = (String, Option<String>, u32, String, Option<String>);
    let listed: Vec<Listed> =
        serde_json::from_str(json).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    Ok(listed
        .into_iter()
        .map(
            |(column, text, oid, label, elem)| crate::source::catalog::Filled {
                column,
                value: text.and_then(|text| held_cell(&text, oid, &label, elem.as_deref())),
            },
        )
        .collect())
}

/// The server's text of a value as the stream reads a cell of its type.
fn held_cell(text: &str, oid: u32, label: &str, elem: Option<&str>) -> Option<RivetValue> {
    if elem.is_some_and(|elem| array_is_server_text(oid, elem)) {
        return map_pg_value("text", text, true);
    }
    match label {
        "bit" | "bit varying" => map_pg_value(label, &format!("B'{text}'"), true),
        _ => map_pg_value(label, text, true),
    }
}

/// Whether the type is one of the catalog's vectors.
pub(super) fn is_vector(typ: &str) -> bool {
    crate::source::postgres::wire_types::VECTORS
        .iter()
        .any(|t| t.name() == typ)
}

/// The boolean a `test_decoding` boolean cell spells: the decoder's `true`/`false` or the server's `t`/`f`; any other text is not a boolean.
fn pg_bool_text(val: &str) -> Option<bool> {
    ["t", "true"]
        .contains(&val)
        .then_some(true)
        .or_else(|| ["f", "false"].contains(&val).then_some(false))
}

/// True when an array of `inner` becomes a CDC list column; a `numeric` array travels as the server's own literal text.
fn array_elem_is_listed(inner: &str) -> bool {
    !inner.starts_with("numeric")
}

/// Parse a PG array literal (`{alpha,"with,comma","he said \"hi\"",NULL}`) into element values, mapped through [`map_pg_value`] with the element type.
pub(super) fn parse_pg_array_literal(inner_type: &str, val: &str) -> Option<Vec<RivetValue>> {
    let body = val.strip_prefix('{')?.strip_suffix('}')?;
    if body.is_empty() {
        return Some(Vec::new());
    }
    let b = body.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i <= b.len() {
        if b.get(i) == Some(&b'"') {
            let mut elem = String::new();
            i += 1;
            while let Some(&c) = b.get(i).filter(|c| **c != b'"') {
                let escaped = b.get(i + 1).filter(|_| c == b'\\');
                let start = i + usize::from(escaped.is_some());
                i = (start + utf8_len(*escaped.unwrap_or(&c))).min(b.len());
                elem.push_str(body.get(start..i)?);
            }
            i += 1;
            out.push(map_pg_value(inner_type, &elem, true)?);
            if b.get(i) == Some(&b',') {
                i += 1;
            } else {
                break;
            }
        } else if b.get(i) == Some(&b'{') {
            return None;
        } else {
            let rest = body.get(i..)?;
            let tok = rest.split(',').next().unwrap_or(rest);
            let end = i + tok.len();
            out.push(if tok == "NULL" {
                RivetValue::Null
            } else {
                map_pg_value(inner_type, tok, false)?
            });
            if end == body.len() {
                break;
            }
            i = end + 1;
        }
    }
    Some(out)
}

/// Parse "HH:MM:SS[.ffffff]" into microseconds since midnight.
pub(super) fn parse_pg_time_micros(val: &str) -> Option<i64> {
    let (hms, frac) = match val.split_once('.') {
        Some((h, f)) => (h, f),
        None => (val, ""),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some()
        || !(0..24).contains(&h)
        || !(0..60).contains(&m)
        || !(0..60).contains(&s)
    {
        return None;
    }
    let us: i64 = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").get(..6)?.parse().ok()?
    };
    Some((h * 3600 + m * 60 + s) * 1_000_000 + us)
}

/// Parse PostgreSQL's `postgres`-style interval text rendering.
pub(super) fn parse_pg_interval(val: &str) -> Option<(i32, i32, i64)> {
    let (mut months, mut days, mut micros) = (0i32, 0i32, 0i64);
    let mut tokens = val.split_whitespace().peekable();
    while let Some(tok) = tokens.next() {
        if tok.contains(':') {
            let (sign, rest) = match tok.strip_prefix('-') {
                Some(r) => (-1i64, r),
                None => (1i64, tok),
            };
            let t = parse_pg_time_micros_unbounded(rest)?;
            micros = t.checked_mul(sign)?;
            continue;
        }
        let n: i32 = tok.parse().ok()?;
        match tokens.next()? {
            u if u.starts_with("year") => months = months.checked_add(n.checked_mul(12)?)?,
            u if u.starts_with("mon") => months = months.checked_add(n)?,
            u if u.starts_with("day") => days = days.checked_add(n)?,
            _ => return None,
        }
    }
    Some((months, days, micros))
}

/// As [`parse_pg_time_micros`] but without the 24h bound — an interval's time component may exceed a day (e.g.
pub(super) fn parse_pg_time_micros_unbounded(val: &str) -> Option<i64> {
    let (hms, frac) = match val.split_once('.') {
        Some((h, f)) => (h, f),
        None => (val, ""),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let us: i64 = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").get(..6)?.parse().ok()?
    };
    let secs = h
        .checked_mul(3600)?
        .checked_add(m.checked_mul(60)?)?
        .checked_add(s)?;
    secs.checked_mul(1_000_000)?.checked_add(us)
}

/// Parse a PostgreSQL timestamp rendering (`YYYY-MM-DD HH:MM:SS[.ffffff][±TZ][ BC]`).
pub(super) fn parse_pg_timestamp(val: &str) -> Option<RivetValue> {
    let v = date_text::signed_year(val.trim_end());
    let v = v.as_ref();
    for fmt in ["%Y-%m-%d %H:%M:%S%.f%#z", "%Y-%m-%d %H:%M:%S%#z"] {
        if let Ok(dt) = chrono::DateTime::parse_from_str(v, fmt) {
            return Some(RivetValue::DateTime(dt.naive_utc()));
        }
    }
    let naive = v.trim_end_matches('Z');
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(naive, fmt) {
            return Some(RivetValue::DateTime(dt));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::postgres::cdc::cell::{
        array_elem_is_listed, array_is_server_text, map_pg_value, parse_pg_array_literal,
        parse_pg_timestamp,
    };

    /// A date or timestamp before year 1 or past year 9999 reads as the instant the batch export delivers.
    #[test]
    fn a_far_year_reads_as_its_instant() {
        let at = |y: i32, m: u32, d: u32| {
            let day = chrono::NaiveDate::from_ymd_opt(y, m, d).unwrap();
            Some(RivetValue::DateTime(day.and_hms_opt(0, 0, 0).unwrap()))
        };
        for (typ, text, want) in [
            ("date", "0044-03-15 BC", at(-43, 3, 15)),
            ("date", "0001-12-31 BC", at(0, 12, 31)),
            ("date", "12024-02-29", at(12024, 2, 29)),
            ("date", "2024-02-29", at(2024, 2, 29)),
            (
                "timestamp without time zone",
                "0044-03-15 00:00:00 BC",
                at(-43, 3, 15),
            ),
            (
                "timestamp with time zone",
                "0044-03-15 00:00:00+00 BC",
                at(-43, 3, 15),
            ),
            (
                "timestamp with time zone",
                "12024-02-29 02:00:00+02",
                at(12024, 2, 29),
            ),
            ("timestamp without time zone", "infinity", None),
            ("date", "BC", None),
        ] {
            assert_eq!(map_pg_value(typ, text, true), want, "{typ} {text}");
        }
    }

    /// A catalog vector is a list of integers, empty or not; under a declared text it stays the server's text.
    #[test]
    fn a_vector_is_a_list_of_its_integers() {
        let ints = |v: &[i64]| {
            Some(RivetValue::Array(
                v.iter().map(|i| RivetValue::Int(*i)).collect(),
            ))
        };
        assert_eq!(
            map_pg_value("int2vector", "1 -2 32767", true),
            ints(&[1, -2, 32767])
        );
        assert_eq!(
            map_pg_value("oidvector", "4294967295", true),
            ints(&[4_294_967_295])
        );
        assert_eq!(map_pg_value("oidvector", "", true), ints(&[]));
        assert_eq!(
            map_pg_value("int2vector", "null", false),
            Some(RivetValue::Null)
        );
        assert_eq!(map_pg_value("int2vector", "1 x", true), None);
    }

    #[test]
    fn parse_pg_array_backslash_before_multibyte_does_not_panic() {
        let got = parse_pg_array_literal("text", "{\"a\\éb\"}").expect("must parse, not panic");
        assert_eq!(
            got.len(),
            1,
            "one element decoded from the escaped multibyte"
        );
        for lit in ["{\"\\🎉\"}", "{\"x\\é\"}", "{\"a\",\"\\é\"}", "{\"z\\"] {
            let _ = parse_pg_array_literal("text", lit);
        }
    }

    #[test]
    fn map_pg_value_non_ascii_uuid_bytea_never_panics() {
        let _ = map_pg_value("uuid", "€€€€€€€€€€€€€€€€€€", false);
        let _ = map_pg_value("bytea", "\\x€€", false);
        assert_eq!(map_pg_value("uuid", "not-hex", false), None);
    }

    /// A numeric array keeps the server's literal; an integer array parses.
    /// A catalog array is kept as the server's text exactly when batch delivers it as server text.
    #[test]
    fn an_array_is_server_text_where_batch_delivers_it_so() {
        use postgres::types::Type;
        for (t, elem, want) in [
            (Type::INET_ARRAY, "b", true),
            (Type::MONEY_ARRAY, "b", true),
            (Type::INT4_ARRAY, "b", false),
            (Type::TEXT_ARRAY, "b", false),
        ] {
            assert_eq!(array_is_server_text(t.oid(), elem), want, "{t}");
        }
        assert!(array_is_server_text(900_001, "c"), "a composite array");
        assert!(array_is_server_text(900_002, "b"), "a user base type array");
        assert!(
            !array_is_server_text(900_003, "e"),
            "an enum array stays a list"
        );
    }

    /// The printed text of a `numeric` array is read as its elements under a list of decimals alone; an array of arrays and another cell stay as read.
    #[test]
    fn a_printed_numeric_array_is_read_as_a_list_for_a_list_column_only() {
        use arrow::datatypes::{DataType, Field};
        let list = |item| DataType::List(Field::new("item", item, true).into());
        let line = "table public.t: INSERT: n[numeric[]]:'{1.50}'";
        let event = crate::source::postgres::cdc::decode::parse_test_decoding(
            "0/10",
            line,
            &Default::default(),
        );
        let event = event.unwrap().unwrap();
        let digits = std::collections::HashMap::from([("n".to_string(), (10, 2))]);
        let column = crate::source::postgres::arrow_convert::pg_type_mapping(
            "n",
            &postgres::types::Type::NUMERIC_ARRAY,
            &Default::default(),
            Some(&digits),
        );
        let column = column.unwrap();
        let fix = |built: DataType| {
            (crate::source::postgres::cdc::cell::CELL_RULES.fix)(&event, &column, &built)
        };
        for other in [DataType::Utf8, list(DataType::Int32)] {
            assert!(fix(other.clone()).is_none(), "{other:?}");
        }
        let fix = fix(list(DataType::Decimal128(10, 2))).unwrap();
        let text = |t: &str| RivetValue::Bytes(t.as_bytes().to_vec());
        let read = |v: &RivetValue| fix.apply_cell(0, v, None, "t").unwrap();
        let elements = RivetValue::Array(vec![text("1.50"), RivetValue::Null, text("NaN")]);
        assert_eq!(read(&text("{1.50,NULL,NaN}")), elements);
        assert_eq!(read(&text("[0:2]={1.50,NULL,NaN}")), elements);
        assert_eq!(read(&text("{}")), RivetValue::Array(Vec::new()));
        for kept in [
            text("{{1},{2}}"),
            text("[1:1][1:1]={{1}}"),
            text("x"),
            RivetValue::Null,
        ] {
            assert_eq!(read(&kept), kept);
            assert!(!fix.nulled_a_date(&kept, &RivetValue::Null));
        }
    }

    #[test]
    fn an_unlisted_array_keeps_the_servers_own_literal() {
        assert_eq!(
            map_pg_value("numeric[]", "{1.50,2}", false),
            Some(RivetValue::Bytes(b"{1.50,2}".to_vec()))
        );
        assert_eq!(
            map_pg_value("integer[]", "{1,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Int(1),
                RivetValue::Null
            ]))
        );
    }

    /// An infinite date or timestamp inside an array leaves the literal whole, so the sink refuses the cell by name.
    #[test]
    fn an_infinite_element_keeps_the_array_literal_whole() {
        for (typ, lit) in [
            ("date[]", "{2024-01-01,infinity}"),
            ("timestamp without time zone[]", "{\"-infinity\"}"),
        ] {
            assert_eq!(
                map_pg_value(typ, lit, false),
                Some(RivetValue::Bytes(lit.as_bytes().to_vec())),
                "{typ}"
            );
        }
    }

    /// A `numeric` array keeps travelling as the server's literal text; every other element type is parsed.
    #[test]
    fn array_elem_is_listed_excludes_only_numeric() {
        for inner in ["date", "text", "integer", "uuid", "bytea", "tstzrange"] {
            assert!(array_elem_is_listed(inner), "{inner}");
        }
        assert!(!array_elem_is_listed("numeric"));
    }

    /// A bit or bit varying cell loses the decoder's `B'..'` wrapper and keeps the server's text; any other shape is unrepresentable.
    #[test]
    fn a_bit_literal_is_unwrapped_to_the_servers_text() {
        for (typ, lit, text) in [
            ("bit", "B'110'", "110"),
            ("bit varying", "B'10101'", "10101"),
            ("bit varying", "B''", ""),
            ("bit", "B'1'", "1"),
        ] {
            assert_eq!(
                map_pg_value(typ, lit, false),
                Some(RivetValue::Bytes(text.as_bytes().to_vec())),
                "{typ} {lit}"
            );
        }
        assert_eq!(map_pg_value("bit", "110", false), None);
        assert_eq!(map_pg_value("bit", "null", false), Some(RivetValue::Null));
    }

    #[test]
    fn timestamptz_offset_is_data_not_decoration() {
        use chrono::NaiveDate;
        let cases = [
            ("2024-06-15 12:00:00+09", (2024, 6, 15, 3, 0, 0, 0)),
            ("2024-06-14 22:00:00-05", (2024, 6, 15, 3, 0, 0, 0)),
            (
                "2024-06-15 08:30:00.123456+05:30",
                (2024, 6, 15, 3, 0, 0, 123_456),
            ),
            ("2024-06-15 03:00:00+00", (2024, 6, 15, 3, 0, 0, 0)),
        ];
        for (rendered, (y, mo, d, h, mi, s, us)) in cases {
            let expected = NaiveDate::from_ymd_opt(y, mo, d)
                .unwrap()
                .and_hms_micro_opt(h, mi, s, us)
                .unwrap();
            assert_eq!(
                parse_pg_timestamp(rendered),
                Some(RivetValue::DateTime(expected)),
                "offset must convert to the UTC instant for {rendered:?}"
            );
        }
    }
}
