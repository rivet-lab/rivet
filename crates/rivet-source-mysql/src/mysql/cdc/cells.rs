//! A binlog value as rivet delivers it, spelled as the batch export spells it.

use crate::source::cdc::value::RivetValue;
use mysql::binlog::value::BinlogValue;

/// What a MySQL change stream does to a captured cell: the wire fixes, and a date in a text column printed as the batch prints it.
pub(crate) const CELL_RULES: crate::source::cdc::value::CellRules =
    crate::source::cdc::value::CellRules {
        fix: crate::mysql::cell_fix::column_fix,
        reprints: is_date_type,
        text: batch_text,
        text_is_utf8: true,
    };

/// Whether the native type is a DATE or a DATETIME, which a text column takes without a cell fix.
fn is_date_type(native: &str) -> bool {
    let n = native.to_ascii_lowercase();
    n == "date" || n.starts_with("datetime")
}

/// A date or datetime as the batch export's text of it, every other cell untouched.
fn batch_text(v: crate::source::cdc::value::RivetValue) -> crate::source::cdc::value::RivetValue {
    use chrono::{Datelike, Timelike};
    match v {
        RivetValue::DateTime(d) => {
            seeded!(
                "cdc-timestamp-text-is-the-batch-text",
                RivetValue::DateTime(d),
                RivetValue::Bytes(
                    crate::types::mysql_datetime_text(
                        (d.year(), d.month(), d.day()),
                        (d.hour(), d.minute(), d.second()),
                        d.nanosecond() / 1_000,
                    )
                    .into_bytes()
                )
            )
        }
        v @ (RivetValue::Null
        | RivetValue::Bool(_)
        | RivetValue::Int(_)
        | RivetValue::UInt(_)
        | RivetValue::Float(_)
        | RivetValue::TimeMicros(_)
        | RivetValue::TimeNanos(_)
        | RivetValue::Bytes(_)
        | RivetValue::Array(_)) => v,
    }
}

/// Decode a binlog row's cells to typed [`RivetValue`]s (structural — no string reparse of temporals).
pub(super) fn render_row(r: mysql::binlog::row::BinlogRow) -> (Vec<RivetValue>, Vec<usize>) {
    let mut undecodable = Vec::new();
    let vals = r
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, bv)| match binlog_value_to_rivet(bv) {
            Some(v) => v,
            None => {
                undecodable.push(i);
                RivetValue::Null
            }
        })
        .collect();
    (vals, undecodable)
}

/// `None` ⇒ this cell has no faithful representation.
pub(in crate::mysql) fn binlog_value_to_rivet(bv: &BinlogValue<'_>) -> Option<RivetValue> {
    match bv {
        BinlogValue::Value(v) => Some(crate::mysql::cell_fix::cell_of(v)),
        BinlogValue::Jsonb(j) => match serde_json::Value::try_from(j.clone()) {
            Ok(json) => Some(RivetValue::Bytes(mysql_style_json(&json).into_bytes())),
            Err(_) => None,
        },
        diff @ BinlogValue::JsonDiff(_) => {
            Some(RivetValue::Bytes(format!("{diff:?}").into_bytes()))
        }
    }
}

/// A JSON double as MySQL prints it: plain digits up to 15 places either side of the point, else an exponent with no plus sign.
fn mysql_json_double(v: f64) -> String {
    let scientific = format!("{v:e}");
    let point = scientific
        .split_once('e')
        .and_then(|(_, exp)| exp.parse::<i32>().ok())
        .map_or(1, |exp| exp + 1);
    if !(-14..=15).contains(&point) {
        return scientific;
    }
    let plain = v.to_string();
    if plain.contains('.') {
        plain
    } else {
        format!("{plain}.0")
    }
}

/// Serialise with MySQL's own JSON text: its spacing and its doubles.
fn mysql_style_json(v: &serde_json::Value) -> String {
    struct MySqlFmt;
    impl serde_json::ser::Formatter for MySqlFmt {
        fn begin_array_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if !first {
                w.write_all(b", ")?;
            }
            Ok(())
        }
        fn begin_object_key<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if !first {
                w.write_all(b", ")?;
            }
            Ok(())
        }
        fn begin_object_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
        ) -> std::io::Result<()> {
            w.write_all(b": ")
        }
        fn write_f64<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            value: f64,
        ) -> std::io::Result<()> {
            let text = seeded!(
                "mysql-cdc-json-double-respelled",
                serde_json::Value::from(value).to_string(),
                mysql_json_double(value)
            );
            w.write_all(text.as_bytes())
        }
    }
    let mut out = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut out, MySqlFmt);
    use serde::Serialize as _;
    if v.serialize(&mut ser).is_err() {
        return v.to_string();
    }
    String::from_utf8(out).unwrap_or_else(|_| v.to_string())
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::cells::{is_date_type, mysql_style_json};

    /// Only a DATE or a DATETIME of any precision is a date type.
    #[test]
    fn a_date_type_is_a_date_or_a_datetime() {
        for (native, want) in [
            ("DATE", true),
            ("datetime", true),
            ("datetime(6)", true),
            ("timestamp", false),
            ("time", false),
        ] {
            assert_eq!(is_date_type(native), want, "{native}");
        }
    }

    /// A JSON double prints as MySQL prints it in a query, so the stream and the batch export hold one text.
    #[test]
    fn a_json_double_prints_as_mysql_prints_it() {
        for (value, want) in [
            (1.5, "1.5"),
            (1.0, "1.0"),
            (0.0, "0.0"),
            (-2.0, "-2.0"),
            (1e14, "100000000000000.0"),
            (1e15, "1e15"),
            (1e-7, "0.0000001"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            (18446744073709551616.0, "1.8446744073709552e19"),
        ] {
            assert_eq!(
                mysql_style_json(&serde_json::json!([value])),
                format!("[{want}]")
            );
        }
    }
}
