//! A binlog value as rivet delivers it, spelled as the batch export spells it.

use crate::mysql::cdc::json_text::{json_text, updated_json_text};
use crate::mysql::cdc::rows_event::RenderedImage;
use crate::source::cdc::value::RivetValue;
use mysql::binlog::row::BinlogRow;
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

/// The two images of a changed row as typed [`RivetValue`]s, each with the positions no decoder read; a partial JSON update is read over the image before it.
pub(super) fn render_images(
    before: Option<BinlogRow>,
    after: Option<BinlogRow>,
) -> [RenderedImage; 2] {
    let [before, after] = [before, after].map(|row| row.map(BinlogRow::unwrap));
    let arity = after.as_ref().map(Vec::len);
    let after = after.map(|cells| {
        let whole = before.as_deref().filter(|b| Some(b.len()) == arity);
        render(cells.into_iter().enumerate().map(|(i, cell)| match cell {
            BinlogValue::JsonDiff(diffs) => match whole.and_then(|b| b.get(i)) {
                Some(BinlogValue::Jsonb(document)) => {
                    updated_json_text(document, &diffs).map(RivetValue::Bytes)
                }
                Some(BinlogValue::Value(_) | BinlogValue::JsonDiff(_)) | None => None,
            },
            cell @ (BinlogValue::Value(_) | BinlogValue::Jsonb(_)) => binlog_value_to_rivet(cell),
        }))
    });
    [
        before.map(|cells| render(cells.into_iter().map(binlog_value_to_rivet))),
        after,
    ]
}

/// The values of an image, NULL at each position that has none, and those positions.
fn render(cells: impl Iterator<Item = Option<RivetValue>>) -> (Vec<RivetValue>, Vec<usize>) {
    let mut undecodable = Vec::new();
    let values = cells
        .enumerate()
        .map(|(i, cell)| {
            cell.unwrap_or_else(|| {
                undecodable.push(i);
                RivetValue::Null
            })
        })
        .collect();
    (values, undecodable)
}

/// `None` ⇒ this cell has no faithful representation.
pub(in crate::mysql) fn binlog_value_to_rivet(bv: BinlogValue<'_>) -> Option<RivetValue> {
    match bv {
        BinlogValue::Value(v) => Some(crate::mysql::cell_fix::cell_of(v)),
        BinlogValue::Jsonb(document) => json_text(document).map(RivetValue::Bytes),
        BinlogValue::JsonDiff(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::cells::is_date_type;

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
}
