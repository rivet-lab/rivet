//! What the binlog hands over in another shape than a batch export reads: one fix per column type, applied before the column is built.

use arrow::datatypes::{DataType, TimeUnit};
use chrono::NaiveDate;

use crate::mysql::retyped::{Retyped, retyped};
use crate::mysql::wire::{is_spatial_native, time_outside_day, wkb_hex_of_internal};
use crate::source::cdc::ChangeEvent;
use crate::source::cdc::value::{
    CellFix, CellRefusal, FixRefusal, RivetValue, WireLabels, is_text,
};
use crate::types::TypeMapping;

/// MySQL's text of the zero date, which a TIMESTAMP of epoch 0 stands for.
const ZERO_DATE: &[u8] = b"0000-00-00 00:00:00.000000";

/// Map a MySQL driver value to `RivetValue` — structurally, no string reparse.
pub(crate) fn cell_of(v: &mysql::Value) -> RivetValue {
    use mysql::Value;
    match v {
        Value::NULL => RivetValue::Null,
        Value::Int(i) => RivetValue::Int(*i),
        Value::UInt(u) => RivetValue::UInt(*u),
        #[expect(clippy::as_conversions)]
        Value::Float(f) => RivetValue::Float(*f as f64),
        Value::Double(d) => RivetValue::Float(*d),
        Value::Date(y, mo, d, h, mi, s, us) => {
            let (y, mo, d) = (i32::from(*y), u32::from(*mo), u32::from(*d));
            let (h, mi, s) = (u32::from(*h), u32::from(*mi), u32::from(*s));
            NaiveDate::from_ymd_opt(y, mo, d)
                .and_then(|date| date.and_hms_micro_opt(h, mi, s, *us))
                .map_or_else(
                    || {
                        let text = crate::types::mysql_datetime_text((y, mo, d), (h, mi, s), *us);
                        RivetValue::Bytes(text.into_bytes())
                    },
                    RivetValue::DateTime,
                )
        }
        Value::Time(neg, days, h, mi, s, us) => {
            #[expect(clippy::as_conversions)]
            let micros =
                ((*days as i64 * 86_400 + *h as i64 * 3_600 + *mi as i64 * 60 + *s as i64)
                    * 1_000_000)
                    + *us as i64;
            RivetValue::TimeMicros(if *neg { -micros } else { micros })
        }
        Value::Bytes(b) => RivetValue::Bytes(b.clone()),
    }
}

/// The fix of `ev`'s cells of the column `m` built as `dt`.
pub(crate) fn column_fix(
    ev: &ChangeEvent,
    m: &TypeMapping,
    dt: &DataType,
) -> Option<Box<dyn CellFix>> {
    let fix = typed_fix(ev, m, dt)?;
    Some(Box::new(fix))
}

/// The fix of `ev`'s cell of `column`: by the type the cell was written under where the event names it, else by the column's type now (`native`).
fn fix_at(ev: &ChangeEvent, column: &str, native: &str) -> Option<MysqlCellFix> {
    let now = mysql_cell_fix(native);
    let written = ev
        .image_names
        .iter()
        .zip(ev.image_types.iter())
        .find_map(|(n, t)| t.get(n.iter().position(|n| n == column)?));
    match seeded!("mysql-cdc-cell-read-by-the-catalog-type", None, written) {
        Some(t) => {
            let then = MysqlCellFix::by_written(mysql_cell_fix(t), now.as_ref());
            match retyped(t, native, then.clone())
                .filter(|_| seeded!("cdc-retyped-cell-lands-as-written", false, true))
            {
                Some(r) => Some(MysqlCellFix::Retyped(Box::new(r))),
                None => then,
            }
        }
        None => now,
    }
}

/// [`fix_at`] for the column `m` built as `dt`: what a batch export of it takes, and for a BIT or an ENUM the column no longer is, what the server's own conversion gives: the number, and the index in an integer column.
fn typed_fix(ev: &ChangeEvent, m: &TypeMapping, dt: &DataType) -> Option<MysqlCellFix> {
    let fix = fix_at(ev, &m.column_name, &m.source_native_type)?;
    let MysqlCellFix::Retyped(r) = fix else {
        return for_mapping(fix, m, dt);
    };
    let then = r.then.clone().and_then(|fix| for_mapping(fix, m, dt));
    Some(MysqlCellFix::Retyped(Box::new(r.followed_by(then))))
}

/// `fix` as the column `m` built as `dt` takes it.
fn for_mapping(fix: MysqlCellFix, m: &TypeMapping, dt: &DataType) -> Option<MysqlCellFix> {
    let kind = std::mem::discriminant(&fix);
    let now = mysql_cell_fix(&m.source_native_type);
    let altered = now.is_none_or(|now| std::mem::discriminant(&now) != kind);
    if altered && matches!(fix, MysqlCellFix::BitUint) {
        return Some(fix);
    }
    if altered && matches!(fix, MysqlCellFix::EnumLabels(_)) && dt.is_integer() {
        return None;
    }
    fix.for_column(dt, &m.delivery)
}

/// MySQL binlog cell quirks, keyed by the column's NATIVE type (the binlog row image is type-blind at decode time).
#[derive(Clone, Debug)]
pub(crate) enum MysqlCellFix {
    /// TIMESTAMP arrives as `"epoch[.micros]"` TEXT — parse to the UTC instant, the zero date to NULL.
    TimestampEpoch,
    /// A TIMESTAMP under a text column: the UTC instant, the zero date as MySQL's own text of it.
    TimestampEpochText,
    /// BIT(1) arrives as one raw byte — any set bit ⇒ true.
    BitBool,
    /// BIT(n>1) arrives as big-endian raw bytes — widen to u64.
    BitUint,
    /// YEAR arrives as its text rendering ("2024").
    YearText,
    /// Signed MEDIUMINT arrives WITHOUT 24-bit sign extension (the binlog stores 3 bytes.
    MediumIntSign,
    /// ENUM arrives as its 1-based index; mapped to the label the declaration holds, 0 is the empty string.
    EnumLabels(Labels),
    /// SET arrives as its little-endian bitmask; rendered as the members comma-joined in declaration order.
    SetLabels(Labels),
    /// BINARY(n): the driver right-trims trailing NULs.
    BinaryPad(usize),
    /// DATE and DATETIME arrive as MySQL's text when it holds a zero or partial date; written as NULL.
    ZeroDate,
    /// FLOAT is read as a double; a text column takes the shortest text of the single it holds, as the batch export does.
    SingleText,
    /// TIME is a duration up to 838:59:59; one outside a day is refused with the batch's MySQL wording.
    TimeOfDay,
    /// A spatial column arrives as MySQL's internal bytes (SRID prefix, then WKB); delivered as the batch's `hex_wkb` text.
    HexWkb,
    /// The cell was written before its column's type was altered: what MySQL made of it, then the fix the value takes.
    Retyped(Box<Retyped>),
}

/// The remedy of an SRID refusal in a stream, which has no query to select the WKB and the SRID in.
fn stream_srid_remedy() -> String {
    format!(
        "A stream has no query to select ST_AsBinary(col) in: declare the column `binary` in `columns:` to carry MySQL's internal bytes, or leave the column out of the capture, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// The fix (if any) for a MySQL column, from its native type.
pub(crate) fn mysql_cell_fix(native: &str) -> Option<MysqlCellFix> {
    let n = native.to_ascii_lowercase();
    if n.starts_with("timestamp") {
        return Some(MysqlCellFix::TimestampEpoch);
    }
    if n.starts_with("date") {
        return Some(MysqlCellFix::ZeroDate);
    }
    if n.starts_with("float") {
        return Some(MysqlCellFix::SingleText);
    }
    if n == "bit(1)" {
        return Some(MysqlCellFix::BitBool);
    }
    if n.starts_with("bit(") || n == "bit" {
        return Some(MysqlCellFix::BitUint);
    }
    if n == "year" || n.starts_with("year(") {
        return Some(MysqlCellFix::YearText);
    }
    if (n == "mediumint" || n.starts_with("mediumint(")) && !n.contains("unsigned") {
        return Some(MysqlCellFix::MediumIntSign);
    }
    if n == "time" || n.starts_with("time(") {
        return Some(MysqlCellFix::TimeOfDay);
    }
    if is_spatial_native(&n) && seeded!("cdc-mysql-spatial-cell-unconverted", false, true) {
        return Some(MysqlCellFix::HexWkb);
    }
    if n.starts_with("enum(") {
        return Some(MysqlCellFix::EnumLabels(parse_enum_labels(native)));
    }
    if n.starts_with("set(") {
        return Some(MysqlCellFix::SetLabels(parse_enum_labels(native)));
    }
    if let Some(width) = n
        .strip_prefix("binary(")
        .and_then(|r| r.strip_suffix(')'))
        .and_then(|w| w.parse::<usize>().ok())
    {
        return Some(MysqlCellFix::BinaryPad(width));
    }
    None
}

/// The labels of an ENUM or SET declaration, or why one is unreadable.
type Labels = Result<Vec<String>, String>;

/// Labels from `enum('a','b','it''s')` as `append_unescaped` writes them, in declaration order.
pub(crate) fn parse_enum_labels(native: &str) -> Labels {
    let Some(start) = native.find('(') else {
        return Ok(Vec::new());
    };
    let end = native.rfind(')').unwrap_or(native.len());
    let Some(inner) = native.get(start..end) else {
        return Ok(Vec::new());
    };
    let mut labels = Vec::new();
    let mut chars = inner.chars().peekable();
    let mut prev = ',';
    while let Some(c) = chars.next() {
        if c != '\'' {
            prev = c;
            continue;
        }
        let hex = prev == 'x';
        let mut label = String::new();
        loop {
            match chars.next() {
                Some('\'') if chars.peek() == Some(&'\'') => {
                    chars.next();
                    label.push('\'');
                }
                Some('\'') | None => break,
                Some('\\') if seeded!("mysql-enum-label-escapes-unread", false, true) => {
                    match chars.peek() {
                        Some('\\') => {
                            chars.next();
                            label.push('\\');
                        }
                        Some('n') => {
                            chars.next();
                            label.push('\n');
                        }
                        Some('r') => {
                            chars.next();
                            label.push('\r');
                        }
                        Some('0') => {
                            chars.next();
                            label.push('\0');
                        }
                        _ => label.push('\\'),
                    }
                }
                Some(other) => label.push(other),
            }
        }
        if hex {
            return Err(hex_refusal(labels.len() + 1, &label));
        }
        labels.push(label);
    }
    Ok(labels)
}

/// Why label `n`, written by MySQL as the hex literal `x'digits'`, has no reading.
fn hex_refusal(n: usize, digits: &str) -> String {
    format!(
        "cannot be read: the column declares label {n} as the hex literal x'{digits}', which MySQL writes without zero padding, so the label's bytes cannot be recovered from the catalog"
    )
}

/// Whether `text` is a MySQL date text (`YYYY-MM-DD…`) of a day no calendar has: a zero, partial or invalid date.
fn is_no_calendar_day(text: &[u8]) -> bool {
    std::str::from_utf8(text)
        .ok()
        .and_then(|t| t.get(..10))
        .is_some_and(|day| {
            day.bytes().enumerate().all(|(i, b)| match i {
                4 | 7 => b == b'-',
                _ => b.is_ascii_digit(),
            }) && NaiveDate::parse_from_str(day, "%Y-%m-%d").is_err()
        })
}

impl MysqlCellFix {
    /// The fix of a cell written under a type whose fix is `written` into a column whose catalog type has the fix `now`.
    fn by_written(written: Option<Self>, now: Option<&Self>) -> Option<Self> {
        use MysqlCellFix as F;
        let unread = || {
            Err("cannot be read: the column is not an ENUM or SET of that kind now, and the binlog's table map lists no labels in a character set rivet reads".to_string())
        };
        match (written, now) {
            (Some(w), Some(now)) if std::mem::discriminant(&w) == std::mem::discriminant(now) => {
                Some(now.clone())
            }
            (Some(F::BitBool | F::BitUint), Some(F::BitBool)) => Some(F::BitBool),
            (Some(F::BitBool), _) => Some(F::BitUint),
            (Some(F::ZeroDate), now) => {
                matches!(now, Some(F::TimestampEpoch)).then_some(F::ZeroDate)
            }
            (Some(F::EnumLabels(_)), _) => Some(F::EnumLabels(unread())),
            (Some(F::SetLabels(_)), _) => Some(F::SetLabels(unread())),
            (Some(w), _) => Some(w),
            (
                None,
                Some(
                    F::Retyped(_)
                    | F::TimestampEpoch
                    | F::BitBool
                    | F::BitUint
                    | F::MediumIntSign
                    | F::SetLabels(_)
                    | F::TimestampEpochText
                    | F::SingleText
                    | F::HexWkb,
                )
                | None,
            ) => None,
            (
                None,
                Some(
                    now @ (F::ZeroDate
                    | F::YearText
                    | F::TimeOfDay
                    | F::EnumLabels(_)
                    | F::BinaryPad(_)),
                ),
            ) => Some(now.clone()),
        }
    }

    /// The fix a column of type `dt` takes, or `None` where the wire value is already what a batch export delivers.
    pub(crate) fn for_column(
        self,
        dt: &DataType,
        delivery: &crate::types::Delivery,
    ) -> Option<Self> {
        let raw = is_text(dt) || *dt == DataType::Binary;
        let applies = match &self {
            MysqlCellFix::TimeOfDay => seeded!(
                "mysql-cdc-time-remedy-names-the-batch-cast",
                true,
                matches!(dt, DataType::Time64(TimeUnit::Microsecond))
            ),
            MysqlCellFix::HexWkb => {
                *delivery == crate::types::Delivery::Text(crate::types::TextForm::HexWkb)
            }
            MysqlCellFix::SingleText => {
                is_text(dt) && seeded!("mysql-cdc-float-text-is-the-double", false, true)
            }
            MysqlCellFix::BitBool | MysqlCellFix::BitUint => {
                !raw || seeded!("mysql-cdc-bit-text-is-the-number", true, false)
            }
            MysqlCellFix::ZeroDate => {
                !is_text(dt) || seeded!("mysql-cdc-zero-date-text-nulled", true, false)
            }
            MysqlCellFix::TimestampEpoch
                if is_text(dt) && seeded!("mysql-cdc-zero-date-text-nulled", false, true) =>
            {
                return Some(MysqlCellFix::TimestampEpochText);
            }
            MysqlCellFix::TimestampEpoch
            | MysqlCellFix::TimestampEpochText
            | MysqlCellFix::YearText
            | MysqlCellFix::MediumIntSign
            | MysqlCellFix::EnumLabels(_)
            | MysqlCellFix::SetLabels(_)
            | MysqlCellFix::BinaryPad(_) => true,
            MysqlCellFix::Retyped(r) => {
                let then = r.then.clone().and_then(|t| t.for_column(dt, delivery));
                let r = r.as_ref().clone().followed_by(then);
                return Some(MysqlCellFix::Retyped(Box::new(r)));
            }
        };
        applies.then_some(self)
    }

    /// ENUM and SET cells against `labels`, or the refusal for a declaration that has none; every other cell passes through.
    fn apply_labels(
        &self,
        labels: std::result::Result<&[String], &str>,
        v: &RivetValue,
    ) -> Result<RivetValue, FixRefusal> {
        use RivetValue as V;
        Ok(match (self, v) {
            (MysqlCellFix::EnumLabels(_), V::Int(i)) => {
                enum_label(labels.map_err(label_refusal)?, *i)?
            }
            (MysqlCellFix::EnumLabels(_), V::UInt(u)) => enum_label(
                labels.map_err(label_refusal)?,
                i64::try_from(*u).unwrap_or(i64::MAX),
            )?,
            (MysqlCellFix::SetLabels(_), V::Bytes(b)) if b.len() <= 8 => {
                let mut word = [0u8; 8];
                word.iter_mut().zip(b).for_each(|(d, s)| *d = *s);
                set_labels(labels.map_err(label_refusal)?, u64::from_le_bytes(word))
            }
            (MysqlCellFix::SetLabels(_), V::Int(i)) =>
            {
                #[expect(clippy::as_conversions)]
                set_labels(labels.map_err(label_refusal)?, *i as u64)
            }
            (MysqlCellFix::SetLabels(_), V::UInt(u)) => {
                set_labels(labels.map_err(label_refusal)?, *u)
            }
            (_, other) => other.clone(),
        })
    }

    /// [`Self::apply`] with the labels `wire` carries from the event's binlog table map: listed labels replace the catalog's, an unlisted column refuses a label the catalog spelled with `?`.
    pub(crate) fn apply_with(
        &self,
        v: &RivetValue,
        wire: Option<&WireLabels>,
        table: &str,
    ) -> Result<RivetValue, FixRefusal> {
        let (Some(wire), MysqlCellFix::EnumLabels(_) | MysqlCellFix::SetLabels(_)) = (wire, self)
        else {
            return self.apply(v);
        };
        if seeded!("mysql-enum-4byte-label-wire-unread", true, false) {
            return self.apply(v);
        }
        let Some(listed) = &wire.labels else {
            let out = self.apply(v)?;
            #[expect(clippy::wildcard_enum_match_arm)]
            return match &out {
                RivetValue::Bytes(b)
                    if b.contains(&b'?')
                        && seeded!("mysql-enum-unlisted-label-delivered", false, true) =>
                {
                    Err(unlisted_refusal(table, &wire.column))
                }
                _ => Ok(out),
            };
        };
        self.apply_labels(Ok(listed), v)
    }

    /// The value the typed column needs for wire value `v`, or why the wire value has no reading.
    pub(crate) fn apply(&self, v: &RivetValue) -> Result<RivetValue, FixRefusal> {
        use RivetValue as V;
        Ok(match (self, v) {
            (_, V::Null) => V::Null,
            (MysqlCellFix::Retyped(r), _) => {
                let now = r.bring(v)?;
                match &r.then {
                    Some(then) => then.apply(&now)?,
                    None => now,
                }
            }
            (MysqlCellFix::TimestampEpochText, V::Bytes(b)) if epoch_text(b) == Some((0, 0)) => {
                V::Bytes(ZERO_DATE.to_vec())
            }
            (MysqlCellFix::TimestampEpoch | MysqlCellFix::TimestampEpochText, V::Bytes(b)) => {
                match epoch_text(b) {
                    Some((0, 0)) => V::Null,
                    Some((secs, micros)) => chrono::DateTime::from_timestamp(secs, micros * 1_000)
                        .map(|dt| V::DateTime(dt.naive_utc()))
                        .ok_or("is past the range of a timestamp")?,
                    None => return Err("is not a binlog TIMESTAMP (epoch seconds text)".into()),
                }
            }
            (MysqlCellFix::ZeroDate, V::Bytes(b)) if is_no_calendar_day(b) => V::Null,
            (MysqlCellFix::SingleText, V::Float(f)) => {
                let single: f32 = f
                    .to_string()
                    .parse()
                    .map_err(|_not_a_number| "is not a FLOAT")?;
                V::Bytes(single.to_string().into_bytes())
            }
            (MysqlCellFix::BitBool, V::Bytes(b)) => V::Bool(b.iter().any(|x| *x != 0)),
            (MysqlCellFix::BitBool, V::Int(i)) => V::Bool(*i != 0),
            (MysqlCellFix::BitBool, V::UInt(u)) => V::Bool(*u != 0),
            (MysqlCellFix::BitUint, V::Bytes(b)) if b.len() <= 8 =>
            {
                #[expect(clippy::as_conversions)]
                V::UInt(b.iter().fold(0u64, |acc, x| (acc << 8) | *x as u64))
            }
            (MysqlCellFix::YearText, V::Bytes(b)) => {
                let y = std::str::from_utf8(b)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or("is not a YEAR")?;
                V::Int(if y == 1900 { 0 } else { y })
            }
            (MysqlCellFix::MediumIntSign, V::Int(i)) if *i >= (1 << 23) => V::Int(*i - (1 << 24)),
            (MysqlCellFix::MediumIntSign, V::UInt(u)) => {
                #[expect(clippy::as_conversions)]
                let i = *u as i64;
                V::Int(if i >= (1 << 23) { i - (1 << 24) } else { i })
            }
            (MysqlCellFix::EnumLabels(labels) | MysqlCellFix::SetLabels(labels), _) => {
                self.apply_labels(labels.as_deref().map_err(String::as_str), v)?
            }
            (MysqlCellFix::TimeOfDay, V::TimeMicros(us)) if !crate::types::is_time_of_day(*us) => {
                return Err(FixRefusal {
                    reason: seeded!(
                        "mysql-cdc-time-remedy-names-the-batch-cast",
                        format!(
                            "{} Cast it in a query, e.g. TIME_TO_SEC(col) or CAST(col AS CHAR)",
                            time_outside_day(*us)
                        ),
                        format!(
                            "{} A stream has no query to cast it in: declare the column `string` in \
                             `columns:` to carry it as text, or leave the column out of the capture, \
                             then: {}",
                            time_outside_day(*us),
                            crate::source::cdc::checkpoint_identity::RECOVER
                        )
                    ),
                    code: Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE),
                    by_value: false,
                });
            }
            (MysqlCellFix::HexWkb, V::Bytes(b)) => {
                match wkb_hex_of_internal(b, &stream_srid_remedy()) {
                    Ok(hex) => V::Bytes(hex.into_bytes()),
                    Err(reason) => {
                        return Err(FixRefusal {
                            reason,
                            code: Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE),
                            by_value: false,
                        });
                    }
                }
            }
            (MysqlCellFix::BinaryPad(w), V::Bytes(b)) => {
                let mut p = b.clone();
                p.resize(p.len().max(*w), 0);
                V::Bytes(p)
            }
            (_, other) => other.clone(),
        })
    }
}

/// `"secs[.frac]"` binlog TIMESTAMP text as (seconds, microseconds).
pub(crate) fn epoch_text(b: &[u8]) -> Option<(i64, u32)> {
    let s = std::str::from_utf8(b).ok()?;
    let (sec, frac) = s.split_once('.').unwrap_or((s, ""));
    let micros = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").get(..6)?.parse().ok()?
    };
    Some((sec.parse().ok()?, micros))
}

/// The cell refusal of an ENUM or SET label that has no reading, coded and with the remedy no `columns:` override can replace.
fn label_refusal(why: impl Into<String>) -> FixRefusal {
    FixRefusal {
        reason: format!(
            "{}. A `columns:` override does not carry the label either: leave the column out of the capture, then: {}",
            why.into(),
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
        code: Some(crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED),
        by_value: false,
    }
}

/// The refusal of a label the catalog spells with `?` when the table map carries no labels to read it from.
fn unlisted_refusal(table: &str, column: &str) -> FixRefusal {
    label_refusal(format!(
        "cannot be read: the catalog prints a character outside the Basic Multilingual Plane as '?', so a label of `{table}`.`{column}` holding '?' cannot be told from the stored label, and this binlog's table map carries no ENUM or SET labels to read it from. The table map carries them only under `binlog_row_metadata = FULL` (`SET PERSIST binlog_row_metadata = FULL;`, MySQL 8.0.1 or later)"
    ))
}

fn set_labels(labels: &[String], mask: u64) -> RivetValue {
    let joined = labels
        .iter()
        .enumerate()
        .filter(|(i, _)| mask & (1 << i) != 0)
        .map(|(_, l)| l.as_str())
        .collect::<Vec<_>>()
        .join(",");
    RivetValue::Bytes(joined.into_bytes())
}

/// The label of 1-based ENUM index `idx`; 0 is MySQL's invalid-value sentinel `''`, past the list is refused.
fn enum_label(labels: &[String], idx: i64) -> Result<RivetValue, FixRefusal> {
    if idx <= 0 {
        return Ok(RivetValue::Bytes(Vec::new()));
    }
    #[expect(clippy::as_conversions)]
    labels
        .get(idx as usize - 1)
        .map(|l| RivetValue::Bytes(l.clone().into_bytes()))
        .ok_or_else(|| label_refusal(format!("is past the column's {} ENUM labels", labels.len())))
}

impl CellFix for MysqlCellFix {
    /// [`Self::apply_with`] for the cell of `row`, a refusal carrying its row and value.
    fn apply_cell(
        &self,
        row: usize,
        v: &RivetValue,
        wire: Option<&WireLabels>,
        table: &str,
    ) -> Result<RivetValue, CellRefusal> {
        self.apply_with(v, wire, table)
            .map_err(|r| CellRefusal::refused(row, v, r))
    }

    /// Whether the fix wrote NULL over a held `input` date: the zero or partial date a MySQL column cannot hand on.
    fn nulled_a_date(&self, input: &RivetValue, out: &RivetValue) -> bool {
        if let MysqlCellFix::Retyped(r) = self {
            return r.then.as_ref().is_some_and(|t| t.nulled_a_date(input, out));
        }
        seeded!(
            "mysql-zero-date-count-misses-a-class",
            matches!(self, MysqlCellFix::TimestampEpoch),
            matches!(self, MysqlCellFix::ZeroDate | MysqlCellFix::TimestampEpoch)
        ) && matches!(out, RivetValue::Null)
            && !matches!(input, RivetValue::Null)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::cdc;
    use crate::source::cdc::value::build_column;

    /// A built column, or the run error of the refused cell.
    fn build(
        col: &str,
        dt: &DataType,
        cells: &[Option<&RivetValue>],
    ) -> anyhow::Result<arrow::array::ArrayRef> {
        build_column(dt, cells).map_err(|r| r.into_error(col, dt, false))
    }

    #[test]
    fn enum_labels_unicode_and_escapes_parse_exactly() {
        assert_eq!(
            parse_enum_labels(
                "enum('\u{43f}\u{440}\u{438}\u{432}\u{435}\u{442}','\u{43c}\u{438}\u{440}')"
            )
            .unwrap(),
            vec![
                "\u{43f}\u{440}\u{438}\u{432}\u{435}\u{442}".to_string(),
                "\u{43c}\u{438}\u{440}".to_string()
            ]
        );
        assert_eq!(
            parse_enum_labels("enum('it''s','a')").unwrap(),
            vec!["it's".to_string(), "a".to_string()]
        );
        assert_eq!(parse_enum_labels("enum(").unwrap(), Vec::<String>::new());
        assert_eq!(
            parse_enum_labels("enum('ok'").unwrap(),
            vec!["ok".to_string()]
        );
        assert_eq!(parse_enum_labels("garbage").unwrap(), Vec::<String>::new());
    }

    /// The text `native`'s ENUM label `idx` (1-based) is written as, or the refusal.
    fn enum_text(native: &str, idx: i64) -> Result<String, FixRefusal> {
        let fix = mysql_cell_fix(native).expect(native);
        match fix.apply(&RivetValue::Int(idx))? {
            RivetValue::Bytes(b) => Ok(String::from_utf8(b).unwrap()),
            other @ (RivetValue::Null
            | RivetValue::Bool(_)
            | RivetValue::Int(_)
            | RivetValue::UInt(_)
            | RivetValue::Float(_)
            | RivetValue::DateTime(_)
            | RivetValue::TimeMicros(_)
            | RivetValue::TimeNanos(_)
            | RivetValue::Array(_)) => panic!("{other:?}"),
        }
    }

    /// The text `native`'s SET members in `mask` are written as.
    fn set_text(native: &str, mask: u64) -> String {
        let fix = mysql_cell_fix(native).expect(native);
        match fix.apply(&RivetValue::UInt(mask)).unwrap() {
            RivetValue::Bytes(b) => String::from_utf8(b).unwrap(),
            other @ (RivetValue::Null
            | RivetValue::Bool(_)
            | RivetValue::Int(_)
            | RivetValue::UInt(_)
            | RivetValue::Float(_)
            | RivetValue::DateTime(_)
            | RivetValue::TimeMicros(_)
            | RivetValue::TimeNanos(_)
            | RivetValue::Array(_)) => panic!("{other:?}"),
        }
    }

    #[test]
    fn every_append_unescaped_escape_is_reversed_in_an_enum_label() {
        let native = r"enum('C:\\temp','a\nb','c\rd','n\0z','it''s','lit\\n','e\\','\\\\','\\''x')";
        let want = [
            "C:\\temp", "a\nb", "c\rd", "n\0z", "it's", "lit\\n", "e\\", "\\\\", "\\'x",
        ];
        for (i, w) in want.iter().enumerate() {
            assert_eq!(
                enum_text(native, i64::try_from(i).unwrap() + 1).unwrap(),
                *w,
                "label {}",
                i + 1
            );
        }
    }

    #[test]
    fn labels_without_an_escape_and_malformed_lists_read_as_before() {
        let native =
            "enum('a','b,c','(d)','','\u{43f}\u{440}\u{438}\u{432}\u{435}\u{442}','it''s')";
        let want = [
            "a",
            "b,c",
            "(d)",
            "",
            "\u{43f}\u{440}\u{438}\u{432}\u{435}\u{442}",
            "it's",
        ];
        for (i, w) in want.iter().enumerate() {
            assert_eq!(
                enum_text(native, i64::try_from(i).unwrap() + 1).unwrap(),
                *w,
                "label {}",
                i + 1
            );
        }
        assert_eq!(enum_text("enum('ok'", 1).unwrap(), "ok");
        assert!(enum_text("enum(", 1).is_err());
        assert_eq!(enum_text(r"enum('a\qb','c\')", 1).unwrap(), r"a\qb");
        assert_eq!(enum_text(r"enum('a\qb','c\')", 2).unwrap(), "c\\");
        assert_eq!(enum_text("enum('a','b')", 0).unwrap(), "");
        assert!(mysql_cell_fix("garbage").is_none());
    }

    #[test]
    fn a_set_of_more_than_eight_members_reads_its_second_byte() {
        let native = "set('m1','m2','m3','m4','m5','m6','m7','m8','m9','m10')";
        let fix = mysql_cell_fix(native).expect(native);
        match fix.apply(&RivetValue::Bytes(vec![0x01, 0x02])).unwrap() {
            RivetValue::Bytes(b) => assert_eq!(String::from_utf8(b).unwrap(), "m1,m10"),
            other @ (RivetValue::Null
            | RivetValue::Bool(_)
            | RivetValue::Int(_)
            | RivetValue::UInt(_)
            | RivetValue::Float(_)
            | RivetValue::DateTime(_)
            | RivetValue::TimeMicros(_)
            | RivetValue::TimeNanos(_)
            | RivetValue::Array(_)) => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_set_value_of_more_than_eight_bytes_is_not_truncated_into_a_mask() {
        let native = "set('m1','m2','m3','m4','m5','m6','m7','m8','m9','m10')";
        let fix = mysql_cell_fix(native).expect(native);
        let nine = vec![0x01, 0, 0, 0, 0, 0, 0, 0, 0xff];
        match fix.apply(&RivetValue::Bytes(nine.clone())).unwrap() {
            RivetValue::Bytes(b) => assert_eq!(b, nine),
            other @ (RivetValue::Null
            | RivetValue::Bool(_)
            | RivetValue::Int(_)
            | RivetValue::UInt(_)
            | RivetValue::Float(_)
            | RivetValue::DateTime(_)
            | RivetValue::TimeMicros(_)
            | RivetValue::TimeNanos(_)
            | RivetValue::Array(_)) => panic!("{other:?}"),
        }
    }

    #[test]
    fn every_hex_label_is_refused_because_its_digits_are_unpadded() {
        for (native, idx, n, digits) in [
            ("enum(x'12f09f9a80','a')", 1, 1, "12f09f9a80"),
            ("enum(x'f09f9a80a','a')", 1, 1, "f09f9a80a"),
            ("enum('a',x'5ff')", 1, 2, "5ff"),
            ("enum('a',x'e9')", 2, 2, "e9"),
            ("enum('a','b',x'ff')", 1, 3, "ff"),
            ("set(x'1f0','b')", 1, 1, "1f0"),
        ] {
            let fix = mysql_cell_fix(native).expect(native);
            let err = fix.apply(&RivetValue::Int(idx)).unwrap_err();
            let want = format!(
                "cannot be read: the column declares label {n} as the hex literal x'{digits}', which MySQL writes without zero padding, so the label's bytes cannot be recovered from the catalog"
            );
            assert!(
                err.reason
                    .starts_with(&format!("{want}. A `columns:` override")),
                "{native}: {}",
                err.reason
            );
            assert_eq!(
                err.code.map(|c| c.id),
                Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED"),
                "{native}"
            );
        }
    }

    #[test]
    fn an_enum_label_refusal_is_the_cell_refusal_with_or_without_a_columns_override() {
        for (native, idx, cause) in [
            ("enum(x'12f09f9a80','a')", 2, "without zero padding"),
            ("enum('a','b')", 3, "past the column's 2 ENUM labels"),
        ] {
            let err = enum_text(native, idx).unwrap_err();
            for overridden in [false, true] {
                let e = CellRefusal::refused(3, &RivetValue::Int(idx), err.clone()).into_error(
                    "status",
                    &DataType::Utf8,
                    overridden,
                );
                let msg = format!("{e:#}");
                assert_eq!(
                    crate::error::code_of(&e).map(|c| c.id),
                    Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED"),
                    "{native} overridden={overridden}: {msg}"
                );
                assert!(
                    msg.contains("column 'status'")
                        && msg.contains(cause)
                        && msg.contains("leave the column out of the capture, then: Re-baseline")
                        && !msg.contains("correct or drop"),
                    "{native} overridden={overridden}: {msg}"
                );
            }
        }
    }

    fn wire(column: &str, labels: Option<&[&str]>) -> WireLabels {
        WireLabels {
            column: column.into(),
            labels: labels.map(|l| l.iter().map(|s| s.to_string()).collect()),
        }
    }

    fn fix_of(native: &str) -> MysqlCellFix {
        mysql_cell_fix(native).expect(native)
    }

    fn text(v: RivetValue) -> String {
        match v {
            RivetValue::Bytes(b) => String::from_utf8(b).unwrap(),
            other @ (RivetValue::Null
            | RivetValue::Bool(_)
            | RivetValue::Int(_)
            | RivetValue::UInt(_)
            | RivetValue::Float(_)
            | RivetValue::DateTime(_)
            | RivetValue::TimeMicros(_)
            | RivetValue::TimeNanos(_)
            | RivetValue::Array(_)) => panic!("{other:?}"),
        }
    }

    /// An insert that names no column and no type.
    fn change_event() -> cdc::ChangeEvent {
        cdc::ChangeEvent {
            op: cdc::ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: None,
            position: cdc::Position::new(serde_json::json!({})),
            committed: true,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// Under a `bool` override a signed MEDIUMINT is refused by its sign-extended value and a BIT(n>1) as a number, while a BIT(1) is the flag.
    #[test]
    fn a_boolean_column_reads_the_fixed_cell() {
        let flags = |native: &str, wire: RivetValue| {
            let cell = mysql_cell_fix(native).unwrap().apply(&wire).unwrap();
            build("v", &DataType::Boolean, &[Some(&cell)])
        };
        for (native, wire, named) in [
            ("mediumint", RivetValue::UInt(16_777_215), "\"-1\" (row 0)"),
            ("bit(8)", RivetValue::Bytes(vec![5]), "\"5\" (row 0)"),
        ] {
            let err = flags(native, wire).unwrap_err();
            let code = Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE);
            assert_eq!(crate::error::code_of(&err), code, "{native}");
            assert!(format!("{err:#}").contains(named), "{err:#}");
        }
        for bit in [0, 1] {
            let got = flags("bit(1)", RivetValue::Bytes(vec![bit])).unwrap();
            let want = arrow::array::BooleanArray::from(vec![bit == 1]);
            assert_eq!(got.as_ref(), &want as &dyn arrow::array::Array);
        }
    }

    /// The written type is asked where the event names it for that column, the catalog's type where it does not.
    #[test]
    fn the_fix_of_a_cell_follows_the_type_its_event_names() {
        let ev = |types: Option<&[&str]>| cdc::ChangeEvent {
            image_names: Some(vec!["a".to_string(), "b".to_string()].into()),
            image_types: types.map(|t| t.iter().map(|t| t.to_string()).collect()),
            ..change_event()
        };
        let signs = |ev: &cdc::ChangeEvent, column: &str, native: &str| {
            fix_at(ev, column, native).map(|f| f.apply(&RivetValue::Int(16_777_215)).ok())
        };
        let minus_one = Some(Some(RivetValue::Int(-1)));
        let written = ev(Some(&["int", "mediumint"]));
        assert_eq!(signs(&written, "b", "bigint"), minus_one);
        assert_eq!(signs(&written, "a", "mediumint"), None);
        assert_eq!(signs(&written, "c", "mediumint"), minus_one);
        assert_eq!(signs(&ev(None), "a", "mediumint"), minus_one);
        assert_eq!(signs(&ev(None), "a", "bigint"), None);
    }

    /// A cell of a BIT or an ENUM the column no longer is lands as the server converts it; a column that still is one takes what a batch export does.
    #[test]
    fn a_cell_of_a_retyped_bit_or_enum_lands_as_the_server_converts_it() {
        let fixes = |written: &str, now: &str, dt: DataType| {
            let ev = cdc::ChangeEvent {
                image_names: Some(vec!["c".to_string()].into()),
                image_types: Some([written.to_string()].into_iter().collect()),
                ..change_event()
            };
            let m = crate::types::TypeMapping {
                column_name: "c".into(),
                source_native_type: now.into(),
                rivet_type: crate::types::RivetType::Text,
                arrow_type: Some(dt.clone()),
                fidelity: crate::types::TypeFidelity::Exact,
                nullable: true,
                warnings: Vec::new(),
                delivery: crate::types::Delivery::Native,
                refusal: None,
                once_probed_as: None,
            };
            typed_fix(&ev, &m, &dt).is_some()
        };
        let on = "enum('on')";
        for (written, now, dt, want) in [
            ("bit(8)", "varchar(16)", DataType::Utf8, true),
            ("bit(1)", "varchar(16)", DataType::Utf8, true),
            ("bit(8)", "bit(8)", DataType::Utf8, false),
            ("bit(1)", "bit(1)", DataType::Utf8, false),
            ("bit(8)", "bit(8)", DataType::UInt64, true),
            (on, "int", DataType::Int64, false),
            (on, "varchar(16)", DataType::Utf8, true),
            (on, on, DataType::Int64, true),
            ("float", "varchar(16)", DataType::Utf8, true),
            ("double", "float", DataType::Utf8, false),
            ("datetime", "varchar(16)", DataType::Utf8, true),
        ] {
            assert_eq!(
                fixes(written, now, dt.clone()),
                want,
                "{written} {now} {dt:?}"
            );
        }
    }

    /// A cell is fixed by the type it was written under, with the catalog's labels and widths only where the column still has a type of that kind.
    #[test]
    fn a_cell_is_fixed_by_the_type_it_was_written_under() {
        let read = |written: &str, now: &str, v: RivetValue| match MysqlCellFix::by_written(
            mysql_cell_fix(written),
            mysql_cell_fix(now).as_ref(),
        ) {
            Some(fix) => fix.apply(&v).ok(),
            None => Some(v),
        };
        let text = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        for (written, now, v, want) in [
            (
                "mediumint",
                "bigint",
                RivetValue::Int(16_777_215),
                Some(RivetValue::Int(-1)),
            ),
            (
                "mediumint",
                "mediumint",
                RivetValue::Int(16_777_215),
                Some(RivetValue::Int(-1)),
            ),
            (
                "int",
                "mediumint",
                RivetValue::Int(5),
                Some(RivetValue::Int(5)),
            ),
            (
                "bit(8)",
                "int",
                RivetValue::Bytes(vec![5]),
                Some(RivetValue::UInt(5)),
            ),
            (
                "bit(1)",
                "int",
                RivetValue::Bytes(vec![1]),
                Some(RivetValue::UInt(1)),
            ),
            (
                "bit(8)",
                "bit(1)",
                RivetValue::Bytes(vec![1]),
                Some(RivetValue::Bool(true)),
            ),
            (
                "bit(1)",
                "bit(1)",
                RivetValue::Bytes(vec![1]),
                Some(RivetValue::Bool(true)),
            ),
            ("varchar", "set('a','b')", text("a,b"), Some(text("a,b"))),
            ("varchar", "timestamp", text("2024"), Some(text("2024"))),
            (
                "varchar",
                "binary(3)",
                text("a"),
                Some(RivetValue::Bytes(vec![b'a', 0, 0])),
            ),
            (
                "binary(3)",
                "varbinary(9)",
                text("a"),
                Some(RivetValue::Bytes(vec![b'a', 0, 0])),
            ),
            (
                "datetime",
                "varchar(9)",
                RivetValue::Bytes(ZERO_DATE.to_vec()),
                Some(RivetValue::Bytes(ZERO_DATE.to_vec())),
            ),
            (
                "datetime",
                "timestamp",
                RivetValue::Bytes(ZERO_DATE.to_vec()),
                Some(RivetValue::Null),
            ),
            ("enum()", "enum('x')", RivetValue::Int(1), Some(text("x"))),
            ("enum()", "varchar(9)", RivetValue::Int(1), None),
            ("set()", "varchar(9)", RivetValue::Bytes(vec![1]), None),
        ] {
            assert_eq!(read(written, now, v), want, "{written} read as {now}");
        }
        let at = read("timestamp", "varchar(9)", text("1704164645"));
        assert!(matches!(at, Some(RivetValue::DateTime(_))), "{at:?}");
    }

    #[test]
    fn listed_wire_labels_replace_the_catalog_labels_of_an_enum_and_a_set() {
        let grin = "\u{1F600}";
        let e = fix_of("enum('a','?','b')");
        let w = wire("status", Some(&["a", grin, "b"]));
        for (idx, want) in [(0, ""), (1, "a"), (2, grin), (3, "b")] {
            let got = e.apply_with(&RivetValue::Int(idx), Some(&w), "orders");
            assert_eq!(text(got.unwrap()), want, "enum index {idx}");
        }
        assert_eq!(
            text(
                e.apply_with(&RivetValue::UInt(2), Some(&w), "orders")
                    .unwrap()
            ),
            grin
        );
        let s = fix_of("set('x','?','z')");
        let w = wire("tags", Some(&["x", grin, "z"]));
        for (mask, want) in [(0, ""), (2, grin), (3, "x,\u{1F600}"), (7, "x,\u{1F600},z")] {
            let got = s.apply_with(&RivetValue::Bytes(vec![mask]), Some(&w), "orders");
            assert_eq!(text(got.unwrap()), want, "set mask {mask}");
            let got = s.apply_with(&RivetValue::UInt(u64::from(mask)), Some(&w), "orders");
            assert_eq!(text(got.unwrap()), want, "set uint mask {mask}");
        }
    }

    #[test]
    fn listed_wire_labels_are_the_labels_even_when_the_catalog_declares_another_count() {
        let e = fix_of("enum('a','?')");
        let w = wire("status", Some(&["a", "\u{1F600}", "c"]));
        let got = e.apply_with(&RivetValue::Int(3), Some(&w), "orders");
        assert_eq!(text(got.unwrap()), "c");
        let past = e.apply_with(&RivetValue::Int(4), Some(&w), "orders");
        assert!(
            past.unwrap_err()
                .reason
                .contains("is past the column's 3 ENUM labels")
        );
    }

    #[test]
    fn an_unlisted_column_refuses_a_label_the_catalog_spelled_with_a_question_mark() {
        let e = fix_of("enum('a','?','b')");
        let w = wire("status", None);
        for idx in [0, 1, 3] {
            let got = e.apply_with(&RivetValue::Int(idx), Some(&w), "orders");
            assert_eq!(got, e.apply(&RivetValue::Int(idx)), "enum index {idx}");
        }
        let err = e
            .apply_with(&RivetValue::Int(2), Some(&w), "orders")
            .unwrap_err();
        assert_eq!(
            err.code.map(|c| c.id),
            Some("RIVET_SOURCE_CDC_CELL_UNSUPPORTED")
        );
        let want = "cannot be read: the catalog prints a character outside the Basic Multilingual Plane as '?', so a label of `orders`.`status` holding '?' cannot be told from the stored label, and this binlog's table map carries no ENUM or SET labels to read it from. The table map carries them only under `binlog_row_metadata = FULL` (`SET PERSIST binlog_row_metadata = FULL;`, MySQL 8.0.1 or later). A `columns:` override does not carry the label either: leave the column out of the capture, then: ";
        assert!(err.reason.starts_with(want), "{}", err.reason);
        let s = fix_of("set('a','?','c')");
        let w = wire("tags", None);
        for mask in [0u64, 1, 4, 5] {
            let got = s.apply_with(&RivetValue::UInt(mask), Some(&w), "orders");
            assert_eq!(got, s.apply(&RivetValue::UInt(mask)), "set mask {mask}");
        }
        for mask in [2u64, 3, 7] {
            let err = s
                .apply_with(&RivetValue::UInt(mask), Some(&w), "orders")
                .unwrap_err();
            assert!(err.reason.contains("`orders`.`tags`"), "mask {mask}");
        }
    }

    #[test]
    fn the_unlisted_refusal_is_the_coded_cell_refusal_naming_table_and_column() {
        let e = fix_of("enum('?')");
        let err = e
            .apply_with(&RivetValue::Int(1), Some(&wire("status", None)), "orders")
            .unwrap_err();
        let msg = format!(
            "{:#}",
            CellRefusal::refused(0, &RivetValue::Int(1), err).into_error(
                "status",
                &DataType::Utf8,
                false
            )
        );
        assert!(
            msg.contains("column 'status'")
                && msg.contains("`orders`.`status`")
                && msg.contains("binlog_row_metadata = FULL"),
            "{msg}"
        );
    }

    #[test]
    fn a_column_without_wire_labels_reads_as_main_did() {
        let cases = [
            ("enum('a','?','b')", RivetValue::Int(2)),
            ("enum('a','b')", RivetValue::Int(9)),
            ("enum(x'12f09f9a80','a')", RivetValue::Int(1)),
            ("set('a','?','c')", RivetValue::UInt(3)),
            ("set('a','b')", RivetValue::Bytes(vec![1])),
            ("timestamp", RivetValue::Bytes(b"1".to_vec())),
            ("bit(1)", RivetValue::Bytes(vec![1])),
        ];
        for (native, v) in cases {
            let f = fix_of(native);
            assert_eq!(f.apply_with(&v, None, "orders"), f.apply(&v), "{native}");
        }
        let w = wire("c", None);
        for (native, v) in [
            ("timestamp", RivetValue::Bytes(b"1".to_vec())),
            ("bit(1)", RivetValue::Bytes(vec![1])),
        ] {
            let f = fix_of(native);
            assert_eq!(
                f.apply_with(&v, Some(&w), "orders"),
                f.apply(&v),
                "{native}"
            );
        }
        let e = fix_of("enum('a','?')");
        assert_eq!(
            e.apply_with(&RivetValue::Null, Some(&wire("c", None)), "orders"),
            Ok(RivetValue::Null)
        );
    }

    #[test]
    fn labels_that_start_or_end_with_x_are_not_hex_literals() {
        let native = "enum('x','x''','xx','ax')";
        for (i, want) in ["x", "x'", "xx", "ax"].iter().enumerate() {
            assert_eq!(
                enum_text(native, i64::try_from(i).unwrap() + 1).unwrap(),
                *want,
                "{i}"
            );
        }
    }

    #[test]
    fn mysql_cell_fixes_convert_the_wire_shapes_the_binlog_delivers() {
        use RivetValue as V;
        let fix = |native: &str| mysql_cell_fix(native).expect(native);

        let ts = fix("timestamp(6)")
            .apply(&V::Bytes(b"1893553445.678901".to_vec()))
            .unwrap();
        assert_eq!(
            ts,
            V::DateTime(
                chrono::DateTime::from_timestamp(1_893_553_445, 678_901_000)
                    .unwrap()
                    .naive_utc()
            )
        );

        assert_eq!(
            fix("timestamp").apply(&V::Bytes(b"0".to_vec())).unwrap(),
            V::Null
        );
        assert_eq!(
            fix("timestamp(6)")
                .apply(&V::Bytes(b"0.000000".to_vec()))
                .unwrap(),
            V::Null
        );
        let counted = |native: &str, wire: V| {
            let f = fix(native);
            f.nulled_a_date(&wire, &f.apply(&wire).unwrap())
        };
        assert!(counted("timestamp", V::Bytes(b"0".to_vec())));
        assert!(counted("timestamp(6)", V::Bytes(b"0.000000".to_vec())));
        assert!(counted("date", V::Bytes(ZERO_DATE.to_vec())));
        assert!(counted("datetime(6)", V::Bytes(ZERO_DATE.to_vec())));
        assert!(!counted("timestamp", V::Bytes(b"1".to_vec())));
        assert!(!counted("timestamp", V::Null));
        assert!(!counted("date", V::Null));
        assert!(!counted("year", V::Bytes(b"2026".to_vec())));
        for native in ["date", "datetime(6)"] {
            let text = V::Bytes(b"2026-01-02".to_vec());
            assert_eq!(fix(native).apply(&text).unwrap(), text, "{native}");
            assert!(!counted(native, text), "{native}");
        }
        assert_eq!(
            fix("timestamp").apply(&V::Bytes(b"1".to_vec())).unwrap(),
            V::DateTime(chrono::DateTime::from_timestamp(1, 0).unwrap().naive_utc()),
            "the first real TIMESTAMP second stays a value"
        );

        assert_eq!(
            fix("year").apply(&V::Bytes(b"1900".to_vec())).unwrap(),
            V::Int(0)
        );
        assert_eq!(
            fix("year").apply(&V::Bytes(b"1901".to_vec())).unwrap(),
            V::Int(1901)
        );
        assert_eq!(
            fix("year").apply(&V::Bytes(b"2024".to_vec())).unwrap(),
            V::Int(2024)
        );

        assert_eq!(
            fix("bit(1)").apply(&V::Bytes(vec![1])).unwrap(),
            V::Bool(true)
        );
        assert_eq!(
            fix("bit(8)").apply(&V::Bytes(vec![0xAA])).unwrap(),
            V::UInt(170)
        );

        assert_eq!(
            fix("year").apply(&V::Bytes(b"2030".to_vec())).unwrap(),
            V::Int(2030)
        );

        let e = fix("enum('a','b','c')");
        assert_eq!(e.apply(&V::Int(2)).unwrap(), V::Bytes(b"b".to_vec()));
        assert_eq!(e.apply(&V::Int(0)).unwrap(), V::Bytes(Vec::new()));

        assert_eq!(
            fix("binary(4)").apply(&V::Bytes(Vec::new())).unwrap(),
            V::Bytes(vec![0, 0, 0, 0])
        );
        let pad = fix("binary(4)");
        assert_eq!(
            pad.apply(&V::Bytes(vec![7, 8])).unwrap(),
            V::Bytes(vec![7, 8, 0, 0])
        );
        assert_eq!(
            pad.apply(&V::Bytes(vec![1, 2, 3, 4])).unwrap(),
            V::Bytes(vec![1, 2, 3, 4])
        );
        assert_eq!(
            pad.apply(&V::Bytes(vec![1, 2, 3, 4, 5])).unwrap(),
            V::Bytes(vec![1, 2, 3, 4, 5])
        );

        let mi = fix("mediumint");
        assert_eq!(mi.apply(&V::Int(8_388_608)).unwrap(), V::Int(-8_388_608));
        assert_eq!(mi.apply(&V::Int(8_388_607)).unwrap(), V::Int(8_388_607));
        assert!(mysql_cell_fix("mediumint unsigned").is_none());

        let st = fix("set('x','y','z')");
        assert_eq!(
            st.apply(&V::Bytes(vec![0x05])).unwrap(),
            V::Bytes(b"x,z".to_vec())
        );
        assert_eq!(st.apply(&V::UInt(0)).unwrap(), V::Bytes(Vec::new()));

        assert_eq!(fix("year").apply(&V::Null).unwrap(), V::Null);
        assert!(mysql_cell_fix("varbinary(4)").is_none());
    }

    /// The `Value::Time` arm's arithmetic, which nothing exercised.
    #[test]
    fn mysql_time_arm_pins_every_arithmetic_step() {
        let v = cell_of(&mysql::Value::Time(false, 2, 3, 4, 5, 678_901));
        assert_eq!(
            v,
            RivetValue::TimeMicros(183_845_678_901),
            "days, hours, minutes, seconds and microseconds must each carry their \
             own weight"
        );
        let neg = cell_of(&mysql::Value::Time(true, 2, 3, 4, 5, 678_901));
        assert_eq!(neg, RivetValue::TimeMicros(-183_845_678_901));
        assert_eq!(
            cell_of(&mysql::Value::Time(false, 0, 0, 0, 0, 1)),
            RivetValue::TimeMicros(1)
        );
    }

    #[test]
    fn temporal_is_structural_not_string() {
        let v = cell_of(&mysql::Value::Date(2026, 6, 23, 11, 58, 1, 500_000));
        let expected = NaiveDate::from_ymd_opt(2026, 6, 23)
            .unwrap()
            .and_hms_micro_opt(11, 58, 1, 500_000)
            .unwrap();
        assert_eq!(v, RivetValue::DateTime(expected));
        for (zero, text) in [
            (mysql::Value::Date(0, 0, 0, 0, 0, 0, 0), ZERO_DATE),
            (
                mysql::Value::Date(2026, 0, 0, 1, 2, 3, 4),
                b"2026-00-00 01:02:03.000004",
            ),
            (
                mysql::Value::Date(2024, 2, 30, 0, 0, 0, 0),
                b"2024-02-30 00:00:00.000000",
            ),
        ] {
            let marker = cell_of(&zero);
            assert_eq!(marker, RivetValue::Bytes(text.to_vec()));
            for native in ["date", "datetime", "datetime(6)"] {
                let fix = mysql_cell_fix(native).expect(native);
                assert_eq!(fix.apply(&marker).unwrap(), RivetValue::Null, "{native}");
                assert_eq!(fix.apply(&RivetValue::Null).unwrap(), RivetValue::Null);
            }
        }
    }

    #[test]
    fn a_bit64_value_with_the_top_bit_builds_in_an_unsigned_column() {
        use arrow::array::UInt64Array;
        let fix = mysql_cell_fix("bit(64)").expect("bit(64)");
        let top = fix
            .apply(&RivetValue::Bytes(vec![0x80, 0, 0, 0, 0, 0, 0, 0]))
            .unwrap();
        let max = fix.apply(&RivetValue::Bytes(vec![0xff; 8])).unwrap();
        let arr = build("c", &DataType::UInt64, &[Some(&top), Some(&max)]).unwrap();
        let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!((a.value(0), a.value(1)), (1u64 << 63, u64::MAX));
    }

    /// A MySQL BIT(1) keeps its own reading (any set bit), and a built Boolean column refuses the cell that is no flag with the row.
    #[test]
    fn a_bit_one_keeps_its_reading_and_a_built_boolean_names_the_row_of_a_cell_that_is_no_flag() {
        use RivetValue as V;
        let bit1 = mysql_cell_fix("bit(1)").expect("BitBool");
        assert_eq!(bit1.apply(&V::Bytes(vec![1])).unwrap(), V::Bool(true));
        assert_eq!(bit1.apply(&V::Bytes(vec![0])).unwrap(), V::Bool(false));
        let ok = V::Int(1);
        let bad = V::Int(5);
        let r = build_column(&DataType::Boolean, &[Some(&ok), Some(&bad)]).unwrap_err();
        assert_eq!((r.row, r.value.clone()), (1, V::Int(5)));
        assert_eq!(
            r.code.map(|c| c.id),
            Some("RIVET_SOURCE_VALUE_UNREPRESENTABLE")
        );
    }

    /// A spatial binlog cell is the hex of its WKB after the SRID prefix, the form the batch delivers; an SRID refuses by code with the stream's remedy.
    #[test]
    fn a_spatial_cell_is_delivered_as_the_batch_hex_and_an_srid_is_refused() {
        use RivetValue as V;
        const POINT: &str = "0101000000000000000000f03f0000000000000040";
        let internal = |srid: u32| {
            let mut v = srid.to_le_bytes().to_vec();
            v.extend(
                POINT
                    .as_bytes()
                    .chunks(2)
                    .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap()),
            );
            v
        };
        for native in [
            "geometry",
            "point",
            "linestring",
            "polygon",
            "multipoint",
            "geomcollection",
        ] {
            let fix = mysql_cell_fix(native).expect(native);
            assert_eq!(
                fix.apply(&V::Bytes(internal(0))).unwrap(),
                V::Bytes(POINT.as_bytes().to_vec()),
                "{native}"
            );
            assert_eq!(fix.apply(&V::Null).unwrap(), V::Null);
        }
        let fix = mysql_cell_fix("point").unwrap();
        let err = fix.apply(&V::Bytes(internal(4326))).unwrap_err();
        assert_eq!(
            err.code,
            Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE)
        );
        assert!(err.reason.contains("has SRID 4326"), "{err:?}");
        assert!(
            err.reason
                .contains("A stream has no query to select ST_AsBinary(col) in"),
            "{err:?}"
        );
        assert!(!err.reason.contains("export query"), "{err:?}");
        assert!(fix.apply(&V::Bytes(vec![1, 2])).is_err());
        let hex = crate::types::Delivery::Text(crate::types::TextForm::HexWkb);
        let native = crate::types::Delivery::Native;
        for (dt, delivery, applies) in [
            (DataType::Utf8, &hex, true),
            (DataType::Utf8, &native, false),
            (DataType::Binary, &native, false),
        ] {
            let fix = mysql_cell_fix("point").unwrap();
            assert_eq!(fix.for_column(&dt, delivery).is_some(), applies, "{dt:?}");
        }
    }

    /// Under `text` or `binary` a MySQL cell is what the batch export reads: server text for a zero date, raw bytes for a BIT.
    #[test]
    fn a_mysql_cell_under_a_declared_type_is_the_batch_value() {
        use RivetValue as V;
        let native = crate::types::Delivery::Native;
        let cell = |ty: &str, dt: DataType, wire: V| {
            let fix = mysql_cell_fix(ty).and_then(|f| f.for_column(&dt, &native));
            fix.map_or(wire.clone(), |f| f.apply(&wire).unwrap())
        };
        let bytes = |b: &[u8]| V::Bytes(b.to_vec());
        let stamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let zero = bytes(ZERO_DATE);
        for (ty, dt, wire, want) in [
            ("datetime(6)", DataType::Utf8, zero.clone(), zero.clone()),
            ("datetime(6)", stamp.clone(), zero.clone(), V::Null),
            (
                "date",
                DataType::Utf8,
                bytes(b"2024-02-00"),
                bytes(b"2024-02-00"),
            ),
            ("date", DataType::Date32, bytes(b"2024-02-00"), V::Null),
            ("timestamp(6)", DataType::Utf8, bytes(b"0"), zero.clone()),
            ("timestamp(6)", stamp, bytes(b"0"), V::Null),
            ("bit(1)", DataType::Utf8, bytes(&[1]), bytes(&[1])),
            ("bit(1)", DataType::Boolean, bytes(&[1]), V::Bool(true)),
            ("bit(16)", DataType::Binary, bytes(&[1, 2]), bytes(&[1, 2])),
            ("bit(16)", DataType::UInt64, bytes(&[1, 2]), V::UInt(258)),
            (
                "float",
                DataType::Utf8,
                V::Float(f64::from(0.1f32)),
                bytes(b"0.1"),
            ),
            ("float", DataType::Float64, V::Float(0.5), V::Float(0.5)),
        ] {
            assert_eq!(cell(ty, dt.clone(), wire), want, "{ty} as {dt:?}");
        }
        let at = cell("timestamp", DataType::Utf8, bytes(b"1709212455.500000"));
        let instant = "2024-02-29T13:14:15.5".parse().unwrap();
        assert_eq!(at, V::DateTime(instant));
    }

    /// Every MySQL cell fix refuses a wire value it cannot read instead of returning NULL.
    #[test]
    fn mysql_cell_fixes_refuse_an_unreadable_wire_value() {
        use RivetValue as V;
        let fix = |native: &str| mysql_cell_fix(native).expect(native);
        assert!(fix("timestamp").apply(&V::Bytes(b"soon".to_vec())).is_err());
        assert!(
            fix("timestamp")
                .apply(&V::Bytes(b"99999999999999999".to_vec()))
                .is_err()
        );
        assert!(fix("year").apply(&V::Bytes(b"MMXXIV".to_vec())).is_err());
        let e = fix("enum('a','b')");
        let err = e.apply(&V::Int(3)).unwrap_err();
        assert!(
            err.reason.contains("past the column's 2 ENUM labels"),
            "{err:?}"
        );
        assert!(e.apply(&V::UInt(u64::MAX)).is_err());
        let t = fix("time(6)");
        let err = t
            .apply(&V::TimeMicros((838 * 3600 + 59 * 60 + 59) * 1_000_000))
            .unwrap_err();
        assert_eq!(
            err.code.map(|c| c.id),
            Some("RIVET_SOURCE_VALUE_UNREPRESENTABLE")
        );
        assert!(
            err.reason
                .starts_with("mysql: TIME 838:59:59.000000 is outside 00:00..24:00")
                && err
                    .reason
                    .contains("declare the column `string` in `columns:`")
                && err
                    .reason
                    .contains("leave the column out of the capture, then: Re-baseline")
                && !err.reason.contains("Cast it in a query"),
            "a stream names the remedies it has, not the batch cast: {err:?}"
        );
        assert_eq!(
            t.apply(&V::TimeMicros(1)).unwrap(),
            V::TimeMicros(1),
            "a time of day passes through"
        );
        let checked = |dt: DataType| {
            let native = crate::types::Delivery::Native;
            fix("time(6)").for_column(&dt, &native).is_some()
        };
        assert!(
            checked(DataType::Time64(TimeUnit::Microsecond)) && !checked(DataType::Utf8),
            "the TIME check guards a Time64 column only"
        );
        assert_eq!(e.apply(&V::UInt(1)).unwrap(), V::Bytes(b"a".to_vec()));
    }

    #[test]
    fn every_append_unescaped_escape_is_reversed_in_a_set_member() {
        let native = r"set('p\\q','r\ns','t\ru','v\0w','y''z')";
        assert_eq!(set_text(native, 0b00001), "p\\q");
        assert_eq!(set_text(native, 0b00110), "r\ns,t\ru");
        assert_eq!(set_text(native, 0b11000), "v\0w,y'z");
        assert_eq!(set_text(native, 0b11111), "p\\q,r\ns,t\ru,v\0w,y'z");
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        #[test]
        fn cell_fixes_are_total_over_arbitrary_wire_values(
            native in "[a-z0-9_() ',]{0,40}",
            bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64),
            ival in proptest::prelude::any::<i64>(),
            uval in proptest::prelude::any::<u64>(),
        ) {
            if let Some(fix) = mysql_cell_fix(&native) {
                for v in [
                    RivetValue::Bytes(bytes.clone()),
                    RivetValue::Int(ival),
                    RivetValue::UInt(uval),
                    RivetValue::Float(f64::NAN),
                    RivetValue::Null,
                ] {
                    let _ = fix.apply(&v);
                }
            }
            let _ = parse_enum_labels(&native);
        }
    }
}
