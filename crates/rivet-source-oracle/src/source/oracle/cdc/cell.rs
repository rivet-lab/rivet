//! A mined value as rivet delivers it, spelled as the batch export spells it.

use crate::error::Result;
use crate::scalar::{count_usize, to_i64, to_usize};
use crate::source::cdc::value::{RivetValue, decode_hex};
use crate::source::oracle::arrow_convert;
use crate::types::kind::CommonKind;
use chrono::NaiveDateTime;

/// What an Oracle change stream does to a captured cell: a date or timestamp in a text column printed as the batch prints it.
pub(crate) const CELL_RULES: crate::source::cdc::value::CellRules =
    crate::source::cdc::value::CellRules {
        fix: |_, _, _| None,
        reprints: is_stamp_type,
        text: batch_text,
        text_is_utf8: false,
    };

/// Whether the native type is a date or a timestamp.
fn is_stamp_type(native: &str) -> bool {
    let n = native.to_ascii_uppercase();
    n == "DATE" || n.starts_with("TIMESTAMP")
}

/// A date or timestamp as the batch export's text of it, every other cell untouched.
fn batch_text(v: crate::source::cdc::value::RivetValue) -> crate::source::cdc::value::RivetValue {
    use crate::source::cdc::value::RivetValue;
    match v {
        RivetValue::DateTime(d) => {
            seeded!(
                "cdc-timestamp-text-is-the-batch-text",
                RivetValue::DateTime(d),
                RivetValue::Bytes(crate::types::oracle_timestamp_text(d).into_bytes())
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

rivet_core::enum_with_all! {
/// How a mined column's text becomes a value; `None` from [`ColKind::of`] is a refused type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColKind {
    Number,
    Float,
    /// A BINARY_FLOAT, which LogMiner prints with one digit more than the single holds.
    Single,
    Date,
    Timestamp,
    TimestampTz,
    Text,
    Raw,
    IntervalYm,
    IntervalDs,
    /// A ROWID, delivered as `ROWIDTOCHAR` prints it.
    Rowid,
    /// A DATE or TIMESTAMP declared text: Oracle's own text of its fields.
    StampText,
    /// A TIMESTAMP WITH TIME ZONE declared text: Oracle's own text of its UTC fields.
    StampTzText,
    /// A RAW declared text: upper-case hex.
    RawText,
    /// A BINARY_FLOAT declared text: the shortest text of the single.
    SingleText,
    /// A CLOB or NCLOB.
    Clob,
    Blob,
    /// A BLOB declared text: upper-case hex.
    BlobText,
    Json,
    Bool,
    /// A BOOLEAN declared text.
    BoolText,
}
}

/// The common kinds the columns the stream captures are read as.
pub(in crate::source::oracle) fn common_kinds() -> Vec<CommonKind> {
    CommonKind::each_once(ColKind::ALL.into_iter().flat_map(ColKind::common_kinds))
}

/// The select expression of an interval `column` as LogMiner prints it: its sign and its unsigned `parts`.
fn interval_text(column: &str, unit: &str, parts: &str) -> String {
    format!(
        "NVL2({column}, CASE WHEN {column} < INTERVAL '0' {unit} THEN '-' ELSE '+' END || {parts}, NULL)"
    )
}

impl ColKind {
    /// The kind for an `ALL_TAB_COLUMNS.DATA_TYPE`, or `None` for a type rivet does not capture.
    pub(crate) fn of(data_type: &str) -> Option<Self> {
        let t = data_type.to_ascii_uppercase();
        Some(match t.as_str() {
            "NUMBER" | "FLOAT" => Self::Number,
            "BINARY_DOUBLE" => Self::Float,
            "BINARY_FLOAT" => seeded!(
                "oracle-cdc-binary-float-read-as-double",
                Self::Float,
                Self::Single
            ),
            "DATE" => Self::Date,
            "VARCHAR2" | "NVARCHAR2" | "CHAR" | "NCHAR" => Self::Text,
            "RAW" => Self::Raw,
            "ROWID" => Self::Rowid,
            "CLOB" | "NCLOB" => Self::Clob,
            "BLOB" => Self::Blob,
            "JSON" => Self::Json,
            "BOOLEAN" => Self::Bool,
            _ if t.starts_with("INTERVAL YEAR") => Self::IntervalYm,
            _ if t.starts_with("INTERVAL DAY") => Self::IntervalDs,
            _ if t.starts_with("TIMESTAMP") && t.ends_with("WITH TIME ZONE") => Self::TimestampTz,
            _ if t.starts_with("TIMESTAMP") => Self::Timestamp,
            _ => return None,
        })
    }

    /// The kind that reads a column declared text as the batch export's text of it.
    fn declared_text(self) -> Self {
        match self {
            Self::Date | Self::Timestamp => Self::StampText,
            Self::TimestampTz => Self::StampTzText,
            Self::Raw => Self::RawText,
            Self::Single => Self::SingleText,
            Self::Blob => Self::BlobText,
            Self::Bool => Self::BoolText,
            Self::Number
            | Self::Float
            | Self::Text
            | Self::IntervalYm
            | Self::IntervalDs
            | Self::Rowid
            | Self::StampText
            | Self::StampTzText
            | Self::RawText
            | Self::SingleText
            | Self::Clob
            | Self::BlobText
            | Self::Json
            | Self::BoolText => self,
        }
    }

    /// Whether the value can lie outside its row, as a large object.
    pub(super) fn is_large(self) -> bool {
        matches!(self, Self::Clob | Self::Blob | Self::BlobText | Self::Json)
    }

    /// Whether LogMiner prints no value of this kind, so the table is read from its row history.
    pub(in crate::source::oracle) fn is_unprinted(self) -> bool {
        self.is_large() || matches!(self, Self::Bool | Self::BoolText)
    }

    /// The select-list entries [`Self::read_through`] makes of `column` in the row history: a CLOB and a BLOB carry a flag of an empty value, which the driver returns as NULL.
    pub(super) fn read_through(self, column: &str) -> Vec<String> {
        let current =
            |value: String| format!("CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN {value} END");
        match self {
            Self::Clob | Self::Blob | Self::BlobText => vec![
                current(column.to_string()),
                current(format!("DECODE(DBMS_LOB.GETLENGTH({column}), 0, '0')")),
            ],
            Self::Json => vec![current(format!("JSON_SERIALIZE({column} RETURNING CLOB)"))],
            Self::Number => vec![format!("TO_CHAR({column}, 'TM9')")],
            Self::IntervalYm => vec![interval_text(
                column,
                "MONTH",
                &format!(
                    "ABS(EXTRACT(YEAR FROM {column})) || '-' || ABS(EXTRACT(MONTH FROM {column}))"
                ),
            )],
            Self::IntervalDs => vec![interval_text(
                column,
                "DAY",
                &format!(
                    "ABS(EXTRACT(DAY FROM {column})) || ' ' || ABS(EXTRACT(HOUR FROM {column})) || ':' \
                     || ABS(EXTRACT(MINUTE FROM {column})) || ':' \
                     || TO_CHAR(ABS(EXTRACT(SECOND FROM {column})), 'FM00.000000000')"
                ),
            )],
            Self::Float
            | Self::Single
            | Self::SingleText
            | Self::Date
            | Self::Timestamp
            | Self::TimestampTz
            | Self::StampText
            | Self::StampTzText
            | Self::Bool
            | Self::BoolText => vec![format!("TO_CHAR({column})")],
            Self::Raw | Self::RawText => vec![format!("RAWTOHEX({column})")],
            Self::Rowid => vec![format!("ROWIDTOCHAR({column})")],
            Self::Text => vec![column.to_string()],
        }
    }

    /// The common kinds the columns of this kind are read as.
    fn common_kinds(self) -> Vec<CommonKind> {
        match self {
            Self::Number => arrow_convert::number_kinds(),
            Self::Float => vec![CommonKind::F64],
            Self::Single => vec![CommonKind::F32],
            Self::Date | Self::Timestamp => vec![CommonKind::Naive],
            Self::TimestampTz => vec![CommonKind::Utc],
            Self::Text
            | Self::Rowid
            | Self::StampText
            | Self::StampTzText
            | Self::RawText
            | Self::SingleText
            | Self::Clob
            | Self::BlobText
            | Self::BoolText => vec![CommonKind::Text],
            Self::Json => vec![CommonKind::Json],
            Self::Bool => vec![CommonKind::Bool],
            Self::IntervalYm | Self::IntervalDs => vec![CommonKind::Interval],
            Self::Raw | Self::Blob => vec![CommonKind::Binary],
        }
    }
}

/// `text` from `MINE_VALUE` as the value the sink builds for this kind; `Err` when it cannot be read.
pub(crate) fn decode(kind: ColKind, text: &str) -> std::result::Result<RivetValue, String> {
    let bad = || format!("unreadable {kind:?} value {text:?}");
    Ok(match kind {
        ColKind::Number => {
            let plain = canonical_number(text).ok_or_else(bad)?;
            match plain.parse::<i64>() {
                Ok(i) => RivetValue::Int(i),
                Err(_) => RivetValue::Bytes(plain.into_bytes()),
            }
        }
        ColKind::Float => {
            RivetValue::Float(text.trim().parse::<f64>().map_err(|_not_a_number| bad())?)
        }
        ColKind::Single => RivetValue::Float(f64::from(
            text.trim().parse::<f32>().map_err(|_not_a_number| bad())?,
        )),
        ColKind::SingleText => {
            let single = text.trim().parse::<f32>().map_err(|_not_a_number| bad())?;
            RivetValue::Bytes(single.to_string().into_bytes())
        }
        ColKind::Date | ColKind::Timestamp => {
            RivetValue::DateTime(parse_datetime(text).ok_or_else(bad)?)
        }
        ColKind::TimestampTz => {
            let (wall, offset) = text.trim().rsplit_once(' ').ok_or_else(bad)?;
            let wall = parse_datetime(wall).ok_or_else(bad)?;
            let secs = parse_offset(offset).ok_or_else(bad)?;
            let utc = wall.checked_sub_signed(chrono::Duration::seconds(secs));
            RivetValue::DateTime(utc.ok_or_else(bad)?)
        }
        ColKind::Text | ColKind::Clob | ColKind::Json => {
            RivetValue::Bytes(text.as_bytes().to_vec())
        }
        ColKind::Bool | ColKind::BoolText => {
            let word = text.trim().to_ascii_lowercase();
            let truth = word.parse::<bool>().map_err(|_not_a_truth| bad())?;
            if kind == ColKind::Bool {
                RivetValue::Bool(truth)
            } else {
                RivetValue::Bytes(word.into_bytes())
            }
        }
        ColKind::Raw | ColKind::Blob => RivetValue::Bytes(decode_hex(text.trim()).ok_or_else(bad)?),
        ColKind::IntervalYm => {
            RivetValue::Bytes(interval_ym_text(text).ok_or_else(bad)?.into_bytes())
        }
        ColKind::IntervalDs => {
            let fields = interval_ds_fields(text).ok_or_else(bad)?;
            RivetValue::Bytes(fields.text().ok_or_else(bad)?.into_bytes())
        }
        ColKind::Rowid => RivetValue::Bytes(rowid_text(text).ok_or_else(bad)?.into_bytes()),
        ColKind::StampText => stamp_fields(text).ok_or_else(bad)?.text(),
        ColKind::StampTzText => {
            let (wall, offset) = text.trim().rsplit_once(' ').ok_or_else(bad)?;
            let wall = stamp_fields(wall).ok_or_else(bad)?;
            let secs = parse_offset(offset).ok_or_else(bad)?;
            wall.minus_seconds(secs).ok_or_else(bad)?.text()
        }
        ColKind::RawText | ColKind::BlobText => {
            decode_hex(text.trim()).ok_or_else(bad)?;
            RivetValue::Bytes(text.trim().to_ascii_uppercase().into_bytes())
        }
    })
}

/// The sign of `[+-]rest` and the rest, or `None` without a sign.
fn signed(text: &str) -> Option<(i32, &str)> {
    let t = text.trim();
    t.strip_prefix('-')
        .map(|rest| (-1, rest))
        .or_else(|| t.strip_prefix('+').map(|rest| (1, rest)))
}

/// `text` as a number when it is ASCII digits only.
fn digits_of<T: std::str::FromStr>(text: &str) -> Option<T> {
    let plain = text.bytes().all(|b| b.is_ascii_digit());
    plain.then(|| text.parse().ok()).flatten()
}

/// The ISO 8601 text of a mined `{+|-}YY-MM`.
fn interval_ym_text(text: &str) -> Option<String> {
    let (sign, rest) = signed(text)?;
    let (years, months) = rest.split_once('-')?;
    let (years, months) = (digits_of::<i32>(years)?, digits_of::<i32>(months)?);
    (months < 12).then(|| arrow_convert::interval_ym_iso(sign * years, sign * months))
}

/// The fields of a mined INTERVAL DAY TO SECOND, every one of the interval's sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IntervalDsFields {
    days: i32,
    clock: [i8; 3],
    nanos: i32,
}

/// The fields of a mined `{+|-}DD HH:MI:SS[.fraction]`, or `None` when the text has another shape.
fn interval_ds_fields(text: &str) -> Option<IntervalDsFields> {
    let (sign, rest) = signed(text)?;
    let (days, time) = rest.split_once(' ')?;
    let (clock, frac) = time.split_once('.').unwrap_or((time, "0"));
    let clock: Vec<i8> = clock.split(':').map(digits_of).collect::<Option<_>>()?;
    let [h, mi, s]: [i8; 3] = clock.try_into().ok()?;
    if h > 23 || mi > 59 || s > 59 || frac.len() > 9 {
        return None;
    }
    let one = i8::try_from(sign).ok()?;
    Some(IntervalDsFields {
        days: sign * digits_of::<i32>(days)?,
        clock: [one * h, one * mi, one * s],
        nanos: sign * digits_of::<i32>(&format!("{frac:0<9}"))?,
    })
}

impl IntervalDsFields {
    /// The ISO 8601 text a batch export delivers, or `None` for a fraction it refuses.
    fn text(self) -> Option<String> {
        let [h, mi, s] = self.clock;
        arrow_convert::interval_ds_iso("", self.days, h, mi, s, self.nanos).ok()
    }
}

/// Whether `text` is an INTERVAL DAY TO SECOND with a fraction finer than the microseconds rivet writes.
fn is_sub_microsecond_interval(kind: ColKind, text: &str) -> bool {
    kind == ColKind::IntervalDs && interval_ds_fields(text).is_some_and(|f| f.nanos % 1_000 != 0)
}

/// The value of `digits` of a rowid's base-64 alphabet, or `None` for another character.
fn rowid_number(digits: &[u8]) -> Option<u32> {
    digits.iter().try_fold(0u32, |n, b| {
        let digit = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        n.checked_mul(64)?.checked_add(digit.into())
    })
}

/// A mined rowid as `ROWIDTOCHAR` prints it: one without an object number in the restricted form `block.row.file`.
fn rowid_text(text: &str) -> Option<String> {
    let (object, rest) = text.as_bytes().split_at_checked(6)?;
    let (file, rest) = rest.split_at_checked(3)?;
    let (block, row) = rest.split_at_checked(6)?;
    if row.len() != 3 {
        return None;
    }
    let [object, file, block, row] = [
        rowid_number(object)?,
        rowid_number(file)?,
        rowid_number(block)?,
        rowid_number(row)?,
    ];
    Some(if object == 0 {
        format!("{block:08X}.{row:04X}.{file:04X}")
    } else {
        text.to_string()
    })
}

/// The number of kinds `text` reads as a value of, for the fuzz target.
pub fn read_any_text(text: &str) -> usize {
    ColKind::ALL
        .into_iter()
        .filter(|kind| decode(*kind, text).is_ok())
        .count()
}

/// The plain fields of a mined date or timestamp, on Oracle's own calendar (Julian before 1582-10-15, no year 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StampFields {
    year: i32,
    month: u32,
    day: u32,
    second_of_day: i64,
    nanos: u32,
}

/// The fields of `[-]YYYY-MM-DDTHH:MI:SS[.fraction]`, or `None` when the text has another shape.
fn stamp_fields(text: &str) -> Option<StampFields> {
    let t = text.trim();
    let (bc, t) = t.strip_prefix('-').map_or((false, t), |r| (true, r));
    let (base, frac) = t.split_once('.').unwrap_or((t, ""));
    let (date, time) = base.split_once('T')?;
    let numbers = |s: &str, sep: char| -> Option<[u32; 3]> {
        s.split(sep)
            .map(|p| p.parse().ok())
            .collect::<Option<Vec<u32>>>()?
            .try_into()
            .ok()
    };
    let [year, month, day] = numbers(date, '-')?;
    let [h, mi, s] = numbers(time, ':')?;
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year = i32::try_from(year).ok()?;
    Some(StampFields {
        year: if bc { -year } else { year },
        month,
        day,
        second_of_day: i64::from(h) * 3600 + i64::from(mi) * 60 + i64::from(s),
        nanos: format!("{:0<9}", frac.get(..9).unwrap_or(frac))
            .parse()
            .ok()?,
    })
}

impl StampFields {
    /// The text a batch export delivers for these fields.
    fn text(self) -> RivetValue {
        let clock =
            |unit: i64, of: i64| u32::try_from(self.second_of_day / unit % of).unwrap_or_default();
        RivetValue::Bytes(
            crate::types::oracle_fields_text(
                self.year,
                [
                    self.month,
                    self.day,
                    clock(3600, 24),
                    clock(60, 60),
                    clock(1, 60),
                ],
                self.nanos,
            )
            .into_bytes(),
        )
    }

    /// These fields `secs` earlier, a time-zone offset of less than one day; `None` when that is another day and these fields name none.
    fn minus_seconds(self, secs: i64) -> Option<Self> {
        let moved = self.second_of_day - secs;
        let day = match moved.div_euclid(86_400) {
            0 => self,
            _ if !self.is_a_day() => return None,
            ..0 => self.day_before(),
            _ => self.day_after(),
        };
        Some(Self {
            second_of_day: moved.rem_euclid(86_400),
            ..day
        })
    }

    /// Whether the year, month and day are a day of Oracle's calendar.
    fn is_a_day(self) -> bool {
        (-99_999..=99_999).contains(&self.year)
            && (1..=12).contains(&self.month)
            && (1..=days_in_month(self.year, self.month)).contains(&self.day)
    }

    /// The next day of Oracle's calendar, which goes from 1582-10-04 to 1582-10-15 and from year -1 to year 1.
    fn day_after(self) -> Self {
        let (year, month, day) = (self.year, self.month, self.day);
        let (year, month, day) = match (year, month, day) {
            (1582, 10, 4) => (1582, 10, 15),
            (-1, 12, 31) => (1, 1, 1),
            (y, 12, 31) => (y + 1, 1, 1),
            (y, m, d) if d >= days_in_month(y, m) => (y, m + 1, 1),
            (y, m, d) => (y, m, d + 1),
        };
        Self {
            year,
            month,
            day,
            ..self
        }
    }

    /// The previous day of Oracle's calendar.
    fn day_before(self) -> Self {
        let (year, month, day) = match (self.year, self.month, self.day) {
            (1582, 10, 15) => (1582, 10, 4),
            (1, 1, 1) => (-1, 12, 31),
            (y, 1, 1) => (y - 1, 12, 31),
            (y, m, 1) => (y, m - 1, days_in_month(y, m - 1)),
            (y, m, d) => (y, m, d - 1),
        };
        Self {
            year,
            month,
            day,
            ..self
        }
    }
}

/// The days of a month of Oracle's calendar, whose every fourth year is a leap year before 1582.
fn days_in_month(year: i32, month: u32) -> u32 {
    let julian = (..1583).contains(&year);
    let leap = year % 4 == 0 && (julian || year % 100 != 0 || year % 400 == 0);
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// One cell LogMiner printed, or why it has no faithful value.
pub(super) fn mined_cell(
    raw: Option<&str>,
    kind: ColKind,
    (owner, table, name): (&str, &str, &str),
) -> Result<RivetValue> {
    match raw {
        None => Ok(RivetValue::Null),
        Some(s) if is_number_infinity(kind, s) => Err(crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "oracle cdc: `{owner}.{table}`.{name} holds Oracle's NUMBER infinity \
                 (LogMiner prints it as `{s}`; FLOAT arithmetic that overflows 9.99E125 \
                 stores it). rivet refuses rather than writing a finite number for an \
                 infinite value, as the batch export does. Set the column to a finite \
                 value at the source; the redo that holds the infinity is read again on \
                 resume, so re-baseline the stream past it. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
        )),
        Some(s) if is_sub_microsecond_interval(kind, s) => Err(crate::error::coded(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            format!(
                "oracle cdc: `{owner}.{table}`.{name} holds an INTERVAL DAY TO SECOND with a \
                 sub-microsecond fraction (`{s}`): rivet writes microseconds and refuses rather \
                 than dropping the last digits, as the batch export does. Round the column to \
                 microseconds at the source; the redo that holds the value is read again on \
                 resume, so re-baseline the stream past it. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
        )),
        Some(s) => decode(kind, s).map_err(|e| {
            crate::error::coded(
                crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
                format!("oracle cdc: `{owner}.{table}`.{name}: {e}"),
            )
        }),
    }
}

/// Whether `text` is how LogMiner prints Oracle's NUMBER infinity (`~`, `-~`) for a NUMBER or FLOAT column.
fn is_number_infinity(kind: ColKind, text: &str) -> bool {
    kind == ColKind::Number
        && matches!(text.trim(), "~" | "-~")
        && seeded!("oracle-cdc-number-infinity-uncoded", false, true)
}

/// The largest power of ten of a mined NUMBER, which holds 1E-130 to 9.99E+125 in up to 40 digits.
const MAX_NUMBER_EXPONENT: u64 = 170;

/// Oracle's number text (`-.5`, `1.0E+125`) in the plain form the batch export writes (`-0.5`, `1` and 125 zeros).
pub(crate) fn canonical_number(text: &str) -> Option<String> {
    let t = text.trim();
    let (neg, t) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (mant, exp) = match t.split_once(['E', 'e']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (t, 0),
    };
    if exp.unsigned_abs() > MAX_NUMBER_EXPONENT {
        return None;
    }
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if int.is_empty() && frac.is_empty()
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{int}{frac}");
    let point = to_i64(int.len()) + exp;
    let (whole, fraction) = if point <= 0 {
        (
            String::new(),
            format!("{}{digits}", "0".repeat(to_usize(point.unsigned_abs()))),
        )
    } else if count_usize(point) >= digits.len() {
        (
            format!("{digits}{}", "0".repeat(count_usize(point) - digits.len())),
            String::new(),
        )
    } else {
        let (w, f) = digits.split_at(count_usize(point));
        (w.to_string(), f.to_string())
    };
    let whole = whole.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let zero = whole == "0" && fraction.is_empty();
    let sign = if neg && !zero { "-" } else { "" };
    Some(if fraction.is_empty() {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    })
}

/// The mining session's datetime formats: `SYYYY` so `MINE_VALUE` keeps a BC year's sign.
pub(in crate::source::oracle) const SIGNED_YEAR_PIN: &[&str] = &[
    "ALTER SESSION SET NLS_DATE_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS\".000000\"'",
    "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF'",
    "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF TZH:TZM'",
];

/// `SYYYY-MM-DDTHH:MI:SS[.fraction]` (a `-` year is BC), the fraction up to nine digits, every digit kept.
pub(crate) fn parse_datetime(text: &str) -> Option<NaiveDateTime> {
    use chrono::Datelike as _;
    let t = text.trim();
    let (bc, t) = t.strip_prefix('-').map_or((false, t), |r| (true, r));
    let (base, frac) = t.split_once('.').unwrap_or((t, ""));
    let dt = NaiveDateTime::parse_from_str(base, "%Y-%m-%dT%H:%M:%S").ok()?;
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let kept = seeded!("oracle-cdc-timestamp-fraction-truncated", 6, 9);
    let nanos: u32 = format!("{:0<9}", frac.get(..kept).unwrap_or(frac))
        .parse()
        .ok()?;
    let dt = if bc {
        dt.with_year(arrow_convert::chrono_year(-dt.year()))?
    } else {
        dt
    };
    dt.checked_add_signed(chrono::Duration::nanoseconds(nanos.into()))
}

/// `+HH:MM` / `-HH:MM` as seconds east of UTC, less than one day.
fn parse_offset(text: &str) -> Option<i64> {
    let (sign, rest) = match text.strip_prefix('-') {
        Some(rest) => (-1i64, rest),
        None => (1, text.strip_prefix('+')?),
    };
    let (h, m) = rest.split_once(':')?;
    let (h, m) = (h.parse::<u8>().ok()?, m.parse::<u8>().ok()?);
    (h < 24 && m < 60).then(|| sign * (i64::from(h) * 3600 + i64::from(m) * 60))
}

/// Turns the kind of each column of `text` into the one that reads it as the batch export's text.
pub(super) fn read_as_text(
    columns: &mut [(String, ColKind)],
    text: &std::collections::BTreeSet<String>,
) {
    for (name, kind) in columns {
        if text.contains(name) && seeded!("cdc-declared-text-reprinted", false, true) {
            *kind = kind.declared_text();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::oracle::cdc::cell::{
        ColKind, SIGNED_YEAR_PIN, canonical_number, days_in_month, decode, is_number_infinity,
        is_stamp_type, mined_cell, parse_datetime, read_any_text, read_as_text,
    };
    use crate::types::decimal_plain;
    use chrono::NaiveDateTime;

    #[test]
    fn a_number_or_an_offset_no_oracle_value_has_is_refused() {
        for (kind, mined) in [
            (ColKind::Number, "1E9223372036854775807"),
            (ColKind::Number, "1E-9223372036854775808"),
            (ColKind::Number, "1E+000171"),
            (
                ColKind::TimestampTz,
                "2024-01-01T00:00:00 +00:9223372036854775807",
            ),
            (
                ColKind::TimestampTz,
                "2024-01-01T00:00:00 +99999999999999:00",
            ),
            (ColKind::TimestampTz, "2024-01-01T00:00:00 +24:00"),
            (ColKind::TimestampTz, "2024-01-01T00:00:00 +00:60"),
            (ColKind::StampTzText, "2147483647-12-31T23:00:00 -02:00"),
            (ColKind::StampTzText, "2024-00-01T00:00:00 +01:00"),
            (ColKind::StampTzText, "2024-01-00T00:00:00 +01:00"),
        ] {
            assert_eq!(
                decode(kind, mined),
                Err(format!("unreadable {kind:?} value {mined:?}"))
            );
        }
    }

    #[test]
    fn a_number_at_the_edge_of_oracles_range_is_read() {
        let max = format!("9.{}E+125", "9".repeat(39));
        for (mined, digits) in [("1E+125", 126), ("1E-130", 132), (max.as_str(), 126)] {
            let read = decode(ColKind::Number, mined).unwrap();
            assert!(
                matches!(&read, RivetValue::Bytes(b) if b.len() == digits),
                "{read:?}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn any_text_is_a_value_of_a_kind_or_an_error(
            free in "\\PC{0,40}",
            number in "[-+]?[0-9]{0,5}[.]?[0-9]{0,5}[eE][-+]?[0-9]{1,20}",
            stamp in "-?[0-9]{1,10}-[0-9]{1,2}-[0-9]{1,2}T[0-9]{1,2}:[0-9]{1,2}:[0-9]{1,10}([.][0-9]{0,12})? [-+][0-9]{1,20}:[0-9]{1,20}",
            near in "-?[0-9]{1,10}-[01]?[0-9]-[0-3]?[0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9] [-+][01][0-9]:[0-5][0-9]",
        ) {
            for text in [&free, &number, &stamp, &near] {
                for kind in ColKind::ALL {
                    let refusal = format!("unreadable {kind:?} value {text:?}");
                    proptest::prop_assert!(decode(kind, text).map_or_else(|e| e == refusal, |_| true));
                }
            }
        }
    }

    /// The fuzz entry reads its text as every kind: digits are more than one of them, a broken number is only text, a CLOB or JSON.
    #[test]
    fn the_fuzz_entry_counts_the_kinds_that_read_a_text() {
        assert_eq!([read_any_text("12"), read_any_text("1,5")], [11, 3]);
    }

    #[test]
    fn numbers_read_back_in_the_batch_exports_plain_form() {
        for (mined, plain) in [
            ("-.5", "-0.5"),
            (".5", "0.5"),
            ("42", "42"),
            ("-0", "0"),
            (
                "1.00000000000000000000000000000000000000E+125",
                &format!("1{}", "0".repeat(125)),
            ),
            ("1.5E-003", "0.0015"),
            ("123.4500", "123.45"),
            ("100", "100"),
            ("-1.2E+002", "-120"),
        ] {
            assert_eq!(canonical_number(mined).as_deref(), Some(plain), "{mined}");
        }
        let widest = format!("1{}", "0".repeat(170));
        assert_eq!(canonical_number("1E170"), Some(widest));
        assert_eq!(canonical_number("1E171"), None);
        assert_eq!(canonical_number("1,5"), None);
        assert_eq!(canonical_number(""), None);
    }

    /// Only a NUMBER or FLOAT column holding `~` or `-~` is the NUMBER infinity the stream refuses.
    #[test]
    fn only_a_number_kind_with_the_infinity_text_is_number_infinity() {
        assert!(is_number_infinity(ColKind::Number, "~"));
        assert!(is_number_infinity(ColKind::Number, " -~ "));
        assert!(!is_number_infinity(ColKind::Number, "1.0E+125"));
        assert!(!is_number_infinity(ColKind::Number, "1"));
        assert!(!is_number_infinity(ColKind::Text, "~"));
        assert!(!is_number_infinity(ColKind::Float, "-~"));
    }

    #[test]
    fn an_integral_number_is_an_int_and_a_fraction_stays_exact_text() {
        assert_eq!(
            decode(ColKind::Number, "123456789012345678").unwrap(),
            RivetValue::Int(123456789012345678)
        );
        assert_eq!(
            decode(ColKind::Number, "-.5").unwrap(),
            RivetValue::Bytes(b"-0.5".to_vec())
        );
        assert_eq!(
            decode(ColKind::Number, "99999999999999999999").unwrap(),
            RivetValue::Bytes(b"99999999999999999999".to_vec())
        );
    }

    #[test]
    fn timestamps_keep_every_digit_and_an_offset_moves_to_utc() {
        let dt = |s| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").unwrap();
        assert_eq!(
            parse_datetime("2026-09-28T01:02:03.123456789"),
            Some(dt("2026-09-28 01:02:03.123456789"))
        );
        assert_eq!(
            parse_datetime("2026-09-28T01:02:03.000000001"),
            Some(dt("2026-09-28 01:02:03.000000001"))
        );
        assert_eq!(
            decode(ColKind::TimestampTz, "2026-09-28T01:02:03.123456789 +09:00").unwrap(),
            RivetValue::DateTime(dt("2026-09-27 16:02:03.123456789"))
        );
        assert_eq!(
            parse_datetime("2026-09-28T01:02:03."),
            Some(dt("2026-09-28 01:02:03"))
        );
        assert_eq!(
            parse_datetime("2026-09-28T01:02:03.000000"),
            Some(dt("2026-09-28 01:02:03"))
        );
        assert_eq!(
            parse_datetime("2026-09-28T01:02:03.5"),
            Some(dt("2026-09-28 01:02:03.5"))
        );
        assert_eq!(parse_datetime("28-SEP-26 01.02.03"), None);
        assert_eq!(
            parse_datetime(" 2026-09-28T00:00:00.000000"),
            Some(dt("2026-09-28 00:00:00"))
        );
        assert_eq!(
            parse_datetime("-0044-03-15T00:00:00.000000"),
            Some(dt("-0043-03-15 00:00:00"))
        );
        assert_eq!(
            decode(ColKind::TimestampTz, "-0001-06-15T00:00:00.000000 +00:00").unwrap(),
            RivetValue::DateTime(
                chrono::DateTime::from_timestamp_micros(-62_152_876_800_000_000)
                    .unwrap()
                    .naive_utc()
            )
        );
        assert!(
            SIGNED_YEAR_PIN.iter().all(|s| s.contains("= 'SYYYY-")),
            "{SIGNED_YEAR_PIN:?}"
        );
        assert_eq!(
            decode(ColKind::TimestampTz, "2026-09-28T01:02:03.500000 +09:00").unwrap(),
            RivetValue::DateTime(dt("2026-09-27 16:02:03.5"))
        );
        assert_eq!(
            decode(ColKind::TimestampTz, "2026-09-28T01:02:03.000000 -03:30").unwrap(),
            RivetValue::DateTime(dt("2026-09-28 04:32:03"))
        );
    }

    #[test]
    fn floats_raw_and_text_decode_as_mined() {
        assert_eq!(
            decode(ColKind::Float, "1.5E+000").unwrap(),
            RivetValue::Float(1.5)
        );
        assert!(
            matches!(decode(ColKind::Float, "Nan").unwrap(), RivetValue::Float(f) if f.is_nan())
        );
        assert_eq!(
            decode(ColKind::Float, "-Inf").unwrap(),
            RivetValue::Float(f64::NEG_INFINITY)
        );
        assert_eq!(
            decode(ColKind::Raw, "deadbeef").unwrap(),
            RivetValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            decode(ColKind::Text, "it's, \"q\" ").unwrap(),
            RivetValue::Bytes(b"it's, \"q\" ".to_vec())
        );
        assert!(decode(ColKind::Raw, "xyz").is_err());
        assert_eq!(
            decode(ColKind::of("BINARY_FLOAT").unwrap(), "1.00000001E-001").unwrap(),
            RivetValue::Float(f64::from(0.1f32))
        );
        assert!(decode(ColKind::Single, "one").is_err());
    }

    /// Only the named columns of a table are read as text.
    #[test]
    fn only_a_column_declared_text_changes_its_kind() {
        let mut columns = [("A", ColKind::Raw), ("B", ColKind::Raw)].map(|(n, k)| (n.into(), k));
        read_as_text(&mut columns, &["B".to_string()].into());
        assert_eq!(columns.map(|(_, k)| k), [ColKind::Raw, ColKind::RawText]);
    }

    /// A column declared text is mined as Oracle's own text, on Oracle's calendar, so a day only that calendar holds is delivered.
    #[test]
    fn a_column_declared_text_decodes_to_the_batch_text() {
        let text = |kind: ColKind, mined: &str| match decode(kind.declared_text(), mined) {
            Ok(RivetValue::Bytes(b)) => String::from_utf8(b).unwrap(),
            other => panic!("{mined}: {other:?}"),
        };
        for (kind, mined, want) in [
            (
                ColKind::Date,
                "1500-02-29T00:00:00",
                "1500-02-29T00:00:00.000000",
            ),
            (
                ColKind::Date,
                "-0044-03-15T01:02:03",
                "-0044-03-15T01:02:03.000000",
            ),
            (
                ColKind::Timestamp,
                " 2024-02-29T13:14:15.123456789",
                "2024-02-29T13:14:15.123456789",
            ),
            (
                ColKind::TimestampTz,
                "2024-02-29T13:14:15.500000 +02:00",
                "2024-02-29T11:14:15.500000",
            ),
            (
                ColKind::TimestampTz,
                "1500-03-01T00:30:00.000000 +01:00",
                "1500-02-29T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "1582-10-15T00:30:00.000000 +01:00",
                "1582-10-04T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "1582-10-04T23:30:00.000000 -01:00",
                "1582-10-15T00:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "0001-01-01T00:30:00.000000 +01:00",
                "-0001-12-31T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "-0001-12-31T23:30:00.000000 -01:00",
                "0001-01-01T00:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2024-01-01T00:30:00.000000 +01:00",
                "2023-12-31T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2023-12-31T23:30:00.000000 -01:00",
                "2024-01-01T00:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2023-02-28T23:30:00.000000 -01:00",
                "2023-03-01T00:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2023-05-01T00:30:00.000000 +01:00",
                "2023-04-30T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2023-05-02T00:30:00.000000 +01:00",
                "2023-05-01T23:30:00.000000",
            ),
            (
                ColKind::TimestampTz,
                "2023-05-02T23:30:00.000000 -01:00",
                "2023-05-03T00:30:00.000000",
            ),
            (ColKind::Raw, "deadBEEF", "DEADBEEF"),
            (
                ColKind::of("BINARY_FLOAT").unwrap(),
                "1.00000001E-001",
                "0.1",
            ),
            (ColKind::Text, "a b", "a b"),
        ] {
            assert_eq!(text(kind, mined), want, "{mined}");
        }
        for (kind, mined) in [
            (ColKind::Date, "28-SEP-26"),
            (ColKind::Date, "2024-02-29T00:00:00.5x"),
            (ColKind::TimestampTz, "2024-02-29T00:00:00"),
            (ColKind::Raw, "xyz"),
            (ColKind::Single, "one"),
        ] {
            assert!(decode(kind.declared_text(), mined).is_err(), "{mined}");
        }
        assert_eq!(
            [1600, 1700, 1900, 2000].map(|y| days_in_month(y, 2)),
            [29, 28, 28, 29]
        );
    }

    #[test]
    fn column_kinds_cover_the_preview_types_and_refuse_the_rest() {
        assert_eq!(
            ColKind::of("TIMESTAMP(6) WITH TIME ZONE"),
            Some(ColKind::TimestampTz)
        );
        assert_eq!(
            ColKind::of("TIMESTAMP(9) WITH LOCAL TIME ZONE"),
            Some(ColKind::Timestamp)
        );
        assert_eq!(ColKind::of("TIMESTAMP(6)"), Some(ColKind::Timestamp));
        assert_eq!(ColKind::of("NVARCHAR2"), Some(ColKind::Text));
        assert_eq!(ColKind::of("BINARY_DOUBLE"), Some(ColKind::Float));
        assert_eq!(ColKind::of("ROWID"), Some(ColKind::Rowid));
        assert_eq!(
            ColKind::of("INTERVAL DAY(2) TO SECOND(6)"),
            Some(ColKind::IntervalDs)
        );
        assert_eq!(
            ColKind::of("INTERVAL YEAR(9) TO MONTH"),
            Some(ColKind::IntervalYm)
        );
        for refused in ["LONG", "LONG RAW", "XMLTYPE", "UROWID", "BFILE", "VECTOR"] {
            assert_eq!(ColKind::of(refused), None, "{refused}");
        }
        for (unprinted, kind, large) in [
            ("CLOB", ColKind::Clob, true),
            ("NCLOB", ColKind::Clob, true),
            ("BLOB", ColKind::Blob, true),
            ("JSON", ColKind::Json, true),
            ("BOOLEAN", ColKind::Bool, false),
        ] {
            assert_eq!(ColKind::of(unprinted), Some(kind), "{unprinted}");
            for kind in [kind, kind.declared_text()] {
                assert!(kind.is_unprinted(), "{unprinted}");
                assert_eq!(kind.is_large(), large, "{unprinted}");
            }
        }
        assert!(!ColKind::Text.is_unprinted() && !ColKind::Text.is_large());
    }

    /// A value LogMiner does not print reads as the batch value, undeclared and declared text.
    #[test]
    fn a_value_of_the_row_history_reads_as_the_batch_value() {
        let text = |t: &str| RivetValue::Bytes(t.as_bytes().to_vec());
        for (kind, read, value, as_text) in [
            (
                ColKind::Clob,
                "a\u{1F600}",
                text("a\u{1F600}"),
                text("a\u{1F600}"),
            ),
            (
                ColKind::Json,
                "{\"a\":1}",
                text("{\"a\":1}"),
                text("{\"a\":1}"),
            ),
            (ColKind::Bool, "TRUE", RivetValue::Bool(true), text("true")),
            (
                ColKind::Bool,
                "FALSE",
                RivetValue::Bool(false),
                text("false"),
            ),
            (
                ColKind::Blob,
                "0aFF",
                RivetValue::Bytes(vec![10, 255]),
                text("0AFF"),
            ),
        ] {
            assert_eq!(decode(kind, read), Ok(value), "{read}");
            assert_eq!(decode(kind.declared_text(), read), Ok(as_text), "{read}");
        }
        assert!(decode(ColKind::Bool, "1").is_err());
    }

    /// The row history gives each kind the text LogMiner prints of it.
    #[test]
    fn a_column_is_read_from_the_row_history_as_logminer_prints_it() {
        for (kind, want) in [
            (ColKind::Text, "c"),
            (ColKind::Number, "TO_CHAR(c, 'TM9')"),
            (ColKind::Single, "TO_CHAR(c)"),
            (ColKind::StampTzText, "TO_CHAR(c)"),
            (ColKind::Bool, "TO_CHAR(c)"),
            (ColKind::RawText, "RAWTOHEX(c)"),
            (ColKind::Rowid, "ROWIDTOCHAR(c)"),
            (
                ColKind::Json,
                "CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN JSON_SERIALIZE(c RETURNING CLOB) END",
            ),
            (
                ColKind::IntervalYm,
                "NVL2(c, CASE WHEN c < INTERVAL '0' MONTH THEN '-' ELSE '+' END || \
                 ABS(EXTRACT(YEAR FROM c)) || '-' || ABS(EXTRACT(MONTH FROM c)), NULL)",
            ),
            (
                ColKind::IntervalDs,
                "NVL2(c, CASE WHEN c < INTERVAL '0' DAY THEN '-' ELSE '+' END || \
                 ABS(EXTRACT(DAY FROM c)) || ' ' || ABS(EXTRACT(HOUR FROM c)) || ':' || \
                 ABS(EXTRACT(MINUTE FROM c)) || ':' || \
                 TO_CHAR(ABS(EXTRACT(SECOND FROM c)), 'FM00.000000000'), NULL)",
            ),
        ] {
            assert_eq!(kind.read_through("c"), [want], "{kind:?}");
        }
        for kind in [ColKind::Clob, ColKind::Blob, ColKind::BlobText] {
            assert_eq!(kind.read_through("c").len(), 2, "{kind:?}");
        }
    }

    /// The texts LogMiner printed on Oracle 23ai, each beside the batch export's text of the same value.
    #[test]
    fn a_mined_interval_or_rowid_reads_as_the_batch_text() {
        for (kind, mined, want) in [
            (ColKind::IntervalYm, "-999999999-11", "P-999999999Y-11M"),
            (ColKind::IntervalYm, "-000000000-01", "P-1M"),
            (ColKind::IntervalYm, "+01-01", "P1Y1M"),
            (ColKind::IntervalYm, "+00-00", "PT0S"),
            (ColKind::IntervalDs, "-99 23:59:59", "P-99DT-23H-59M-59S"),
            (
                ColKind::IntervalDs,
                "-0 23:59:59.999999",
                "PT-23H-59M-59.999999S",
            ),
            (
                ColKind::IntervalDs,
                "+999999999 01:02:03.500000000",
                "P999999999DT1H2M3.500000S",
            ),
            (ColKind::IntervalDs, "+00 00:00:00", "PT0S"),
            (ColKind::Rowid, "AAAR3sAAEAAAACXA+/", "AAAR3sAAEAAAACXA+/"),
            (ColKind::Rowid, "AAAAABAAAAAAAAAAAA", "AAAAABAAAAAAAAAAAA"),
            (ColKind::Rowid, "AAAAAAAAAAAAAAAAAA", "00000000.0000.0000"),
            (ColKind::Rowid, "AAAAAAAABAAAAAPAAD", "0000000F.0003.0001"),
            (ColKind::Rowid, "AAAAAAABJAAK83vAEj", "002BCDEF.0123.0049"),
        ] {
            let text = RivetValue::Bytes(want.as_bytes().to_vec());
            assert_eq!(decode(kind, mined), Ok(text.clone()), "{mined}");
            assert_eq!(decode(kind.declared_text(), mined), Ok(text), "{mined}");
        }
        for (kind, mined) in [
            (ColKind::IntervalYm, "01-01"),
            (ColKind::IntervalYm, "+01-12"),
            (ColKind::IntervalYm, "+-1-01"),
            (ColKind::IntervalYm, "+2147483648-01"),
            (ColKind::IntervalDs, "+1 24:00:00"),
            (ColKind::IntervalDs, "+1 23:60:00"),
            (ColKind::IntervalDs, "+1 23:00:60"),
            (ColKind::IntervalDs, "+1 23:00"),
            (ColKind::IntervalDs, "+1 01:02:03.1234567890"),
            (ColKind::IntervalDs, "+1 01:02:03.000000001"),
            (ColKind::Rowid, ""),
            (ColKind::Rowid, "AAAR3sAAEAAAACXAA"),
            (ColKind::Rowid, "AAAR3sAAEAAAACXAAAA"),
            (ColKind::Rowid, "AAAR3sAAEAAAACXAA*"),
        ] {
            assert!(decode(kind, mined).is_err(), "{kind:?} {mined}");
        }
    }

    /// A fraction the batch export refuses stops the stream by the same code; one it keeps does not.
    #[test]
    fn a_sub_microsecond_interval_is_refused_by_the_batch_code() {
        let cell = |kind, mined: &str| mined_cell(Some(mined), kind, ("O", "T", "D"));
        let refused = cell(ColKind::IntervalDs, "-1 02:03:04.000000005").unwrap_err();
        assert_eq!(
            crate::error::code_of(&refused),
            Some(crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE)
        );
        let said = format!("{refused:#}");
        assert!(
            said.contains("`O.T`.D") && said.contains("04.000000005"),
            "{said}"
        );
        assert!(cell(ColKind::IntervalDs, "-1 02:03:04.000005000").is_ok());
        assert!(cell(ColKind::Text, "-1 02:03:04.000000005").is_ok());
    }

    #[test]
    fn canonical_number_matches_decimal_plain_without_trailing_zeros() {
        for (mined, u, s) in [
            ("123.45", 12345, 2),
            ("-123.45", -12345, 2),
            ("-.005", -5, 3),
            ("42", 42, 0),
            ("-42", -42, 0),
            ("0", 0, 0),
            ("1.2E+4", 12_000, 0),
            (
                ".99999999999999999999999999999999999999",
                99_999_999_999_999_999_999_999_999_999_999_999_999,
                38,
            ),
        ] {
            assert_eq!(
                canonical_number(mined),
                Some(decimal_plain(u, s)),
                "{mined}"
            );
        }
    }

    #[test]
    /// Strict known divergence: ADR-0038 divergence.
    #[should_panic(expected = "assertion")]
    fn canonical_number_keeps_the_scale_like_decimal_plain() {
        for (mined, u, s) in [("1.50", 150, 2), ("0.000", 0, 3)] {
            assert_eq!(
                canonical_number(mined),
                Some(decimal_plain(u, s)),
                "{mined}"
            );
        }
    }

    /// Only a date or a timestamp is printed again as the batch prints it.
    #[test]
    fn a_reprinted_type_is_a_date_or_a_timestamp() {
        let of = [
            "DATE",
            "date",
            "TIMESTAMP(6) WITH TIME ZONE",
            "NUMBER",
            "VARCHAR2",
        ]
        .map(is_stamp_type);
        assert_eq!(of, [true, true, true, false, false]);
    }
}
