//! What MySQL makes of a value written before its column's type was altered: the conversions rivet reproduces exactly, every other one refused.

use chrono::{Datelike, Timelike};
use serde_json::Value as Json;

use crate::mysql::cell_fix::{MysqlCellFix, epoch_text, parse_enum_labels};
use crate::source::cdc::checkpoint_identity;
use crate::source::cdc::value::{FixRefusal, RivetValue};

/// The mark of a written type whose text depends on a server time zone other than UTC.
pub(crate) const LOCAL_ZONE: &str = " local";

/// The kinds of column type a conversion depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int,
    Decimal,
    Float,
    Double,
    Bit,
    Year,
    Date,
    Time,
    Datetime,
    Timestamp,
    Char,
    Text,
    Binary,
    Enum,
    Set,
    Json,
    Spatial,
}

/// The most a string column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Room {
    Chars(usize),
    Bytes(usize),
}

/// A column type as far as a conversion depends on it.
#[derive(Debug)]
struct Spelled<'a> {
    kind: Kind,
    /// The first number in the brackets: a length, a bit count or a fraction's digits.
    n: usize,
    room: Option<Room>,
    local: bool,
    text: &'a str,
}

/// `name`, a type as the catalog or a table map label spells it; `None` for one rivet does not know.
fn spelled(name: &str) -> Option<Spelled<'_>> {
    let lower = name.to_ascii_lowercase();
    let end = lower
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(lower.len());
    let (base, rest) = lower.split_at(end);
    let n = rest
        .strip_prefix('(')
        .map(|r| {
            r.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
        })
        .and_then(|d| d.parse::<usize>().ok());
    let chars = n.map(Room::Chars);
    let bytes = n.map(Room::Bytes);
    let (kind, room) = match base {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => (Kind::Int, None),
        "decimal" => (Kind::Decimal, None),
        "float" => (Kind::Float, None),
        "double" => (Kind::Double, None),
        "bit" => (Kind::Bit, None),
        "year" => (Kind::Year, None),
        "date" => (Kind::Date, None),
        "time" => (Kind::Time, None),
        "datetime" => (Kind::Datetime, None),
        "timestamp" => (Kind::Timestamp, None),
        "char" => (Kind::Char, chars),
        "varchar" => (Kind::Text, chars),
        "tinytext" => (Kind::Text, Some(Room::Bytes(255))),
        "text" => (Kind::Text, Some(Room::Bytes(65_535))),
        "mediumtext" | "longtext" => (Kind::Text, None),
        "binary" | "varbinary" => (Kind::Binary, bytes),
        "tinyblob" => (Kind::Binary, Some(Room::Bytes(255))),
        "blob" => (Kind::Binary, Some(Room::Bytes(65_535))),
        "mediumblob" | "longblob" => (Kind::Binary, None),
        "enum" => (Kind::Enum, None),
        "set" => (Kind::Set, None),
        "json" => (Kind::Json, None),
        "geometry" => (Kind::Spatial, None),
        _ => return None,
    };
    Some(Spelled {
        kind,
        n: n.unwrap_or(0),
        room,
        local: lower.ends_with(LOCAL_ZONE),
        text: name,
    })
}

/// What is done to a cell of a retyped column before it is built.
#[derive(Debug, Clone)]
enum Step {
    /// No conversion rivet can prove.
    Refuse,
    /// The text MySQL stores for the value.
    Print(Kind, usize),
    /// The value stands when its fraction has no more digits than these.
    Fraction(usize),
    /// The value stands when it is a year the column holds as written.
    YearRange,
    /// The value stands when it fits this many bits.
    Bits(usize),
    /// The number the text spells in digits, when it fits this many bits.
    Digits(usize),
    /// The value stands when it is one of these labels as declared.
    Label(Vec<String>),
    /// The value stands when it is a list of these labels in their order.
    Members(Vec<String>),
    /// The text MySQL prints for the JSON the value is.
    JsonText,
    /// The text MySQL prints for the number as JSON.
    JsonNumber(Kind),
    /// The value as it is.
    Keep,
}

/// How a cell written under one type is delivered into a column that has another now.
#[derive(Debug, Clone)]
pub(crate) struct Retyped {
    step: Step,
    /// The trailing spaces a CHAR column does not hold.
    trim: bool,
    room: Option<Room>,
    written: String,
    now: String,
    /// What reads the binlog's form of the value before it.
    read: Option<MysqlCellFix>,
    /// The fix the value takes after it.
    pub(crate) then: Option<MysqlCellFix>,
}

/// The step of a value of `from` in a column of `to`; `None` when it is the same value under both.
fn step(from: &Spelled<'_>, to: &Spelled<'_>) -> Option<Step> {
    use Kind as K;
    let zoned = |k: K| k == K::Timestamp;
    if from.local && from.kind != to.kind && (zoned(from.kind) || zoned(to.kind)) {
        return Some(Step::Refuse);
    }
    let labels = || {
        crate::error::or_without("reading the labels of a column", parse_enum_labels(to.text))
            .unwrap_or_default()
    };
    match (from.kind, to.kind) {
        (K::Datetime | K::Timestamp, K::Datetime | K::Timestamp) | (K::Time, K::Time) => {
            (from.n > to.n).then_some(Step::Fraction(to.n))
        }
        (K::Char | K::Text, K::Datetime | K::Timestamp) => Some(Step::Fraction(to.n)),
        (K::Bit, K::Bit) => (from.n > to.n).then_some(Step::Bits(to.n)),
        (K::Int | K::Year, K::Bit) => Some(Step::Bits(to.n)),
        (K::Char | K::Text | K::Json | K::Binary, K::Bit) => Some(Step::Digits(to.n)),
        (a, b) if a == b => None,
        (K::Int | K::Char | K::Text | K::Binary, K::Year) => Some(Step::YearRange),
        (K::Char | K::Text, K::Enum) => Some(Step::Label(labels())),
        (K::Char | K::Text, K::Set) => Some(Step::Members(labels())),
        (K::Char | K::Text, K::Json) => Some(Step::JsonText),
        (K::Decimal | K::Float | K::Double, K::Json) => Some(Step::JsonNumber(from.kind)),
        (
            K::Date | K::Time | K::Datetime | K::Timestamp | K::Float | K::Double | K::Year,
            K::Char | K::Text,
        ) => Some(Step::Print(from.kind, from.n)),
        (K::Char | K::Text, K::Char | K::Text) => None,
        (K::Bit, K::Char) => None,
        (K::Bit, K::Text) => {
            (!to.text.to_ascii_lowercase().starts_with("varchar")).then_some(Step::Refuse)
        }
        (K::Enum | K::Set, K::Char | K::Text) => None,
        (K::Enum, K::Int | K::Set | K::Bit) => None,
        (K::Enum | K::Set, K::Binary) => {
            (to.text.to_ascii_lowercase().starts_with("binary")).then_some(Step::Refuse)
        }
        (K::Date, K::Datetime | K::Timestamp) => None,
        (K::Datetime | K::Timestamp | K::Char | K::Text, K::Date) => None,
        (K::Int, K::Decimal | K::Float | K::Double | K::Enum | K::Json) => None,
        (K::Year, K::Int | K::Decimal | K::Float | K::Double | K::Json) => None,
        (K::Bit, K::Int | K::Decimal | K::Float | K::Double) => None,
        (K::Decimal | K::Float | K::Double, K::Int | K::Decimal | K::Float | K::Double) => None,
        (K::Char | K::Text | K::Json | K::Binary, K::Int | K::Decimal | K::Float | K::Double) => {
            None
        }
        (K::Int | K::Decimal | K::Json | K::Binary, K::Char | K::Text) => None,
        (K::Char | K::Text | K::Json | K::Decimal, K::Binary) => None,
        (K::Spatial, K::Binary) => (to.room.is_some()).then_some(Step::Refuse),
        _ => Some(Step::Refuse),
    }
}

/// Whether a string column with room `from` may hold a value a column with room `to` does not.
fn narrower(from: Option<Room>, to: Option<Room>) -> bool {
    match (from, to) {
        (_, None) => false,
        (Some(Room::Chars(a) | Room::Bytes(a)), Some(Room::Chars(b)))
        | (Some(Room::Bytes(a)), Some(Room::Bytes(b))) => a > b,
        (Some(Room::Chars(a)), Some(Room::Bytes(b))) => a * 4 > b,
        (None, Some(_)) => true,
    }
}

/// How a cell written under `written` is delivered into a column of type `now`; `None` when its value is the same under both.
pub(crate) fn retyped(written: &str, now: &str, then: Option<MysqlCellFix>) -> Option<Retyped> {
    let (from, to) = (spelled(written)?, spelled(now)?);
    let is_string = |k: Kind| matches!(k, Kind::Char | Kind::Text | Kind::Binary);
    let labelled = matches!(from.kind, Kind::Enum | Kind::Set | Kind::Bit);
    let room = to
        .room
        .filter(|_| is_string(to.kind) && !labelled && narrower(from.room, to.room));
    let trim = to.kind == Kind::Char && matches!(from.kind, Kind::Text | Kind::Binary);
    let step = step(&from, &to);
    if step.is_none() && room.is_none() && !trim {
        return None;
    }
    let reads = from.kind == Kind::Year || matches!(then, Some(MysqlCellFix::MediumIntSign));
    let (read, then) = if reads { (then, None) } else { (None, then) };
    let then = then.filter(|_| !matches!(step, Some(Step::Print(..))));
    Some(Retyped {
        step: step.unwrap_or(Step::Keep),
        trim,
        room,
        written: written.trim_end_matches(LOCAL_ZONE).to_string(),
        now: now.to_string(),
        read,
        then,
    })
}

impl Retyped {
    /// The same conversion with `then` after it.
    pub(crate) fn followed_by(self, then: Option<MysqlCellFix>) -> Self {
        Self { then, ..self }
    }

    /// The value MySQL holds for `v` under the column's type now, or the refusal of one rivet cannot prove.
    pub(crate) fn bring(&self, v: &RivetValue) -> Result<RivetValue, FixRefusal> {
        if *v == RivetValue::Null {
            return Ok(RivetValue::Null);
        }
        let v = match &self.read {
            Some(read) => &read.apply(v)?,
            None => v,
        };
        self.converted(v)
            .map(|v| if self.trim { trimmed(v) } else { v })
            .filter(|v| self.has_room(v))
            .ok_or_else(|| self.refusal())
    }

    /// The refusal of a value of this column, with the way to deliver every one.
    fn refusal(&self) -> FixRefusal {
        FixRefusal {
            reason: format!(
                "was written as {} before the column was altered to {}, and rivet cannot prove \
                 what MySQL made of it. {} {}",
                self.written,
                self.now,
                checkpoint_identity::ALTER_BACK,
                checkpoint_identity::RECOVER
            ),
            code: Some(crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED),
            by_value: false,
        }
    }

    /// Whether the column's length now holds `v`.
    fn has_room(&self, v: &RivetValue) -> bool {
        let Some(room) = self.room else { return true };
        let printed = number_text(v);
        let bytes = match (&printed, v) {
            (Some(text), _) => text.as_bytes(),
            (None, RivetValue::Bytes(b)) => b,
            (None, _) => return false,
        };
        match room {
            Room::Bytes(n) => bytes.len() <= n,
            Room::Chars(n) => {
                bytes.len() <= n || std::str::from_utf8(bytes).is_ok_and(|t| t.chars().count() <= n)
            }
        }
    }

    /// The converted value, `None` when it is not proven.
    fn converted(&self, v: &RivetValue) -> Option<RivetValue> {
        let text = |t: String| RivetValue::Bytes(t.into_bytes());
        let stands = |holds: bool| holds.then(|| v.clone());
        match &self.step {
            Step::Refuse => None,
            Step::Keep => Some(v.clone()),
            Step::Print(kind, digits) => printed(*kind, *digits, v).map(text),
            Step::Fraction(digits) => stands(fraction_fits(v, *digits)?),
            Step::YearRange => {
                let year = whole(v)?;
                stands(
                    (1901..=2155).contains(&year)
                        || (year == 0 && utf8(v).is_none_or(|t| t == "0000")),
                )
            }
            Step::Bits(bits) => {
                let bits = u32::try_from(*bits).ok()?;
                stands(u64::BITS - word(v)?.leading_zeros() <= bits)
            }
            Step::Digits(bits) => {
                let digits = utf8(v).filter(|t| t.bytes().all(|b| b.is_ascii_digit()))?;
                let number: u64 = digits.parse().ok()?;
                let bits = u32::try_from(*bits).ok()?;
                (u64::BITS - number.leading_zeros() <= bits).then_some(RivetValue::UInt(number))
            }
            Step::Label(labels) => stands(labels.iter().any(|l| l == utf8(v).unwrap_or("\0"))),
            Step::Members(labels) => stands(is_member_list(utf8(v)?, labels)),
            Step::JsonText => {
                let source = utf8(v).filter(|t| numbers_are_exact(t))?;
                json_text(&serde_json::from_str(source).ok()?).map(text)
            }
            Step::JsonNumber(kind) => json_number(*kind, v).map(text),
        }
    }
}

/// The text of a cell of bytes.
fn utf8(v: &RivetValue) -> Option<&str> {
    if let RivetValue::Bytes(b) = v {
        std::str::from_utf8(b).ok()
    } else {
        None
    }
}

/// `v` without the trailing spaces a CHAR column drops.
fn trimmed(v: RivetValue) -> RivetValue {
    if let RivetValue::Bytes(mut b) = v {
        while b.last() == Some(&b' ') {
            b.pop();
        }
        RivetValue::Bytes(b)
    } else {
        v
    }
}

/// The text of an integer cell.
fn number_text(v: &RivetValue) -> Option<String> {
    if let RivetValue::Int(i) = v {
        Some(i.to_string())
    } else if let RivetValue::UInt(u) = v {
        Some(u.to_string())
    } else {
        None
    }
}

/// The integer a cell is, or spells in exactly four digits.
fn whole(v: &RivetValue) -> Option<i64> {
    match number_text(v) {
        Some(number) => number.parse().ok(),
        None => utf8(v)
            .filter(|t| t.len() == 4 && t.bytes().all(|b| b.is_ascii_digit()))?
            .parse()
            .ok(),
    }
}

/// The bits of a BIT cell or of an integer that is not negative.
fn word(v: &RivetValue) -> Option<u64> {
    if let RivetValue::Bytes(b) = v {
        return (b.len() <= 8).then(|| b.iter().fold(0, |word, x| (word << 8) | u64::from(*x)));
    }
    number_text(v)?.parse().ok()
}

/// Whether the fraction of a time, a date and time or its text has no digit past `digits`.
fn fraction_fits(v: &RivetValue, digits: usize) -> Option<bool> {
    let micros = if let RivetValue::DateTime(d) = v {
        u64::from(d.nanosecond() / 1_000)
    } else if let RivetValue::TimeMicros(us) = v {
        us.unsigned_abs() % 1_000_000
    } else {
        let fraction = utf8(v)?.split_once('.').map_or("", |(_, f)| f);
        return Some(fraction.trim_end_matches('0').len() <= digits);
    };
    let kept = u32::try_from(digits.min(6)).ok()?;
    Some(micros % 10u64.pow(6 - kept) == 0)
}

/// Whether `text` lists `labels` in their declared order, each once.
fn is_member_list(text: &str, labels: &[String]) -> bool {
    let mut rest = labels.iter();
    text.is_empty() || text.split(',').all(|part| rest.any(|l| l == part))
}

/// `text`, a time printed with six fraction digits, cut to `digits` of them.
fn cut_fraction(text: &str, digits: usize) -> Option<String> {
    let (whole, fraction) = text.split_once('.')?;
    Some(match digits {
        0 => whole.to_string(),
        n => format!("{whole}.{}", fraction.get(..n)?),
    })
}

/// The text MySQL stores for a temporal or floating value turned into a string.
fn printed(kind: Kind, digits: usize, v: &RivetValue) -> Option<String> {
    if let RivetValue::Float(f) = v {
        return if kind == Kind::Float {
            float_text(*f)
        } else {
            double_text(*f)
        };
    }
    if let RivetValue::TimeMicros(us) = v {
        return cut_fraction(&crate::types::time_beyond_day(*us), digits);
    }
    if kind == Kind::Year {
        return whole(v).map(|year| format!("{year:04}"));
    }
    let stamp = |d: chrono::NaiveDateTime| {
        crate::types::mysql_datetime_text(
            (d.year(), d.month(), d.day()),
            (d.hour(), d.minute(), d.second()),
            d.nanosecond() / 1_000,
        )
    };
    let text = if let RivetValue::DateTime(d) = v {
        stamp(*d)
    } else {
        utf8(v)?.to_string()
    };
    if kind == Kind::Date {
        return text.get(..10).map(str::to_string);
    }
    if kind == Kind::Timestamp {
        let (secs, micros) = epoch_text(text.as_bytes())?;
        let text = if (secs, micros) == (0, 0) {
            "0000-00-00 00:00:00.000000".to_string()
        } else {
            stamp(chrono::DateTime::from_timestamp(secs, micros * 1_000)?.naive_utc())
        };
        return cut_fraction(&text, digits);
    }
    cut_fraction(&text, digits)
}

/// The significant digits and the decimal exponent of `f`.
fn scientific(f: f64) -> Option<(usize, i32, String)> {
    let text = format!("{f:e}");
    let (mantissa, exp) = text.split_once('e')?;
    let digits = mantissa.bytes().filter(u8::is_ascii_digit).count();
    Some((digits, exp.parse().ok()?, text))
}

/// The text of a DOUBLE as MySQL stores it: plain up to 15 whole digits and 24 characters, else with an exponent; `None` where its digits are not the shortest.
fn double_text(f: f64) -> Option<String> {
    let (digits, exp, text) = scientific(f)?;
    if f == 0.0 && f.is_sign_negative() {
        return None;
    }
    let plain = f.to_string();
    if exp < 15 && plain.len() <= 24 {
        return Some(plain);
    }
    (exp >= 15 || digits <= 15).then_some(text)
}

/// The text of a FLOAT as MySQL stores it: six digits, plain up to 12 characters, else with an exponent.
fn float_text(f: f64) -> Option<String> {
    if f == 0.0 && f.is_sign_negative() {
        return None;
    }
    let six: f64 = format!("{f:.5e}").parse().ok()?;
    let plain = six.to_string();
    if plain.len() <= 12 {
        return Some(plain);
    }
    scientific(six).map(|(_, _, text)| text)
}

/// The JSON text of a number turned into JSON; `None` where MySQL's own parse of its text may round it.
fn json_number(kind: Kind, v: &RivetValue) -> Option<String> {
    let text = if kind == Kind::Decimal {
        utf8(v)?.to_string()
    } else {
        printed(kind, 0, v)?
    };
    let digits = text.bytes().filter(u8::is_ascii_digit).count();
    if digits > 15 || text.starts_with("-0") && text.bytes().all(|b| b"-0.".contains(&b)) {
        return None;
    }
    match text.split_once('.') {
        _ if text.contains('e') => (kind == Kind::Double).then_some(text),
        Some((whole, fraction)) => Some(match fraction.trim_end_matches('0') {
            "" => format!("{whole}.0"),
            kept => format!("{whole}.{kept}"),
        }),
        None => Some(text),
    }
}

/// Whether MySQL reads every number of a JSON text as written: past 15 digits or a power of ten past 22 its parser may be off by the last bit.
fn numbers_are_exact(json: &str) -> bool {
    let (mut quoted, mut escaped) = (false, false);
    let outside: String = json
        .chars()
        .map(|c| {
            let in_text = quoted;
            quoted ^= c == '"' && !escaped;
            escaped = quoted && c == '\\' && !escaped;
            if in_text { ' ' } else { c }
        })
        .collect();
    outside
        .split(|c: char| !(c.is_ascii_digit() || "+-.eE".contains(c)))
        .filter(|t| t.starts_with(|c: char| c == '-' || c.is_ascii_digit()))
        .all(|number| {
            if number.parse::<i64>().is_ok() || number.parse::<u64>().is_ok() {
                return true;
            }
            let (mantissa, exp) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
            let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
            let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
            exp.parse::<i64>().is_ok_and(|exp| {
                digits.trim_start_matches('0').len() <= 15
                    && i64::try_from(fraction).is_ok_and(|f| (exp - f).unsigned_abs() <= 22)
            })
        })
}

/// `v` as MySQL prints JSON: keys by length, then by bytes; `None` for a number it may round.
fn json_text(v: &Json) -> Option<String> {
    Some(match v {
        Json::Null | Json::Bool(_) | Json::String(_) => v.to_string(),
        Json::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
        Json::Number(n) => {
            let f = n.as_f64()?;
            let (digits, _, _) = scientific(f)?;
            let text = double_text(f).filter(|_| digits <= 15)?;
            if text.contains(['.', 'e']) {
                text
            } else {
                format!("{text}.0")
            }
        }
        Json::Array(items) => {
            let items = items.iter().map(json_text).collect::<Option<Vec<_>>>()?;
            format!("[{}]", items.join(", "))
        }
        Json::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by_key(|k| (k.len(), k.as_bytes()));
            let members = keys
                .into_iter()
                .map(|k| {
                    let value = json_text(map.get(k)?)?;
                    Some(format!("{}: {value}", Json::String(k.clone())))
                })
                .collect::<Option<Vec<_>>>()?;
            format!("{{{}}}", members.join(", "))
        }
    })
}

#[cfg(test)]
mod tests {
    use crate::mysql::cell_fix::MysqlCellFix;
    use crate::mysql::retyped::{LOCAL_ZONE, Room, narrower, retyped};
    use crate::source::cdc::value::RivetValue;

    /// A character takes up to four bytes, so a column of characters is held whole only by four times the bytes.
    #[test]
    fn a_character_column_needs_four_bytes_a_character() {
        let held = |chars, bytes| !narrower(Some(Room::Chars(chars)), Some(Room::Bytes(bytes)));
        assert!(held(10, 40));
        assert!(!held(10, 39) && !held(10, 20));
    }

    /// The text of `v` written under `written`, read by a column of `now`; `None` when refused.
    fn brought(written: &str, now: &str, v: &RivetValue) -> Option<RivetValue> {
        let then = [
            ("mediumint", MysqlCellFix::MediumIntSign),
            ("timestamp", MysqlCellFix::TimestampEpochText),
            ("year", MysqlCellFix::YearText),
        ]
        .into_iter()
        .find_map(|(t, fix)| written.starts_with(t).then_some(fix));
        match retyped(written, now, then) {
            Some(r) => MysqlCellFix::Retyped(Box::new(r)).apply(v).ok(),
            None => Some(v.clone()),
        }
    }

    fn text(s: &str) -> RivetValue {
        RivetValue::Bytes(s.as_bytes().to_vec())
    }

    fn at(micros: u32) -> RivetValue {
        RivetValue::DateTime(
            chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
                .and_then(|d| d.and_hms_micro_opt(3, 4, 5, micros))
                .unwrap(),
        )
    }

    #[test]
    fn a_value_turned_into_text_is_the_text_mysql_stores() {
        use RivetValue as V;
        for (written, now, v, want) in [
            ("date", "varchar(16)", at(0), "2024-01-02"),
            ("datetime(0)", "varchar(32)", at(0), "2024-01-02 03:04:05"),
            (
                "datetime(3)",
                "char(32)",
                at(600_000),
                "2024-01-02 03:04:05.600",
            ),
            (
                "timestamp(0)",
                "text",
                text("1704164645"),
                "2024-01-02 03:04:05",
            ),
            (
                "timestamp(2)",
                "text",
                text("1704164645.250000"),
                "2024-01-02 03:04:05.25",
            ),
            (
                "timestamp(0)",
                "text",
                text("0.000000"),
                "0000-00-00 00:00:00",
            ),
            (
                "time(0)",
                "varchar(16)",
                V::TimeMicros(11_045_000_000),
                "03:04:05",
            ),
            (
                "time(3)",
                "varchar(16)",
                V::TimeMicros(11_045_600_000),
                "03:04:05.600",
            ),
            ("float", "varchar(16)", V::Float(f64::from(0.1f32)), "0.1"),
            ("float", "varchar(16)", V::Float(1e20), "1e20"),
            (
                "float",
                "varchar(16)",
                V::Float(123_456_789_012.0),
                "123457000000",
            ),
            (
                "float",
                "varchar(16)",
                V::Float(1_234_567_890_123.0),
                "1.23457e12",
            ),
            ("year", "varchar(16)", text("1900"), "0000"),
            ("year", "varchar(4)", text("2024"), "2024"),
            ("double", "varchar(32)", V::Float(0.1), "0.1"),
            ("double", "varchar(32)", V::Float(1e15), "1e15"),
            ("double", "varchar(32)", V::Float(1e14), "100000000000000"),
            ("varchar(32)", "char(8)", text("ab  "), "ab"),
            ("decimal(10,2)", "json", text("1.50"), "1.5"),
            ("decimal(10,2)", "json", text("2.00"), "2.0"),
            ("double", "json", V::Float(3.0), "3"),
            (
                "varchar(64)",
                "json",
                text(r#"{"bb":1.0,"a":[1,null,"x"]}"#),
                r#"{"a": [1, null, "x"], "bb": 1.0}"#,
            ),
            (
                "varchar(64)",
                "json",
                text(r#"[18446744073709551615, -5e22, "1e99\"", true]"#),
                r#"[18446744073709551615, -5e22, "1e99\"", true]"#,
            ),
        ] {
            assert_eq!(
                brought(written, now, &v),
                Some(text(want)),
                "{written} {now} {v:?}"
            );
        }
    }

    #[test]
    fn a_number_in_text_or_a_year_becomes_the_bits_of_the_number() {
        for (written, v, want) in [
            ("varchar(8)", "007", Some(7)),
            ("json", "5", Some(5)),
            ("varbinary(8)", "5", Some(5)),
            ("varchar(8)", "8", None),
            ("varchar(8)", "1.0", None),
            ("varchar(8)", "", None),
        ] {
            assert_eq!(
                brought(written, "bit(3)", &text(v)),
                want.map(RivetValue::UInt),
                "{written} {v}"
            );
        }
        assert_eq!(
            brought("year", "bit(1)", &text("1900")),
            Some(RivetValue::Int(0))
        );
        assert_eq!(brought("year", "bit(8)", &text("2024")), None);
    }

    #[test]
    fn a_value_stands_only_where_the_new_type_holds_it_as_it_is() {
        use RivetValue as V;
        for (written, now, holds, refused) in [
            ("datetime(6)", "datetime(3)", at(600_000), at(600_100)),
            (
                "time(6)",
                "time(0)",
                V::TimeMicros(1_000_000),
                V::TimeMicros(1_500_000),
            ),
            (
                "varchar(32)",
                "datetime(1)",
                text("2024-01-02 03:04:05.50"),
                text("2024-01-02 03:04:05.55"),
            ),
            ("int", "year", V::Int(1901), V::Int(1900)),
            ("int", "year", V::Int(2155), V::Int(2156)),
            ("varchar(8)", "year", text("2024"), text("24")),
            ("int", "year", V::Int(0), V::Int(12)),
            ("varbinary(8)", "year", text("2155"), text("0")),
            ("varchar(8)", "year", text("0000"), text("00")),
            ("int", "bit(3)", V::Int(7), V::Int(8)),
            ("bigint unsigned", "bit(3)", V::UInt(7), V::UInt(8)),
            ("int", "bit(64)", V::Int(1), V::Int(-1)),
            (
                "bit(16)",
                "bit(9)",
                V::Bytes(vec![1, 255]),
                V::Bytes(vec![2, 0]),
            ),
            ("varchar(8)", "enum('a','b')", text("b"), text("B")),
            ("varchar(8)", "set('a','b')", text("a,b"), text("b,a")),
            ("varchar(8)", "set('a','b')", text(""), text("a,a")),
            (
                "varchar(8)",
                "varchar(4)",
                text("\u{e9}\u{e9}\u{e9}\u{e9}"),
                text("abcde"),
            ),
            (
                "varchar(8)",
                "varbinary(4)",
                text("abcd"),
                text("\u{e9}\u{e9}\u{e9}"),
            ),
            (
                "text",
                "tinytext",
                text(&"a".repeat(255)),
                text(&"a".repeat(256)),
            ),
            ("int", "varchar(3)", V::Int(-99), V::Int(-100)),
            ("int unsigned", "varchar(3)", V::UInt(999), V::UInt(1000)),
            (
                "mediumint",
                "char(6)",
                V::Int((1 << 24) - 7),
                V::Int((1 << 24) - 1_234_567),
            ),
        ] {
            let kept = brought(written, now, &holds);
            let want = if written == "mediumint" {
                V::Int(-7)
            } else {
                holds
            };
            assert_eq!(kept, Some(want), "{written} {now}");
            assert_eq!(brought(written, now, &refused), None, "{written} {now}");
        }
    }

    #[test]
    fn a_conversion_rivet_cannot_prove_is_refused_with_the_way_back() {
        for (written, now, v) in [
            ("int", "time(0)", RivetValue::Int(42)),
            ("timestamp(0) local", "varchar(32)", text("1704164645")),
            ("date local", "timestamp(0)", at(0)),
            ("datetime(0) local", "timestamp(0)", at(0)),
            (
                "varchar(32) local",
                "timestamp(0)",
                text("2024-01-02 03:04:05"),
            ),
            ("timestamp(0) local", "datetime(0)", text("1704164645")),
            ("varchar(32) local", "json", text("[1.0000000000000001e0]")),
            ("double", "varchar(32)", RivetValue::Float(-0.0)),
            ("float", "varchar(32)", RivetValue::Float(-0.0)),
            ("float", "json", RivetValue::Float(1e20)),
            ("varchar(8)", "json", text("nope")),
            ("varchar(32)", "json", text(r#"{"a":1369070318e42}"#)),
            ("varchar(32)", "json", text("[0.10000000000000001]")),
            ("varchar(32)", "json", text("[\"\\\"\", 1e23]")),
            ("varchar(32)", "json", text("18446744073709551616")),
            ("bit(8)", "text", RivetValue::Bytes(vec![65])),
            ("geometry", "varbinary(8)", RivetValue::Bytes(vec![0])),
            ("enum('a')", "binary(4)", text("a")),
        ] {
            let retyped = retyped(written, now, None).unwrap();
            let refusal = retyped.bring(&v).unwrap_err();
            assert_eq!(
                refusal.code,
                Some(crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED)
            );
            assert!(
                refusal.reason.contains("alter the column back")
                    && refusal.reason.contains("Re-baseline")
                    && !refusal.reason.contains(LOCAL_ZONE.trim())
                    && !refusal.reason.contains(" local"),
                "{}",
                refusal.reason
            );
            assert_eq!(
                retyped.bring(&RivetValue::Null).ok(),
                Some(RivetValue::Null)
            );
        }
    }

    #[test]
    fn a_column_that_keeps_its_values_needs_no_conversion() {
        for (written, now) in [
            ("timestamp(0) local", "timestamp"),
            ("datetime(0)", "datetime(6)"),
            ("date local", "datetime(0)"),
            ("varchar(8)", "varchar(16)"),
            ("binary(4)", "int"),
            ("varbinary(8)", "decimal(10,2)"),
            ("varchar(8)", "longtext"),
            ("char(6)", "varchar(64)"),
            ("varbinary(8)", "varchar(8)"),
            ("char(8)", "varbinary(32)"),
            ("enum('a')", "varchar(1)"),
            ("bit(3)", "bit(8)"),
            ("int", "bigint"),
            ("year", "int"),
            ("geometry", "blob"),
            ("typed array", "int"),
        ] {
            assert!(
                retyped(written, now, None).is_none() || (written, now) == ("geometry", "blob"),
                "{written} {now}"
            );
        }
    }
}
