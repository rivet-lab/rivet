//! Oracle change capture through LogMiner (ADR-0037).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::NaiveDateTime;
use oracledb::{Connection, Cursor, Row};

use crate::config::{SourceType, TlsConfig};
use crate::error::Result;
use crate::source::catalog::ColumnAlter;
use crate::source::cdc::checkpoint_identity::IdentityVerdict;
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, Position, ReadableColumns, TxnFramer,
};
use crate::source::engine_interface::CdcAnchor;
use crate::source::oracle;
use crate::source::oracle::arrow_convert;
use crate::source::oracle::column_alters::alter_of;
use crate::source::oracle::ddl::{DdlReader, RowMove};
use crate::source::oracle::{KEYS_SQL, Ora, TextRows, connect, rows_about, text_rows};
use crate::sql::TableName;
use crate::types::kind::CommonKind;

/// What an Oracle change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const ORACLE_CDC_HINT: &str = "if this is a permissions/setup error: Oracle CDC mines redo with LogMiner from CDB$ROOT — the URL names the pluggable database's service, the user is a COMMON user (C##…) granted CREATE SESSION, SET CONTAINER, LOGMINING, EXECUTE_CATALOG_ROLE and SELECT on V_$DATABASE, V_$ARCHIVED_LOG, V_$LOG, V_$LOGFILE, V_$LOGMNR_CONTENTS, V_$LOGMNR_LOGS, V_$TRANSACTION, V_$PDB_INCARNATION with CONTAINER=ALL, plus SELECT on the captured tables — see the 'Oracle — LogMiner' section of docs/reference/cdc.md";

/// How an Oracle commit group buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "oracle",
        subject: "one commit SCN (one or more transactions)",
        unit: "commit SCN",
        label: "oracle-scn",
        repeats: "",
        head: (usize::MAX, usize::MAX),
    };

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

/// LogMiner returns names over 30 bytes as `UNSUPPORTED`.
const MAX_MINED_NAME: usize = 30;
/// Three select-list entries per column under Oracle's 1000-entry cap.
const MAX_COLUMNS: usize = 300;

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
    /// A DATE or TIMESTAMP declared text: Oracle's own text of its fields.
    StampText,
    /// A TIMESTAMP WITH TIME ZONE declared text: Oracle's own text of its UTC fields.
    StampTzText,
    /// A RAW declared text: upper-case hex.
    RawText,
    /// A BINARY_FLOAT declared text: the shortest text of the single.
    SingleText,
}
}

/// The common kinds the columns the stream captures are read as.
pub(super) fn common_kinds() -> Vec<CommonKind> {
    CommonKind::each_once(ColKind::ALL.into_iter().flat_map(ColKind::common_kinds))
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
            Self::Number
            | Self::Float
            | Self::Text
            | Self::StampText
            | Self::StampTzText
            | Self::RawText
            | Self::SingleText => self,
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
            Self::Text | Self::StampText | Self::StampTzText | Self::RawText | Self::SingleText => {
                vec![CommonKind::Text]
            }
            Self::Raw => vec![CommonKind::Binary],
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
        ColKind::Text => RivetValue::Bytes(text.as_bytes().to_vec()),
        ColKind::Raw => RivetValue::Bytes(decode_hex(text.trim()).ok_or_else(bad)?),
        ColKind::StampText => stamp_fields(text).ok_or_else(bad)?.text(),
        ColKind::StampTzText => {
            let (wall, offset) = text.trim().rsplit_once(' ').ok_or_else(bad)?;
            let wall = stamp_fields(wall).ok_or_else(bad)?;
            let secs = parse_offset(offset).ok_or_else(bad)?;
            wall.minus_seconds(secs).ok_or_else(bad)?.text()
        }
        ColKind::RawText => {
            decode_hex(text.trim()).ok_or_else(bad)?;
            RivetValue::Bytes(text.trim().to_ascii_uppercase().into_bytes())
        }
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

/// Whether `text` is how LogMiner prints Oracle's NUMBER infinity (`~`, `-~`) for a NUMBER or FLOAT column.
fn is_number_infinity(kind: ColKind, text: &str) -> bool {
    kind == ColKind::Number
        && matches!(text.trim(), "~" | "-~")
        && seeded!("oracle-cdc-number-infinity-uncoded", false, true)
}

/// Hex text (either case) as bytes; `None` on an odd length or a non-hex digit.
pub(super) fn decode_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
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
    #[expect(clippy::as_conversions)]
    let point = int.len() as i64 + exp;
    #[expect(clippy::as_conversions)]
    let (whole, fraction) = if point <= 0 {
        (
            String::new(),
            format!("{}{digits}", "0".repeat(point.unsigned_abs() as usize)),
        )
    } else if point as usize >= digits.len() {
        (
            format!("{digits}{}", "0".repeat(point as usize - digits.len())),
            String::new(),
        )
    } else {
        #[expect(clippy::as_conversions)]
        let (w, f) = digits.split_at(point as usize);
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
pub(super) const SIGNED_YEAR_PIN: &[&str] = &[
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

/// The database a checkpoint belongs to; the container fields are empty on a non-CDB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OraIdentity {
    pub(crate) dbid: String,
    pub(crate) db_unique_name: String,
    pub(crate) resetlogs: String,
    pub(crate) con_name: String,
    pub(crate) con_dbid: String,
    /// Where the PDB's own incarnation starts; `None` when the account may not read it.
    pub(crate) pdb_incarnation: Option<String>,
}

impl OraIdentity {
    fn from_position(pos: &Position) -> Option<Self> {
        let get = |k: &str| pos.0.get(k)?.as_str().map(str::to_string);
        Some(Self {
            dbid: get("dbid")?,
            db_unique_name: get("db_unique_name").unwrap_or_default(),
            resetlogs: get("resetlogs_change")?,
            con_name: get("con_name").unwrap_or_default(),
            con_dbid: get("con_dbid").unwrap_or_default(),
            pdb_incarnation: get("pdb_incarnation"),
        })
    }

    /// Why a rewind of this pluggable database goes unseen, and the grant that shows it; `None` when it is seen.
    fn rewind_unseen(&self) -> Option<String> {
        (!self.con_name.is_empty() && self.pdb_incarnation.is_none()).then(|| {
            format!(
                "oracle cdc: this account cannot read V$PDB_INCARNATION, so rivet cannot see a \
                 flashback or point-in-time recovery of the pluggable database {}, after which \
                 the destination keeps changes the database no longer has. As SYSDBA in \
                 CDB$ROOT: GRANT SELECT ON v_$pdb_incarnation TO the capture user CONTAINER = ALL",
                self.con_name
            )
        })
    }
}

/// Judge a resume: a checkpoint from another database, incarnation or PDB is foreign.
pub(crate) fn identity_verdict(
    checkpoint: Option<&OraIdentity>,
    server: &OraIdentity,
) -> IdentityVerdict {
    let Some(c) = checkpoint else {
        return IdentityVerdict::Unverifiable(
            "oracle cdc: this checkpoint records no database identity, so rivet cannot confirm \
             it belongs to this database"
                .into(),
        );
    };
    if c.dbid != server.dbid {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: this checkpoint was written against another database (DBID {} / {}, \
             this one is {} / {}). An SCN means nothing outside the database that issued it: \
             resuming would start at an arbitrary point and skip changes silently.",
            c.dbid, c.db_unique_name, server.dbid, server.db_unique_name
        ));
    }
    if c.resetlogs != server.resetlogs {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: the database was opened RESETLOGS since this checkpoint was written \
             (incarnation SCN {} is now {}). Its redo history was rewound, so changes the \
             checkpoint covers may no longer exist while the destination still holds them.",
            c.resetlogs, server.resetlogs
        ));
    }
    if c.con_dbid != server.con_dbid {
        return IdentityVerdict::Foreign(format!(
            "oracle cdc: this checkpoint belongs to another pluggable database ({} DBID {}, \
             the connection's is {} DBID {}).",
            c.con_name, c.con_dbid, server.con_name, server.con_dbid
        ));
    }
    if let Some(why) = server.rewind_unseen() {
        return IdentityVerdict::Unverifiable(why);
    }
    match (&c.pdb_incarnation, &server.pdb_incarnation) {
        (Some(was), Some(now)) if was != now => IdentityVerdict::Foreign(format!(
            "oracle cdc: the pluggable database {} was rewound (flashback or point-in-time \
             recovery) since this checkpoint was written (incarnation SCN {was} is now {now}). \
             The destination may hold changes the database no longer has.",
            server.con_name
        )),
        (None, Some(_)) => IdentityVerdict::Unverifiable(format!(
            "oracle cdc: this checkpoint does not record the incarnation of the pluggable \
             database {}, so this run cannot tell whether it was rewound since; the next \
             checkpoint records it",
            server.con_name
        )),
        _ => IdentityVerdict::Ok,
    }
}

/// A resume position: mine from `low_water`, deliver only commits after `commit_scn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scns {
    pub(crate) low_water: u64,
    pub(crate) commit_scn: u64,
}

impl Scns {
    /// Read from a checkpoint; a file that parses but lacks either SCN is refused, never treated as absent.
    pub(crate) fn from_position(pos: &Position, path: &str) -> Result<Self> {
        let get = |k: &str| {
            pos.0
                .get(k)
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
        };
        match (get("low_water"), get("commit_scn")) {
            (Some(0), Some(_)) => Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
                format!(
                    "oracle cdc: checkpoint '{path}' records a low-water SCN of 0. A rivet release \
                 up to 0.30 wrote that when it read a transaction whose START_SCN was not \
                 assigned yet: it is not a redo position, and no change was lost to log \
                 retention. The true low-water is unknown, so resuming from any other SCN could \
                 skip a long transaction's early changes. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            )),
            (Some(low_water), Some(commit_scn)) if low_water <= commit_scn => Ok(Self {
                low_water,
                commit_scn,
            }),
            _ => Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
                format!(
                    "oracle cdc: checkpoint '{path}' parses but carries no valid `low_water` / \
                 `commit_scn` pair — refusing to treat it as absent, which would re-anchor at \
                 the current SCN and skip everything since. Restore the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            )),
        }
    }

    /// What an event carries as `__pos`: the two SCNs only.
    fn position(self) -> Position {
        Position::new(serde_json::json!({
            "low_water": self.low_water.to_string(),
            "commit_scn": self.commit_scn.to_string(),
        }))
    }
}

/// `position` with the database identity added, as a checkpoint records it.
fn with_identity(position: &Position, id: &OraIdentity) -> Position {
    let mut v = position.json().clone();
    if let Some(o) = v.as_object_mut() {
        o.insert("dbid".into(), id.dbid.clone().into());
        o.insert("db_unique_name".into(), id.db_unique_name.clone().into());
        o.insert("resetlogs_change".into(), id.resetlogs.clone().into());
        o.insert("con_name".into(), id.con_name.clone().into());
        o.insert("con_dbid".into(), id.con_dbid.clone().into());
        if let Some(at) = &id.pdb_incarnation {
            o.insert("pdb_incarnation".into(), at.clone().into());
        }
    }
    Position::new(v)
}

/// One redo log file as the catalog lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LogFile {
    pub name: String,
    pub thread: u32,
    pub(crate) sequence: u64,
    pub first: u64,
    /// Exclusive upper SCN; `u64::MAX` for the current online group.
    pub next: u64,
}

/// The files that cover `[start, end]` — archived copies preferred, one per (thread, sequence).
pub(crate) fn plan_logs(
    archived: &[LogFile],
    online: &[LogFile],
    start: u64,
    end: u64,
) -> Result<Vec<LogFile>> {
    let mut by_seq: BTreeMap<(u32, u64), LogFile> = BTreeMap::new();
    for f in archived.iter().chain(online) {
        by_seq
            .entry((f.thread, f.sequence))
            .or_insert_with(|| f.clone());
    }
    let mut threads: BTreeMap<u32, Vec<LogFile>> = BTreeMap::new();
    for ((thread, _), f) in by_seq {
        if f.next > start && f.first <= end {
            threads.entry(thread).or_default().push(f);
        }
    }
    let log_gap = |why: String| {
        seeded!(
            "oracle-cdc-log-gap-uncoded",
            crate::seeded::uncoded(why),
            crate::source::cdc::checkpoint_identity::log_gap(why)
        )
    };
    if threads.is_empty() {
        return Err(log_gap(format!(
            "oracle cdc: no redo log covers SCN {start}..{end} — the archived logs the checkpoint \
             needs are gone. The changes between the checkpoint and the oldest available log are \
             LOST to this stream. {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        )));
    }
    let mut out = Vec::new();
    for (thread, files) in threads {
        let oldest = files.first().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("oracle cdc: thread {thread} was listed with no redo log"),
            )
        })?;
        if oldest.first > start {
            return Err(log_gap(format!(
                "oracle cdc: the oldest redo log still available for thread {thread} starts at SCN \
                 {} but the checkpoint needs {start} — the archives in between were deleted and the \
                 changes they held are LOST to this stream. {}",
                oldest.first,
                crate::source::cdc::checkpoint_identity::RECOVER
            )));
        }
        for [older, newer] in files.array_windows() {
            if newer.sequence != older.sequence + 1 {
                return Err(log_gap(format!(
                    "oracle cdc: redo sequence {} of thread {thread} is missing (have {} then {}) — \
                     the changes it held are LOST to this stream. Restore the archived log, or: {}",
                    older.sequence + 1,
                    older.sequence,
                    newer.sequence,
                    crate::source::cdc::checkpoint_identity::RECOVER
                )));
            }
        }
        out.extend(files);
    }
    Ok(out)
}

/// Whether an idle or fully acknowledged drain may move the checkpoint to the open-time frontier.
pub(crate) fn frontier_is_due(
    exhausted: bool,
    outstanding: bool,
    frontier: Scns,
    from: Scns,
) -> bool {
    exhausted && !outstanding && frontier.commit_scn > from.commit_scn
}

/// How many times one stream re-plans its logs after the redo log set changed under LogMiner.
const REMINE_ATTEMPTS: u32 = 5;

/// Whether an ORA code means a registered redo file no longer holds what was listed.
pub(crate) fn log_set_changed(code: u32) -> bool {
    matches!(code, 310 | 1291 | 1368)
}

/// Whether a rendered driver error (never rivet's own `oracle cdc:` verdict) carries any ORA code [`log_set_changed`] accepts.
pub(crate) fn names_a_log_set_change(rendered: &str) -> bool {
    !rendered.contains("oracle cdc:")
        && rendered
            .match_indices("ORA-")
            .filter_map(|(i, _)| rendered.get(i + 4..i + 9)?.parse().ok())
            .any(log_set_changed)
}

/// A registered log set rivet itself found unsound.
#[derive(Debug)]
pub(crate) enum LogSetFault {
    /// `V$LOGMNR_LOGS.STATUS = 4` inside `[low_water, end]`: a needed file is missing from the list.
    Hole(u64, u64),
    /// An online member was reused for another sequence before the read was known complete.
    Reused { name: String, sequence: u64 },
}

impl std::fmt::Display for LogSetFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Hole(lo, hi) => write!(
                f,
                "oracle cdc: LogMiner reports a missing log file inside SCN {lo}..{hi} — the \
                 changes it held are LOST to this stream. Restore the archived log, or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
            Self::Reused { name, sequence } => write!(
                f,
                "oracle cdc: the online redo log {name} was reused while LogMiner read sequence \
                 {sequence}, so its tail may be unread; nothing past it was checkpointed, so \
                 rerunning resumes without loss"
            ),
        }
    }
}

impl std::error::Error for LogSetFault {}

impl crate::error::Coded for LogSetFault {
    fn code(&self) -> crate::error::Code {
        match self {
            Self::Hole(..) => crate::error::codes::SOURCE_CDC_LOG_GAP,
            Self::Reused { .. } => crate::error::codes::SOURCE_CDC_LOG_SET_CHANGED,
        }
    }
}

/// Whether `e` may be cured by re-listing the logs.
pub(crate) fn re_plannable(e: &anyhow::Error) -> bool {
    e.is::<LogSetFault>() || names_a_log_set_change(&format!("{e:#}"))
}

/// Whether a `COUNT(*)` of online members still holding a file's sequence proves it unreused.
pub(crate) fn still_holds(count: Option<&str>) -> bool {
    count.is_some_and(|c| c != "0")
}

/// Whether the read of online file `f` must be proven whole before a group committed at `commit` is queued (`None`.
pub(crate) fn read_past(f: &LogFile, commit: Option<u64>) -> bool {
    commit.is_none_or(|c| c >= f.next)
}

/// The wait before re-plan `attempt` (0-based) after `e`, or `None` when `e` is not [`re_plannable`] or the attempts are spent.
pub(crate) fn remine_backoff(e: &anyhow::Error, attempt: u32) -> Option<std::time::Duration> {
    (attempt < REMINE_ATTEMPTS && re_plannable(e))
        .then(|| std::time::Duration::from_millis(200 << attempt))
}

/// Spend one of `spent` re-plans on `e`: the wait before it, or `e` as the final error.
pub(crate) fn spend_remine(spent: &mut u32, e: anyhow::Error) -> Result<std::time::Duration> {
    let Some(wait) = remine_backoff(&e, *spent) else {
        return Err(log_set_changed_error(e));
    };
    *spent += 1;
    log::warn!(target: "rivet::source::oracle::cdc",
        "oracle cdc: re-planning the redo logs in {wait:?} (attempt {spent} of \
         {REMINE_ATTEMPTS}) after: {e:#}"
    );
    Ok(wait)
}

/// `e` as rivet's own verdict when the log set kept changing (no setup hint rides on it), else `e`.
pub(crate) fn log_set_changed_error(e: anyhow::Error) -> anyhow::Error {
    if !names_a_log_set_change(&format!("{e:#}")) {
        return e;
    }
    e.context(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_LOG_SET_CHANGED,
        format!(
            "oracle cdc: the redo log changed under LogMiner {REMINE_ATTEMPTS} times while mining \
             (a log switch reused or archived a file it had registered); nothing past the last \
             acknowledged change was checkpointed, so rerunning resumes without loss"
        ),
    ))
}

/// A configured table resolved to the catalog, with the spelling its events carry.
#[derive(Debug, Clone)]
struct Captured {
    owner: String,
    table: String,
    ev_schema: String,
    ev_table: String,
    columns: Vec<(String, ColKind)>,
    names: Arc<[String]>,
    /// Whether a row keeps its ROWID for a whole transaction: a heap table without row movement.
    rowid_stable: bool,
    /// The tables whose truncate or partition DDL can reach this one's rows through a foreign key or a cluster: schema, and name when the account may read it.
    parents: Vec<(String, Option<String>)>,
}

/// A mined change's row identity: its ROWID on a table where it is stable, `None` elsewhere and for an UPDATE that changed no value, whose redo names no row.
pub(crate) fn row_identity(
    rowid: Option<&str>,
    stable: bool,
    unchanged: bool,
    owner: &str,
    table: &str,
) -> Result<Option<String>> {
    let named = rowid.filter(|r| {
        r.get(6..)
            .is_some_and(|tail| tail.bytes().any(|b| b != b'A'))
    });
    if !stable || (unchanged && named.is_none()) {
        return Ok(None);
    }
    let Some(r) = named else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_UNDECODABLE,
            "oracle cdc: LogMiner gave a change to heap table `{owner}.{table}` no row id ({}). \
             rivet pairs the key moves of one statement by it, so it refuses rather than guess. \
             {}",
            rowid.unwrap_or("NULL"),
            crate::source::cdc::checkpoint_identity::RECOVER
        );
    };
    Ok(Some(r.to_string()))
}

/// The configured `[owner.]table` split the way routing compares it.
fn event_spelling(configured: &str) -> (String, String) {
    match configured.rsplit_once('.') {
        Some((o, t)) => (o.to_string(), t.to_string()),
        None => (String::new(), configured.to_string()),
    }
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The first column of `sql`'s first row as text.
fn scalar(conn: &Connection, sql: &str) -> Result<Option<String>> {
    let row = conn.query(sql, &[]).ora()?.next().transpose().ora()?;
    row.map(|r| r.get::<Option<String>>(0).ora())
        .transpose()
        .map(Option::flatten)
}

/// Every row of `sql`, each cell as text.
fn rows(conn: &Connection, sql: &str) -> Result<TextRows> {
    text_rows(conn.query(sql, &[]).ora()?)
}

fn scn(conn: &Connection, sql: &str) -> Result<u64> {
    scalar(conn, sql)?
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!("oracle cdc: could not read an SCN from `{sql}`"),
            )
        })
}

/// The connection's container: `(CON_ID, name, DBID)`, name and DBID empty on a non-CDB.
fn container(conn: &Connection) -> Result<(String, String, String)> {
    let r = rows(
        conn,
        "SELECT SYS_CONTEXT('USERENV','CON_ID'), SYS_CONTEXT('USERENV','CON_NAME'), \
                SYS_CONTEXT('USERENV','CON_DBID') FROM dual",
    )?;
    let r = r.into_iter().next().unwrap_or_default();
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    named_container(cell(0), cell(1), cell(2))
}

/// What [`container`] answers for the session's `CON_ID`, `CON_NAME` and `CON_DBID`; the root itself is refused.
fn named_container(id: String, name: String, dbid: String) -> Result<(String, String, String)> {
    match id.as_str() {
        "0" => Ok((id, String::new(), String::new())),
        "1" => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: the URL connects to CDB$ROOT — point it at the pluggable database \
             that holds the tables (its service name); rivet switches to the root to mine"
        ),
        _ => Ok((id, name, dbid)),
    }
}

/// One column as `all_tab_cols` describes it, for the check that LogMiner can capture its table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogColumn {
    pub name: String,
    pub data_type: String,
    pub identity: bool,
    pub(crate) virtual_col: bool,
}

/// The columns of the table `owner_pred`.`table_pred` name (SQL predicates), as the capture reads them.
pub fn catalog_columns_sql(owner_pred: &str, table_pred: &str) -> String {
    format!(
        "SELECT owner, table_name, column_name, data_type, identity_column, \
                virtual_column FROM all_tab_cols \
          WHERE owner = {owner_pred} AND table_name = {table_pred} AND hidden_column = 'NO' \
          ORDER BY column_id"
    )
}

/// The server's major version, which decides whether LogMiner mines a table with an identity column.
pub const MAJOR_VERSION_SQL: &str = "SELECT TO_CHAR(MAX(TO_NUMBER(REGEXP_SUBSTR(version, '^[0-9]+')))) \
     FROM product_component_version";

/// Why LogMiner cannot capture `owner.table` whole, or `None` when it can.
pub fn unmineable(owner: &str, table: &str, cols: &[CatalogColumn], major: u32) -> Option<String> {
    if owner.len() > MAX_MINED_NAME || table.len() > MAX_MINED_NAME {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` has a name over {MAX_MINED_NAME} bytes, which LogMiner \
             reports as UNSUPPORTED and never decodes"
        ));
    }
    let mut refused = Vec::new();
    for c in cols {
        let name = &c.name;
        if name.len() > MAX_MINED_NAME || name.contains(['.', '"', '\'']) {
            refused.push(format!("{name} (a name LogMiner cannot address)"));
        } else if c.virtual_col {
            refused.push(format!(
                "{name} (a virtual column: it has no redo, so every change would carry NULL)"
            ));
        } else if c.identity && major < 23 {
            refused.push(format!(
                "{name} (an identity column: LogMiner ignores the whole table before 23)"
            ));
        }
        if ColKind::of(&c.data_type).is_none() {
            refused.push(format!("{name} {}", c.data_type));
        }
    }
    if !refused.is_empty() {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` cannot be captured: {}. Supported: NUMBER, \
             FLOAT, BINARY_FLOAT/DOUBLE, DATE, TIMESTAMP (any zone form), VARCHAR2, NVARCHAR2, \
             CHAR, NCHAR, RAW. Export the table in batch, or capture a table without them.",
            refused.join(", ")
        ));
    }
    if cols.len() > MAX_COLUMNS {
        return Some(format!(
            "oracle cdc: `{owner}.{table}` has {} columns; rivet mines at most {MAX_COLUMNS}",
            cols.len()
        ));
    }
    None
}

/// Refuse a table [`unmineable`] names a reason for.
pub fn refuse_unmineable(
    owner: &str,
    table: &str,
    cols: &[CatalogColumn],
    major: u32,
) -> Result<()> {
    match unmineable(owner, table, cols, major) {
        Some(why) => crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNSUPPORTED, "{why}"),
        None => Ok(()),
    }
}

/// The catalog rows of one table as `(owner, table, columns)`, refused by [`unmineable`] when LogMiner cannot capture the table whole.
fn refuse_unmineable_rows(
    rows: &[Vec<Option<String>>],
    major: u32,
) -> Result<(String, String, Vec<CatalogColumn>)> {
    let [Some(owner), Some(table), ..] = rows.first().map_or(&[][..], Vec::as_slice) else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "oracle cdc: the catalog answered no owner and table name for a captured table"
        );
    };
    let catalog: Vec<CatalogColumn> = rows.iter().map(|r| catalog_column(r)).collect();
    refuse_unmineable(owner, table, &catalog, major)?;
    Ok((owner.clone(), table.clone(), catalog))
}

/// Refuse `configured` when LogMiner cannot capture it whole, asked through the catalog reads of `read`; a table the catalog does not show is left to the run.
pub(crate) fn refuse_unmineable_by(
    configured: &str,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<()> {
    let (owner, table) =
        crate::sql::oracle_catalog_preds(crate::sql::TableName::written(configured));
    let rows = read(&catalog_columns_sql(&owner, &table))?;
    if rows.is_empty() {
        return Ok(());
    }
    let major = read(MAJOR_VERSION_SQL)?
        .first()
        .and_then(|r| r.first().cloned().flatten())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    refuse_unmineable_rows(&rows, major).map(|_| ())
}

/// The catalog row `(owner, table, column, type, identity, virtual)` as a [`CatalogColumn`].
pub fn catalog_column(r: &[Option<String>]) -> CatalogColumn {
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    CatalogColumn {
        name: cell(2),
        data_type: cell(3),
        identity: cell(4) == "YES",
        virtual_col: cell(5) == "YES",
    }
}

/// The grants a `columns_from: grants` run resolved before its anchor, by configured table.
pub(crate) type Grants = Arc<HashMap<String, ReadableColumns>>;

/// The columns of `configured` the run may deliver: the catalog's, narrowed to the resolved grants when there are any.
pub(crate) fn under_grants(
    columns: Vec<(String, ColKind)>,
    configured: &str,
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<(String, ColKind)>> {
    let Some(grants) = grants else {
        return Ok(columns);
    };
    let Some(readable) = grants.get(configured) else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "oracle cdc: `{configured}` was not part of the grants this run resolved under \
             `columns_from: grants`; nothing was read or written"
        );
    };
    if let Some(gone) = readable
        .columns
        .iter()
        .find(|c| !columns.iter().any(|(n, _)| n == *c))
    {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "oracle cdc: `{configured}` no longer has the column `{gone}` the run resolved under \
             `columns_from: grants`; nothing was read or written"
        );
    }
    Ok(columns
        .into_iter()
        .filter(|(n, _)| readable.columns.contains(n))
        .collect())
}

/// The server's major version from the `MAJOR_VERSION_SQL` answer, `0` when it does not say.
fn major_of(answer: Option<String>) -> u32 {
    answer.and_then(|v| v.parse().ok()).unwrap_or(0)
}

/// The catalog of the configured table `cfg` as `(owner, table, columns)` from its catalog `cols`, refused by code when it is missing or LogMiner cannot capture it whole.
fn catalog_of(
    cfg: &str,
    cols: &[Vec<Option<String>>],
    major: u32,
) -> Result<(String, String, Vec<CatalogColumn>)> {
    if cols.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_TABLE_NOT_FOUND,
            "oracle cdc: table `{cfg}` not found or not readable — Oracle stores unquoted names \
             upper-case; check the spelling and that the capture user can SELECT it"
        )
    }
    refuse_unmineable_rows(cols, major)
}

/// Refuse, by the code a run raises, a configured table LogMiner cannot capture whole; `check` asks it before any run.
pub fn refuse_uncapturable_tables(
    url: &str,
    tls: Option<&TlsConfig>,
    tables: &[String],
) -> Result<()> {
    let conn = connect(url, tls)?;
    let major = major_of(scalar(&conn, MAJOR_VERSION_SQL)?);
    refuse_unmineable_tables(tables, major, |cfg| {
        let (owner, table) = crate::sql::oracle_catalog_preds(crate::sql::TableName::written(cfg));
        rows(&conn, &catalog_columns_sql(&owner, &table))
    })
}

/// The first of `tables` whose catalog rows, read by `read`, are empty or LogMiner cannot mine is refused by code; later tables are not read.
fn refuse_unmineable_tables(
    tables: &[String],
    major: u32,
    mut read: impl FnMut(&str) -> Result<Vec<Vec<Option<String>>>>,
) -> Result<()> {
    tables
        .iter()
        .try_for_each(|cfg| catalog_of(cfg, &read(cfg)?, major).map(drop))
}

fn resolve_tables(
    conn: &Connection,
    configured: &[String],
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<Captured>> {
    let major = major_of(scalar(conn, MAJOR_VERSION_SQL)?);
    let mut out = Vec::new();
    for cfg in configured {
        let (owner, table) = crate::sql::oracle_catalog_preds(crate::sql::TableName::written(cfg));
        let cols = rows(conn, &catalog_columns_sql(&owner, &table))?;
        let (o, t, catalog) = catalog_of(cfg, &cols, major)?;
        let columns: Vec<(String, ColKind)> = under_grants(
            catalog
                .iter()
                .filter_map(|c| ColKind::of(&c.data_type).map(|k| (c.name.clone(), k)))
                .collect(),
            cfg,
            grants,
        )?;
        let (ev_schema, ev_table) = event_spelling(cfg);
        let names: Arc<[String]> = columns.iter().map(|(n, _)| n.clone()).collect();
        let rowid_stable = rows_about(
            conn,
            "SELECT 'Y' FROM all_tables WHERE owner = :own AND table_name = :tab \
                AND row_movement = 'DISABLED' AND iot_type IS NULL",
            Some(&o),
            &t,
        )?
        .iter()
        .flatten()
        .any(Option::is_some);
        let parents = parents_of(&o, &t, &mut |o, t| parents_step(conn, o, t))?;
        out.push(Captured {
            owner: o,
            table: t,
            ev_schema,
            ev_table,
            columns,
            names,
            rowid_stable,
            parents,
        });
    }
    Ok(out)
}

/// The tables one step up from `:own.:tab` over a cascading or partitioning foreign key.
const PARENTS_SQL: &str = "SELECT c.r_owner, p.table_name \
     FROM all_constraints c LEFT JOIN all_constraints p \
     ON p.owner = c.r_owner AND p.constraint_name = c.r_constraint_name \
     WHERE c.owner = :own AND c.table_name = :tab AND c.constraint_type = 'R' \
     AND (c.delete_rule = 'CASCADE' OR c.constraint_name IN (SELECT ref_ptn_constraint_name \
     FROM all_part_tables WHERE owner = :own AND table_name = :tab))";

/// The rows [`parents_of`] asks for one table: its cluster, and the parents of its foreign keys when it has any.
fn parents_step(conn: &Connection, owner: &str, table: &str) -> Result<TextRows> {
    let mut found = rows_about(
        conn,
        "SELECT cluster_owner, cluster_name FROM all_tables \
          WHERE owner = :own AND table_name = :tab AND cluster_name IS NOT NULL",
        Some(owner),
        table,
    )?;
    let has_foreign_key = rows_about(conn, KEYS_SQL, Some(owner), table)?
        .iter()
        .any(|r| r.first().is_some_and(|kind| kind.as_deref() == Some("R")));
    if has_foreign_key {
        found.extend(rows_about(conn, PARENTS_SQL, Some(owner), table)?);
    }
    Ok(found)
}

/// Every table above `owner.table` whose emptied rows take this one's with them.
fn parents_of(
    owner: &str,
    table: &str,
    step: &mut dyn FnMut(&str, &str) -> Result<TextRows>,
) -> Result<Vec<(String, Option<String>)>> {
    let mut found: Vec<(String, Option<String>)> = Vec::new();
    let mut open = vec![(owner.to_string(), table.to_string())];
    while let Some((o, t)) = open.pop() {
        for row in step(&o, &t)? {
            let mut cells = row.into_iter();
            let Some(schema) = cells.next().flatten() else {
                continue;
            };
            let parent = (schema, cells.next().flatten());
            if found.contains(&parent) {
                continue;
            }
            if let (schema, Some(name)) = &parent {
                open.push((schema.clone(), name.clone()));
            }
            found.push(parent);
        }
    }
    Ok(found)
}

/// Why a table's redo cannot carry a whole row image, from its supplemental log groups.
pub(crate) fn logging_gap(
    owner: &str,
    table: &str,
    db_all: bool,
    groups: &[String],
) -> Option<String> {
    if db_all || groups.iter().any(|g| g == "ALL COLUMN LOGGING") {
        return None;
    }
    Some(format!(
        "`{owner}.{table}` has no ALL COLUMNS supplemental logging, so an UPDATE's redo carries \
         only the changed columns and a DELETE's only the key. Run as a DBA: ALTER TABLE \
         \"{owner}\".\"{table}\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"
    ))
}

/// The first captured table whose redo cannot carry a whole row, with the statement that fixes it.
fn logging_check(conn: &Connection, tables: &[Captured]) -> Result<Option<String>> {
    let db_all = scalar(conn, "SELECT supplemental_log_data_all FROM v$database")
        .ok()
        .flatten()
        .is_some_and(|v| v == "YES");
    for t in tables {
        let groups: Vec<String> = rows_about(
            conn,
            "SELECT log_group_type FROM all_log_groups WHERE owner = :own AND table_name = :tab",
            Some(&t.owner),
            &t.table,
        )?
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect();
        if let Some(why) = logging_gap(&t.owner, &t.table, db_all, &groups) {
            return Ok(Some(why));
        }
    }
    Ok(None)
}

/// The SCN the current incarnation of the connected PDB was opened at; `None` without the grant.
fn pdb_incarnation(conn: &Connection) -> Result<Option<String>> {
    none_when_denied(scalar(
        conn,
        "SELECT TO_CHAR(MAX(end_resetlogs_scn)) FROM v$pdb_incarnation \
          WHERE status = 'CURRENT' AND con_id = SYS_CONTEXT('USERENV','CON_ID')",
    ))
}

/// `read`, with a view the account may not read as `None`; any other failure stays one.
fn none_when_denied(read: Result<Option<String>>) -> Result<Option<String>> {
    match read {
        Err(e) if oracle::privilege_denied(&e) => Ok(None),
        other => other,
    }
}

/// Switch a session of the pluggable database `con_name` to the root; a database without containers has none.
fn enter_the_root(conn: &Connection, con_name: &str) -> Result<()> {
    if con_name.is_empty() {
        return Ok(());
    }
    let switched = conn.execute("ALTER SESSION SET CONTAINER = CDB$ROOT", &[]);
    switched.map(drop).ora().map_err(|e| {
        denied_log(e, |e| {
            e.context(
                "oracle cdc: the capture user must be a COMMON user (C##…) with SET \
                 CONTAINER, LOGMINING and EXECUTE_CATALOG_ROLE granted CONTAINER=ALL",
            )
        })
    })
}

/// `e` as the refusal of an unreadable log when the server denied a right, `otherwise` of it when it did not.
fn denied_log(
    e: anyhow::Error,
    otherwise: impl FnOnce(anyhow::Error) -> anyhow::Error,
) -> anyhow::Error {
    if crate::source::oracle::privilege_denied(&e) {
        crate::source::cdc::log_unreadable("oracle", &format!("{e:#}"), ORACLE_CDC_HINT)
    } else {
        otherwise(e)
    }
}

/// Switch to the root and read the database identity; refuse a source that cannot be mined.
fn root_identity(conn: &Connection, con_name: String, con_dbid: String) -> Result<OraIdentity> {
    let mut incarnation = None;
    if !con_name.is_empty() {
        incarnation = pdb_incarnation(conn)?;
        enter_the_root(conn, &con_name)?;
    }
    refuse_an_unreadable_log(conn)?;
    let r = rows(
        conn,
        "SELECT TO_CHAR(dbid), db_unique_name, TO_CHAR(resetlogs_change#), log_mode, \
                supplemental_log_data_min FROM v$database",
    )?;
    let r = r.into_iter().next().unwrap_or_default();
    let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    refuse_unminable_database(&cell(3), &cell(4))?;
    Ok(OraIdentity {
        dbid: cell(0),
        db_unique_name: cell(1),
        resetlogs: cell(2),
        con_name,
        con_dbid,
        pdb_incarnation: incarnation,
    })
}

/// Refuse a database LogMiner cannot capture from: not in ARCHIVELOG mode, or without minimal supplemental logging.
fn refuse_unminable_database(log_mode: &str, supplemental: &str) -> Result<()> {
    if log_mode != "ARCHIVELOG" {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: the database runs in {} mode; LogMiner capture needs ARCHIVELOG so redo \
         survives a log switch. As SYSDBA: SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE \
         ARCHIVELOG; ALTER DATABASE OPEN;",
            log_mode
        )
    }
    if supplemental != "YES" && supplemental != "IMPLICIT" {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: minimal supplemental logging is off, so LogMiner cannot decode DML. As a \
         DBA in CDB$ROOT: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA; (redo written before it \
         stays undecodable)"
        )
    }
    Ok(())
}

/// The oldest open transaction's start SCN (or the current SCN), read in the capture's OWN container.
fn low_water_here(conn: &Connection) -> Result<u64> {
    let r = rows(
        conn,
        "SELECT TO_CHAR(d.current_scn), TO_CHAR(t.start_scn) \
           FROM v$database d LEFT JOIN v$transaction t ON 1 = 1",
    )
    .map_err(|e| denied_log(e, |e| e))?;
    let parse = |c: &Option<String>| c.as_deref().and_then(|s| s.parse::<u64>().ok());
    let current = r.first().and_then(|r| r.first().and_then(parse));
    let starts: Option<Vec<u64>> = r
        .iter()
        .filter_map(|r| r.get(1).cloned().flatten())
        .map(|s| s.parse().ok())
        .collect();
    current
        .zip(starts)
        .map(|(current, starts)| low_water_of(current, &starts))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                "oracle cdc: could not read the low-water SCN".to_string(),
            )
        })
}

/// The oldest open transaction's start SCN, or `current`.
fn low_water_of(current: u64, starts: &[u64]) -> u64 {
    starts
        .iter()
        .copied()
        .filter(|&s| s != 0)
        .fold(current, u64::min)
}

/// Commit an empty transaction and wait for the log writer, so every commit up to now is in the redo files LogMiner reads.
fn flush_redo(conn: &Connection) -> Result<()> {
    conn.execute(
        "DECLARE id VARCHAR2(200); BEGIN id := DBMS_TRANSACTION.LOCAL_TRANSACTION_ID(TRUE); \
         COMMIT WRITE IMMEDIATE WAIT; END;",
        &[],
    )
    .ora()
    .map(drop)
    .map_err(|e| {
        e.context(
            "oracle cdc: could not make the server write its redo to disk before mining; without \
             that, commits still in memory would be skipped",
        )
    })
}

/// `(low_water, bound)`: the low-water mark read first (in the PDB), then the current SCN.
fn pin_frontier(conn: &Connection, low_water: u64) -> Result<Scns> {
    let commit_scn = scn(conn, "SELECT TO_CHAR(current_scn) FROM v$database")?;
    flush_redo(conn)?;
    Ok(Scns {
        low_water,
        commit_scn,
    })
}

/// The available redo files of the current incarnation, online read FIRST.
fn list_logs(conn: &Connection, resetlogs: &str) -> Result<(Vec<LogFile>, Vec<LogFile>)> {
    let parse = |r: Vec<Option<String>>| -> Option<LogFile> {
        let n = |i: usize| r.get(i)?.as_deref()?.parse::<u64>().ok();
        #[expect(clippy::as_conversions)]
        Some(LogFile {
            name: r.first()?.clone()?,
            thread: n(1)? as u32,
            sequence: n(2)?,
            first: n(3)?,
            next: n(4).unwrap_or(u64::MAX),
        })
    };
    let online = rows(
        conn,
        "SELECT MIN(f.member), TO_CHAR(l.thread#), TO_CHAR(l.sequence#), \
                TO_CHAR(l.first_change#), \
                CASE WHEN l.status = 'CURRENT' THEN NULL ELSE TO_CHAR(l.next_change#) END \
           FROM v$log l JOIN v$logfile f ON f.group# = l.group# \
          WHERE l.status <> 'UNUSED' GROUP BY l.thread#, l.sequence#, l.first_change#, \
                l.next_change#, l.status ORDER BY l.thread#, l.sequence#",
    )?;
    let archived = rows(
        conn,
        &format!(
            "SELECT name, TO_CHAR(thread#), TO_CHAR(sequence#), TO_CHAR(first_change#), \
                    TO_CHAR(next_change#) FROM v$archived_log \
              WHERE status = 'A' AND deleted = 'NO' AND name IS NOT NULL \
                AND resetlogs_change# = {resetlogs} ORDER BY dest_id, thread#, sequence#"
        ),
    )?;
    Ok((
        archived.into_iter().filter_map(parse).collect(),
        online.into_iter().filter_map(parse).collect(),
    ))
}

/// The contents query's columns ahead of the per-column slots, in select order.
const FIXED_COLUMNS: [&str; 12] = [
    "TO_CHAR(COMMIT_SCN)",
    "TO_CHAR(SEQUENCE#)",
    "RAWTOHEX(XID)",
    "OPERATION",
    "SEG_OWNER",
    "TABLE_NAME",
    "TO_CHAR(STATUS)",
    "INFO",
    "CASE WHEN OPERATION = 'DDL' THEN SQL_REDO END",
    "ROW_ID",
    "TO_CHAR(SCN)",
    "USERNAME",
];

/// The operations LogMiner writes for a captured table that change no row of it.
const ROWLESS_OPERATIONS: &str = "'INTERNAL', 'SELECT_FOR_UPDATE'";

/// Select-list index of column `j`'s `COLUMN_PRESENT` bits.
fn presence_slot(j: usize) -> usize {
    FIXED_COLUMNS.len() + 3 * j
}

/// Select-list index of column `j`'s mined value from `side`.
fn value_slot(j: usize, side: Side) -> usize {
    presence_slot(j)
        + match side {
            Side::Redo => 1,
            Side::Undo => 2,
        }
}

/// The column name `DBMS_LOGMNR` takes, quoted so that it matches the catalog's own spelling.
fn mined_column(owner: &str, table: &str, column: &str) -> String {
    if seeded!("logminer-folds-a-column-name", true, false) {
        return format!("{owner}.{table}.{column}");
    }
    format!("\"{owner}\".\"{table}\".\"{column}\"")
}

/// The contents query's select list: the fixed columns, then three slots per column.
fn contents_select(tables: &[Captured]) -> Vec<String> {
    let slots = tables.iter().map(|t| t.columns.len()).max().unwrap_or(0);
    let is = |t: &Captured| {
        format!(
            "SEG_OWNER = {} AND TABLE_NAME = {}",
            lit(&t.owner),
            lit(&t.table)
        )
    };
    let per_slot = |j: usize, f: &dyn Fn(&str) -> String| {
        let arms: String = tables
            .iter()
            .filter_map(|t| {
                let (c, _) = t.columns.get(j)?;
                let spec = lit(&mined_column(&t.owner, &t.table, c));
                Some(format!(" WHEN {} THEN {}", is(t), f(&spec)))
            })
            .collect();
        format!("CASE{arms} END")
    };
    let mut select: Vec<String> = FIXED_COLUMNS.map(String::from).into();
    for j in 0..slots {
        select.push(per_slot(j, &|s| {
            format!(
                "TO_CHAR(SYS.DBMS_LOGMNR.COLUMN_PRESENT(REDO_VALUE, {s}) * 2 \
                 + SYS.DBMS_LOGMNR.COLUMN_PRESENT(UNDO_VALUE, {s}))"
            )
        }));
        for side in ["REDO_VALUE", "UNDO_VALUE"] {
            select.push(per_slot(j, &|s| {
                format!("SYS.DBMS_LOGMNR.MINE_VALUE({side}, {s})")
            }));
        }
    }
    select
}

/// The contents query: one row per captured change of `tables` committed after `after_commit`.
fn contents_sql(tables: &[Captured], con_name: &str, after_commit: u64) -> String {
    let is = |t: &Captured| {
        format!(
            "SEG_OWNER = {} AND TABLE_NAME = {}",
            lit(&t.owner),
            lit(&t.table)
        )
    };
    let captured: Vec<String> = tables.iter().map(|t| format!("({})", is(t))).collect();
    let container = if con_name.is_empty() {
        String::new()
    } else {
        format!("SRC_CON_NAME = {} AND ", lit(con_name))
    };
    let rowless = seeded!(
        "oracle-direct-insert-skipped",
        format!("{ROWLESS_OPERATIONS}, 'DIRECT INSERT'"),
        ROWLESS_OPERATIONS.to_string()
    );
    format!(
        "SELECT {} FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'MISSING_SCN' OR ({container}\
         (COMMIT_SCN > {after_commit} OR (COMMIT_SCN IS NULL AND OPERATION = 'DDL')) AND (OPERATION = 'DDL' OR \
         (OPERATION NOT IN ({rowless}) AND CSF = 0 AND ({}))))",
        contents_select(tables).join(", "),
        captured.join(" OR ")
    )
}

/// Whether a DDL mined at `scn` committed after `after`, or `None` when only its transaction's COMMIT can tell.
fn ddl_is_after(commit: Option<u64>, scn: Option<u64>, after: u64) -> Option<bool> {
    commit
        .map(|commit| commit > after)
        .or_else(|| (scn > Some(after)).then_some(true))
}

/// Whether the commit SCN text a transaction's COMMIT gave is past `after`; no COMMIT in the window is not.
fn commit_is_after(commit: Option<&str>, after: u64) -> bool {
    commit.and_then(|s| s.parse::<u64>().ok()) > Some(after)
}

/// The query for the commit SCN of transaction `xid`, its id in hex.
fn commit_of_sql(xid: &str) -> String {
    format!(
        "SELECT TO_CHAR(MAX(SCN)) FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'COMMIT' \
         AND XID = HEXTORAW({})",
        lit(xid)
    )
}

/// One mined row before it becomes an event.
struct Mined {
    commit: u64,
    sequence: u64,
    xid: String,
    event: ChangeEvent,
}

pub(crate) struct OracleChangeStream {
    conn: Connection,
    tables: Vec<Captured>,
    miner: Miner,
    window: Window,
    anchor: Anchor,
    queue: VecDeque<ChangeEvent>,
    owed: Owed,
    /// A captured table's TRUNCATE, raised on the pass after the changes before it are acked.
    truncated: Option<String>,
    /// The grants the run resolved before its anchor.
    grants: Option<Grants>,
}

/// The LogMiner session of the stream.
#[derive(Default)]
struct Miner {
    /// `None` when the window is empty by construction (an anchor-only run): nothing is mined.
    cursor: Option<Cursor>,
    /// The row read past the last commit group, which opens the next one.
    carry: Option<Mine>,
    /// The DDL read so far in this window.
    ddl: DdlReader,
    /// Re-plans spent on a redo log set that changed under LogMiner.
    remines: u32,
    /// Online files of the current session not yet proven read whole.
    unverified: Vec<LogFile>,
}

/// The SCNs a run reads between, and how far it is.
struct Window {
    /// Where mining started and what it had already delivered.
    from: Scns,
    /// The open-time frontier the checkpoint moves to once the drain is fully acknowledged.
    frontier: Scns,
    /// The commit SCN of the last whole commit group queued; a re-mine resumes after it.
    mined_through: u64,
    exhausted: bool,
}

/// Where the stream keeps its position, and the database that position belongs to.
struct Anchor {
    identity: OraIdentity,
    checkpoint: PathBuf,
}

/// What was handed out and is not acknowledged yet.
#[derive(Default)]
struct Owed {
    /// The last commit handed out.
    outstanding: Option<Position>,
    /// An event was handed out since the last ack, so a TRUNCATE must wait for it to be flushed.
    yielded: bool,
}

impl Owed {
    /// `ev` is handed out.
    fn note(&mut self, ev: &ChangeEvent) {
        if ev.committed {
            self.outstanding = Some(ev.position.clone());
        }
        self.yielded = true;
    }

    /// Everything up to `position` is stored; nothing is owed when it is the last commit handed out.
    fn ack(&mut self, position: &Position) {
        if self.outstanding.as_ref() == Some(position) {
            *self = Self::default();
        }
    }
}

/// One mined row that matters to the stream.
#[allow(clippy::large_enum_variant)]
enum Mine {
    Change(Mined),
    /// The refusal for a DDL that moved a captured table's rows.
    Truncate(String),
}

/// Whether LogMiner says it could not decode a row: by its operation, or by a non-zero status alone.
fn not_decoded(operation: &str, status: &str) -> bool {
    operation == "UNSUPPORTED" || status != "0"
}

/// Whether a change is an UPDATE whose every column is the `same` before and after.
fn changes_no_value(op: ChangeOp, same: &[bool]) -> bool {
    op == ChangeOp::Update && same.iter().all(|s| *s)
}

/// The row change an operation name stands for, or `None` for a name this reader does not know.
fn row_operation(name: &str) -> Option<ChangeOp> {
    Some(match name {
        "INSERT" | "DIRECT INSERT" => ChangeOp::Insert,
        "UPDATE" => ChangeOp::Update,
        "DELETE" => ChangeOp::Delete,
        _ => return None,
    })
}

/// Which image a column value comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    Redo,
    Undo,
}

/// `(before, after)` sources for one column of `op`, from its `COLUMN_PRESENT` bits (redo 2, undo 1).
pub(crate) fn image_sides(op: ChangeOp, present: u8) -> Option<(Option<Side>, Option<Side>)> {
    let (redo, undo) = (present & 2 != 0, present & 1 != 0);
    let either = |first: Side| match (first, redo, undo) {
        (Side::Redo, true, _) | (Side::Undo, true, false) => Some(Side::Redo),
        (Side::Undo, _, true) | (Side::Redo, false, true) => Some(Side::Undo),
        _ => None,
    };
    match op {
        ChangeOp::Insert => redo.then_some((None, Some(Side::Redo))),
        ChangeOp::Delete => undo.then_some((Some(Side::Undo), None)),
        ChangeOp::Update => Some((Some(either(Side::Undo)?), Some(either(Side::Redo)?))),
    }
}

/// Turns the kind of each column of `text` into the one that reads it as the batch export's text.
fn read_as_text(columns: &mut [(String, ColKind)], text: &std::collections::BTreeSet<String>) {
    for (name, kind) in columns {
        if text.contains(name) && seeded!("cdc-declared-text-reprinted", false, true) {
            *kind = kind.declared_text();
        }
    }
}

/// Where the checkpoint `pos` of `path` resumes, refused when it is of another database.
fn resumed_from(pos: &Position, path: &Path, identity: &OraIdentity) -> Result<Scns> {
    identity_verdict(OraIdentity::from_position(pos).as_ref(), identity).enforce()?;
    Scns::from_position(pos, &path.display().to_string())
}

/// Refuse a checkpoint of another database, or one whose redo the server no longer keeps, as the open of the stream does; writes nothing.
pub(crate) fn refuse_a_lost_position(
    url: &str,
    tls: Option<&TlsConfig>,
    pos: &Position,
    path: &Path,
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    let from = resumed_from(pos, path, &identity)?;
    let now = scn(&conn, "SELECT TO_CHAR(current_scn) FROM v$database")?;
    if from.commit_scn >= now {
        return Ok(());
    }
    let (archived, online) = list_logs(&conn, &identity.resetlogs)?;
    plan_logs(&archived, &online, from.low_water, now).map(drop)
}

impl OracleChangeStream {
    /// This stream with the columns of `declared` read as the text a batch export delivers.
    pub(crate) fn reading_declared_text(
        mut self,
        declared: &crate::source::cdc::DeclaredText,
    ) -> Self {
        for t in &mut self.tables {
            let Some(text) = declared.columns(&t.ev_table) else {
                continue;
            };
            read_as_text(&mut t.columns, text);
        }
        self
    }

    /// Open a bounded drain of `tables` from the checkpoint to the SCN current at open.
    pub(crate) fn open(
        url: &str,
        tls: Option<&TlsConfig>,
        checkpoint: Option<&Path>,
        tables: &[String],
        grants: Option<Grants>,
    ) -> Result<Self> {
        let checkpoint = checkpoint.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_MODE_SETTING_INVALID,
                "oracle cdc: a checkpoint is required — the anchor is client-side, so without \
                 one every run would start at the current SCN and capture nothing",
            )
        })?;
        if tables.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_EXPORT_SOURCE_INVALID,
                "oracle cdc: name the tables to capture (`table:` / `tables:`, or `--table`)"
            )
        }
        let conn = connect(url, tls)?;
        for sql in SIGNED_YEAR_PIN {
            conn.execute(sql, &[]).ora()?;
        }
        let (_, con_name, con_dbid) = container(&conn)?;
        let captured_early = if seeded!("cdc-anchor-written-before-the-refusal", true, false) {
            None
        } else {
            Some(vetted_tables(&conn, tables, grants.as_deref())?)
        };
        let low_water = low_water_here(&conn)?;
        let identity = root_identity(&conn, con_name, con_dbid)?;
        let frontier = pin_frontier(&conn, low_water)?;
        let from = match Position::load(checkpoint)? {
            Some(pos) => resumed_from(&pos, checkpoint, &identity)?,
            None => {
                with_identity(&frontier.position(), &identity).save(checkpoint)?;
                frontier
            }
        };
        let captured = match captured_early {
            Some(captured) => captured,
            None => vetted_tables(&conn, tables, grants.as_deref())?,
        };
        let mut stream = Self {
            conn,
            tables: captured,
            miner: Miner::default(),
            window: Window {
                from,
                frontier,
                mined_through: from.commit_scn,
                exhausted: from.commit_scn >= frontier.commit_scn,
            },
            anchor: Anchor {
                identity,
                checkpoint: checkpoint.to_path_buf(),
            },
            queue: VecDeque::new(),
            owed: Owed::default(),
            truncated: None,
            grants,
        };
        if !stream.window.exhausted {
            stream.mine()?;
        }
        Ok(stream)
    }

    /// (Re)start mining the same window after the last queued commit group, re-planning the logs with backoff while the log set changes under LogMiner.
    fn mine(&mut self) -> Result<()> {
        self.miner.cursor = None;
        self.miner.carry = None;
        let after = Scns {
            low_water: self.window.from.low_water,
            commit_scn: self.window.mined_through,
        };
        loop {
            end_mining(&self.conn);
            match start_mining(
                &self.conn,
                &self.anchor.identity,
                &self.tables,
                after,
                self.window.frontier,
            ) {
                Ok((cursor, online)) => {
                    self.miner.cursor = Some(cursor);
                    self.miner.unverified = online;
                    return Ok(());
                }
                Err(e) => std::thread::sleep(spend_remine(&mut self.miner.remines, e)?),
            }
        }
    }

    /// The next mined change or captured-table TRUNCATE, or `None` at the end of the window.
    fn next_mined(&mut self) -> Result<Option<Mine>> {
        loop {
            let Some(row) = self.miner.cursor.as_mut().and_then(Iterator::next) else {
                return Ok(None);
            };
            let row = row.ora()?;
            let text = |i: usize| row.get::<Option<String>>(i).ora();
            if text(3)?.as_deref() == Some("DDL") {
                let stmt = text(8)?.unwrap_or_default();
                let (owner, table) = (text(4)?.unwrap_or_default(), text(5)?.unwrap_or_default());
                let user = text(11)?.unwrap_or_default();
                let moved = self.miner.ddl.read(&stmt);
                let moved = seeded!(
                    "cdc-partition-data-change-not-refused",
                    moved.filter(|m| m.truncate),
                    moved
                );
                if let Some((moved, hit)) = moved.and_then(|m| {
                    moved_table(&self.tables, &m, (&owner, &table), &user).map(|t| (m, t))
                }) && self.committed_after_start(&row)?
                {
                    return Ok(Some(Mine::Truncate(row_move_refusal_message(
                        &hit.owner,
                        &hit.table,
                        &stmt,
                        moved.truncate,
                    ))));
                }
                continue;
            }
            return self.mined(&row).map(|m| Some(Mine::Change(m)));
        }
    }

    /// Whether a mined DDL committed after the position this run resumed from; Oracle 21c leaves its COMMIT_SCN empty.
    fn committed_after_start(&self, row: &Row) -> Result<bool> {
        let number = |i: usize| -> Result<Option<u64>> {
            Ok(row
                .get::<Option<String>>(i)
                .ora()?
                .and_then(|s| s.parse().ok()))
        };
        let xid = row.get::<Option<String>>(2).ora()?;
        committed_after(
            &self.conn,
            self.window.from.commit_scn,
            (number(0)?, number(10)?),
            xid.as_deref(),
        )
    }

    fn mined(&self, row: &Row) -> Result<Mined> {
        let text = |i: usize| row.get::<Option<String>>(i).ora();
        let op = text(3)?.unwrap_or_default();
        let (owner, table) = (text(4)?.unwrap_or_default(), text(5)?.unwrap_or_default());
        if op == "MISSING_SCN" {
            return Err(missing_redo(&text(7)?.unwrap_or_default()));
        }
        let status = text(6)?.unwrap_or_default();
        if not_decoded(&op, &status) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_UNDECODABLE,
                "oracle cdc: LogMiner cannot decode a change to `{owner}.{table}` ({op}, status \
                 {status}: {}). A DDL on the table since this redo was written is the usual \
                 cause: the online dictionary decodes only the table's current shape. {}",
                text(7)?.unwrap_or_default(),
                crate::source::cdc::checkpoint_identity::RECOVER
            );
        }
        let t = self
            .tables
            .iter()
            .find(|t| t.owner == owner && t.table == table)
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    format!("oracle cdc: mined a row of unexpected `{owner}.{table}`"),
                )
            })?;
        let op = row_operation(&op).ok_or_else(|| {
            crate::source::cdc::checkpoint_identity::undecodable(format!(
                "oracle cdc: LogMiner wrote a change to `{owner}.{table}` as `{op}`, an operation \
                 this reader does not know, so it cannot tell which rows it changed. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ))
        })?;
        let mut before = Vec::with_capacity(t.columns.len());
        let mut after = Vec::with_capacity(t.columns.len());
        let mut same = Vec::with_capacity(t.columns.len());
        for (j, (name, kind)) in t.columns.iter().enumerate() {
            let present: u8 = text(presence_slot(j))?
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let (b, a) = image_sides(op, present).ok_or_else(|| {
                crate::source::cdc::checkpoint_identity::undecodable(format!(
                    "oracle cdc: a {op:?} of `{owner}.{table}` carries no value for {name} — its \
                     redo was written without ALL COLUMNS supplemental logging (enabled later, \
                     or dropped since). Writing NULL would be a silent wrong value. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ))
            })?;
            let value = |side: Side| -> Result<RivetValue> {
                let raw = text(value_slot(j, side))?;
                match raw {
                    None => Ok(RivetValue::Null),
                    Some(s) if is_number_infinity(*kind, &s) => Err(crate::error::coded(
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
                    Some(s) => decode(*kind, &s).map_err(|e| {
                        crate::error::coded(
                            crate::error::codes::SOURCE_CDC_CELL_UNSUPPORTED,
                            format!("oracle cdc: `{owner}.{table}`.{name}: {e}"),
                        )
                    }),
                }
            };
            if let (Some(old), Some(new)) = (b, a) {
                same.push(text(value_slot(j, old))? == text(value_slot(j, new))?);
            }
            if let Some(side) = b {
                before.push(value(side)?);
            }
            if let Some(side) = a {
                after.push(value(side)?);
            }
        }
        let commit: u64 = text(0)?.and_then(|s| s.parse().ok()).unwrap_or(0);
        let row_id = row_identity(
            text(9)?.as_deref(),
            t.rowid_stable,
            changes_no_value(op, &same),
            &owner,
            &table,
        )?;
        Ok(Mined {
            commit,
            sequence: text(1)?.and_then(|s| s.parse().ok()).unwrap_or(0),
            xid: text(2)?.unwrap_or_default(),
            event: ChangeEvent {
                op,
                schema: t.ev_schema.clone(),
                table: t.ev_table.clone(),
                before: (op != ChangeOp::Insert).then_some(before),
                after: (op != ChangeOp::Delete).then_some(after),
                position: Position::new(serde_json::Value::Null),
                committed: false,
                image_names: Some(Arc::clone(&t.names)),
                seq: 0,
                poison: None,
                row_id: seeded!("renumber-equal-images", row_id.filter(|_| false), row_id),
                before_names: None,
                before_poison: None,
                image_labels: None,
                image_types: None,
            },
        })
    }

    /// Read every transaction of one commit SCN into the queue: a checkpoint lands only after all of them.
    fn fill(&mut self) -> Result<bool> {
        let first = match self.miner.carry.take() {
            Some(m) => m,
            None => match self.next_mined()? {
                Some(m) => m,
                None => return self.prove_online_read(None).map(|()| false),
            },
        };
        let first = match first {
            Mine::Change(m) => m,
            Mine::Truncate(why) if !self.owed.yielded => {
                return Err(crate::source::cdc::checkpoint_identity::truncated(why));
            }
            Mine::Truncate(why) => {
                self.truncated = Some(why);
                return Ok(false);
            }
        };
        let commit = first.commit;
        let mut bytes = crate::source::cdc::ResidentBytes::default();
        bytes.add(&first.event);
        let mut group = vec![first];
        loop {
            crate::source::cdc::tx_buffer::check_tx_buffer_caps(
                &TX_TERMS,
                group.len(),
                bytes.bytes(),
                (
                    crate::source::cdc::max_tx_rows(),
                    crate::source::cdc::max_tx_bytes(),
                ),
            )?;
            match self.next_mined()? {
                Some(Mine::Change(m)) if joins_commit_group(commit, m.commit) => {
                    bytes.add(&m.event);
                    group.push(m);
                }
                Some(m) => {
                    self.miner.carry = Some(m);
                    break;
                }
                None => break,
            }
        }
        let order = commit_group_order(
            &group
                .iter()
                .map(|m| (m.xid.as_str(), m.sequence))
                .collect::<Vec<_>>(),
        );
        let pos = Scns {
            low_water: self.window.from.low_water,
            commit_scn: commit,
        }
        .position();
        let mut slots: Vec<Option<ChangeEvent>> =
            group.into_iter().map(|m| Some(m.event)).collect();
        let mut events: Vec<ChangeEvent> = order
            .into_iter()
            .map(|i| slots.get_mut(i).and_then(Option::take))
            .collect::<Option<_>>()
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    format!("oracle cdc: the changes committed at SCN {commit} were not ordered"),
                )
            })?;
        TxnFramer::close_group(&mut events, &pos);
        seeded!(
            "committed-every-event",
            events.iter_mut().for_each(|e| e.committed = true),
            ()
        );
        self.prove_online_read(self.miner.carry.is_some().then_some(commit))?;
        self.queue.extend(events);
        self.window.mined_through = commit;
        Ok(true)
    }

    /// Prove every online file [`read_past`] `commit` still holds its sequence (a reuse would have cut its tail unseen), or fail with [`LogSetFault::Reused`] so the window is re-mined.
    fn prove_online_read(&mut self, commit: Option<u64>) -> Result<()> {
        while let Some(i) = self
            .miner
            .unverified
            .iter()
            .position(|f| read_past(f, commit))
        {
            let f = self.miner.unverified.remove(i);
            prove_not_reused(&self.conn, f)?;
        }
        Ok(())
    }

    fn save_frontier(&mut self) -> Result<()> {
        if self.truncated.is_none()
            && frontier_is_due(
                self.window.exhausted,
                self.owed.outstanding.is_some(),
                self.window.frontier,
                self.window.from,
            )
        {
            with_identity(&self.window.frontier.position(), &self.anchor.identity)
                .save(&self.anchor.checkpoint)?;
            self.window.from = self.window.frontier;
        }
        Ok(())
    }
}

/// Fail with [`LogSetFault::Reused`] when the online file `f` no longer holds the sequence it was read for.
fn prove_not_reused(conn: &Connection, f: LogFile) -> Result<()> {
    let held = scalar(
        conn,
        &format!(
            "SELECT TO_CHAR(COUNT(*)) FROM v$log l JOIN v$logfile m ON m.group# = l.group# \
              WHERE m.member = {} AND l.thread# = {} AND l.sequence# = {}",
            lit(&f.name),
            f.thread,
            f.sequence
        ),
    )?;
    if still_holds(held.as_deref()) {
        return Ok(());
    }
    Err(LogSetFault::Reused {
        name: f.name,
        sequence: f.sequence,
    }
    .into())
}

/// What the redo log made of the columns of `table` after the checkpoint of `at`, up to its end now.
pub(super) fn logged_alters(at: &CdcAnchor<'_>, table: TableName<'_>) -> Result<Vec<ColumnAlter>> {
    let Some(path) = at.checkpoint else {
        return Ok(Vec::new());
    };
    let Some(saved) = Position::load(path)? else {
        return Ok(Vec::new());
    };
    let conn = connect(at.url, at.tls)?;
    let (owner, name) = crate::sql::oracle_catalog_preds(table);
    let owner = scalar(&conn, &format!("SELECT {owner} FROM dual"))?.unwrap_or_default();
    let (_, con_name, con_dbid) = container(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    let from = resumed_from(&saved, path, &identity)?;
    let now = pin_frontier(&conn, from.low_water)?;
    if from.commit_scn >= now.commit_scn {
        return Ok(Vec::new());
    }
    let of = format!("SEG_OWNER = {} AND TABLE_NAME = {name}", lit(&owner));
    let mut remines = 0;
    let statements = loop {
        match mined_statements(&conn, &identity, &of, from, now) {
            Ok(found) => break found,
            Err(e) => {
                let wait = spend_remine(&mut remines, e)?;
                end_mining(&conn);
                std::thread::sleep(wait);
            }
        }
    };
    Ok(statements.iter().map(|sql| alter_of(sql)).collect())
}

/// The DDL statements about the table `of` that committed after `from`, in order.
fn mined_statements(
    conn: &Connection,
    identity: &OraIdentity,
    of: &str,
    from: Scns,
    now: Scns,
) -> Result<Vec<String>> {
    let online = register_logs(conn, identity, from, now)?;
    let container = match identity.con_name.as_str() {
        "" => String::new(),
        con_name => format!("SRC_CON_NAME = {} AND ", lit(con_name)),
    };
    let mined = rows(
        conn,
        &format!(
            "SELECT OPERATION, INFO, TO_CHAR(COMMIT_SCN), TO_CHAR(SCN), RAWTOHEX(XID), \
                    TO_CHAR(CSF), SQL_REDO FROM V$LOGMNR_CONTENTS \
              WHERE OPERATION = 'MISSING_SCN' OR ({container}OPERATION = 'DDL' AND {of})"
        ),
    )?;
    let mut statements = Vec::new();
    let mut cut = String::new();
    for row in mined {
        let cell = |i: usize| row.get(i).and_then(Option::as_deref);
        if cell(0) == Some("MISSING_SCN") {
            return Err(missing_redo(cell(1).unwrap_or_default()));
        }
        cut.push_str(cell(6).unwrap_or_default());
        if cell(5) == Some("1") {
            continue;
        }
        let statement = std::mem::take(&mut cut);
        let scn = |i: usize| cell(i).and_then(|s| s.parse().ok());
        if committed_after(conn, from.commit_scn, (scn(2), scn(3)), cell(4))? {
            statements.push(statement);
        }
    }
    for file in online {
        prove_not_reused(conn, file)?;
    }
    end_mining(conn);
    Ok(statements)
}

/// Whether a mined DDL with this commit and own SCN committed after the position `after`; Oracle 21c leaves its COMMIT_SCN empty.
fn committed_after(
    conn: &Connection,
    after: u64,
    (commit, scn): (Option<u64>, Option<u64>),
    xid: Option<&str>,
) -> Result<bool> {
    if let Some(known) = ddl_is_after(commit, scn, after) {
        return Ok(known);
    }
    let commit = scalar(conn, &commit_of_sql(xid.unwrap_or_default()))?;
    Ok(commit_is_after(commit.as_deref(), after))
}

/// The refusal of a log LogMiner found redo missing from.
fn missing_redo(info: &str) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::log_gap(format!(
        "oracle cdc: LogMiner reports missing redo ({info}) — the changes it held are LOST to \
         this stream. Restore the archived log, or: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// Ends the LogMiner session of the connection.
const END_LOGMNR: &str = "BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;";

/// Start LogMiner over `[from.low_water, frontier]` and open the contents query.
fn start_mining(
    conn: &Connection,
    identity: &OraIdentity,
    tables: &[Captured],
    from: Scns,
    frontier: Scns,
) -> Result<(Cursor, Vec<LogFile>)> {
    let reusable = register_logs(conn, identity, from, frontier)?;
    let cursor = conn
        .query(
            &contents_sql(tables, &identity.con_name, from.commit_scn),
            &[],
        )
        .ora()?;
    Ok((cursor, reusable))
}

/// Add the files covering `[from.low_water, frontier]` and start LogMiner; the online ones may be reused while they are read.
fn register_logs(
    conn: &Connection,
    identity: &OraIdentity,
    from: Scns,
    frontier: Scns,
) -> Result<Vec<LogFile>> {
    let (archived, online) = list_logs(conn, &identity.resetlogs)?;
    let files = plan_logs(&archived, &online, from.low_water, frontier.commit_scn)?;
    let reusable: Vec<LogFile> = files
        .iter()
        .filter(|f| online.contains(f))
        .cloned()
        .collect();
    let adds: String = files
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let how = if i == 0 { "NEW" } else { "ADDFILE" };
            format!(
                "SYS.DBMS_LOGMNR.ADD_LOGFILE({}, SYS.DBMS_LOGMNR.{how}); ",
                lit(&f.name)
            )
        })
        .collect();
    conn.execute(
        &format!(
            "BEGIN {adds}SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => {}, ENDSCN => {}, \
             OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG \
             + SYS.DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;",
            from.low_water, frontier.commit_scn
        ),
        &[],
    )
    .ora()?;
    let missing = scalar(
        conn,
        "SELECT TO_CHAR(COUNT(*)) FROM v$logmnr_logs WHERE status = 4",
    )?;
    if missing.as_deref() != Some("0") {
        return Err(LogSetFault::Hole(from.low_water, frontier.commit_scn).into());
    }
    Ok(reusable)
}

/// The captured table a row-moving DDL reaches: the one LogMiner files it under, one it names, or a child of one it names.
fn moved_table<'t>(
    tables: &'t [Captured],
    moved: &RowMove,
    filed: (&str, &str),
    user: &str,
) -> Option<&'t Captured> {
    let names = |owner: &str, table: &str| {
        moved.tables.iter().any(|n| {
            n.table == table
                && match &n.schema {
                    Some(s) => s == owner,
                    None => owner == filed.0 || owner == user,
                }
        })
    };
    let from_parent = |t: &Captured| {
        moved.reaches_children
            && t.parents.iter().any(|(schema, name)| match name {
                Some(name) => names(schema, name),
                None => moved.cascade && schema == filed.0,
            })
    };
    tables.iter().find(|t| {
        (t.owner == filed.0 && t.table == filed.1) || names(&t.owner, &t.table) || from_parent(t)
    })
}

/// Refuse a DDL that moved a captured table's rows, naming why re-running cannot fix it and the recovery order.
pub(crate) fn row_move_refusal_message(
    owner: &str,
    table: &str,
    stmt: &str,
    truncate: bool,
) -> String {
    let stmt = stmt.trim().trim_end_matches(';');
    let what = if truncate {
        format!("was TRUNCATEd (`{stmt}`), and this reader cannot represent that as a change")
    } else {
        format!(
            "was dropped, renamed, or had rows taken out or swapped in by a DDL (`{stmt}`), and \
             this reader cannot represent that as a change"
        )
    };
    format!(
        "oracle cdc: `{owner}.{table}` {what}. Skipping it would leave every row the statement \
         removed sitting in the destination with no DELETE to retract it, permanently, and every \
         row it brought in would never be delivered, because those rows moved without events and \
         no later capture can reconcile them. Every re-run stops here again: the checkpoint sits \
         at the last commit before the statement. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether a row committed at `next` belongs to the group being read for commit SCN `commit`.
pub(crate) fn joins_commit_group(commit: u64, next: u64) -> bool {
    next == commit
}

/// The order of one commit SCN's rows `(xid, sequence)`.
pub(crate) fn commit_group_order(rows: &[(&str, u64)]) -> Vec<usize> {
    let mut run = 0usize;
    let mut keys = Vec::with_capacity(rows.len());
    let mut held = None;
    for (xid, seq) in rows {
        if held.replace(xid).is_some_and(|before| before != xid) {
            run += 1;
        }
        keys.push((run, *seq));
    }
    let mut order: Vec<_> = keys.into_iter().enumerate().collect();
    order.sort_by_key(|(_, key)| *key);
    order.into_iter().map(|(i, _)| i).collect()
}

/// Ends the LogMiner session, when one is open.
fn end_mining(conn: &Connection) {
    crate::error::best_effort(
        "oracle: ending the LogMiner session",
        conn.execute(END_LOGMNR, &[]),
    );
}

impl Drop for OracleChangeStream {
    fn drop(&mut self) {
        end_mining(&self.conn);
    }
}

impl ChangeStream for OracleChangeStream {
    fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
        None
    }
    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        if self.queue.is_empty()
            && let Some(why) = &self.truncated
        {
            return Some(Err(crate::source::cdc::checkpoint_identity::truncated(
                why.clone(),
            )));
        }
        while self.queue.is_empty() && !self.window.exhausted {
            match self.fill() {
                Ok(true) => {}
                Ok(false) => self.window.exhausted = true,
                Err(e) => {
                    let remined = spend_remine(&mut self.miner.remines, e)
                        .map(std::thread::sleep)
                        .and_then(|()| self.mine());
                    if let Err(e) = remined {
                        return Some(Err(e));
                    }
                }
            }
        }
        match self.queue.pop_front() {
            Some(ev) => {
                self.owed.note(&ev);
                Some(Ok(ev))
            }
            None => self.save_frontier().err().map(Err),
        }
    }

    fn ack(&mut self, position: &Position) -> Result<()> {
        self.owed.ack(position);
        self.save_frontier()
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        with_identity(position, &self.anchor.identity)
    }

    fn engine(&self) -> SourceType {
        SourceType::Oracle
    }

    fn readable_columns(&self, configured: &str) -> Option<ReadableColumns> {
        self.grants.as_ref()?.get(configured).cloned()
    }

    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        Ok(crate::source::cdc::RowImage::Whole)
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
        None
    }

    fn drained_frontier(&self) -> Option<Position> {
        None
    }
}

/// Doctor's view of the prerequisites: `(check, Ok(detail) | Err(problem))` per item.
pub(crate) fn prerequisites(
    url: &str,
    tls: Option<&TlsConfig>,
    tables: &[String],
) -> Result<Vec<(&'static str, std::result::Result<String, String>)>> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let mut out = Vec::new();
    match resolve_tables(&conn, tables, None) {
        Ok(t) => {
            out.push(("CDC tables", Ok(format!("{} table(s) capturable", t.len()))));
            out.push((
                "CDC supplemental logging",
                match logging_check(&conn, &t)? {
                    None => Ok("ALL COLUMNS logging on every captured table".into()),
                    Some(why) => Err(why),
                },
            ));
        }
        Err(e) => out.push(("CDC tables", Err(format!("{e:#}")))),
    }
    out.push((
        "CDC redo mining",
        root_identity(&conn, con_name, con_dbid)
            .map(|id| {
                let mined = format!(
                    "ARCHIVELOG + minimal supplemental logging (DBID {})",
                    id.dbid
                );
                match id.rewind_unseen() {
                    Some(why) => format!("{mined}; {why}"),
                    None => mined,
                }
            })
            .map_err(|e| format!("{e:#}")),
    ));
    Ok(out)
}

/// Whether a checkpoint file carries a usable resume position (doctor's check).
pub(crate) fn checkpoint_problem(pos: &Position, path: &str) -> Option<String> {
    Scns::from_position(pos, path).err().map(|e| e.to_string())
}

/// Anchor a first run: persist the open-time frontier so an idle first run still has a start.
fn vetted_tables(
    conn: &Connection,
    tables: &[String],
    grants: Option<&HashMap<String, ReadableColumns>>,
) -> Result<Vec<Captured>> {
    let captured = resolve_tables(conn, tables, grants)?;
    if let Some(why) = logging_check(conn, &captured)? {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "oracle cdc: {why}"
        );
    }
    Ok(captured)
}

/// The open's refusals (container, table vetting, the database's log mode and supplemental logging), asked before any anchor or snapshot part is written.
pub(crate) fn refuse_unmet_prerequisites(
    url: &str,
    tls: Option<&TlsConfig>,
    tables: &[String],
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    vetted_tables(&conn, tables, None)?;
    seeded!(
        "check-skips-the-right-to-read-the-log",
        Ok(()),
        root_identity(&conn, con_name, con_dbid).map(drop)
    )
}

/// What the capture reads in the root, as the catalog names it; the login needs a right on each.
const MINED_WITH: [&str; 8] = [
    "DBMS_LOGMNR",
    "V_$ARCHIVED_LOG",
    "V_$DATABASE",
    "V_$LOG",
    "V_$LOGFILE",
    "V_$LOGMNR_CONTENTS",
    "V_$LOGMNR_LOGS",
    "V_$TRANSACTION",
];

/// What `held` (the objects the login may use and its LOGMINING privilege) lacks to mine the redo.
fn rights_missing(held: &[String]) -> Vec<&'static str> {
    let needed = MINED_WITH.into_iter().chain(["LOGMINING"]);
    needed.filter(|n| !held.iter().any(|h| h == n)).collect()
}

/// A block the server compiles only for a login with a right on each of [`MINED_WITH`], and that ends well only when it holds LOGMINING; it reads and calls none of them.
fn mining_probe() -> String {
    let views: Vec<String> = MINED_WITH
        .iter()
        .filter(|n| n.starts_with("V_$"))
        .map(|n| format!("SYS.{n}"))
        .collect();
    format!(
        "DECLARE n NUMBER; BEGIN \
           SELECT 1 INTO n FROM session_privs WHERE privilege = 'LOGMINING'; \
           IF FALSE THEN SYS.DBMS_LOGMNR.END_LOGMNR; SELECT COUNT(*) INTO n FROM {}; END IF; \
         END;",
        views.join(", ")
    )
}

/// Refuse a login that may not mine in the root, where the session is; its rights are listed only when the probe fails, because the list costs the server far more.
fn refuse_an_unreadable_log(conn: &Connection) -> Result<()> {
    if conn.execute(&mining_probe(), &[]).is_ok() {
        return Ok(());
    }
    let named = MINED_WITH.map(|n| format!("'{n}'")).join(", ");
    let held = rows(
        conn,
        &format!(
            "SELECT object_name FROM all_objects \
              WHERE owner = 'SYS' AND object_type IN ('VIEW', 'PACKAGE') AND object_name IN ({named}) \
             UNION SELECT privilege FROM session_privs WHERE privilege = 'LOGMINING'"
        ),
    )?;
    let held: Vec<String> = held.into_iter().flatten().flatten().collect();
    let missing = rights_missing(&held);
    if missing.is_empty() {
        return Ok(());
    }
    Err(crate::source::cdc::log_unreadable(
        "oracle",
        &format!("in CDB$ROOT it lacks {}", missing.join(", ")),
        ORACLE_CDC_HINT,
    ))
}

pub(crate) fn pin_checkpoint_at_current(
    url: &str,
    tls: Option<&TlsConfig>,
    path: &Path,
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let low_water = low_water_here(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    with_identity(&pin_frontier(&conn, low_water)?.position(), &identity).save(path)
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc;

    use super::*;
    /// Each right the capture mines with is missed by its own name, and a login that holds them all lacks nothing.
    #[test]
    fn a_login_lacks_exactly_the_rights_it_does_not_hold() {
        let all: Vec<String> = MINED_WITH
            .into_iter()
            .chain(["LOGMINING"])
            .map(String::from)
            .collect();
        assert!(rights_missing(&all).is_empty());
        for gone in &all {
            let held: Vec<String> = all.iter().filter(|h| *h != gone).cloned().collect();
            assert_eq!(rights_missing(&held), [gone]);
        }
    }

    /// The probe names every object the capture mines with, so a right that is missing fails it.
    #[test]
    fn the_probe_names_every_object_the_capture_mines_with() {
        let probe = mining_probe();
        for name in MINED_WITH {
            assert!(probe.contains(&format!("SYS.{name}")), "{name}: {probe}");
        }
        assert!(probe.contains("privilege = 'LOGMINING'"), "{probe}");
    }

    fn captured(owner: &str, table: &str, cols: &[&str]) -> Captured {
        Captured {
            owner: owner.into(),
            table: table.into(),
            ev_schema: owner.into(),
            ev_table: table.into(),
            columns: cols
                .iter()
                .map(|c| (c.to_string(), ColKind::Text))
                .collect(),
            names: Arc::from(cols.iter().map(|c| c.to_string()).collect::<Vec<_>>()),
            rowid_stable: true,
            parents: Vec::new(),
        }
    }

    fn catalog_of(names: &[&str]) -> Vec<(String, ColKind)> {
        names
            .iter()
            .map(|n| (n.to_string(), ColKind::Text))
            .collect()
    }

    fn grants_of(names: &[&str]) -> HashMap<String, ReadableColumns> {
        let columns: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        HashMap::from([(
            "RIVET.T".to_string(),
            ReadableColumns {
                select: String::new(),
                columns,
                unreadable: Vec::new(),
            },
        )])
    }

    #[test]
    fn without_grants_every_catalog_column_is_kept_as_it_was() {
        let all = catalog_of(&["ID", "NAME", "PASS"]);
        assert_eq!(under_grants(all.clone(), "RIVET.T", None).unwrap(), all);
    }

    #[test]
    fn under_grants_only_the_readable_columns_are_kept_in_table_order() {
        let kept = under_grants(
            catalog_of(&["ID", "NAME", "PASS"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME"])),
        )
        .unwrap();
        assert_eq!(kept, catalog_of(&["ID", "NAME"]));
    }

    #[test]
    fn a_table_outside_the_resolved_grants_or_a_vanished_column_stops_by_code() {
        let code =
            |r: Result<Vec<(String, ColKind)>>| crate::error::code_of(&r.expect_err("refused"));
        let want = Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED);
        assert_eq!(
            code(under_grants(
                catalog_of(&["ID"]),
                "RIVET.OTHER",
                Some(&grants_of(&["ID"]))
            )),
            want
        );
        assert_eq!(
            code(under_grants(
                catalog_of(&["ID"]),
                "RIVET.T",
                Some(&grants_of(&["ID", "NAME"]))
            )),
            want
        );
    }

    #[test]
    fn a_vanished_column_is_named_among_catalog_columns_that_are_all_still_there() {
        let err = under_grants(
            catalog_of(&["ID", "NAME"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME", "PASS"])),
        )
        .expect_err("a readable column left the catalog");
        let text = format!("{err:#}");
        assert!(text.contains("the column `PASS`"), "{text}");
        let kept = under_grants(
            catalog_of(&["ID", "NAME"]),
            "RIVET.T",
            Some(&grants_of(&["ID", "NAME"])),
        )
        .unwrap();
        assert_eq!(kept, catalog_of(&["ID", "NAME"]));
    }

    #[test]
    fn the_slot_layout_is_three_per_column_after_the_fixed_columns() {
        assert_eq!(FIXED_COLUMNS.len(), 12);
        assert_eq!(
            [presence_slot(0), presence_slot(1), presence_slot(4)],
            [12, 15, 24]
        );
        assert_eq!(
            [value_slot(0, Side::Redo), value_slot(0, Side::Undo)],
            [13, 14]
        );
        assert_eq!(
            [value_slot(4, Side::Redo), value_slot(4, Side::Undo)],
            [25, 26]
        );
    }

    #[test]
    fn the_slot_the_query_fills_for_a_column_is_the_slot_the_reader_asks_for() {
        let tables = [
            captured("APP", "ORDERS", &["ID", "NOTE", "AT"]),
            captured("O'X", "T", &["K"]),
        ];
        let select = contents_select(&tables);
        assert_eq!(select.len(), 12 + 3 * 3, "the widest table sizes the list");
        assert_eq!(select[..12], FIXED_COLUMNS);
        for (j, col) in ["ID", "NOTE", "AT"].iter().enumerate() {
            let spec = format!("'\"APP\".\"ORDERS\".\"{col}\"'");
            let wide = "CASE WHEN SEG_OWNER = 'APP' AND TABLE_NAME = 'ORDERS' THEN";
            let narrow = if j == 0 {
                " WHEN SEG_OWNER = 'O''X' AND TABLE_NAME = 'T' THEN"
            } else {
                ""
            };
            let k = "'\"O''X\".\"T\".\"K\"'";
            let arm = |f: &dyn Fn(&str) -> String| {
                let tail = if j == 0 {
                    format!("{narrow} {}", f(k))
                } else {
                    String::new()
                };
                format!("{wide} {}{tail} END", f(&spec))
            };
            assert_eq!(
                select[presence_slot(j)],
                arm(&|s| format!(
                    "TO_CHAR(SYS.DBMS_LOGMNR.COLUMN_PRESENT(REDO_VALUE, {s}) * 2 + \
                     SYS.DBMS_LOGMNR.COLUMN_PRESENT(UNDO_VALUE, {s}))"
                ))
            );
            assert_eq!(
                select[value_slot(j, Side::Redo)],
                arm(&|s| format!("SYS.DBMS_LOGMNR.MINE_VALUE(REDO_VALUE, {s})"))
            );
            assert_eq!(
                select[value_slot(j, Side::Undo)],
                arm(&|s| format!("SYS.DBMS_LOGMNR.MINE_VALUE(UNDO_VALUE, {s})"))
            );
        }
    }

    #[test]
    fn the_contents_query_is_byte_identical_to_the_one_before_the_layout_was_named() {
        let tables = [
            captured("APP", "ORDERS", &["ID", "NOTE", "AT"]),
            captured("O'X", "T", &["K"]),
        ];
        assert_eq!(
            contents_sql(&tables, "PDB1", 42),
            include_str!("fixtures/contents_two_tables.sql")
        );
    }

    #[test]
    fn the_contents_query_names_its_operations_container_and_floor() {
        let one = [captured("O'X", "T", &["K"])];
        let sql = contents_sql(&one, "", 7);
        assert!(
            sql.starts_with(&format!("SELECT {}, CASE WHEN ", FIXED_COLUMNS.join(", "))),
            "{sql}"
        );
        assert!(
            sql.ends_with(
                " FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'MISSING_SCN' OR (\
                 (COMMIT_SCN > 7 OR (COMMIT_SCN IS NULL AND OPERATION = 'DDL')) AND \
                 (OPERATION = 'DDL' OR (OPERATION NOT IN ('INTERNAL', 'SELECT_FOR_UPDATE') AND \
                 CSF = 0 AND ((SEG_OWNER = 'O''X' AND TABLE_NAME = 'T')))))"
            ),
            "{sql}"
        );
        assert!(
            contents_sql(&one, "PDB1", 7)
                .contains(" OR (SRC_CON_NAME = 'PDB1' AND (COMMIT_SCN > 7 OR ")
        );
    }

    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = cdc::TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "oracle",
                "one commit SCN (one or more transactions)",
                "commit SCN",
                "oracle-scn",
                "",
            ]
        );
    }

    /// Only the documented "registered file no longer matches" codes re-plan; grants and corruption do not.
    #[test]
    fn only_a_changed_log_set_is_re_mined() {
        for (code, want) in [
            (310, true),
            (1291, true),
            (1368, true),
            (0, false),
            (309, false),
            (311, false),
            (353, false),
            (368, false),
            (1031, false),
            (1284, false),
            (1290, false),
            (1292, false),
            (1307, false),
            (1367, false),
            (1369, false),
        ] {
            assert_eq!(log_set_changed(code), want, "ORA-{code:05}");
        }
    }

    /// The code is read from the driver's rendering; rivet's own verdicts never re-mine.
    #[test]
    fn a_log_set_change_is_read_from_the_driver_text_only() {
        for (text, want) in [
            (
                "oracle: ORA-01368: Redo log file header mismatch for thread 1 sequence 5757.",
                true,
            ),
            (
                "oracle: ORA-06512: at line 1\nORA-01291: missing log file",
                true,
            ),
            ("oracle: ORA-00310: archived log contains sequence 7", true),
            ("oracle: ORA-01031: insufficient privileges", false),
            ("oracle: ORA-1368", false),
            ("oracle: ORA-013", false),
            ("no code at all", false),
            (
                "oracle cdc: LogMiner reports missing redo (ORA-01291) — LOST",
                false,
            ),
        ] {
            assert_eq!(names_a_log_set_change(text), want, "{text}");
        }
    }

    /// A hole or a reused online file re-plans too, each naming itself when it stays; rivet's other verdicts do not.
    #[test]
    fn a_hole_in_the_registered_list_is_re_planned_and_still_says_lost_when_it_stays() {
        let hole = anyhow::Error::from(LogSetFault::Hole(10, 20));
        assert!(re_plannable(&hole));
        assert!(
            format!("{:#}", log_set_changed_error(hole))
                .starts_with("oracle cdc: LogMiner reports a missing log file inside SCN 10..20")
        );
        let reused = anyhow::Error::from(LogSetFault::Reused {
            name: "/redo01.log".into(),
            sequence: 7,
        });
        assert!(re_plannable(&reused));
        assert!(format!("{:#}", log_set_changed_error(reused)).starts_with(
            "oracle cdc: the online redo log /redo01.log was reused while LogMiner read sequence 7"
        ));
        assert!(re_plannable(&test_anyhow!(
            "oracle: ORA-01368: Redo log file header mismatch"
        )));
        assert!(!re_plannable(&test_anyhow!(
            "oracle: ORA-01031: insufficient privileges"
        )));
        assert!(!re_plannable(&test_anyhow!(
            "oracle cdc: redo sequence 7 of thread 1 is missing — LOST"
        )));
    }

    /// An online file is proven whole only once a queued group lies past its end, or the window is drained.
    #[test]
    fn an_online_read_is_proven_once_the_stream_is_past_the_file() {
        let closed = log("/redo01.log", 7, 100, 200);
        let current = log("/redo02.log", 8, 200, u64::MAX);
        for (f, commit, want) in [
            (&closed, Some(199), false),
            (&closed, Some(200), true),
            (&closed, Some(201), true),
            (&closed, None, true),
            (&current, Some(u64::MAX - 1), false),
            (&current, None, true),
        ] {
            assert_eq!(read_past(f, commit), want, "{} at {commit:?}", f.name);
        }
        assert!(still_holds(Some("1")));
        assert!(!still_holds(Some("0")));
        assert!(!still_holds(None), "an unread count proves nothing");
    }

    /// One stream spends exactly five re-plans on a log that keeps changing, then fails naming it.
    #[test]
    fn a_stream_spends_its_re_plan_budget_once_then_says_what_happened() {
        let changed = || test_anyhow!("oracle: ORA-01368: Redo log file header mismatch");
        let mut spent = 0;
        let waits: Vec<u128> = std::iter::from_fn(|| spend_remine(&mut spent, changed()).ok())
            .take(10)
            .map(|d| d.as_millis())
            .collect();
        assert_eq!((waits, spent), (vec![200, 400, 800, 1600, 3200], 5));
        let last = spend_remine(&mut spent, changed()).unwrap_err();
        assert!(format!("{last:#}").starts_with("oracle cdc: the redo log changed"));
        let mut fresh = 0;
        let grants = spend_remine(&mut fresh, test_anyhow!("oracle: ORA-01031: x"));
        assert_eq!(
            (format!("{:#}", grants.unwrap_err()), fresh),
            ("oracle: ORA-01031: x".into(), 0)
        );
    }

    /// Five re-plans with doubling waits from 200 ms, then the error; never for a non-log error.
    #[test]
    fn re_mining_is_bounded_with_a_doubling_backoff() {
        let grants = test_anyhow!("oracle: ORA-01031: insufficient privileges");
        assert_eq!(remine_backoff(&grants, 0), None);
        let changed = test_anyhow!("oracle: ORA-01368: Redo log file header mismatch");
        let ms = |a| remine_backoff(&changed, a).map(|d| d.as_millis());
        assert_eq!(
            (0..=REMINE_ATTEMPTS + 1).map(ms).collect::<Vec<_>>(),
            [
                Some(200),
                Some(400),
                Some(800),
                Some(1600),
                Some(3200),
                None,
                None
            ]
        );
    }

    /// A spent re-plan budget leads with what happened; any other error passes through untouched.
    #[test]
    fn a_log_set_that_kept_changing_says_so() {
        let shown = format!(
            "{:#}",
            log_set_changed_error(test_anyhow!(
                "oracle: ORA-01368: Redo log file header mismatch for thread 1 sequence 5757."
            ))
        );
        assert!(
            shown.starts_with("oracle cdc: the redo log changed under LogMiner 5 times")
                && shown.ends_with(
                    "ORA-01368: Redo log file header mismatch for thread 1 sequence 5757."
                ),
            "{shown}"
        );
        let other = "oracle: ORA-01031: insufficient privileges";
        assert_eq!(
            format!("{:#}", log_set_changed_error(test_anyhow!("{other}"))),
            other
        );
    }

    /// A transaction with no start SCN yet (0) never drags the low-water mark to SCN 0.
    #[test]
    fn an_unassigned_start_scn_is_not_scn_zero() {
        assert_eq!(low_water_of(500, &[]), 500);
        assert_eq!(low_water_of(500, &[0]), 500);
        assert_eq!(low_water_of(500, &[0, 420, 0, 450]), 420);
        assert_eq!(low_water_of(500, &[600]), 500);
    }

    /// A DDL is placed by its commit, else by its own SCN when that is already past the start; otherwise its COMMIT is asked for.
    #[test]
    fn a_ddl_without_a_commit_scn_is_placed_by_its_own_scn_or_its_commit() {
        assert_eq!(ddl_is_after(Some(8), Some(5), 7), Some(true));
        assert_eq!(ddl_is_after(Some(7), Some(5), 7), Some(false));
        assert_eq!(ddl_is_after(None, Some(8), 7), Some(true));
        assert_eq!(ddl_is_after(None, Some(7), 7), None);
        assert_eq!(ddl_is_after(None, None, 7), None);
        assert_eq!(
            commit_of_sql("0600A1"),
            "SELECT TO_CHAR(MAX(SCN)) FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'COMMIT' AND XID = HEXTORAW('0600A1')"
        );
    }

    /// A row-moving DDL reaches a captured table by its filing, by name, by the session's user, or through a parent.
    #[test]
    fn a_row_moving_ddl_reaches_the_captured_tables_it_empties() {
        let mut child = captured("APP", "KID", &["ID"]);
        child.parents = vec![("APP".into(), Some("PAR".into())), ("HID".into(), None)];
        let tables = [captured("APP", "T", &["ID"]), child];
        let hit = |sql: &str, filed: (&str, &str), user: &str| {
            crate::source::oracle::ddl::row_move(sql)
                .and_then(|m| moved_table(&tables, &m, filed, user))
                .map(|t| t.table.clone())
        };
        let t = Some("T".to_string());
        let kid = Some("KID".to_string());
        assert_eq!(hit("DROP TABLE syn", ("APP", "T"), "APP"), t);
        let swap = "ALTER TABLE part EXCHANGE PARTITION p WITH TABLE t";
        assert_eq!(hit(swap, ("APP", "PART"), "SYS"), t);
        assert_eq!(hit(swap, ("OTHER", "PART"), "APP"), t);
        assert_eq!(hit(swap, ("OTHER", "PART"), "OTHER"), None);
        assert_eq!(hit("DROP TABLE other.t", ("OTHER", "T"), "APP"), None);
        assert_eq!(
            hit("TRUNCATE TABLE par CASCADE", ("APP", "PAR"), "APP"),
            kid
        );
        assert_eq!(
            hit("ALTER TABLE par DROP PARTITION p", ("APP", "X"), "APP"),
            kid
        );
        assert_eq!(
            hit("DROP TABLE par CASCADE CONSTRAINTS", ("APP", "PAR"), "APP"),
            None
        );
        assert_eq!(
            hit("TRUNCATE TABLE any CASCADE", ("HID", "ANY"), "APP"),
            kid
        );
        assert_eq!(hit("TRUNCATE TABLE any", ("HID", "ANY"), "APP"), None);
        assert_eq!(
            hit("TRUNCATE TABLE any CASCADE", ("OTHER", "ANY"), "APP"),
            None
        );
    }

    #[test]
    fn every_table_above_a_child_is_a_parent_once() {
        let cell = |s: &str| Some(s.to_string());
        let mut asked = Vec::new();
        let found = parents_of("A", "KID", &mut |o, t| {
            asked.push(format!("{o}.{t}"));
            Ok(match t {
                "KID" => vec![vec![cell("A"), cell("PAR")], vec![cell("B"), None]],
                "PAR" => vec![vec![cell("A"), cell("TOP")], vec![cell("A"), cell("PAR")]],
                _ => vec![vec![None, None]],
            })
        })
        .unwrap();
        assert_eq!(asked, ["A.KID", "A.PAR", "A.TOP"]);
        assert_eq!(
            found,
            [
                ("A".to_string(), cell("PAR")),
                ("B".to_string(), None),
                ("A".to_string(), cell("TOP")),
            ]
        );
    }

    #[test]
    fn an_operation_this_reader_does_not_know_is_no_row_change() {
        assert_eq!(row_operation("INSERT"), Some(ChangeOp::Insert));
        assert_eq!(row_operation("DIRECT INSERT"), Some(ChangeOp::Insert));
        assert_eq!(row_operation("UPDATE"), Some(ChangeOp::Update));
        assert_eq!(row_operation("DELETE"), Some(ChangeOp::Delete));
        assert_eq!(row_operation("LOB_WRITE"), None);
        assert_eq!(row_operation(""), None);
    }

    #[test]
    fn a_row_move_refusal_names_the_table_the_statement_and_the_remedy() {
        let truncated = row_move_refusal_message("RIVET", "T", " TRUNCATE TABLE t; ", true);
        assert!(
            truncated.starts_with("oracle cdc: `RIVET.T` was TRUNCATEd (`TRUNCATE TABLE t`)"),
            "{truncated}"
        );
        let dropped = row_move_refusal_message("RIVET", "T", "DROP TABLE t;", false);
        assert!(dropped.contains("by a DDL (`DROP TABLE t`)"), "{dropped}");
        for why in [truncated, dropped] {
            assert!(why.contains(crate::source::cdc::checkpoint_identity::RECOVER));
            assert_eq!(
                crate::error::error_code(&crate::source::cdc::checkpoint_identity::truncated(why)),
                Some("RIVET_SOURCE_CDC_TRUNCATED")
            );
        }
    }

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

    /// The fuzz entry reads its text as every kind: digits are more than one of them, a broken number is text alone.
    #[test]
    fn the_fuzz_entry_counts_the_kinds_that_read_a_text() {
        assert_eq!([read_any_text("12"), read_any_text("1,5")], [7, 1]);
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

    /// A ROWID rides only a table where it is stable; there a missing or placeholder one is refused.
    #[test]
    fn a_row_identity_is_the_rowid_of_a_stable_table_and_its_absence_is_refused() {
        assert_eq!(
            row_identity(Some("AAAVrgAAYAABQk7AAB"), true, false, "R", "T").unwrap(),
            Some("AAAVrgAAYAABQk7AAB".to_string())
        );
        for unstable in [Some("AAAVrgAAYAABQk7AAB"), Some("AAAVrnAAAAAAAAAAAA"), None] {
            assert_eq!(
                row_identity(unstable, false, false, "R", "T").unwrap(),
                None
            );
        }
        for missing in [None, Some("AAAVrnAAAAAAAAAAAA"), Some("AAAVrn")] {
            let e = row_identity(missing, true, false, "R", "T").expect_err("refused");
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_CDC_UNDECODABLE"),
                "{missing:?}"
            );
            assert!(e.to_string().contains("heap table `R.T` no row id"), "{e}");
            assert_eq!(row_identity(missing, true, true, "R", "T").unwrap(), None);
        }
        let kept = row_identity(Some("AAAVrgAAYAABQk7AAB"), true, true, "R", "T").unwrap();
        assert_eq!(kept.as_deref(), Some("AAAVrgAAYAABQk7AAB"));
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
        for refused in [
            "CLOB",
            "BLOB",
            "LONG",
            "XMLTYPE",
            "JSON",
            "INTERVAL DAY(2) TO SECOND(6)",
            "ROWID",
            "BOOLEAN",
        ] {
            assert_eq!(ColKind::of(refused), None, "{refused}");
        }
    }

    fn id(dbid: &str, rl: &str, con: &str) -> OraIdentity {
        OraIdentity {
            dbid: dbid.into(),
            db_unique_name: "FREE".into(),
            resetlogs: rl.into(),
            con_name: "PDB".into(),
            con_dbid: con.into(),
            pdb_incarnation: Some("10".into()),
        }
    }

    #[test]
    fn a_checkpoint_from_another_database_incarnation_or_pdb_is_refused() {
        let server = id("1", "10", "7");
        assert_eq!(
            identity_verdict(Some(&id("1", "10", "7")), &server),
            IdentityVerdict::Ok
        );
        for other in [id("2", "10", "7"), id("1", "11", "7"), id("1", "10", "8")] {
            let e = identity_verdict(Some(&other), &server)
                .enforce()
                .unwrap_err();
            assert_eq!(crate::error::classify_exit(&e), 5, "{e}");
            let e = e.to_string();
            assert!(
                e.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "{e}"
            );
        }
        let at = |scn: Option<&str>| OraIdentity {
            pdb_incarnation: scn.map(str::to_string),
            ..id("1", "10", "7")
        };
        let rewound = identity_verdict(Some(&at(Some("9"))), &server);
        assert!(
            matches!(&rewound, IdentityVerdict::Foreign(why) if why.contains("was rewound")),
            "{rewound:?}"
        );
        for (was, now, needle) in [
            (Some("10"), None, "v_$pdb_incarnation"),
            (None, None, "v_$pdb_incarnation"),
            (None, Some("10"), "does not record the incarnation"),
        ] {
            let v = identity_verdict(Some(&at(was)), &at(now));
            assert!(
                matches!(&v, IdentityVerdict::Unverifiable(why) if why.contains(needle)),
                "{v:?}"
            );
        }
        let non_cdb = OraIdentity {
            con_name: String::new(),
            ..at(None)
        };
        assert_eq!(
            identity_verdict(Some(&non_cdb), &non_cdb),
            IdentityVerdict::Ok
        );
        assert!(matches!(
            identity_verdict(None, &server),
            IdentityVerdict::Unverifiable(_)
        ));
    }

    /// A 0.30 checkpoint with low-water 0 is refused as such, with the anchor-first remedy, never as LOST.
    #[test]
    fn a_low_water_of_zero_is_refused_as_a_release_defect_not_as_lost_changes() {
        let pos = Position::new(serde_json::json!({"low_water": "0", "commit_scn": "9"}));
        let err = Scns::from_position(&pos, "ck").unwrap_err().to_string();
        assert!(err.contains("records a low-water SCN of 0"), "{err}");
        assert!(err.contains("no change was lost to log retention"), "{err}");
        assert!(!err.contains("LOST"), "{err}");
        assert!(
            err.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{err}"
        );
        let one = Position::new(serde_json::json!({"low_water": "1", "commit_scn": "9"}));
        assert_eq!(
            Scns::from_position(&one, "ck").unwrap(),
            Scns {
                low_water: 1,
                commit_scn: 9
            }
        );
    }

    #[test]
    fn a_checkpoint_round_trips_its_scns_and_identity_and_a_hollow_one_is_refused() {
        let s = Scns {
            low_water: 5,
            commit_scn: 9,
        };
        let pos = with_identity(&s.position(), &id("1", "10", "7"));
        assert_eq!(Scns::from_position(&pos, "ck").unwrap(), s);
        assert_eq!(OraIdentity::from_position(&pos), Some(id("1", "10", "7")));
        let hollow = Position::new(serde_json::json!({"commit_scn": "9"}));
        let err = Scns::from_position(&hollow, "ck").unwrap_err().to_string();
        assert!(
            err.ends_with(&format!(
                "Restore the file, or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )),
            "the remedy must be anchor FIRST, then re-snapshot: {err}"
        );
        let inverted = Position::new(serde_json::json!({"low_water": "10", "commit_scn": "9"}));
        assert!(Scns::from_position(&inverted, "ck").is_err());
    }

    fn log(name: &str, seq: u64, first: u64, next: u64) -> LogFile {
        LogFile {
            name: name.into(),
            thread: 1,
            sequence: seq,
            first,
            next,
        }
    }

    #[test]
    fn logs_prefer_the_archive_and_cover_the_window() {
        let archived = [log("a1", 1, 100, 200), log("a2", 2, 200, 300)];
        let online = [log("o2", 2, 200, 300), log("o3", 3, 300, u64::MAX)];
        let got = plan_logs(&archived, &online, 250, 350).unwrap();
        let names: Vec<_> = got.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a2", "o3"]);
        let from_a_boundary = plan_logs(&archived, &online, 200, 350).unwrap();
        assert_eq!(
            from_a_boundary[0].name, "a2",
            "a log that ends where the window starts holds none of it"
        );
    }

    #[test]
    fn a_start_before_the_oldest_log_or_a_sequence_hole_is_a_data_loss_refusal() {
        let coded = |e: anyhow::Error| {
            assert_eq!(
                crate::error::error_code(&e),
                Some("RIVET_SOURCE_CDC_LOG_GAP"),
                "{e}"
            );
            assert_eq!(crate::error::classify_exit(&e), 5, "{e}");
            e.to_string()
        };
        let e = coded(
            plan_logs(
                &[log("a2", 2, 200, 300)],
                &[log("o3", 3, 300, u64::MAX)],
                150,
                350,
            )
            .unwrap_err(),
        );
        assert!(e.contains("LOST"), "{e}");
        let e = coded(
            plan_logs(
                &[log("a1", 1, 100, 200)],
                &[log("o3", 3, 300, u64::MAX)],
                150,
                350,
            )
            .unwrap_err(),
        );
        assert!(e.contains("sequence 2"), "{e}");
        let e = coded(plan_logs(&[], &[], 150, 350).unwrap_err());
        assert!(e.contains("no redo log covers"), "{e}");
        let exact = plan_logs(
            &[log("a2", 2, 150, 300)],
            &[log("o3", 3, 300, u64::MAX)],
            150,
            350,
        )
        .expect("a log whose first SCN is the checkpoint's covers it");
        let names: Vec<_> = exact.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a2", "o3"]);
    }

    #[test]
    fn the_frontier_moves_only_when_drained_acknowledged_and_ahead() {
        let at = |c| Scns {
            low_water: 1,
            commit_scn: c,
        };
        assert!(frontier_is_due(true, false, at(10), at(5)));
        assert!(!frontier_is_due(false, false, at(10), at(5)));
        assert!(!frontier_is_due(true, true, at(10), at(5)));
        assert!(!frontier_is_due(true, false, at(5), at(5)));
    }

    #[test]
    fn only_all_column_logging_gives_a_whole_row() {
        assert!(logging_gap("R", "T", false, &["PRIMARY KEY LOGGING".into()]).is_some());
        assert!(logging_gap("R", "T", false, &["ALL COLUMN LOGGING".into()]).is_none());
        assert!(logging_gap("R", "T", true, &[]).is_none());
    }

    #[test]
    fn a_column_missing_from_the_image_its_op_carries_is_refused_not_nulled() {
        use ChangeOp::*;
        assert_eq!(image_sides(Insert, 2), Some((None, Some(Side::Redo))));
        assert_eq!(image_sides(Insert, 1), None);
        assert_eq!(image_sides(Delete, 1), Some((Some(Side::Undo), None)));
        assert_eq!(image_sides(Delete, 2), None);
        assert_eq!(
            image_sides(Update, 3),
            Some((Some(Side::Undo), Some(Side::Redo)))
        );
        assert_eq!(
            image_sides(Update, 1),
            Some((Some(Side::Undo), Some(Side::Undo)))
        );
        assert_eq!(
            image_sides(Update, 2),
            Some((Some(Side::Redo), Some(Side::Redo)))
        );
        assert_eq!(image_sides(Update, 0), None);
    }

    #[test]
    fn a_commit_group_takes_only_its_own_scn() {
        assert!(joins_commit_group(7, 7));
        assert!(!joins_commit_group(7, 8));
    }

    #[test]
    fn one_commit_scn_keeps_each_transaction_whole_and_orders_its_rows() {
        let rows = [("B", 3), ("B", 2), ("A", 9), ("A", 1), ("C", 5)];
        assert_eq!(commit_group_order(&rows), vec![1, 0, 3, 2, 4]);
    }

    #[test]
    fn an_event_carries_the_configured_spelling_so_routing_matches_it() {
        assert_eq!(
            event_spelling("rivet.orders"),
            ("rivet".into(), "orders".into())
        );
        assert_eq!(event_spelling("ORDERS"), (String::new(), "ORDERS".into()));
    }
}

#[cfg(test)]
mod owed_tests {
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
    use crate::source::oracle::cdc::Owed;

    /// Something is owed from the first event handed out until the last commit handed out is acknowledged.
    #[test]
    fn an_ack_of_the_last_commit_clears_what_is_owed() {
        let at = |scn: u64| Position::new(serde_json::json!({ "commit_scn": scn }));
        let event = |scn: u64, committed: bool| ChangeEvent {
            op: ChangeOp::Insert,
            schema: "O".into(),
            table: "T".into(),
            before: None,
            after: Some(Vec::new()),
            position: at(scn),
            committed,
            image_names: None,
            image_labels: None,
            image_types: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
        };
        let mut owed = Owed::default();
        owed.note(&event(1, false));
        assert_eq!((owed.yielded, &owed.outstanding), (true, &None));
        owed.note(&event(1, true));
        owed.note(&event(2, true));
        owed.ack(&at(1));
        assert_eq!((owed.yielded, &owed.outstanding), (true, &Some(at(2))));
        owed.ack(&at(2));
        assert_eq!((owed.yielded, &owed.outstanding), (false, &None));
    }
}

#[cfg(test)]
mod renderer_twins {
    use crate::source::oracle::cdc::canonical_number;
    use crate::types::decimal_plain;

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
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    /// The check's catalog read refuses a table the run refuses, by the same code, and leaves a missing table to the run.
    #[test]
    fn the_catalog_read_refuses_what_the_capture_refuses() {
        let rows = |ty: &str| {
            vec![
                vec![
                    Some("O".into()),
                    Some("T".into()),
                    Some("ID".into()),
                    Some("NUMBER".into()),
                    None,
                    None,
                ],
                vec![
                    Some("O".into()),
                    Some("T".into()),
                    Some("C".into()),
                    Some(ty.into()),
                    None,
                    None,
                ],
            ]
        };
        let by = |ty: &'static str, found: bool| {
            refuse_unmineable_by("O.T", move |sql| {
                Ok(if sql.contains("product_component_version") {
                    vec![vec![Some("23".into())]]
                } else if found {
                    rows(ty)
                } else {
                    Vec::new()
                })
            })
        };
        crate::error::assert_coded(
            &by("CLOB", true).unwrap_err(),
            "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED",
            1,
        );
        assert!(by("VARCHAR2", true).is_ok());
        assert!(by("CLOB", false).is_ok());
    }

    /// A name past LogMiner's limit, an unmined column type, or too many columns: one code, usage, exit 1.
    #[test]
    fn a_table_logminer_cannot_mine_is_refused_by_its_reason() {
        let col = |name: &str, ty: &str| CatalogColumn {
            name: name.into(),
            data_type: ty.into(),
            identity: false,
            virtual_col: false,
        };
        let id = [col("ID", "NUMBER")];
        assert_eq!(unmineable("O", "T", &id, 19), None);
        assert!(refuse_unmineable("O", "T", &id, 19).is_ok());
        let err = refuse_unmineable("O", "T", &[col("B", "BLOB")], 19).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        let blob = unmineable("O", "T", &[col("ID", "NUMBER"), col("B", "BLOB")], 19).unwrap();
        assert!(blob.contains("B BLOB"), "{blob}");
        let xml = unmineable("O", "T", &[col("V", "XMLTYPE")], 19).unwrap();
        assert!(xml.contains("V XMLTYPE"), "{xml}");
        let long = unmineable("O", &"T".repeat(MAX_MINED_NAME + 1), &id, 19).unwrap();
        assert!(long.contains("over 30 bytes"), "{long}");
        assert!(unmineable("O", &"T".repeat(MAX_MINED_NAME), &id, 19).is_none());
        assert!(unmineable(&"O".repeat(MAX_MINED_NAME), "T", &id, 19).is_none());
        let owner = unmineable(&"O".repeat(MAX_MINED_NAME + 1), "T", &id, 19).unwrap();
        assert!(owner.contains("over 30 bytes"), "{owner}");
        let at = "C".repeat(MAX_MINED_NAME);
        assert!(unmineable("O", "T", &[col(&at, "NUMBER")], 19).is_none());
        let over = "C".repeat(MAX_MINED_NAME + 1);
        let named = unmineable("O", "T", &[col(&over, "NUMBER")], 19).unwrap();
        assert!(named.contains("a name LogMiner cannot address"), "{named}");
        let wide: Vec<CatalogColumn> = (0..=MAX_COLUMNS)
            .map(|i| col(&format!("C{i}"), "NUMBER"))
            .collect();
        assert!(unmineable("O", "T", &wide, 19).unwrap().contains("columns"));
        assert!(unmineable("O", "T", &wide[..MAX_COLUMNS], 19).is_none());
        let identity = [CatalogColumn {
            identity: true,
            ..col("ID", "NUMBER")
        }];
        assert!(unmineable("O", "T", &identity, 19).is_some());
        assert!(unmineable("O", "T", &identity, 23).is_none());
        let virt = [CatalogColumn {
            virtual_col: true,
            ..col("V", "NUMBER")
        }];
        assert!(unmineable("O", "T", &virt, 23).is_some());
        assert!(unmineable("O", "T", &[col("A.B", "NUMBER")], 23).is_some());
        assert_eq!(
            catalog_column(&[
                Some("O".into()),
                Some("T".into()),
                Some("C".into()),
                Some("BLOB".into()),
                Some("YES".into()),
                Some("NO".into()),
            ]),
            CatalogColumn {
                name: "C".into(),
                data_type: "BLOB".into(),
                identity: true,
                virtual_col: false,
            }
        );
    }

    /// The major version is the server's number, `0` when it does not say.
    #[test]
    fn the_major_version_is_the_servers_number_or_zero() {
        assert_eq!(major_of(Some("19".into())), 19);
        assert_eq!(major_of(Some("23".into())), 23);
        assert_eq!(major_of(Some("x".into())), 0);
        assert_eq!(major_of(None), 0);
    }

    /// The tables vetted are each read once, in order, with the server's major version, and the first refusal stops the reads.
    #[test]
    fn the_tables_are_vetted_in_order_by_their_catalog_rows_and_the_first_refusal_stops() {
        let row = |name: &str, ty: &str| {
            vec![
                Some("APP".to_string()),
                Some("DOCS".to_string()),
                Some(name.to_string()),
                Some(ty.to_string()),
                Some("NO".to_string()),
                Some("NO".to_string()),
            ]
        };
        let tables = [
            "app.a".to_string(),
            "app.b".to_string(),
            "app.c".to_string(),
        ];
        let mut read = Vec::new();
        refuse_unmineable_tables(&tables, 19, |t| {
            read.push(t.to_string());
            Ok(vec![row("ID", "NUMBER")])
        })
        .expect("every table is mineable");
        assert_eq!(read, ["app.a", "app.b", "app.c"]);
        let mut read = Vec::new();
        let err = refuse_unmineable_tables(&tables, 19, |t| {
            read.push(t.to_string());
            Ok(vec![
                row("ID", "NUMBER"),
                row("V", if t == "app.b" { "XMLTYPE" } else { "NUMBER" }),
            ])
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(format!("{err:#}").contains("V XMLTYPE"), "{err:#}");
        assert_eq!(read, ["app.a", "app.b"]);
        let err = refuse_unmineable_tables(&tables, 19, |_| Ok(Vec::new())).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_TABLE_NOT_FOUND", 1);
        let err = refuse_unmineable_tables(&tables, 19, |_| {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_PREREQUISITE, "read failed")
        })
        .unwrap_err();
        assert!(format!("{err:#}").contains("read failed"), "{err:#}");
    }

    /// A catalog is its first row's owner and table with every column, refused by code when empty or LogMiner cannot mine it.
    #[test]
    fn a_catalog_is_folded_from_its_rows_and_refused_by_code() {
        let row = |name: &str, ty: &str| {
            vec![
                Some("APP".to_string()),
                Some("DOCS".to_string()),
                Some(name.to_string()),
                Some(ty.to_string()),
                Some("NO".to_string()),
                Some("NO".to_string()),
            ]
        };
        let (o, t, cols) = catalog_of("app.docs", &[row("ID", "NUMBER"), row("N", "VARCHAR2")], 19)
            .expect("a capturable table");
        assert_eq!((o.as_str(), t.as_str(), cols.len()), ("APP", "DOCS", 2));
        let missing = catalog_of("app.docs", &[], 19).unwrap_err();
        crate::error::assert_coded(&missing, "RIVET_SOURCE_TABLE_NOT_FOUND", 1);
        assert!(
            format!("{missing:#}").contains("`app.docs` not found"),
            "{missing:#}"
        );
        let xml =
            catalog_of("app.docs", &[row("ID", "NUMBER"), row("V", "XMLTYPE")], 19).unwrap_err();
        crate::error::assert_coded(&xml, "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", 1);
        assert!(format!("{xml:#}").contains("V XMLTYPE"), "{xml:#}");
    }
}

#[cfg(test)]
mod engine_interface_tests {
    use crate::source::cdc::*;
    use crate::source::oracle;
    use crate::source::oracle::OracleEngine;
    use crate::source::oracle::cdc;
    use crate::source::oracle::cdc::ORACLE_CDC_HINT;
    use crate::source::oracle::column_grants;

    fn code_of(e: &anyhow::Error) -> Option<&'static str> {
        crate::error::error_code(e)
    }

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(ORACLE_CDC_HINT);
    }

    /// A pluggable database is named, a database without containers is not, and the root is refused.
    #[test]
    fn the_root_is_refused_and_a_database_without_containers_has_no_name() {
        let of = |id: &str| cdc::named_container(id.into(), "PDB".into(), "77".into());
        let named = |id: &str, name: &str, dbid: &str| (id.into(), name.into(), dbid.into());
        assert_eq!(of("3").unwrap(), named("3", "PDB", "77"));
        assert_eq!(of("0").unwrap(), named("0", "", ""));
        let root = of("1").expect_err("the root holds no captured table");
        assert_eq!(code_of(&root), Some("RIVET_SOURCE_CDC_PREREQUISITE"));
    }

    /// Only a denied view means "no incarnation"; a read that failed is not taken for one.
    #[test]
    fn an_incarnation_is_absent_only_when_its_view_is_denied() {
        let read = |e: anyhow::Error| cdc::none_when_denied(Err(e));
        assert_eq!(
            cdc::none_when_denied(Ok(Some("7".into()))).unwrap(),
            Some("7".into())
        );
        let said = |number, text: &str| oracle::driver_failure(text.into(), Some(number));
        let denied = read(said(1031, "ORA-01031: insufficient privileges"));
        assert_eq!(denied.unwrap(), None);
        assert!(read(said(3113, "ORA-03113: end-of-file")).is_err());
    }

    /// LogMiner needs ARCHIVELOG and minimal supplemental logging, which `ALL COLUMNS` logging implies.
    #[test]
    fn a_database_logminer_cannot_read_is_refused() {
        let vet = cdc::refuse_unminable_database;
        vet("ARCHIVELOG", "YES").unwrap();
        vet("ARCHIVELOG", "IMPLICIT").unwrap();
        for (mode, supplemental, said) in [
            ("NOARCHIVELOG", "YES", "runs in NOARCHIVELOG mode"),
            ("ARCHIVELOG", "NO", "minimal supplemental logging is off"),
        ] {
            let err = vet(mode, supplemental).expect_err(said);
            assert_eq!(code_of(&err), Some("RIVET_SOURCE_CDC_PREREQUISITE"));
            assert!(format!("{err:#}").contains(said), "{err:#}");
        }
    }

    /// A DDL whose transaction committed at the start or never in the window was not made after it.
    #[test]
    fn a_ddl_is_after_the_start_only_by_a_later_commit() {
        let of = [Some("9"), Some("10"), Some("11"), None].map(|c| cdc::commit_is_after(c, 10));
        assert_eq!(of, [false, false, true, false]);
    }

    /// One changed column makes an UPDATE a change; an insert or a delete always is one.
    #[test]
    fn only_an_update_of_equal_columns_changes_no_value() {
        let of = cdc::changes_no_value;
        assert!(of(ChangeOp::Update, &[true, true]));
        assert!(!of(ChangeOp::Update, &[true, false]));
        assert!(!of(ChangeOp::Update, &[false, true]));
        assert!(!of(ChangeOp::Insert, &[]));
        assert!(!of(ChangeOp::Delete, &[]));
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
        .map(cdc::is_stamp_type);
        assert_eq!(of, [true, true, true, false, false]);
    }

    /// Either sign alone, the operation or the status, means the row was not decoded.
    #[test]
    fn a_row_is_undecoded_by_its_operation_or_by_its_status() {
        let not = cdc::not_decoded;
        assert!(!not("INSERT", "0"));
        assert!(not("UNSUPPORTED", "0"));
        assert!(not("INSERT", "2"));
    }

    #[test]
    fn each_read_before_the_first_write_names_the_refused_port() {
        let (url, tables) = ("oracle://u:p@127.0.0.1:1/db", ["S.T".to_string()]);
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("cdc.ckpt");
        for asked in [
            cdc::refuse_unmet_prerequisites(url, None, &tables),
            cdc::pin_checkpoint_at_current(url, None, &ckpt),
            column_grants::resolve_grants(url, None, &tables, &Default::default()).map(drop),
        ] {
            assert_names_refused_port(asked, ORACLE_CDC_HINT);
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// A redo log that kept changing under LogMiner reaches the operator as that, never as a grants problem.
    #[test]
    fn an_oracle_log_set_change_does_not_get_the_setup_hint() {
        let driver = || test_anyhow!("oracle: ORA-01368: Redo log file header mismatch");
        let shown = format!(
            "{:#}",
            with_setup_hint(cdc::log_set_changed_error(driver()), ORACLE_CDC_HINT)
        );
        assert!(
            shown.starts_with("oracle cdc: the redo log changed under LogMiner"),
            "{shown}"
        );
        assert!(
            format!("{:#}", with_setup_hint(driver(), ORACLE_CDC_HINT))
                .starts_with("if this is a permissions/setup error"),
            "the bare driver error is what got the hint before the wrap"
        );
    }

    #[test]
    fn the_oracle_stream_refuses_only_the_continuous_drain() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        std::fs::write(&ckpt, b"{not valid json").unwrap();
        let open = |drain| {
            let cfg = CdcConfig {
                config_dir: std::path::PathBuf::from("."),
                url: "oracle://u:p@127.0.0.1:1/FREEPDB1".into(),
                checkpoint: Some(ckpt.clone()),
                drain,
                tls: None,
                opts: CdcOpts::of(crate::config::SourceType::Oracle, Vec::new()),
            };
            match create_change_stream(&OracleEngine, &cfg, PeekBound::Unbounded) {
                Ok(_) => panic!("a corrupt checkpoint never opens a stream"),
                Err(e) => format!("{e:#}"),
            }
        };
        assert!(
            open(DrainMode::Continuous).contains("Oracle CDC is always a bounded drain"),
            "the continuous drain is refused before anything is read"
        );
        let bounded = open(DrainMode::BoundedAtOpen);
        assert!(
            bounded.contains("corrupt or truncated"),
            "the bounded drain goes on to read the checkpoint: {bounded}"
        );
    }
}
