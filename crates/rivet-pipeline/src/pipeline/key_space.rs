//! Key-space split points for parallel keyset ranges: values between a key's MIN and MAX, read from no row.

use crate::scalar::{to_f64, to_u64};
use crate::sql::{KeyBound, KeySide};

/// The `parts - 1` values that cut `lo..hi` into even steps of the key's own value space; empty when the shape has no such steps.
pub(crate) fn split(lo: &str, hi: &str, parts: usize) -> Vec<String> {
    if parts < 2 || before_year_one(lo) || before_year_one(hi) {
        return Vec::new();
    }
    ints(lo, hi, parts)
        .or_else(|| floats(lo, hi, parts))
        .or_else(|| uuids(lo, hi, parts, &TEXT_BYTES))
        .or_else(|| stamps(lo, hi, parts))
        .unwrap_or_else(|| text(lo, hi, parts))
}

/// [`split`] in the order `st` sorts the key: a uuid is cut by the bytes that engine compares first.
pub(crate) fn split_as_sorted(
    st: crate::sql::dialect::SqlEngine,
    (lo, hi): (&str, &str),
    parts: usize,
) -> Vec<String> {
    let order = seeded!(
        "keyset-uniqueidentifier-cut-as-text",
        &TEXT_BYTES,
        crate::sql::dialect::uuid_byte_order(st)
    );
    uuids(lo, hi, parts, order).unwrap_or_else(|| split(lo, hi, parts))
}

/// Whether the boundary `at` already lies at or past the split point `cut` in the order `st` sorts the key, as far as their text tells.
pub(crate) fn passed(st: crate::sql::dialect::SqlEngine, cut: &str, at: &str) -> bool {
    let number = |s: &str| s.parse::<f64>().ok().filter(|_| !zero_padded(s));
    if let (Some(cut), Some(at)) = (number(cut), number(at)) {
        return cut <= at;
    }
    let order = crate::sql::dialect::uuid_byte_order(st);
    if !order.is_sorted()
        && let (Some(cut), Some(at)) = (uuid_place(cut, order), uuid_place(at, order))
    {
        return cut <= at;
    }
    cut <= at
}

/// The bytes of a uuid as its text reads.
const TEXT_BYTES: [usize; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

/// Whether `s` is a number written with leading zeros, which only a text key holds and text sorts by its characters.
fn zero_padded(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    seeded!(
        "keyset-padded-text-cut-as-a-number",
        false,
        digits
            .strip_prefix('0')
            .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()))
    )
}

/// True when `s` is the chrono text of a date or timestamp in year 0 or below, which no engine reads back as the year it names.
pub(crate) fn before_year_one(s: &str) -> bool {
    seeded!(
        "keyset-sampler-cuts-bc-range",
        false,
        s.strip_prefix('-')
            .is_some_and(|rest| stamp(rest).is_some())
            || (s.starts_with("0000-") && stamp(s).is_some())
    )
}

/// How a key is read as one ordered integer: its own value, or a uuid's 128 bits without the lowest one.
#[derive(Clone, Copy)]
pub(crate) enum Axis {
    Int,
    Uuid { upper: bool },
}

impl Axis {
    /// The axis a key's text reads on, or `None` for a shape with no integer order or an engine that sorts it differently.
    pub(crate) fn of(key: &str, st: crate::sql::dialect::SqlEngine) -> Option<Axis> {
        if key.parse::<i128>().is_ok() && !zero_padded(key) {
            return Some(Axis::Int);
        }
        if seeded!(
            "keyset-mssql-uuid-gets-an-axis",
            false,
            !crate::sql::dialect::uuid_byte_order(st).is_sorted()
        ) {
            return None;
        }
        let upper = key.bytes().any(|c| c.is_ascii_uppercase());
        Axis::Uuid { upper }.ord(key).map(|_| Axis::Uuid { upper })
    }

    /// The key's place on the axis.
    pub(crate) fn ord(self, key: &str) -> Option<i128> {
        match self {
            Axis::Int => key.parse().ok(),
            Axis::Uuid { .. } => (key.len() == 36)
                .then(|| uuid::Uuid::try_parse(key).ok())
                .flatten()
                .map(|u| (u.as_u128() >> 1).cast_signed()),
        }
    }

    /// The bound that keeps every key past a place on the axis.
    pub(crate) fn after(self, at: i128) -> KeyBound {
        match self {
            Axis::Int => KeyBound::new(KeySide::Past, self.show(at)),
            Axis::Uuid { upper } => match at.checked_add(1) {
                Some(next) => KeyBound::new(KeySide::From, self.show(next)),
                None => KeyBound::new(KeySide::Past, highest_uuid(upper)),
            },
        }
    }

    /// The bound that keeps every key up to a place on the axis.
    pub(crate) fn upto(self, at: i128) -> KeyBound {
        match self {
            Axis::Int => KeyBound::new(KeySide::UpTo, self.show(at)),
            Axis::Uuid { upper } => match at.checked_add(1) {
                Some(next) => KeyBound::new(KeySide::Below, self.show(next)),
                None => KeyBound::new(KeySide::UpTo, highest_uuid(upper)),
            },
        }
    }

    /// The bound that keeps every key below a place on the axis.
    pub(crate) fn below(self, at: i128) -> KeyBound {
        KeyBound::new(KeySide::Below, self.show(at))
    }

    /// The key text for a place on the axis.
    pub(crate) fn show(self, at: i128) -> String {
        match self {
            Axis::Int => at.to_string(),
            Axis::Uuid { upper } => {
                let s = uuid::Uuid::from_u128(at.max(0).unsigned_abs() << 1)
                    .hyphenated()
                    .to_string();
                if upper { s.to_uppercase() } else { s }
            }
        }
    }
}

/// The text of the uuid no other sorts above.
fn highest_uuid(upper: bool) -> String {
    let text = uuid::Uuid::max().hyphenated().to_string();
    if upper { text.to_uppercase() } else { text }
}

/// The `i`-th of `n` even steps from `lo` across `span`, without overflow.
fn step(lo: u128, span: u128, i: usize, n: usize) -> u128 {
    let (i, n) = (u128::from(to_u64(i)), u128::from(to_u64(n)));
    lo.wrapping_add(span / n * i + span % n * i / n)
}

/// Every split point of `a..b` (an ordered pair of 128-bit ordinals), rendered by `show`.
fn steps(a: u128, b: u128, parts: usize, show: impl Fn(u128) -> String) -> Vec<String> {
    (1..parts)
        .map(|i| show(step(a, b.wrapping_sub(a), i, parts)))
        .collect()
}

/// Integer keys (and text that reads as integers in the same order).
fn ints(lo: &str, hi: &str, parts: usize) -> Option<Vec<String>> {
    if zero_padded(lo) || zero_padded(hi) {
        return None;
    }
    let (a, b) = (lo.parse::<i128>().ok()?, hi.parse::<i128>().ok()?);
    (a < b).then(|| {
        steps(a.cast_unsigned(), b.cast_unsigned(), parts, |v| {
            v.cast_signed().to_string()
        })
    })
}

/// Float keys; a non-finite end has no even steps.
fn floats(lo: &str, hi: &str, parts: usize) -> Option<Vec<String>> {
    if zero_padded(lo) || zero_padded(hi) {
        return None;
    }
    let (a, b) = (lo.parse::<f64>().ok()?, hi.parse::<f64>().ok()?);
    if !(a.is_finite() && b.is_finite()) {
        return Some(Vec::new());
    }
    (a < b).then(|| {
        (1..parts)
            .map(|i| {
                let t = to_f64(i) / to_f64(parts);
                let v = a + (b - a) * t;
                let v = if v.is_finite() {
                    v
                } else {
                    a * (1.0 - t) + b * t
                };
                v.to_string()
            })
            .collect()
    })
}

/// The number the bytes of a hyphenated uuid make when read in `order`.
fn uuid_place(s: &str, order: &[usize; 16]) -> Option<u128> {
    let u = (s.len() == 36)
        .then(|| uuid::Uuid::try_parse(s).ok())
        .flatten()?;
    let byte = |i: usize| u.as_bytes().get(i).copied().unwrap_or(0);
    Some(u128::from_be_bytes(order.map(byte)))
}

/// Hyphenated UUID keys, split as the 128-bit numbers their bytes make in `order`, in the case `lo` is written in.
fn uuids(lo: &str, hi: &str, parts: usize, order: &[usize; 16]) -> Option<Vec<String>> {
    let (a, b) = (uuid_place(lo, order)?, uuid_place(hi, order)?);
    let upper = lo.bytes().any(|c| c.is_ascii_uppercase());
    (a < b).then(|| {
        steps(a, b, parts, |v| {
            let mut bytes = [0; 16];
            for (at, byte) in order.iter().zip(v.to_be_bytes()) {
                if let Some(slot) = bytes.get_mut(*at) {
                    *slot = byte;
                }
            }
            let s = uuid::Uuid::from_bytes(bytes).hyphenated().to_string();
            if upper { s.to_uppercase() } else { s }
        })
    })
}

/// How a date or timestamp key is written: the date-time separator, the fraction digits, whether the fraction is all zeros, and a zone suffix.
struct Stamp {
    sep: Option<char>,
    frac: usize,
    whole: bool,
    zone: &'static str,
}

/// A date (days) or timestamp (microseconds) key and how it is written.
fn stamp(s: &str) -> Option<(i128, Stamp)> {
    let (body, zone) = s.strip_suffix("+00").map_or((s, ""), |b| (b, "+00"));
    if body.len() == 10 {
        let d = chrono::NaiveDate::parse_from_str(body, "%Y-%m-%d").ok()?;
        let st = Stamp {
            sep: None,
            frac: 0,
            whole: true,
            zone,
        };
        return Some((i128::from(chrono::Datelike::num_days_from_ce(&d)), st));
    }
    let sep = body.chars().nth(10).filter(|c| *c == ' ' || *c == 'T')?;
    let dt =
        chrono::NaiveDateTime::parse_from_str(&body.replacen(sep, " ", 1), "%Y-%m-%d %H:%M:%S%.f")
            .ok()?;
    let fraction = body.split_once('.').map_or("", |(_, f)| f);
    let whole = fraction.bytes().all(|c| c == b'0');
    let st = Stamp {
        sep: Some(sep),
        frac: fraction.len(),
        whole,
        zone,
    };
    Some((i128::from(dt.and_utc().timestamp_micros()), st))
}

/// The key written as `st` for a date (days) or timestamp (microseconds) ordinal.
fn show_stamp(v: i128, st: &Stamp) -> Option<String> {
    let Some(sep) = st.sep else {
        let d = chrono::NaiveDate::from_num_days_from_ce_opt(i32::try_from(v).ok()?)?;
        return Some(format!("{}{}", d.format("%Y-%m-%d"), st.zone));
    };
    let v = if st.whole {
        v - v.rem_euclid(1_000_000)
    } else {
        v
    };
    let dt = chrono::DateTime::from_timestamp_micros(i64::try_from(v).ok()?)?.naive_utc();
    let nanos = format!("{:09}", chrono::Timelike::nanosecond(&dt));
    let frac = match st.frac {
        0 => String::new(),
        n => format!(".{}", nanos.get(..n).unwrap_or(&nanos)),
    };
    Some(format!(
        "{}{sep}{}{frac}{}",
        dt.format("%Y-%m-%d"),
        dt.format("%H:%M:%S"),
        st.zone
    ))
}

/// Date and timestamp keys, written as the source wrote `lo` with the finer of the two fractions, in whole seconds when both fractions are zero.
fn stamps(lo: &str, hi: &str, parts: usize) -> Option<Vec<String>> {
    let ((a, sa), (b, sb)) = (stamp(lo)?, stamp(hi)?);
    let same = sa.sep == sb.sep && sa.zone == sb.zone;
    let st = Stamp {
        frac: sa.frac.max(sb.frac),
        whole: sa.whole && sb.whole,
        ..sa
    };
    (same && a < b).then(|| {
        (1..parts)
            .filter_map(|i| {
                show_stamp(
                    step(a.cast_unsigned(), (b - a).cast_unsigned(), i, parts).cast_signed(),
                    &st,
                )
            })
            .collect()
    })
}

/// The characters a [`text`] cut may write where the ends of the key range hold `a` and `b`: the digits, the lower and the upper case letters either end is one of, a separator both share, else all of printable ASCII.
fn alphabet(a: Option<char>, b: Option<char>) -> Vec<char> {
    let ends = [a.or(b), b.or(a)];
    let classes = [('0', '9'), ('A', 'Z'), ('a', 'z')];
    let narrow = seeded!(
        "keyset-text-cut-in-all-of-ascii",
        false,
        a.or(b).is_some()
            && ends
                .iter()
                .flatten()
                .all(|c| classes.iter().any(|(x, y)| (x..=y).contains(&c)))
    );
    match ends {
        _ if narrow => classes
            .into_iter()
            .filter(|(x, y)| ends.iter().flatten().any(|c| (x..=y).contains(&c)))
            .flat_map(|(x, y)| x..=y)
            .collect(),
        [Some(x), Some(y)] if x == y && (' '..='~').contains(&x) => vec![x],
        _ => (' '..='~').collect(),
    }
}

/// Text keys: the characters after the common prefix read as digits of one number, each in the [`alphabet`] of its place, split, and written back.
fn text(lo: &str, hi: &str, parts: usize) -> Vec<String> {
    let n = lo
        .chars()
        .zip(hi.chars())
        .take_while(|(a, b)| a == b)
        .count();
    let prefix: String = lo.chars().take(n).collect();
    let (rl, rh): (Vec<char>, Vec<char>) =
        (lo.chars().skip(n).collect(), hi.chars().skip(n).collect());
    let ending = usize::from(rl.len() != rh.len());
    let written = rl.len().max(rh.len());
    let digit = |of: &[char], r: &[char], j: usize| {
        r.get(j).map_or(0, |c| {
            let c = (*c).clamp(' ', '~');
            u128::from(to_u64(of.partition_point(|x| *x < c) + ending))
        })
    };
    let mut places: Vec<(Vec<char>, u128)> = Vec::new();
    let (mut a, mut b) = (0u128, 0u128);
    for j in 0..written + 2 {
        if j >= written && a.abs_diff(b) >= u128::from(to_u64(parts)) {
            break;
        }
        let of = alphabet(rl.get(j).copied(), rh.get(j).copied());
        let radix = u128::from(to_u64(of.len() + ending));
        let next = |v: u128, r: &[char]| v.checked_mul(radix)?.checked_add(digit(&of, r, j));
        let (Some(x), Some(y)) = (next(a, &rl), next(b, &rh)) else {
            break;
        };
        (a, b) = (x, y);
        places.push((of, radix));
    }
    if a == b {
        return Vec::new();
    }
    steps(a.min(b), a.max(b), parts, |mut v| {
        let mut tail: Vec<Option<char>> = Vec::with_capacity(places.len());
        for (of, radix) in places.iter().rev() {
            let at = usize::try_from(v % radix).unwrap_or(0);
            tail.push(at.checked_sub(ending).and_then(|i| of.get(i).copied()));
            v /= radix;
        }
        let tail: String = tail.into_iter().rev().map_while(|c| c).collect();
        format!("{prefix}{tail}")
    })
}

#[cfg(test)]
mod tests {
    use crate::pipeline::key_space::{Axis, before_year_one, passed, split, split_as_sorted};
    use crate::sql::{KeyBound, KeySide};

    const ST: crate::sql::dialect::SqlEngine = crate::sql::dialect::SqlEngine::Postgres;

    /// Owned strings for a comparison.
    fn v(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| s.to_string()).collect()
    }

    /// A range that starts before year 1 is cut nowhere, and the dates next to it are cut as they were.
    #[test]
    fn a_date_range_from_before_year_one_is_not_cut() {
        for lo in [
            "-0001-08-05",
            "0000-08-04",
            "-0001-08-05 01:02:03.456",
            "-0001-08-24T01:02:03.456789",
            "-0001-08-05 01:02:03.456+00",
        ] {
            assert!(before_year_one(lo), "{lo}");
            assert_eq!(split(lo, "2024-01-01", 4), Vec::<String>::new(), "{lo}");
            assert_eq!(split("1990-01-01", lo, 4), Vec::<String>::new(), "{lo}");
        }
        for ad in [
            "0001-01-01",
            "0001-01-01T00:00:00.000000",
            "2024-01-01",
            "-5",
            "abc",
        ] {
            assert!(!before_year_one(ad), "{ad}");
        }
        assert_eq!(
            split("0001-01-01", "0001-01-05", 4),
            v(&["0001-01-02", "0001-01-03", "0001-01-04"])
        );
        assert_eq!(split("-10", "10", 2), v(&["0"]));
    }

    #[test]
    fn integers_split_evenly_across_the_whole_i128_range() {
        assert_eq!(split("0", "1000", 4), v(&["250", "500", "750"]));
        assert_eq!(split("-10", "10", 2), v(&["0"]));
        assert_eq!(split("1", "3", 4), v(&["1", "2", "2"]));
        let wide = split(&i128::MIN.to_string(), &i128::MAX.to_string(), 2);
        assert_eq!(wide, v(&["-1"]));
        assert_eq!(split("5", "5", 4), Vec::<String>::new());
        assert_eq!(split("1", "100", 1), Vec::<String>::new());
    }

    #[test]
    fn floats_split_evenly_and_a_non_finite_end_does_not() {
        assert_eq!(split("0.5", "2.5", 4), v(&["1", "1.5", "2"]));
        assert_eq!(split("-1e308", "1e308", 2), v(&["0"]));
        assert!(split("1.5", "inf", 4).is_empty());
        assert!(split("1.5", "NaN", 4).is_empty());
    }

    #[test]
    fn uuids_split_as_numbers_in_the_case_they_are_written_in() {
        let got = split(
            "00000000-0000-7000-8000-000000000000",
            "40000000-0000-7000-8000-000000000000",
            4,
        );
        assert_eq!(
            got,
            v(&[
                "10000000-0000-7000-8000-000000000000",
                "20000000-0000-7000-8000-000000000000",
                "30000000-0000-7000-8000-000000000000",
            ])
        );
        let up = split(
            "0000000A-0000-0000-0000-000000000000",
            "0000000C-0000-0000-0000-000000000000",
            2,
        );
        assert_eq!(up, v(&["0000000B-0000-0000-0000-000000000000"]));
    }

    #[test]
    fn stamps_keep_the_way_the_source_wrote_them() {
        assert_eq!(
            split("2024-01-01", "2024-01-05", 4),
            v(&["2024-01-02", "2024-01-03", "2024-01-04"])
        );
        assert_eq!(
            split("2024-01-01 00:00:00", "2024-01-01 00:00:04", 4),
            v(&[
                "2024-01-01 00:00:01",
                "2024-01-01 00:00:02",
                "2024-01-01 00:00:03"
            ])
        );
        assert_eq!(
            split(
                "2024-01-01T00:00:00.000000",
                "2024-01-01T00:00:04.000000",
                4
            ),
            v(&[
                "2024-01-01T00:00:01.000000",
                "2024-01-01T00:00:02.000000",
                "2024-01-01T00:00:03.000000"
            ])
        );
        assert_eq!(
            split(
                "2024-01-01T00:00:00.000000",
                "2024-01-01T00:00:01.000001",
                2
            ),
            v(&["2024-01-01T00:00:00.500000"])
        );
        assert_eq!(
            split("2024-01-01 00:00:00+00", "2024-01-01 00:00:00.2+00", 2),
            v(&["2024-01-01 00:00:00.1+00"])
        );
        assert_eq!(split("0001-01-01", "9999-12-31", 2), v(&["5000-07-02"]));
    }

    #[test]
    fn text_splits_after_the_common_prefix_into_printable_characters() {
        assert_eq!(split("a", "c", 2), v(&["b"]));
        assert_eq!(split("user_00", "user_99", 3), v(&["user_33", "user_66"]));
        for c in split("k\u{1}", "k\u{10FFFF}", 8) {
            let tail = c.strip_prefix('k').unwrap_or_else(|| panic!("{c:?}"));
            assert!(tail.chars().all(|c| (' '..='~').contains(&c)), "{c:?}");
        }
        assert_eq!(split("é", "ü", 2), Vec::<String>::new());
        assert!(split("same", "same", 4).is_empty());
        assert_eq!(split("a", "b", 4), v(&["a7", "aO", "ag"]));
        assert_eq!(split("zeta", "alpha", 2).len(), 1);
    }

    #[test]
    fn an_axis_reads_integers_and_uuids_in_their_own_order_and_case() {
        let lo = "00000000-0000-0000-0000-000000000001";
        let hi = "FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFE";
        let up = Axis::of(hi, ST).unwrap();
        assert!(matches!(up, Axis::Uuid { upper: true }));
        let (a, b) = (up.ord(lo).unwrap(), up.ord(hi).unwrap());
        assert!(0 <= a && a < b);
        assert_eq!(up.show(b), hi);
        let mid = up.show(a + (b - a) / 2);
        assert!(lo < mid.as_str() && mid.as_str() < hi, "{mid}");
        assert!(matches!(Axis::of("-42", ST), Some(Axis::Int)));
        assert_eq!(Axis::Int.show(Axis::Int.ord("-42").unwrap()), "-42");
        assert!(Axis::of("abc", ST).is_none());
        assert!(Axis::of("0123456789abcdef0123456789abcdef", ST).is_none());
    }

    /// Each place of a text key is cut in the characters its ends hold there: digits, letters of one case, a shared separator.
    #[test]
    fn text_is_cut_in_the_characters_of_its_ends() {
        assert_eq!(
            split("k000000001", "k001000000", 4),
            v(&["k000250000", "k000500000", "k000750000"])
        );
        assert_eq!(
            split("000001", "001000", 4),
            v(&["000250", "000500", "000750"])
        );
        assert_eq!(split("-05", "-99", 2), v(&["-52"]));
        assert_eq!(split("a-1", "c-1", 2), v(&["b-1"]));
        assert_eq!(split("x1", "x1-9", 2).len(), 1);
        let hex = split(
            "00f3b2c4d5e6f708192a3b4c5d6e7f80",
            "ffe1d2c3b4a5968778695a4b3c2d1e0f",
            4,
        );
        assert!(
            hex.iter()
                .flat_map(|c| c.chars())
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase()),
            "{hex:?}"
        );
        assert!(Axis::of("000123", ST).is_none(), "text sorts by characters");
        assert!(Axis::of("0", ST).is_some() && Axis::of("-10", ST).is_some());
        assert_eq!(split("00.5", "09.5", 2).len(), 1);
        assert_eq!(split("0001", "1000", 4), v(&["0250", "0500", "0750"]));
        assert_eq!(split("00.5", "10.5", 2), v(&["05.5"]));
        assert_eq!(split("a-", "az", 2), v(&["aS"]));
        let mut near = split("a", "b", 256);
        near.dedup();
        assert_eq!(near.len(), 255, "places are added until every cut differs");
    }

    /// A uniqueidentifier is cut where SQL Server sorts it: by its last six bytes first, then towards the front.
    #[test]
    fn a_uniqueidentifier_is_cut_in_the_order_sql_server_sorts_it() {
        use crate::sql::dialect::SqlEngine::{Mssql, Postgres};
        let ends = (
            "FFFFFFFF-FFFF-FFFF-FFFF-000000000000",
            "00000000-0000-0000-0000-400000000000",
        );
        let cuts = split_as_sorted(Mssql, ends, 4);
        let lead: Vec<&str> = cuts.iter().map(|c| &c[24..28]).collect();
        assert_eq!(lead, ["1000", "2000", "3000"]);
        assert_eq!(
            split_as_sorted(Mssql, ("a", "c"), 2),
            v(&["b"]),
            "other keys are cut as their text"
        );
        let near = (
            "01000000-0000-0000-0000-000000000000",
            "05000000-0000-0000-0000-000000000000",
        );
        assert_eq!(
            split_as_sorted(Mssql, near, 2),
            v(&["03000000-0000-0000-0000-000000000000"])
        );
        assert!(passed(Mssql, ends.0, ends.1) && !passed(Postgres, ends.0, ends.1));
        assert!(passed(Postgres, "9.5", "10") && !passed(Postgres, "b", "a"));
        assert!(passed(Postgres, "b", "b") && passed(Postgres, "7", "7"));
        assert!(passed(Mssql, ends.0, ends.0));
        assert!(passed(Postgres, "0009", "0010"));
    }

    #[test]
    fn a_uuid_key_has_no_axis_on_sql_server_whose_order_differs() {
        let u = "00000000-0000-0000-0000-000000000001";
        assert!(Axis::of(u, crate::sql::dialect::SqlEngine::Mssql).is_none());
        assert!(Axis::of(u, crate::sql::dialect::SqlEngine::Postgres).is_some());
        assert!(matches!(
            Axis::of("7", crate::sql::dialect::SqlEngine::Mssql),
            Some(Axis::Int)
        ));
    }

    #[test]
    fn a_uuid_place_selects_every_key_of_its_pair_on_both_sides() {
        let odd = "00000000-0000-0000-0000-000000000003";
        let axis = Axis::of(odd, ST).unwrap();
        let at = axis.ord(odd).unwrap();
        let past = axis.after(at);
        assert_eq!(past.side, KeySide::From);
        assert!(odd < past.at.as_str(), "{past:?}");
        let upto = axis.upto(at);
        assert_eq!(upto.side, KeySide::Below);
        assert!(odd < upto.at.as_str(), "{upto:?}");
        assert_eq!(Axis::Int.after(5), KeyBound::new(KeySide::Past, "5"));
        assert_eq!(Axis::Int.upto(5), KeyBound::new(KeySide::UpTo, "5"));
    }

    /// The highest uuid has a place on the axis, and the keys past it are none.
    #[test]
    fn the_highest_uuid_ends_the_axis() {
        use crate::pipeline::key_space::Axis;
        for (upper, top) in [(false, "f"), (true, "F")] {
            let key = "ffffffff-ffff-ffff-ffff-ffffffffffff".replace('f', top);
            let axis = Axis::Uuid { upper };
            let at = axis.ord(&key).expect("a place");
            assert_eq!(axis.after(at), KeyBound::new(KeySide::Past, key.clone()));
            assert_eq!(axis.upto(at), KeyBound::new(KeySide::UpTo, key));
        }
    }

    #[test]
    fn a_place_below_the_nil_uuid_shows_as_the_nil_uuid() {
        let nil = "00000000-0000-0000-0000-000000000000";
        let axis = Axis::of(nil, ST).unwrap();
        assert_eq!(axis.ord(nil), Some(0));
        assert_eq!(axis.show(-1), nil);
    }

    #[test]
    fn every_split_point_lies_between_the_ends_of_an_ordered_pair() {
        for (lo, hi) in [
            ("-7", "1000000007"),
            ("abc", "abx"),
            ("2001-02-03", "2001-12-31"),
        ] {
            for c in split(lo, hi, 16) {
                assert!(lo <= c.as_str() || lo.starts_with('-'), "{lo} {c}");
                assert!(c.as_str() <= hi || lo.starts_with('-'), "{c} {hi}");
            }
        }
    }
}
