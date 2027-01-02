//! Parse DB scalar strings (a column's `min` / `max` as text) into typed chunk and partition bounds; carry numbers between types.

use num_traits::ToPrimitive;

/// A count as `i64`; one that does not fit is the largest `i64`.
pub fn to_i64(count: impl TryInto<i64>) -> i64 {
    count.try_into().unwrap_or(i64::MAX)
}

/// A count as `u32`; one that does not fit is the largest `u32`.
pub fn to_u32(count: impl TryInto<u32>) -> u32 {
    count.try_into().unwrap_or(u32::MAX)
}

/// A length as `u64`; one that does not fit is the largest `u64`.
pub fn to_u64(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// A count as `usize`; one that does not fit is the largest `usize`.
pub fn to_usize(count: impl TryInto<usize>) -> usize {
    count.try_into().unwrap_or(usize::MAX)
}

/// A number as the nearest `f64`, for a rate, a share or a size in text.
pub fn to_f64(number: impl ToPrimitive) -> f64 {
    number.to_f64().unwrap_or(f64::NAN)
}

/// A number as the nearest `f32`.
pub fn to_f32(number: impl ToPrimitive) -> f32 {
    number.to_f32().unwrap_or(f32::NAN)
}

/// The whole part of a float; past an end it is that end, and not-a-number is 0.
pub fn whole_i64(number: f64) -> i64 {
    let end = match (number.is_nan(), number.is_sign_negative()) {
        (true, _) => 0,
        (false, true) => i64::MIN,
        (false, false) => i64::MAX,
    };
    number.to_i64().unwrap_or(end)
}

/// The whole part of a float; `None` past an end and for not-a-number.
pub fn whole_i128(number: f64) -> Option<i128> {
    number.to_i128()
}

/// The whole part of a float that counts something; a negative one and not-a-number are 0, one past the end is the largest `u64`.
pub fn whole_u64(number: f64) -> u64 {
    let end = if number.is_nan() || number.is_sign_negative() {
        0
    } else {
        u64::MAX
    };
    number.to_u64().unwrap_or(end)
}

/// A count kept as `i64`, as `u64`; a negative one is 0.
pub fn count_u64(count: i64) -> u64 {
    u64::try_from(count).unwrap_or(0)
}

/// A count kept as `i64`, as `usize`; a negative one is 0.
pub fn count_usize(count: i64) -> usize {
    usize::try_from(count).unwrap_or(0)
}

/// Parse a `NaiveDate` from a DB scalar: a date, a datetime, ISO-8601 with `T`, or any text that starts with `YYYY-MM-DD`.
pub fn parse_date_flexible(s: &str) -> Option<chrono::NaiveDate> {
    use chrono::NaiveDate;
    let s = s.trim();
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|dt| dt.date())
        })
        .or_else(|| {
            let base = s.split('.').next().unwrap_or(s);
            let base = base.split('+').next().unwrap_or(base);
            chrono::NaiveDateTime::parse_from_str(base, "%Y-%m-%dT%H:%M:%S")
                .ok()
                .map(|dt| dt.date())
        })
        .or_else(|| {
            let day = s.split([' ', 'T']).next()?;
            NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()
        })
        .or_else(|| {
            s.get(..10)
                .filter(|head| head.starts_with(|c: char| c.is_ascii_digit()))
                .and_then(|head| NaiveDate::parse_from_str(head, "%Y-%m-%d").ok())
        })
}

/// Parse a raw scalar string from the database as `i64`, accepting float representations (some drivers stringify an integer `min`/`max` as `42.0`).
pub fn parse_scalar_i64(raw: &str) -> crate::error::Result<i64> {
    let t = raw.trim();
    t.parse::<i64>()
        .or_else(|_| t.parse::<f64>().map(whole_i64))
        .map_err(|_not_a_number| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!("invalid numeric scalar: {:?}", t),
            )
        })
}

#[cfg(test)]
mod tests {
    use crate::scalar::{
        count_u64, count_usize, parse_date_flexible, parse_scalar_i64, to_f32, to_f64, to_i64,
        to_u32, to_u64, to_usize, whole_i64, whole_i128, whole_u64,
    };

    /// A count that fits is itself; one past an end is that end.
    #[test]
    fn counts_stop_at_the_ends_of_their_type() {
        assert_eq!(to_i64(7usize), 7);
        assert_eq!(to_i64(u64::MAX), i64::MAX);
        assert_eq!(to_i64(u128::MAX), i64::MAX);
        assert_eq!(to_u32(7), 7);
        assert_eq!(to_u32(usize::MAX), u32::MAX);
        assert_eq!((count_u64(7), count_u64(-1)), (7, 0));
        assert_eq!((count_usize(7), count_usize(-1)), (7, 0));
        assert_eq!((to_u64(7), to_u64(usize::MAX)), (7, u64::MAX));
        assert_eq!((to_usize(7u32), to_usize(u128::MAX)), (7, usize::MAX));
    }

    /// A number becomes the nearest float, and a double past `f32` is infinite as the cast makes it.
    #[test]
    fn a_number_becomes_the_nearest_float() {
        assert_eq!((to_f64(7u64), to_f64(-7i64)), (7.0, -7.0));
        assert_eq!(to_f64(9_007_199_254_740_993_i64), 9_007_199_254_740_992.0);
        assert_eq!(to_f64(u64::MAX), 18_446_744_073_709_551_616.0);
        assert_eq!((to_f32(0.1f64), to_f32(16_777_217i64)), (0.1, 16_777_216.0));
        assert_eq!(to_f32(-1e300), f32::NEG_INFINITY);
        assert!(to_f32(f64::NAN).is_nan());
    }

    /// The fraction is dropped toward zero, an end stops the value and not-a-number is 0.
    #[test]
    fn the_whole_part_of_a_float_stops_at_the_ends() {
        assert_eq!((whole_i64(2.9), whole_i64(-2.9)), (2, -2));
        assert_eq!((whole_i64(1e30), whole_i64(-1e30)), (i64::MAX, i64::MIN));
        assert_eq!((whole_i64(f64::NAN), whole_i64(-f64::NAN)), (0, 0));
        assert_eq!((whole_u64(2.9), whole_u64(-2.9)), (2, 0));
        assert_eq!(
            (whole_u64(1e19), whole_u64(1e30)),
            (10_000_000_000_000_000_000, u64::MAX)
        );
        assert_eq!((whole_u64(-1e30), whole_u64(f64::NAN)), (0, 0));
        assert_eq!((whole_i128(2.9), whole_i128(-2.9)), (Some(2), Some(-2)));
        assert_eq!((whole_i128(1e39), whole_i128(-1e39)), (None, None));
        assert_eq!(
            (whole_i128(f64::NAN), whole_i128(1e30)),
            (None, Some(1_000_000_000_000_000_019_884_624_838_656))
        );
    }

    fn d(s: &str) -> chrono::NaiveDate {
        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn parse_date_flexible_handles_db_scalar_forms() {
        assert_eq!(parse_date_flexible("2023-06-15"), Some(d("2023-06-15")));
        assert_eq!(
            parse_date_flexible("2023-06-15 14:32:00"),
            Some(d("2023-06-15"))
        );
        assert_eq!(
            parse_date_flexible("2023-06-15T14:32:00"),
            Some(d("2023-06-15"))
        );
        assert_eq!(
            parse_date_flexible("2023-06-15T14:32:00.123456"),
            Some(d("2023-06-15"))
        );
        assert_eq!(
            parse_date_flexible("2024-12-30 00:00:00.123456+00"),
            Some(d("2024-12-30"))
        );
    }

    /// A signed year has five or more characters, so its day is not cut at the tenth.
    #[test]
    fn a_date_with_a_signed_year_keeps_its_whole_day() {
        let of = |y, m, d| chrono::NaiveDate::from_ymd_opt(y, m, d);
        for tail in ["", " 01:02:03", " 01:02:03.123456", "T01:02:03.123456"] {
            let read = |day: &str| parse_date_flexible(&format!("{day}{tail}"));
            assert_eq!(read("-0043-03-15"), of(-43, 3, 15), "{tail}");
            assert_eq!(read("+12345-06-17"), of(12345, 6, 17), "{tail}");
        }
        assert_eq!(parse_date_flexible("-0043-03-15x"), None);
    }

    #[test]
    fn parse_date_flexible_rejects_non_dates() {
        assert!(parse_date_flexible("").is_none());
        assert!(parse_date_flexible("not-a-date").is_none());
        assert!(parse_date_flexible("12345").is_none());
    }

    #[test]
    fn parse_scalar_i64_accepts_int_and_float_forms() {
        assert_eq!(parse_scalar_i64("42").unwrap(), 42);
        assert_eq!(parse_scalar_i64("  -7 ").unwrap(), -7);
        assert_eq!(parse_scalar_i64("42.0").unwrap(), 42);
        assert_eq!(parse_scalar_i64("42.9").unwrap(), 42);
    }

    #[test]
    fn parse_scalar_i64_rejects_non_numeric() {
        assert!(parse_scalar_i64("").is_err());
        assert!(parse_scalar_i64("not-a-number").is_err());
    }
}
