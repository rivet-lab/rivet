//! The warehouse partition a timestamp falls in.

use chrono::{DateTime, Datelike};

use crate::config::load::Granularity;

/// The partition a value falls in, as a bucket id comparable within one granularity.
pub fn bucket_of(secs: i64, granularity: Granularity) -> i64 {
    match granularity {
        Granularity::Hour => secs.div_euclid(3_600),
        Granularity::Day => secs.div_euclid(86_400),
        Granularity::Month => {
            civil(secs).map_or(0, |t| i64::from(t.year()) * 12 + i64::from(t.month0()))
        }
        Granularity::Year => civil(secs).map_or(0, |t| i64::from(t.year())),
    }
}

/// The index of the integer-range partition `v` falls in, counted from `start`, in a width no two `i64` values overflow.
pub fn range_index(v: i64, start: i64, interval: i64) -> i128 {
    (i128::from(v) - i128::from(start)).div_euclid(i128::from(interval))
}

/// `secs` as a UTC date and time; `None` outside chrono's range.
fn civil(secs: i64) -> Option<DateTime<chrono::Utc>> {
    DateTime::from_timestamp(secs, 0)
}
