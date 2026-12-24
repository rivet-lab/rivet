//! The warehouse partition a timestamp falls in.

use chrono::{DateTime, Datelike};

use crate::config::load::Granularity;

/// The partition a value falls in, as a bucket id comparable within one granularity.
pub fn bucket_of(secs: i64, granularity: Granularity) -> i64 {
    match granularity {
        Granularity::Hour => secs.div_euclid(3_600),
        Granularity::Day => secs.div_euclid(86_400),
        Granularity::Month => civil(secs).map_or(0, |t| {
            i64::from(t.year())
                .saturating_mul(12)
                .saturating_add(i64::from(t.month0()))
        }),
        Granularity::Year => civil(secs).map_or(0, |t| i64::from(t.year())),
    }
}

/// `secs` as a UTC date and time; `None` outside chrono's range.
fn civil(secs: i64) -> Option<DateTime<chrono::Utc>> {
    DateTime::from_timestamp(secs, 0)
}
