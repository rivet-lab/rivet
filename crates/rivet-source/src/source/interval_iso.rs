//! The ISO 8601 duration text of a (months, days, microseconds) interval, shared by the PostgreSQL and Oracle readers.

/// Serialise a PostgreSQL INTERVAL to an ISO 8601 duration string; the all-maximum and all-minimum fields are the server's `infinity` and `-infinity`.
pub fn pg_interval_to_iso8601(months: i32, days: i32, microseconds: i64) -> String {
    if let Some(endless) = seeded!(
        "pg-infinite-interval-printed-as-a-duration",
        None,
        endless_interval(months, days, microseconds)
    ) {
        return endless.into();
    }
    if (months, days, microseconds) == (0, 0, 0) {
        return "PT0S".into();
    }
    IsoDuration {
        months,
        days,
        microseconds,
    }
    .to_string()
}

/// A finite interval that is not zero, displayed as an ISO 8601 duration.
struct IsoDuration {
    months: i32,
    days: i32,
    microseconds: i64,
}

impl std::fmt::Display for IsoDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("P")?;
        for (n, unit) in [
            (self.months / 12, 'Y'),
            (self.months % 12, 'M'),
            (self.days, 'D'),
        ] {
            if n != 0 {
                write!(f, "{n}{unit}")?;
            }
        }
        if self.microseconds == 0 {
            return Ok(());
        }
        let sign = if self.microseconds.is_negative() {
            "-"
        } else {
            ""
        };
        let abs = self.microseconds.unsigned_abs();
        let (h, mi) = (abs / 3_600_000_000, abs % 3_600_000_000 / 60_000_000);
        let (sec, us) = (abs % 60_000_000 / 1_000_000, abs % 1_000_000);
        f.write_str("T")?;
        if h != 0 {
            write!(f, "{sign}{h}H")?;
        }
        if mi != 0 {
            write!(f, "{sign}{mi}M")?;
        }
        if us != 0 {
            write!(f, "{sign}{sec}.{us:06}S")?;
        } else if sec != 0 {
            write!(f, "{sign}{sec}S")?;
        }
        Ok(())
    }
}

/// The name of the infinite interval these wire fields stand for (PostgreSQL 17 and later), or `None` for a finite one.
fn endless_interval(months: i32, days: i32, microseconds: i64) -> Option<&'static str> {
    let fields = (months, days, microseconds);
    if fields == (i32::MAX, i32::MAX, i64::MAX) {
        return Some("infinity");
    }
    (fields == (i32::MIN, i32::MIN, i64::MIN)).then_some("-infinity")
}

#[cfg(test)]
mod interval_render_tests {
    use crate::source::interval_iso::pg_interval_to_iso8601;

    /// Only the all-maximum and the all-minimum fields are infinite; one field short of them is a duration.
    #[test]
    fn an_infinite_interval_is_named_as_the_server_names_it() {
        let (m, d, us) = (i32::MAX, i32::MAX, i64::MAX);
        assert_eq!(pg_interval_to_iso8601(m, d, us), "infinity");
        assert_eq!(
            pg_interval_to_iso8601(i32::MIN, i32::MIN, i64::MIN),
            "-infinity"
        );
        for (m, d, us) in [(m - 1, d, us), (m, d - 1, us), (m, d, us - 1), (m, d, -us)] {
            let said = pg_interval_to_iso8601(m, d, us);
            assert!(said.starts_with('P'), "{said}");
        }
        assert!(pg_interval_to_iso8601(i32::MIN, i32::MIN, 0).starts_with('P'));
    }

    /// `pg_interval_to_iso8601` is a pure renderer with seven arithmetic steps and, until now, no direct test.
    #[test]
    fn interval_render_pins_every_arithmetic_step() {
        assert_eq!(
            pg_interval_to_iso8601(25, 5, 3_723_456_789),
            "P2Y1M5DT1H2M3.456789S"
        );
        assert_eq!(
            pg_interval_to_iso8601(25, 5, -3_723_456_789),
            "P2Y1M5DT-1H-2M-3.456789S"
        );
        assert_eq!(pg_interval_to_iso8601(0, 0, 456_789), "PT0.456789S");
        assert_eq!(pg_interval_to_iso8601(0, 0, 3_000_000), "PT3S");
        assert_eq!(pg_interval_to_iso8601(0, 0, 3_600_000_000), "PT1H");
        assert_eq!(pg_interval_to_iso8601(0, 0, 0), "PT0S");
        assert_eq!(pg_interval_to_iso8601(24, 0, 0), "P2Y");
    }
}
