//! Pure date-bucket math for value-based output partitioning ([`crate::config::ExportConfig::partition_by`]).

use chrono::{Datelike, Months, NaiveDate};

use crate::config::PartitionGranularity;
use crate::sql::dialect::{SqlEngine, before_day, from_day};
use crate::sql::strip_select_star_from;

/// Hive's conventional partition label for rows whose partition key is NULL.
pub const HIVE_NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// The child-name suffix of the NULL bucket (`<parent>__null`).
pub const NULL_BUCKET_LABEL: &str = "null";

/// Whether `value` is a bucket label of `granularity`.
fn is_label_at(value: &str, granularity: PartitionGranularity) -> bool {
    let (tail, format) = match granularity {
        PartitionGranularity::Day => ("", "%Y-%m-%d"),
        PartitionGranularity::Month => ("-01", "%Y-%m"),
        PartitionGranularity::Year => ("-01-01", "%Y"),
    };
    NaiveDate::parse_from_str(&format!("{value}{tail}"), "%Y-%m-%d")
        .is_ok_and(|day| day.format(format).to_string() == value)
}

/// Whether `value` is a name suffix `partition_by` gave a child at any granularity.
pub fn is_child_label(value: &str) -> bool {
    value == NULL_BUCKET_LABEL
        || [
            PartitionGranularity::Day,
            PartitionGranularity::Month,
            PartitionGranularity::Year,
        ]
        .into_iter()
        .filter(|_g| {
            seeded!(
                "state-reset-takes-only-the-current-granularity",
                matches!(_g, PartitionGranularity::Day),
                true
            )
        })
        .any(|g| is_label_at(value, g))
}

/// One partition bucket: a Hive `col=value` value label and its half-open `[lo, hi)` date bounds (inclusive `lo`, exclusive `hi`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRange {
    /// The value side of the `col=value` path segment, formatted per granularity (`2023-01-01` / `2023-01` / `2023`).
    pub label_value: String,
    /// Inclusive lower bound (`col >= lo`).
    pub(crate) lo: NaiveDate,
    /// Exclusive upper bound (`col < hi`).
    pub(crate) hi: NaiveDate,
}

impl PartitionRange {
    /// The half-open `[lo, hi)` bounds.
    pub fn bounds(&self) -> (NaiveDate, NaiveDate) {
        (self.lo, self.hi)
    }
}

/// Generate the ordered, gap-free list of partition buckets covering `[min_day, max_day]` at `granularity`.
pub fn generate_ranges(
    min_day: NaiveDate,
    max_day: NaiveDate,
    granularity: PartitionGranularity,
) -> anyhow::Result<Vec<PartitionRange>> {
    if max_day < min_day {
        return Ok(Vec::new());
    }
    match granularity {
        PartitionGranularity::Day => day_ranges(min_day, max_day),
        PartitionGranularity::Month => month_ranges(min_day, max_day),
        PartitionGranularity::Year => year_ranges(min_day, max_day),
    }
}

/// Wrap `base_query` so it yields only rows in the half-open `[lo, hi)` date range of the partition column.
pub(crate) fn build_range_query(
    base_query: &str,
    col: &str,
    (lo, hi): (NaiveDate, NaiveDate),
    engine: SqlEngine,
) -> String {
    let q = crate::sql::quote_ident(engine, col);
    format!(
        "SELECT * FROM ({base}) {d} WHERE {lo} AND {hi}",
        base = base_query,
        d = crate::sql::derived(engine, "_rivet_part"),
        lo = from_day(engine, &q, base_query, lo),
        hi = before_day(engine, &q, base_query, hi),
    )
}

/// Restrict `base_query` to one partition child's bucket (range or NULL).
pub(crate) fn apply_bucket(
    base_query: &str,
    window: &crate::config::PartitionSynth,
    engine: SqlEngine,
) -> String {
    match window.range {
        Some(bounds) => build_range_query(base_query, &window.column, bounds, engine),
        None => build_null_query(base_query, &window.column, engine),
    }
}

/// The chunk window `start..=end` over `base_query`: a `BETWEEN` on the key, or a day range when the key counts days.
pub fn build_chunk_query_sql(
    base_query: &str,
    order_column: &str,
    start: i64,
    end: i64,
    chunk_by_days: bool,
    engine: crate::sql::dialect::SqlEngine,
) -> anyhow::Result<String> {
    let quoted_col = crate::sql::quote_ident(engine, order_column);

    if let Some(table_ident) = strip_select_star_from(base_query) {
        if chunk_by_days {
            let (start_date, end_date) = day_window(start, end)?;
            return Ok(format!(
                "SELECT * FROM {table} WHERE {s} AND {e}",
                table = table_ident,
                s = from_day(engine, &quoted_col, base_query, start_date),
                e = before_day(engine, &quoted_col, base_query, end_date),
            ));
        }
        return Ok(format!(
            "SELECT * FROM {table} WHERE {col} BETWEEN {s} AND {e}",
            table = table_ident,
            col = quoted_col,
            s = start,
            e = end,
        ));
    }

    if chunk_by_days {
        let (start_date, end_date) = day_window(start, end)?;
        return Ok(format!(
            "SELECT * FROM ({base}) {d} WHERE {start} AND {end}",
            base = base_query,
            d = crate::sql::derived(engine, "_rivet"),
            start = from_day(engine, &quoted_col, base_query, start_date),
            end = before_day(engine, &quoted_col, base_query, end_date),
        ));
    }

    Ok(format!(
        "SELECT * FROM ({base}) {d} WHERE {col} BETWEEN {start} AND {end}",
        base = base_query,
        d = crate::sql::derived(engine, "_rivet"),
        col = quoted_col,
        start = start,
        end = end,
    ))
}

/// Wrap `base_query` for the NULL bucket — rows whose partition column is NULL, which a range predicate can never match.
pub(crate) fn build_null_query(base_query: &str, col: &str, engine: SqlEngine) -> String {
    let q = crate::sql::quote_ident(engine, col);
    let d = crate::sql::derived(engine, "_rivet_part");
    format!("SELECT * FROM ({base_query}) {d} WHERE {q} IS NULL")
}

/// `SELECT count(*) … WHERE {col} IS NULL` — non-zero ⇒ emit a NULL bucket.
pub fn build_null_count_query(base_query: &str, col: &str, engine: SqlEngine) -> String {
    let q = crate::sql::quote_ident(engine, col);
    let d = crate::sql::derived(engine, "_rivet_nc");
    format!("SELECT count(*) FROM ({base_query}) {d} WHERE {q} IS NULL")
}

/// The refusal of a window that begins at `from` and ends past the last date a query can name.
fn past_calendar(from: impl std::fmt::Display) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_PROBE_UNREADABLE,
        format!(
            "the date window that begins at {from} ends past {}, the last date rivet can name — \
             bound the column in the export's `query:`",
            NaiveDate::MAX
        ),
    )
}

/// The dates `[start, end + 1)` of a window of days counted from 1970-01-01.
fn day_window(start: i64, end: i64) -> anyhow::Result<(NaiveDate, NaiveDate)> {
    let date = |days: i64| {
        chrono::Duration::try_days(days)
            .and_then(|d| NaiveDate::default().checked_add_signed(d))
            .ok_or_else(|| past_calendar(format!("1970-01-01 plus {start} days")))
    };
    let after = end
        .checked_add(1)
        .ok_or_else(|| past_calendar(format!("1970-01-01 plus {start} days")))?;
    Ok((date(start)?, date(after)?))
}

fn day_ranges(min_day: NaiveDate, max_day: NaiveDate) -> anyhow::Result<Vec<PartitionRange>> {
    let mut out = Vec::new();
    let mut cur = min_day;
    while cur <= max_day {
        let hi = cur.succ_opt().ok_or_else(|| past_calendar(cur))?;
        out.push(PartitionRange {
            label_value: cur.format("%Y-%m-%d").to_string(),
            lo: cur,
            hi,
        });
        cur = hi;
    }
    Ok(out)
}

fn month_start(d: NaiveDate) -> anyhow::Result<NaiveDate> {
    d.with_day(1).ok_or_else(|| past_calendar(d))
}

fn month_ranges(min_day: NaiveDate, max_day: NaiveDate) -> anyhow::Result<Vec<PartitionRange>> {
    let mut out = Vec::new();
    let mut cur = month_start(min_day)?;
    let last = month_start(max_day)?;
    loop {
        let hi = cur
            .checked_add_months(Months::new(1))
            .ok_or_else(|| past_calendar(cur))?;
        out.push(PartitionRange {
            label_value: cur.format("%Y-%m").to_string(),
            lo: cur,
            hi,
        });
        if cur >= last {
            break;
        }
        cur = hi;
    }
    Ok(out)
}

fn year_start(d: NaiveDate) -> anyhow::Result<NaiveDate> {
    d.with_ordinal(1).ok_or_else(|| past_calendar(d))
}

fn year_ranges(min_day: NaiveDate, max_day: NaiveDate) -> anyhow::Result<Vec<PartitionRange>> {
    let mut out = Vec::new();
    let mut cur = year_start(min_day)?;
    let last = year_start(max_day)?;
    loop {
        let hi = NaiveDate::from_ymd_opt(cur.year() + 1, 1, 1).ok_or_else(|| past_calendar(cur))?;
        out.push(PartitionRange {
            label_value: cur.format("%Y").to_string(),
            lo: cur,
            hi,
        });
        if cur >= last {
            break;
        }
        cur = hi;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::config::PartitionGranularity;
    use crate::plan::partition::{
        PartitionRange, build_chunk_query_sql, build_null_count_query, build_null_query,
        build_range_query, generate_ranges, is_child_label, is_label_at,
    };
    use crate::sql::dialect::SqlEngine;
    use chrono::NaiveDate;

    /// A window whose end is past the last date is refused, bare table and derived query alike; the last window before it is built.
    #[test]
    fn a_day_window_past_the_calendar_is_refused() {
        let last = (NaiveDate::MAX - NaiveDate::default()).num_days();
        for base in ["SELECT * FROM t", "SELECT a FROM t WHERE a > 0"] {
            let query = |start, end| {
                build_chunk_query_sql(base, "d", start, end, true, SqlEngine::Postgres)
            };
            assert!(query(last - 1, last - 1).is_ok());
            for (start, end) in [
                (last, last),
                (0, i64::MAX - 1),
                (0, i64::MAX),
                (i64::MIN, 0),
            ] {
                let err = query(start, end).unwrap_err();
                crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
            }
        }
    }

    /// The bucket that holds the last date has no end, so it is refused instead of delivered empty.
    #[test]
    fn a_bucket_past_the_calendar_is_refused() {
        let last = NaiveDate::MAX;
        for by in [
            PartitionGranularity::Day,
            PartitionGranularity::Month,
            PartitionGranularity::Year,
        ] {
            let err = generate_ranges(last, last, by).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
        }
        let before = last.pred_opt().unwrap();
        let days = generate_ranges(before, before, PartitionGranularity::Day).unwrap();
        assert_eq!(days.first().unwrap().hi, last);
    }

    #[test]
    fn chunk_by_days_windows_use_exclusive_upper_bound() {
        use crate::sql::dialect::SqlEngine;
        let q =
            build_chunk_query_sql("SELECT * FROM t", "d", 0, 0, true, SqlEngine::Postgres).unwrap();
        assert!(
            q.contains(">= '1970-01-01'") && q.contains("< '1970-01-02'"),
            "single-day window must be [day, day+1): {q}"
        );
        let q = build_chunk_query_sql(
            "SELECT a, d FROM t WHERE a > 0",
            "d",
            19000,
            19001,
            true,
            SqlEngine::Postgres,
        )
        .unwrap();
        assert!(
            q.contains(">= '2022-01-08'") && q.contains("< '2022-01-10'"),
            "window [19000, 19001] must render as [2022-01-08, 2022-01-10): {q}"
        );
    }

    #[test]
    fn test_build_chunk_query_range_mode() {
        let q = build_chunk_query_sql(
            "SELECT id FROM t",
            "id",
            1,
            100,
            false,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert!(q.contains("WHERE \"id\" BETWEEN 1 AND 100"), "got: {}", q);
    }

    #[test]
    fn chunk_query_fast_path_select_star_from_simple_table() {
        let q = build_chunk_query_sql(
            "SELECT * FROM public.users",
            "id",
            1,
            100,
            false,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert_eq!(
            q,
            "SELECT * FROM public.users WHERE \"id\" BETWEEN 1 AND 100"
        );
    }

    #[test]
    fn chunk_query_fast_path_unqualified_table() {
        let q = build_chunk_query_sql(
            "SELECT * FROM orders",
            "id",
            1,
            10,
            false,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert_eq!(q, "SELECT * FROM orders WHERE \"id\" BETWEEN 1 AND 10");
    }

    #[test]
    fn chunk_query_wraps_when_query_is_not_select_star() {
        for not_fast in [
            "SELECT id, name FROM users",
            "SELECT * FROM users u",
            "SELECT * FROM users WHERE deleted_at IS NULL",
            "SELECT * FROM users JOIN orders ON users.id = orders.user_id",
            "SELECT * FROM (SELECT * FROM users) sub",
        ] {
            let q = build_chunk_query_sql(
                not_fast,
                "id",
                1,
                10,
                false,
                crate::sql::dialect::SqlEngine::Postgres,
            )
            .unwrap();
            assert!(
                q.starts_with("SELECT * FROM ("),
                "fallback wrap expected for `{not_fast}`; got: {q}"
            );
        }
    }

    #[test]
    fn chunk_query_fast_path_by_days() {
        let q = build_chunk_query_sql(
            "SELECT * FROM public.events",
            "created_at",
            18000,
            18001,
            true,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert!(
            q.starts_with("SELECT * FROM public.events WHERE \"created_at\" >= '"),
            "expected fast-path date range; got: {q}"
        );
        assert!(
            !q.contains("AS _rivet"),
            "fast path should not wrap in subquery; got: {q}"
        );
    }

    #[test]
    fn test_build_chunk_query_range_mode_mysql() {
        let q = build_chunk_query_sql(
            "SELECT id FROM t",
            "id",
            1,
            100,
            false,
            crate::sql::dialect::SqlEngine::Mysql,
        )
        .unwrap();
        assert!(q.contains("WHERE `id` BETWEEN 1 AND 100"), "got: {}", q);
    }

    #[test]
    fn test_build_chunk_query_date_mode() {
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let start = (chrono::NaiveDate::from_ymd_opt(2023, 1, 1).unwrap() - epoch).num_days();
        let end = (chrono::NaiveDate::from_ymd_opt(2023, 1, 7).unwrap() - epoch).num_days();
        let q = build_chunk_query_sql(
            "SELECT * FROM orders",
            "created_at",
            start,
            end,
            true,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert!(q.contains(">= '2023-01-01'"), "got: {q}");
        assert!(q.contains("< '2023-01-08'"), "got: {q}");
        assert!(!q.contains("BETWEEN"), "should use >= AND <, got: {q}");
    }

    #[test]
    fn test_build_chunk_query_date_mode_single_day() {
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let day = (chrono::NaiveDate::from_ymd_opt(2024, 3, 15).unwrap() - epoch).num_days();
        let q = build_chunk_query_sql(
            "SELECT * FROM t",
            "ts",
            day,
            day,
            true,
            crate::sql::dialect::SqlEngine::Postgres,
        )
        .unwrap();
        assert!(q.contains(">= '2024-03-15'"), "got: {q}");
        assert!(q.contains("< '2024-03-16'"), "got: {q}");
    }

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    fn labels(ranges: &[PartitionRange]) -> Vec<String> {
        ranges.iter().map(|r| r.label_value.clone()).collect()
    }

    #[test]
    fn child_labels_are_the_labels_generate_ranges_yields_at_any_granularity_and_the_null_bucket() {
        for v in [
            "2026-01-01",
            "2024-02-29",
            "2026-01",
            "1999-12",
            "2026",
            "1999",
            "null",
        ] {
            assert!(is_child_label(v), "{v}");
        }
        for v in [
            "archive",
            "typo",
            "",
            "2026-1-1",
            "2026-02-30",
            "2026-13",
            "2026-1",
            "26",
            "20260",
            "+2026",
            "+2026-01-01",
            "2026-01-01 ",
            "NULL",
        ] {
            assert!(!is_child_label(v), "{v:?}");
        }
    }

    #[test]
    fn each_granularity_accepts_only_its_own_label_width() {
        use PartitionGranularity::{Day, Month, Year};
        assert!(is_label_at("2026-01-01", Day) && !is_label_at("2026-01", Day));
        assert!(is_label_at("2026-01", Month) && !is_label_at("2026-01-01", Month));
        assert!(is_label_at("2026", Year) && !is_label_at("2026-01", Year));
    }

    #[test]
    fn day_three_day_span() {
        let r =
            generate_ranges(d("2023-01-01"), d("2023-01-03"), PartitionGranularity::Day).unwrap();
        assert_eq!(labels(&r), ["2023-01-01", "2023-01-02", "2023-01-03"]);
        assert_eq!(r[0].lo, d("2023-01-01"));
        assert_eq!(r[0].hi, d("2023-01-02"));
        assert_eq!(r[2].hi, d("2023-01-04"));
    }

    #[test]
    fn day_single_day_when_min_equals_max() {
        let r =
            generate_ranges(d("2023-06-15"), d("2023-06-15"), PartitionGranularity::Day).unwrap();
        assert_eq!(labels(&r), ["2023-06-15"]);
        assert_eq!(r[0].hi, d("2023-06-16"));
    }

    #[test]
    fn day_crosses_month_boundary() {
        let r =
            generate_ranges(d("2023-01-31"), d("2023-02-01"), PartitionGranularity::Day).unwrap();
        assert_eq!(labels(&r), ["2023-01-31", "2023-02-01"]);
    }

    #[test]
    fn day_crosses_leap_day() {
        let r =
            generate_ranges(d("2024-02-28"), d("2024-03-01"), PartitionGranularity::Day).unwrap();
        assert_eq!(labels(&r), ["2024-02-28", "2024-02-29", "2024-03-01"]);
    }

    #[test]
    fn month_spans_three_months_snaps_to_month_edges() {
        let r = generate_ranges(
            d("2023-01-15"),
            d("2023-03-05"),
            PartitionGranularity::Month,
        )
        .unwrap();
        assert_eq!(labels(&r), ["2023-01", "2023-02", "2023-03"]);
        assert_eq!(r[0].lo, d("2023-01-01"));
        assert_eq!(r[2].hi, d("2023-04-01"));
    }

    #[test]
    fn month_single_when_within_one_month() {
        let r = generate_ranges(
            d("2023-06-10"),
            d("2023-06-20"),
            PartitionGranularity::Month,
        )
        .unwrap();
        assert_eq!(labels(&r), ["2023-06"]);
        assert_eq!(r[0].lo, d("2023-06-01"));
        assert_eq!(r[0].hi, d("2023-07-01"));
    }

    #[test]
    fn month_crosses_year_boundary() {
        let r = generate_ranges(
            d("2023-12-15"),
            d("2024-01-10"),
            PartitionGranularity::Month,
        )
        .unwrap();
        assert_eq!(labels(&r), ["2023-12", "2024-01"]);
        assert_eq!(r[1].hi, d("2024-02-01"));
    }

    #[test]
    fn year_spans_three_years() {
        let r =
            generate_ranges(d("2022-05-01"), d("2024-02-01"), PartitionGranularity::Year).unwrap();
        assert_eq!(labels(&r), ["2022", "2023", "2024"]);
        assert_eq!(r[0].lo, d("2022-01-01"));
        assert_eq!(r[2].hi, d("2025-01-01"));
    }

    #[test]
    fn year_single() {
        let r =
            generate_ranges(d("2023-03-03"), d("2023-11-11"), PartitionGranularity::Year).unwrap();
        assert_eq!(labels(&r), ["2023"]);
    }

    #[test]
    fn empty_when_max_before_min() {
        let r =
            generate_ranges(d("2023-02-01"), d("2023-01-01"), PartitionGranularity::Day).unwrap();
        assert!(r.is_empty());
    }

    #[test]
    fn ranges_are_contiguous_and_gap_free_day() {
        let r =
            generate_ranges(d("2023-01-01"), d("2023-01-10"), PartitionGranularity::Day).unwrap();
        for w in r.windows(2) {
            assert_eq!(w[0].hi, w[1].lo);
        }
    }

    fn one_day(day: &str) -> PartitionRange {
        generate_ranges(d(day), d(day), PartitionGranularity::Day)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
    }

    #[test]
    fn range_query_pg_is_half_open_and_quotes_ident() {
        let q = build_range_query(
            "SELECT * FROM events",
            "created_at",
            one_day("2023-01-03").bounds(),
            SqlEngine::Postgres,
        );
        assert_eq!(
            q,
            "SELECT * FROM (SELECT * FROM events) AS _rivet_part \
             WHERE \"created_at\" >= '2023-01-03' AND \"created_at\" < '2023-01-04'"
        );
    }

    #[test]
    fn range_query_mysql_backtick_quotes() {
        let q = build_range_query(
            "SELECT * FROM events",
            "created_at",
            one_day("2023-01-03").bounds(),
            SqlEngine::Mysql,
        );
        assert!(q.contains("WHERE `created_at` >= '2023-01-03' AND `created_at` < '2023-01-04'"));
    }

    #[test]
    fn null_query_filters_is_null() {
        let q = build_null_query("SELECT * FROM events", "created_at", SqlEngine::Postgres);
        assert_eq!(
            q,
            "SELECT * FROM (SELECT * FROM events) AS _rivet_part WHERE \"created_at\" IS NULL"
        );
    }

    #[test]
    fn null_count_query_filters_is_null() {
        assert!(
            build_null_count_query("SELECT * FROM events", "created_at", SqlEngine::Postgres)
                .contains("WHERE \"created_at\" IS NULL")
        );
    }
}

#[cfg(test)]
mod day_bound_tests {
    use crate::plan::partition::build_range_query;
    use crate::sql::dialect::{SqlEngine, before_day, from_day, since_day};
    use chrono::NaiveDate;

    fn day(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    /// A date range opens and closes with the day conditions of the dialect, over the query it wraps.
    #[test]
    fn a_range_is_the_two_day_conditions_of_the_dialect() {
        let (base, lo, hi) = ("SELECT * FROM t", day("2024-03-05"), day("2024-04-01"));
        for engine in SqlEngine::ALL {
            let key = crate::sql::quote_ident(engine, "at");
            let q = build_range_query(base, "at", (lo, hi), engine);
            let bounds = format!(
                "WHERE {} AND {}",
                from_day(engine, &key, base, lo),
                before_day(engine, &key, base, hi)
            );
            assert!(q.ends_with(&bounds), "{engine:?}: {q}");
        }
    }

    /// SQL Server reads a day without separators, which no `DATEFORMAT` turns around, and its text key as ISO text; the others read ISO.
    #[test]
    fn a_day_is_spelled_for_the_engine_and_the_key() {
        let d = day("2024-02-29");
        for engine in [SqlEngine::Postgres, SqlEngine::Mysql, SqlEngine::Oracle] {
            assert_eq!(from_day(engine, "k", "q", d), "k >= '2024-02-29'");
            assert_eq!(before_day(engine, "k", "q", d), "k < '2024-02-29'");
        }
        let from = from_day(SqlEngine::Mssql, "k", "q", d);
        let before = before_day(SqlEngine::Mssql, "k", "q", d);
        assert!(
            from.starts_with("k >= ' 20240229' AND k >= ISNULL(("),
            "{from}"
        );
        assert!(
            before.starts_with("k <= '20240229' AND k < ISNULL(("),
            "{before}"
        );
        for bound in [from, before] {
            assert!(bound.contains(", CAST('20240229' AS DATE))"), "{bound}");
        }
        assert_eq!(
            since_day(SqlEngine::Oracle, "k", "q", d),
            "k >= TIMESTAMP '2024-02-29 00:00:00'"
        );
        assert_eq!(
            since_day(SqlEngine::Mysql, "k", "q", d),
            "k >= '2024-02-29'"
        );
    }
}
