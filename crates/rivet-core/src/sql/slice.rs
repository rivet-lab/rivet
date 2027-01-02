//! Reads of a part of an export's rows, and of how many there are: a chunk window, a partition bucket, a time window, a count.

use chrono::NaiveDate;

use crate::sql::dialect::{SqlEngine, before_day, derived, from_day, quote_ident, since_day};
use crate::sql::page::past;
use crate::sql::statement::Statement;
use crate::sql::{strip_select_star_from, strip_simple_projection_from};

/// What a chunk reads of its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkWindow {
    /// The keys from the first to the second, both read.
    Keys(i64, i64),
    /// The days from the first up to the second, which is not read.
    Days(NaiveDate, NaiveDate),
}

/// Where a time window begins, in the unit its column counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Since {
    Day(NaiveDate),
    UnixSeconds(i64),
}

/// The rows of `base` under `condition`, as a derived table named `alias`.
fn rows_where(engine: SqlEngine, base: &Statement, alias: &str, condition: &str) -> Statement {
    let from = derived(engine, alias);
    Statement::spelled(format!("SELECT * FROM ({base}) {from} WHERE {condition}"))
}

/// The values of the quoted column `col` of `base` from the day `from` up to the day `until`, which is not read; no upper bound when the engine holds no day that late.
fn between_days(
    engine: SqlEngine,
    base: &Statement,
    col: &str,
    (from, until): (NaiveDate, NaiveDate),
) -> String {
    let since = from_day(engine, col, base, from);
    match before_day(engine, col, base, until) {
        Some(end) => [since, end].join(" AND "),
        None => since,
    }
}

/// The rows of `base` whose `column` falls into `window`; a bare table is read without a derived table.
pub fn chunk_sql(
    engine: SqlEngine,
    base: &Statement,
    column: &str,
    window: ChunkWindow,
) -> Statement {
    let col = quote_ident(engine, column);
    let condition = match window {
        ChunkWindow::Keys(start, end) => format!("{col} BETWEEN {start} AND {end}"),
        ChunkWindow::Days(from, until) => between_days(engine, base, &col, (from, until)),
    };
    match strip_select_star_from(base) {
        Some(table) => Statement::spelled(format!("SELECT * FROM {table} WHERE {condition}")),
        None => rows_where(engine, base, "_rivet", &condition),
    }
}

/// The rows of one partition bucket of `base`: `column` from the first date up to the second, or NULL.
pub fn bucket_sql(
    engine: SqlEngine,
    base: &Statement,
    column: &str,
    bounds: Option<(NaiveDate, NaiveDate)>,
) -> Statement {
    let col = quote_ident(engine, column);
    let condition = match bounds {
        Some(days) => between_days(engine, base, &col, days),
        None => format!("{col} IS NULL"),
    };
    rows_where(engine, base, "_rivet_part", &condition)
}

/// The rows of `base` whose `column` is at or past `since`.
pub fn time_window_sql(
    engine: SqlEngine,
    base: &Statement,
    column: &str,
    since: Since,
) -> Statement {
    let col = quote_ident(engine, column);
    let condition = match since {
        Since::Day(day) => since_day(engine, &col, base, day),
        Since::UnixSeconds(at) => format!("{col} >= {at}"),
    };
    rows_where(engine, base, "_rivet", &condition)
}

/// The rows of `base` whose `column` is past `lo` and up to `hi`; `base` itself when the window has no end.
pub fn key_window_sql(
    engine: SqlEngine,
    base: Statement,
    column: &str,
    lo: Option<&str>,
    hi: Option<&str>,
) -> Statement {
    let key = quote_ident(engine, column);
    let literal = |at: &str| engine.key_literal(at, &base, &key);
    let ends = [
        lo.map(|at| past(engine, &key, at, &literal(at))),
        hi.map(|at| format!("{key} <= {}", literal(at))),
    ];
    let preds: Vec<String> = ends.into_iter().flatten().collect();
    if preds.is_empty() {
        return base;
    }
    rows_where(engine, &base, "_rivet_split", &preds.join(" AND "))
}

/// How many rows of `base` hold no value in `column`.
pub fn null_count_sql(engine: SqlEngine, base: &Statement, column: &str) -> Statement {
    let col = quote_ident(engine, column);
    let from = derived(engine, "_rivet_nc");
    Statement::spelled(format!(
        "SELECT count(*) FROM ({base}) {from} WHERE {col} IS NULL"
    ))
}

/// How many rows `base` has, counted on the table itself when `base` reads a whole one.
pub fn row_count_sql(engine: SqlEngine, base: &Statement) -> Statement {
    Statement::spelled(match strip_simple_projection_from(base) {
        Some(table) => format!("SELECT COUNT(*) FROM {table}"),
        None => format!(
            "SELECT COUNT(*) FROM ({base}) {}",
            derived(engine, "_rivet_rowcnt")
        ),
    })
}

/// A read of `base` that answers a count without reading a row, for a connection asked whether it still can.
pub fn answering_sql(engine: SqlEngine, base: &Statement) -> Statement {
    let from = derived(engine, "_rivet_live");
    Statement::spelled(format!("SELECT COUNT(*) FROM ({base}) {from} WHERE 1 = 0"))
}

/// How many rows the read of one chunk returns.
pub fn chunk_count_sql(engine: SqlEngine, chunk: &Statement) -> Statement {
    let from = derived(engine, "_rc");
    Statement::spelled(format!("SELECT COUNT(*) FROM ({chunk}) {from}"))
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use crate::sql::dialect::{SqlEngine, before_day, from_day, since_day};
    use crate::sql::slice::{
        ChunkWindow, Since, bucket_sql, chunk_count_sql, chunk_sql, null_count_sql, row_count_sql,
        time_window_sql,
    };
    use crate::sql::statement::Statement;

    fn asked(query: &str) -> Statement {
        Statement::in_test(query)
    }

    fn day(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    /// `rows` between two days as SQL Server reads them, over the query `SELECT * FROM t`.
    fn in_brackets(rows: &str, key: &str) -> String {
        let (base, ms) = ("SELECT * FROM t", SqlEngine::Mssql);
        let from = from_day(ms, key, base, day("2024-03-05"));
        let until = before_day(ms, key, base, day("2024-04-01")).unwrap();
        format!("{rows} WHERE {from} AND {until}")
    }

    /// A bare table is read by its own WHERE and any other query is wrapped; a day window ends before its second day.
    #[test]
    fn a_chunk_reads_its_window_of_the_table_or_of_the_wrapped_query() {
        let days = ChunkWindow::Days(day("2024-03-05"), day("2024-04-01"));
        let of = |base: &str, window| {
            SqlEngine::ALL.map(|e| chunk_sql(e, &asked(base), "id", window).into_text())
        };
        assert_eq!(
            of("SELECT * FROM s.t", ChunkWindow::Keys(1, 9)),
            [
                "SELECT * FROM s.t WHERE \"id\" BETWEEN 1 AND 9",
                "SELECT * FROM s.t WHERE `id` BETWEEN 1 AND 9",
                "SELECT * FROM s.t WHERE [id] BETWEEN 1 AND 9",
                "SELECT * FROM s.t WHERE \"id\" BETWEEN 1 AND 9",
            ]
        );
        assert_eq!(
            of("SELECT id FROM t", ChunkWindow::Keys(-3, 9)),
            [
                "SELECT * FROM (SELECT id FROM t) AS _rivet WHERE \"id\" BETWEEN -3 AND 9",
                "SELECT * FROM (SELECT id FROM t) AS _rivet WHERE `id` BETWEEN -3 AND 9",
                "SELECT * FROM (SELECT id FROM t) AS _rivet WHERE [id] BETWEEN -3 AND 9",
                "SELECT * FROM (SELECT id FROM t) \"_rivet\" WHERE \"id\" BETWEEN -3 AND 9",
            ]
        );
        assert_eq!(
            of("SELECT * FROM t", days),
            [
                "SELECT * FROM t WHERE \"id\" >= '2024-03-05' AND \"id\" < '2024-04-01'",
                "SELECT * FROM t WHERE `id` >= '2024-03-05' AND `id` < '2024-04-01'",
                &in_brackets("SELECT * FROM t", "[id]"),
                "SELECT * FROM t WHERE \"id\" >= '2024-03-05' AND \"id\" < '2024-04-01'",
            ]
        );
    }

    /// A bucket is the two day conditions of the dialect, or the rows without a day.
    #[test]
    fn a_bucket_is_half_open_or_null_in_every_dialect() {
        let base = asked("SELECT * FROM t");
        let of = |bounds| SqlEngine::ALL.map(|e| bucket_sql(e, &base, "d", bounds).into_text());
        assert_eq!(
            of(Some((day("2024-03-05"), day("2024-04-01")))),
            [
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE \"d\" >= '2024-03-05' AND \"d\" < '2024-04-01'",
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE `d` >= '2024-03-05' AND `d` < '2024-04-01'",
                &in_brackets("SELECT * FROM (SELECT * FROM t) AS _rivet_part", "[d]"),
                "SELECT * FROM (SELECT * FROM t) \"_rivet_part\" WHERE \"d\" >= '2024-03-05' AND \"d\" < '2024-04-01'",
            ]
        );
        assert_eq!(
            of(None),
            [
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE \"d\" IS NULL",
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE `d` IS NULL",
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE [d] IS NULL",
                "SELECT * FROM (SELECT * FROM t) \"_rivet_part\" WHERE \"d\" IS NULL",
            ]
        );
    }

    /// SQL Server reads a day without separators, which no `DATEFORMAT` turns around, and its text key as ISO text; the others read ISO.
    #[test]
    fn a_day_is_spelled_for_the_engine_and_the_key() {
        let d = day("2024-02-29");
        for engine in [SqlEngine::Postgres, SqlEngine::Mysql, SqlEngine::Oracle] {
            assert_eq!(from_day(engine, "k", "q", d), "k >= '2024-02-29'");
            assert_eq!(before_day(engine, "k", "q", d).unwrap(), "k < '2024-02-29'");
        }
        let from = from_day(SqlEngine::Mssql, "k", "q", d);
        let before = before_day(SqlEngine::Mssql, "k", "q", d).unwrap();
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
        let opens = |engine| since_day(engine, "k", "q", d);
        assert_eq!(
            opens(SqlEngine::Oracle),
            "k >= TIMESTAMP '2024-02-29 00:00:00'"
        );
        assert_eq!(opens(SqlEngine::Mysql), "k >= '2024-02-29'");
    }

    /// Each engine is asked for both ends of its own dates: a year past 9999 or before year 1 as it writes it, and no bound past the last date it holds.
    #[test]
    fn a_day_window_reaches_both_ends_of_the_dates_of_every_engine() {
        let ymd = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).unwrap();
        let ends = |day| {
            SqlEngine::ALL.map(|e| {
                [
                    Some(from_day(e, "k", "q", day)),
                    before_day(e, "k", "q", day),
                ]
            })
        };
        let both = |literal: &str| {
            [
                Some(format!("k >= {literal}")),
                Some(format!("k < {literal}")),
            ]
        };
        let [pg, my, ms, or] = ends(ymd(10000, 1, 1));
        assert_eq!(pg, both("'10000-01-01'"));
        assert_eq!([&my[1], &ms[1], &or[1]], [&None; 3]);
        let [pg, my, ms, or] = ends(ymd(9999, 12, 31));
        for iso in [pg, my, or] {
            assert_eq!(iso, both("'9999-12-31'"));
        }
        assert!(ms[1].as_ref().unwrap().contains("CAST('99991231' AS DATE)"));
        let [pg, my, _, or] = ends(ymd(1, 1, 1));
        for iso in [pg, my, or] {
            assert_eq!(iso, both("'0001-01-01'"));
        }
        let [pg, _, _, or] = ends(ymd(-43, 3, 15));
        assert_eq!(pg, both("'0044-03-15 BC'"));
        assert_eq!(or, both("DATE '-0044-03-15'"));
        let [pg, my, _, or] = ends(ymd(0, 2, 29));
        assert_eq!(pg, both("'0001-02-29 BC'"));
        assert_eq!(my, both("'0000-03-01'"));
        assert_eq!(or, both("DATE '-0001-03-01'"));
        assert_eq!(
            since_day(SqlEngine::Oracle, "k", "q", ymd(0, 2, 29)),
            "k >= TIMESTAMP '-0001-03-01 00:00:00'"
        );
    }

    /// A day past the last one of a `smalldatetime` is no value of that type, so SQL Server is not made to read it as one.
    #[test]
    fn a_day_past_the_last_small_one_is_compared_with_no_smalldatetime() {
        let before = |d| {
            let until = NaiveDate::from_ymd_opt(2079, 6, d).unwrap();
            before_day(SqlEngine::Mssql, "k", "q", until).unwrap()
        };
        assert!(before(6).starts_with("k <= '20790606' AND k < ISNULL(("));
        let late = before(7);
        assert!(late.starts_with("(DATALENGTH(ISNULL(("), "{late}");
        assert!(late.contains(" = 4 OR k < ISNULL(("), "{late}");
        let end = " = 4 THEN CAST('20790606' AS DATE) ELSE CAST('20790607' AS DATE) END))";
        assert!(late.ends_with(end), "{late}");
    }

    #[test]
    fn a_time_window_begins_at_a_day_or_at_seconds() {
        let base = asked("SELECT * FROM t");
        let at = day("2024-03-05");
        assert_eq!(
            time_window_sql(SqlEngine::Mysql, &base, "d", Since::Day(at)),
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE `d` >= '2024-03-05'"
        );
        assert_eq!(
            time_window_sql(SqlEngine::Oracle, &base, "d", Since::UnixSeconds(7)),
            "SELECT * FROM (SELECT * FROM t) \"_rivet\" WHERE \"d\" >= 7"
        );
    }

    /// The row count of a whole table is read off the table; a filtered query is counted as written.
    #[test]
    fn the_counts_read_what_they_count() {
        let pg = SqlEngine::Postgres;
        let (table, query) = (
            asked("SELECT id, b FROM t"),
            asked("SELECT id FROM t WHERE b"),
        );
        assert_eq!(row_count_sql(pg, &table), "SELECT COUNT(*) FROM t");
        assert_eq!(
            row_count_sql(pg, &query),
            "SELECT COUNT(*) FROM (SELECT id FROM t WHERE b) AS _rivet_rowcnt"
        );
        assert_eq!(
            chunk_count_sql(SqlEngine::Oracle, &query),
            "SELECT COUNT(*) FROM (SELECT id FROM t WHERE b) \"_rc\""
        );
        assert_eq!(
            null_count_sql(pg, &query, "b"),
            "SELECT count(*) FROM (SELECT id FROM t WHERE b) AS _rivet_nc WHERE \"b\" IS NULL"
        );
    }
}
