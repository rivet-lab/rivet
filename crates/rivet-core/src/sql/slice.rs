//! Reads of a part of an export's rows, and of how many there are: a chunk window, a partition bucket, a time window, a count.

use chrono::{NaiveDate, NaiveDateTime};

use crate::sql::dialect::{
    SqlEngine, below_date_literal, date_literal, derived, quote_ident, timestamp_literal,
};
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
    Timestamp(NaiveDateTime),
    UnixSeconds(i64),
}

/// The rows of `base` under `condition`, as a derived table named `alias`.
fn rows_where(engine: SqlEngine, base: &Statement, alias: &str, condition: &str) -> Statement {
    let from = derived(engine, alias);
    Statement::spelled(format!("SELECT * FROM ({base}) {from} WHERE {condition}"))
}

/// The values of the quoted column `col` from the day `from` up to the day `until`, which is not read; no upper bound when the engine holds no value that late.
fn days_condition(engine: SqlEngine, col: &str, from: NaiveDate, until: NaiveDate) -> String {
    let since = format!("{col} >= {}", date_literal(engine, from));
    match below_date_literal(engine, until) {
        Some(end) => [since, format!("{col} < {end}")].join(" AND "),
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
        ChunkWindow::Days(from, until) => days_condition(engine, &col, from, until),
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
        Some((lo, hi)) => days_condition(engine, &col, lo, hi),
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
    let from = match since {
        Since::Timestamp(at) => timestamp_literal(engine, at),
        Since::UnixSeconds(at) => at.to_string(),
    };
    rows_where(engine, base, "_rivet", &format!("{col} >= {from}"))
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

    use crate::sql::dialect::{SqlEngine, date_literal};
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
                "SELECT * FROM t WHERE [id] >= CAST('20240305' AS date) AND [id] < CAST('20240401' AS date)",
                "SELECT * FROM t WHERE \"id\" >= '2024-03-05' AND \"id\" < '2024-04-01'",
            ]
        );
    }

    /// SQL Server must receive the UNSEPARATED date literal, and Oracle the keyword a session's date format cannot change.
    #[test]
    fn a_bucket_is_half_open_or_null_in_every_dialect() {
        let base = asked("SELECT * FROM t");
        let of = |bounds| SqlEngine::ALL.map(|e| bucket_sql(e, &base, "d", bounds).into_text());
        assert_eq!(
            of(Some((day("2024-03-05"), day("2024-04-01")))),
            [
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE \"d\" >= '2024-03-05' AND \"d\" < '2024-04-01'",
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE `d` >= '2024-03-05' AND `d` < '2024-04-01'",
                "SELECT * FROM (SELECT * FROM t) AS _rivet_part WHERE [d] >= CAST('20240305' AS date) AND [d] < CAST('20240401' AS date)",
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

    #[test]
    fn the_date_helpers_are_engine_specific() {
        let d = day("2024-02-29");
        assert_eq!(date_literal(SqlEngine::Oracle, d), "'2024-02-29'");
        assert_eq!(date_literal(SqlEngine::Postgres, d), "'2024-02-29'");
        assert_eq!(
            date_literal(SqlEngine::Mssql, d),
            "CAST('20240229' AS date)"
        );
    }

    /// Each engine is asked for both ends of its own dates: a year past 9999 or before year 1 as it writes it, and no bound past the last date it holds.
    #[test]
    fn a_day_window_reaches_both_ends_of_the_dates_of_every_engine() {
        let base = asked("SELECT * FROM t");
        let of = |from: NaiveDate, until: NaiveDate| {
            SqlEngine::ALL.map(|e| {
                let text = chunk_sql(e, &base, "d", ChunkWindow::Days(from, until)).into_text();
                text.split_once(" WHERE ").unwrap().1.to_string()
            })
        };
        let ymd = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).unwrap();
        assert_eq!(
            of(ymd(9999, 12, 31), ymd(10000, 1, 1)),
            [
                "\"d\" >= '9999-12-31' AND \"d\" < '10000-01-01'",
                "`d` >= '9999-12-31'",
                "[d] >= CAST('99991231' AS date)",
                "\"d\" >= '9999-12-31'",
            ]
        );
        assert_eq!(
            of(ymd(9999, 12, 30), ymd(9999, 12, 31)),
            [
                "\"d\" >= '9999-12-30' AND \"d\" < '9999-12-31'",
                "`d` >= '9999-12-30' AND `d` < '9999-12-31'",
                "[d] >= CAST('99991230' AS date) AND [d] < CAST(CAST('99991231' AS date) AS datetime2)",
                "\"d\" >= '9999-12-30' AND \"d\" < '9999-12-31'",
            ]
        );
        let bc = of(ymd(-43, 3, 15), ymd(0, 12, 31));
        assert_eq!(
            [&bc[0], &bc[3]],
            [
                "\"d\" >= '0044-03-15 BC' AND \"d\" < '0001-12-31 BC'",
                "\"d\" >= DATE '-0044-03-15' AND \"d\" < DATE '-0001-12-31'",
            ]
        );
        let leap = of(ymd(0, 2, 28), ymd(0, 2, 29));
        assert_eq!(
            [&leap[1], &leap[3]],
            [
                "`d` >= '0000-02-28' AND `d` < '0000-03-01'",
                "\"d\" >= DATE '-0001-02-28' AND \"d\" < DATE '-0001-03-01'",
            ],
            "neither holds 29 February of that year"
        );
        let small = |until| of(ymd(2079, 6, 1), until)[2].clone();
        assert_eq!(
            small(ymd(2079, 6, 6)),
            "[d] >= CAST('20790601' AS date) AND [d] < CAST('20790606' AS date)"
        );
        assert_eq!(
            small(ymd(2079, 6, 7)),
            "[d] >= CAST('20790601' AS date) AND [d] < CAST(CAST('20790607' AS date) AS datetime2)"
        );
    }

    #[test]
    fn a_time_window_begins_at_a_moment_or_at_seconds() {
        let base = asked("SELECT * FROM t");
        let at = day("2024-03-05").and_hms_opt(1, 2, 3).unwrap();
        assert_eq!(
            time_window_sql(SqlEngine::Mysql, &base, "d", Since::Timestamp(at)),
            "SELECT * FROM (SELECT * FROM t) AS _rivet WHERE `d` >= '2024-03-05 01:02:03'"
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
