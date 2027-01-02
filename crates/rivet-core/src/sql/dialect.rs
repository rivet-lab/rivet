//! The dialect facts the four SQL engines share, keyed by [`SqlEngine`]: identifier quoting, derived-table aliases, the "first N rows" spellings, value literals and the source clock, the cursor bind marker, the count and row-estimate shapes, the uuid order and the era suffix, and the floors of the memory cap.

use crate::engine::SourceType;
use crate::sql::lexis::Lexis;
use crate::sql::statement::Statement;
use chrono::Datelike;

/// Initial probe size: small enough to measure per-row Arrow bytes before a memory cap exists, without a wide-row first batch blowing the budget.
pub const PROBE_BATCH_SIZE: usize = 500;

crate::enum_with_all! {
    /// The engines that speak SQL: a dialect fact exists for each, so a match over it needs no arm for MongoDB.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SqlEngine {
        Postgres,
        Mysql,
        Mssql,
        Oracle,
    }
}

/// The source is not a SQL engine, so it has no dialect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotSql(pub(crate) SourceType);

impl std::fmt::Display for NotSql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} has no SQL dialect", self.0.label())
    }
}

impl std::error::Error for NotSql {}

impl crate::error::Coded for NotSql {
    fn code(&self) -> crate::error::Code {
        crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED
    }
}

impl TryFrom<SourceType> for SqlEngine {
    type Error = NotSql;

    /// The dialect of `source`, or [`NotSql`] for a source that has none.
    fn try_from(source: SourceType) -> Result<Self, NotSql> {
        Self::ALL
            .into_iter()
            .find(|e| e.source_type() == source)
            .ok_or(NotSql(source))
    }
}

impl SqlEngine {
    /// The source type this dialect belongs to.
    pub fn source_type(self) -> SourceType {
        match self {
            Self::Postgres => SourceType::Postgres,
            Self::Mysql => SourceType::Mysql,
            Self::Mssql => SourceType::Mssql,
            Self::Oracle => SourceType::Oracle,
        }
    }

    /// `SELECT <body>` cut to its first `n` rows with no order: SQL Server writes `TOP n` (`TOP (n)` when `parens`) before `body`, the others [`page_limit`] after it.
    pub fn select_first(self, n: usize, parens: bool, body: &str) -> String {
        match self {
            Self::Mssql => {
                let count = if parens {
                    format!("({n})")
                } else {
                    n.to_string()
                };
                format!("SELECT TOP {count} {body}")
            }
            Self::Postgres | Self::Mysql | Self::Oracle => {
                format!("SELECT {body} {}", page_limit(self, n))
            }
        }
    }

    /// The clause a derived table needs after a bare outer `ORDER BY`, which SQL Server alone requires.
    pub(crate) fn derived_order_offset(self) -> Option<&'static str> {
        match self {
            Self::Mssql => Some("\nOFFSET 0 ROWS"),
            Self::Postgres | Self::Mysql | Self::Oracle => None,
        }
    }

    /// The `COUNT` function that does not overflow, and whether a column is counted through a `CASE` because `COUNT` rejects some of its types.
    pub(crate) fn count_form(self) -> (&'static str, bool) {
        match self {
            Self::Mssql => ("COUNT_BIG", true),
            Self::Oracle => ("COUNT", true),
            Self::Postgres | Self::Mysql => ("COUNT", false),
        }
    }

    /// The instant `secs` before now on the source clock (every engine reads in a UTC session).
    pub fn seconds_ago(self, secs: u64) -> String {
        match self {
            Self::Mysql => format!("(NOW() - INTERVAL {secs} SECOND)"),
            Self::Postgres => format!("(now() - INTERVAL '{secs} seconds')"),
            Self::Mssql => format!("DATEADD(SECOND, -{secs}, SYSUTCDATETIME())"),
            Self::Oracle => {
                format!("(SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL({secs}, 'SECOND'))")
            }
        }
    }

    /// The injection-safe inline literal `value` is compared to the key `key_expr` of `base_query` through, never a bind param.
    pub fn key_literal(self, value: &str, base_query: &str, key_expr: &str) -> String {
        match self {
            Self::Mysql => escape_mysql_literal(value),
            Self::Postgres => escape_pg_literal(value),
            Self::Mssql => mssql_cursor_literal(value, base_query, key_expr),
            Self::Oracle => escape_oracle_literal(value),
        }
    }

    /// A constant below the literal of `value` the server can plan a seek by, where the literal itself is no constant.
    pub fn seek_floor(self, value: &str) -> Option<String> {
        match self {
            Self::Mssql => mssql_seek_floor(value),
            Self::Postgres | Self::Mysql | Self::Oracle => None,
        }
    }

    /// Whether a seek past `value` was wrong before it compared in the key's own type, so a run an older rivet read may miss or repeat rows at it.
    pub fn was_sought_off_its_value(self, value: &str) -> bool {
        match self {
            Self::Mssql => instant_of(value).is_some(),
            Self::Postgres | Self::Mysql | Self::Oracle => false,
        }
    }

    /// The comments and strings only this engine reads.
    pub(crate) fn lexis(self) -> Lexis {
        let shared = Lexis {
            mysql_text: false,
            postgres_strings: false,
            oracle_q_strings: false,
            flat_comments: false,
        };
        match self {
            Self::Postgres => Lexis {
                postgres_strings: true,
                ..shared
            },
            Self::Mysql => Lexis {
                mysql_text: true,
                flat_comments: true,
                ..shared
            },
            Self::Oracle => Lexis {
                oracle_q_strings: true,
                flat_comments: true,
                ..shared
            },
            Self::Mssql => shared,
        }
    }
}

/// Quote a SQL identifier (column or table name) for `engine`, doubling the closing quote character inside the name.
pub fn quote_ident(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Oracle => format!("\"{}\"", name.replace('"', "\"\"")),
        SqlEngine::Mysql => format!("`{}`", name.replace('`', "``")),
        SqlEngine::Mssql => format!("[{}]", name.replace(']', "]]")),
    }
}

/// The dialect text for `source` is spelled in; a source with no SQL dialect (MongoDB) is spelled as PostgreSQL, the form its scaffold and its scalar reader have always used.
pub fn spelled_dialect(source: SourceType) -> SqlEngine {
    match source {
        SourceType::Postgres | SourceType::Mongo => SqlEngine::Postgres,
        SourceType::Mysql => SqlEngine::Mysql,
        SourceType::Mssql => SqlEngine::Mssql,
        SourceType::Oracle => SqlEngine::Oracle,
    }
}

/// Quote `name` for `source` in the dialect its text is spelled in ([`spelled_dialect`]).
pub fn quote_for_source(source: SourceType, name: &str) -> String {
    quote_ident(spelled_dialect(source), name)
}

/// A derived table's alias as referenced (`_rivet.col`); Oracle needs it quoted, since an unquoted identifier may not start with `_`.
pub(crate) fn alias(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Oracle => format!("\"{name}\""),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => name.to_string(),
    }
}

/// A derived table's alias as declared after `FROM (...)`: `AS name`, or the bare quoted name on Oracle, which rejects `AS` before a table alias.
pub(crate) fn derived(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Oracle => alias(engine, name),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => format!("AS {name}"),
    }
}

/// "The first `n` rows" clause after an `ORDER BY`, in the form the keyset sampler writes.
pub(crate) fn first_rows(engine: SqlEngine, n: impl std::fmt::Display) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT {n}"),
        SqlEngine::Mssql | SqlEngine::Oracle => format!("OFFSET 0 ROWS FETCH NEXT {n} ROWS ONLY"),
    }
}

/// "The single row at offset `off`" clause after an `ORDER BY`.
pub(crate) fn row_at(engine: SqlEngine, off: i64) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT 1 OFFSET {off}"),
        SqlEngine::Mssql | SqlEngine::Oracle => format!("OFFSET {off} ROWS FETCH NEXT 1 ROWS ONLY"),
    }
}

/// "The first `limit` rows" clause of a keyset page; Oracle spells it `FETCH FIRST` here and `OFFSET 0 ROWS FETCH NEXT` in [`first_rows`].
pub(crate) fn page_limit(engine: SqlEngine, limit: usize) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT {limit}"),
        SqlEngine::Mssql => format!("OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"),
        SqlEngine::Oracle => format!("FETCH FIRST {limit} ROWS ONLY"),
    }
}

/// The marker a cursor value is bound through, or `None` when the engine reads it as an inline literal.
pub(crate) fn bind_marker(engine: SqlEngine) -> Option<&'static str> {
    match engine {
        SqlEngine::Mysql => Some("?"),
        SqlEngine::Oracle => Some(":1"),
        SqlEngine::Postgres | SqlEngine::Mssql => None,
    }
}

/// One text value that joins the numeric expressions `items` with commas.
pub(crate) fn comma_joined(engine: SqlEngine, items: &[String]) -> String {
    let cast = |open: &str, close: &str, plus: &str| {
        items
            .iter()
            .map(|item| format!("{open}{item}{close}"))
            .collect::<Vec<_>>()
            .join(plus)
    };
    match engine {
        SqlEngine::Postgres => cast("", "::text", " || ',' || "),
        SqlEngine::Mysql => format!("CONCAT_WS(',', {})", items.join(", ")),
        SqlEngine::Mssql => cast("CAST(", " AS varchar(max))", " + ',' + "),
        SqlEngine::Oracle => cast("TO_CHAR(", ")", " || ',' || "),
    }
}

/// The scan-free row estimate the keyset sampler plans by; MySQL's is too rough for a density line, so only the sampler reads it.
pub fn sampler_estimate_sql(engine: SqlEngine, table: &str) -> Option<Statement> {
    match engine {
        SqlEngine::Mysql => {
            let (schema, name) = crate::sql::TableName::written(table).schema_and_name();
            let schema = schema.map_or("DATABASE()".to_string(), |s| format!("'{s}'"));
            Some(Statement::spelled(format!(
                "SELECT TABLE_ROWS FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = '{name}'"
            )))
        }
        SqlEngine::Postgres | SqlEngine::Mssql | SqlEngine::Oracle => {
            row_estimate_sql(engine, table)
        }
    }
}

/// The bytes of a uuid key, as its text writes them, from the first this engine compares to the last.
pub fn uuid_byte_order(engine: SqlEngine) -> &'static [usize; 16] {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => {
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        }
        SqlEngine::Mssql => &[10, 11, 12, 13, 14, 15, 8, 9, 7, 6, 5, 4, 3, 2, 1, 0],
    }
}

/// The era suffix a date literal before year 1 is read back with, or `None` when the engine reads no such literal.
pub fn before_year_one_suffix(engine: SqlEngine) -> Option<&'static str> {
    match engine {
        SqlEngine::Postgres => Some(" BC"),
        SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => None,
    }
}

/// What the memory cap holds for one engine: the fewest rows a batch is cut to and the narrowest row width it divides by.
pub struct CapFloors {
    pub rows: usize,
    pub arrow_row_bytes: usize,
}

/// The floors of `engine`'s memory cap: Oracle 1 row, MySQL and MSSQL the probe size, Postgres 100 rows.
pub fn cap_floors(engine: SqlEngine) -> CapFloors {
    let (rows, arrow_row_bytes) = match engine {
        SqlEngine::Postgres => (100, 64),
        SqlEngine::Mysql => (PROBE_BATCH_SIZE, 64),
        SqlEngine::Mssql => (PROBE_BATCH_SIZE, 64),
        SqlEngine::Oracle => (1, 64),
    };
    CapFloors {
        rows,
        arrow_row_bytes,
    }
}

/// Rows of a batch when the config names none: more on Postgres, where every batch is a round trip.
pub fn default_batch_rows(engine: SqlEngine) -> usize {
    match engine {
        SqlEngine::Postgres => 50_000,
        SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => 10_000,
    }
}

/// How one engine spells a date and a timestamp literal so it parses them whatever the session's date settings are.
struct TemporalForm {
    month_and_day: &'static str,
    timestamp_month_and_day: &'static str,
    clock: &'static str,
    timestamp_keyword: &'static str,
}

/// `engine`'s date and timestamp literal spelling: SQL Server reads `YYYYMMDD` and ISO `T` under any `DATEFORMAT`, Oracle needs the `DATE` / `TIMESTAMP` keyword under any NLS setting.
fn temporal_form(engine: SqlEngine) -> TemporalForm {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => TemporalForm {
            month_and_day: "-%m-%d",
            timestamp_month_and_day: "-%m-%d",
            clock: " %H:%M:%S",
            timestamp_keyword: "",
        },
        SqlEngine::Mssql => TemporalForm {
            month_and_day: "%m%d",
            timestamp_month_and_day: "-%m-%d",
            clock: "T%H:%M:%S",
            timestamp_keyword: "",
        },
        SqlEngine::Oracle => TemporalForm {
            month_and_day: "-%m-%d",
            timestamp_month_and_day: "-%m-%d",
            clock: " %H:%M:%S",
            timestamp_keyword: "TIMESTAMP ",
        },
    }
}

/// `date` with its month and day as `tail` writes them, and its year as `engine` counts it: no sign past 9999, year 0 on MySQL, and the year before year 1 is 1 BC elsewhere.
fn dated(engine: SqlEngine, date: chrono::NaiveDate, tail: &str) -> (String, &'static str) {
    let (year, tail) = (date.year(), date.format(tail));
    if seeded!("day-window-in-iso-years", true, false) {
        return (format!("{}{tail}", date.format("%Y")), "");
    }
    let (sign, year) = match engine {
        SqlEngine::Oracle if year < 1 => ("-", 1 - year),
        SqlEngine::Postgres if year < 1 => ("", 1 - year),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => ("", year),
    };
    let era = before_year_one_suffix(engine).filter(|_| date.year() < 1);
    (format!("{sign}{year:04}{tail}"), era.unwrap_or_default())
}

/// The day `engine` reads `date` as: MySQL and Oracle have no 29 February of the year before year 1, and the day after it is the next one they hold.
fn day_held(engine: SqlEngine, date: chrono::NaiveDate) -> chrono::NaiveDate {
    let no_such_day = (date.year(), date.month(), date.day()) == (0, 2, 29);
    match engine {
        SqlEngine::Mysql | SqlEngine::Oracle if no_such_day => date.succ_opt().unwrap_or(date),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => date,
    }
}

/// A date as a SQL literal `engine` parses regardless of session settings, and compares right with a column of any date type and with a text that begins with an ISO date.
pub(crate) fn date_literal(engine: SqlEngine, date: chrono::NaiveDate) -> String {
    let date = day_held(engine, date);
    let (day, era) = dated(engine, date, temporal_form(engine).month_and_day);
    match engine {
        SqlEngine::Mssql if seeded!("mssql-text-day-in-basic-form", false, true) => {
            format!("CAST('{day}' AS date)")
        }
        SqlEngine::Oracle if date.year() < 1 => format!("DATE '{day}'"),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => {
            format!("'{day}{era}'")
        }
    }
}

/// The last day a `smalldatetime` of SQL Server holds.
const LAST_SMALL_DAY: (i32, u32, u32) = (2079, 6, 6);

/// The literal a value of any date type of `engine` compares below `date` with, or `None` when no value reaches `date`.
pub(crate) fn below_date_literal(engine: SqlEngine, date: chrono::NaiveDate) -> Option<String> {
    let literal = date_literal(engine, date);
    match engine {
        SqlEngine::Postgres => Some(literal),
        SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle
            if date.year() > 9999 && seeded!("day-window-in-iso-years", false, true) =>
        {
            None
        }
        SqlEngine::Mssql if (date.year(), date.month(), date.day()) > LAST_SMALL_DAY => {
            Some(format!("CAST({literal} AS datetime2)"))
        }
        SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => Some(literal),
    }
}

/// A timestamp as a SQL literal `engine` parses regardless of session settings.
pub(crate) fn timestamp_literal(engine: SqlEngine, at: chrono::NaiveDateTime) -> String {
    let form = temporal_form(engine);
    let (day, era) = dated(engine, at.date(), form.timestamp_month_and_day);
    let clock = at.format(form.clock);
    format!("{}'{day}{clock}{era}'", form.timestamp_keyword)
}

/// Scan-free row estimate from catalog statistics for a validated `[schema.]table` ident, or `None` where the engine has no trustworthy one.
pub fn row_estimate_sql(engine: SqlEngine, table_ident: &str) -> Option<Statement> {
    match engine {
        SqlEngine::Postgres => Some(Statement::spelled(format!(
            "SELECT GREATEST(reltuples, 0)::bigint FROM pg_class WHERE oid = '{table_ident}'::regclass"
        ))),
        SqlEngine::Mysql => None,
        SqlEngine::Mssql => Some(Statement::spelled(format!(
            "SELECT SUM(p.rows) FROM sys.partitions p \
             WHERE p.object_id = OBJECT_ID('{table_ident}') AND p.index_id IN (0,1)"
        ))),
        SqlEngine::Oracle => {
            let (owner, table) =
                crate::sql::oracle_catalog_preds(crate::sql::TableName::written(table_ident));
            Some(Statement::spelled(format!(
                "SELECT num_rows FROM all_tables WHERE owner = {owner} AND table_name = {table}"
            )))
        }
    }
}

/// Quote `s` as an Oracle VARCHAR2 literal (`'` doubled).
fn escape_oracle_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Quote `s` as a T-SQL literal: `'…'` when ASCII, `N'…'` otherwise, `'` doubled.
fn escape_mssql_literal(s: &str) -> String {
    let national = if s.is_ascii() { "" } else { "N" };
    format!("{national}{}", escape_oracle_literal(s))
}

/// Quote `s` as a MySQL `'…'` string literal, escaping `\` and `'` the MySQL default way (`\\`, `\'`).
fn escape_mysql_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str(r"\\"),
            '\'' => out.push_str(r"\'"),
            _ => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Quote `s` as a Postgres `E'…'` string literal, escaping both `'` and `\`.
fn escape_pg_literal(s: &str) -> String {
    format!("E{}", escape_mysql_literal(s))
}

/// `value` as an instant, a timestamp in the `T` or the space form.
fn instant_of(value: &str) -> Option<chrono::NaiveDateTime> {
    let iso = value.replacen(' ', "T", 1);
    chrono::NaiveDateTime::parse_from_str(&iso, "%Y-%m-%dT%H:%M:%S%.f").ok()
}

/// `at` in ISO `T` form, its fraction rounded to `digits` and written with that many.
fn iso_rounded(at: chrono::NaiveDateTime, digits: u16) -> String {
    use chrono::SubsecRound as _;
    let rounded = at.round_subsecs(digits);
    let mut text = rounded.format("%Y-%m-%dT%H:%M:%S%.9f").to_string();
    text.truncate(text.len() - usize::from(9 - digits));
    text
}

/// `at` as a `DATETIME2(7)` constant in ISO `T` form, its fraction rounded to 100 ns, so it parses the same under any `DATEFORMAT`.
fn mssql_instant(at: chrono::NaiveDateTime) -> String {
    let text = iso_rounded(at, 7);
    format!("CAST({} AS DATETIME2(7))", escape_mssql_literal(&text))
}

/// Whether `at` can be a printed form of a SQL Server `DATETIME`, whose tick of 1/300 s no decimal text holds, to the microsecond or to the millisecond.
fn prints_a_datetime_tick(at: chrono::NaiveDateTime) -> bool {
    use chrono::Timelike as _;
    let nanos = i64::from(at.nanosecond());
    let tick = (nanos * 3 + 5_000_000) / 10_000_000;
    tick % 3 != 0 && (nanos - tick * 10_000_000 / 3).abs() < 334_000
}

/// A T-SQL literal: a timestamp is a `DATETIME2(7)`, or takes the key's own type when it may be the printed form of a `DATETIME`; any other value is text.
fn mssql_cursor_literal(value: &str, base_query: &str, key_expr: &str) -> String {
    let Some(at) = instant_of(value) else {
        return mssql_text_literal(value, base_query, key_expr);
    };
    if seeded!(
        "mssql-datetime-seek-off-its-tick",
        true,
        !prints_a_datetime_tick(at)
    ) {
        return mssql_instant(at);
    }
    let millisecond = "CAST('2000-01-01T00:00:00.0010000' AS DATETIME2(7))";
    let kept = mssql_as_key(millisecond, base_query, key_expr);
    let tick = iso_rounded(at, 3);
    let text = format!(
        "CASE WHEN TRY_CAST({kept} AS DATETIME2(7)) = {millisecond} THEN {} ELSE {} END",
        escape_mssql_literal(value),
        escape_mssql_literal(&tick),
    );
    mssql_as_key(&text, base_query, key_expr)
}

/// A constant just below the literal of `value` where that literal is no constant, so the server still estimates the seek.
fn mssql_seek_floor(value: &str) -> Option<String> {
    let at = instant_of(value).filter(|at| prints_a_datetime_tick(*at))?;
    at.checked_sub_signed(chrono::TimeDelta::milliseconds(4))
        .map(mssql_instant)
}

/// `literal` converted to the type of the key itself, read from a row set that holds no row.
fn mssql_as_key(literal: &str, base_query: &str, key_expr: &str) -> String {
    format!(
        "ISNULL((SELECT TOP 1 {key_expr} FROM ({base_query}) {ty} WHERE 1 = 0), {literal})",
        ty = derived(SqlEngine::Mssql, "_rivet_ty"),
    )
}

/// A text key literal: plain `'…'` when ASCII, else `N'…'` read through `ISNULL` against the key itself so it takes the key's own type, code page and collation.
fn mssql_text_literal(value: &str, base_query: &str, key_expr: &str) -> String {
    if seeded!("seek-literal-typed-by-value", true, false) {
        return escape_mssql_literal(value);
    }
    let lit = escape_mssql_literal(value);
    if value.is_ascii() {
        return lit;
    }
    mssql_as_key(&lit, base_query, key_expr)
}

#[cfg(test)]
mod tests {
    use crate::engine::SourceType;
    use crate::sql::Statement;
    use crate::sql::dialect::uuid_byte_order;
    use crate::sql::dialect::{
        SqlEngine, alias, before_year_one_suffix, bind_marker, cap_floors, comma_joined,
        default_batch_rows, derived, escape_mysql_literal, escape_oracle_literal,
        escape_pg_literal, first_rows, mssql_cursor_literal, page_limit, quote_for_source,
        quote_ident, row_at, row_estimate_sql, sampler_estimate_sql, spelled_dialect,
    };

    #[test]
    fn only_postgres_reads_more_rows_a_batch_by_default() {
        for e in SqlEngine::ALL {
            let rows = if e == SqlEngine::Postgres {
                50_000
            } else {
                10_000
            };
            assert_eq!(default_batch_rows(e), rows, "{e:?}");
        }
    }

    #[test]
    fn each_engine_names_its_own_cap_floors() {
        let floors = |e| {
            let f = cap_floors(e);
            (f.rows, f.arrow_row_bytes)
        };
        assert_eq!(floors(SqlEngine::Postgres), (100, 64));
        assert_eq!(floors(SqlEngine::Mysql), (500, 64));
        assert_eq!(floors(SqlEngine::Mssql), (500, 64));
        assert_eq!(floors(SqlEngine::Oracle), (1, 64));
    }

    /// Every engine, its identifier and the quoted form it must produce.
    const QUOTED: [(SqlEngine, &str, &str); 8] = [
        (SqlEngine::Postgres, "id", "\"id\""),
        (SqlEngine::Postgres, "a\"b", "\"a\"\"b\""),
        (SqlEngine::Oracle, "a\"b", "\"a\"\"b\""),
        (SqlEngine::Mysql, "a`b", "`a``b`"),
        (SqlEngine::Mysql, "a\"b", "`a\"b`"),
        (SqlEngine::Mssql, "a]b", "[a]]b]"),
        (SqlEngine::Mssql, "a\"b", "[a\"b]"),
        (SqlEngine::Postgres, "a`b]c", "\"a`b]c\""),
    ];

    #[test]
    fn every_engine_quotes_its_own_closer_and_no_other() {
        for (engine, name, want) in QUOTED {
            assert_eq!(quote_ident(engine, name), want, "{engine:?} {name}");
        }
    }

    #[test]
    fn a_source_quotes_as_its_engine_and_a_non_sql_source_as_double_quotes() {
        assert_eq!(quote_for_source(SourceType::Mssql, "t]x"), "[t]]x]");
        assert_eq!(quote_for_source(SourceType::Mysql, "t"), "`t`");
        assert_eq!(quote_for_source(SourceType::Oracle, "a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_for_source(SourceType::Mongo, "a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn the_sql_engines_are_exactly_the_sql_source_types() {
        let sql: Vec<SourceType> = SourceType::ALL
            .into_iter()
            .filter(|s| SqlEngine::try_from(*s).is_ok())
            .collect();
        assert_eq!(sql, SqlEngine::ALL.map(SqlEngine::source_type));
        for engine in SqlEngine::ALL {
            assert_eq!(SqlEngine::try_from(engine.source_type()).ok(), Some(engine));
        }
        assert_eq!(
            SqlEngine::try_from(SourceType::Mongo)
                .unwrap_err()
                .to_string(),
            "mongo has no SQL dialect"
        );
    }

    #[test]
    fn an_unordered_first_n_is_top_on_sql_server_and_a_trailing_clause_elsewhere() {
        let body = "1 AS one FROM t";
        assert_eq!(
            SqlEngine::ALL.map(|e| e.select_first(6, true, body)),
            [
                "SELECT 1 AS one FROM t LIMIT 6",
                "SELECT 1 AS one FROM t LIMIT 6",
                "SELECT TOP (6) 1 AS one FROM t",
                "SELECT 1 AS one FROM t FETCH FIRST 6 ROWS ONLY"
            ]
        );
        assert_eq!(
            SqlEngine::Mssql.select_first(1, false, "1 FROM t"),
            "SELECT TOP 1 1 FROM t"
        );
    }

    #[test]
    fn only_sql_server_needs_an_offset_after_a_bare_order_by() {
        let offsets = SqlEngine::ALL.map(SqlEngine::derived_order_offset);
        assert_eq!(offsets, [None, None, Some("\nOFFSET 0 ROWS"), None]);
    }

    #[test]
    fn only_sql_server_and_oracle_count_a_column_through_a_case() {
        assert_eq!(
            SqlEngine::ALL.map(SqlEngine::count_form),
            [
                ("COUNT", false),
                ("COUNT", false),
                ("COUNT_BIG", true),
                ("COUNT", true)
            ]
        );
    }

    #[test]
    fn seconds_ago_is_the_source_clock_in_every_dialect() {
        assert_eq!(
            SqlEngine::ALL.map(|e| e.seconds_ago(3600)),
            [
                "(now() - INTERVAL '3600 seconds')",
                "(NOW() - INTERVAL 3600 SECOND)",
                "DATEADD(SECOND, -3600, SYSUTCDATETIME())",
                "(SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL(3600, 'SECOND'))"
            ]
        );
    }

    #[test]
    fn a_key_literal_is_escaped_the_way_its_engine_reads_it() {
        let literal = |v: &str| SqlEngine::ALL.map(|e| e.key_literal(v, "SELECT * FROM t", "k"));
        assert_eq!(literal("abc"), ["E'abc'", "'abc'", "'abc'", "'abc'"]);
        assert_eq!(
            literal(r"a'\b"),
            [r"E'a\'\\b'", r"'a\'\\b'", r"'a''\b'", r"'a''\b'"]
        );
        let [pg, my, ms, ora] = literal("Zoë");
        assert_eq!(
            [pg.as_str(), my.as_str(), ora.as_str()],
            ["E'Zoë'", "'Zoë'", "'Zoë'"]
        );
        assert_eq!(
            ms,
            "ISNULL((SELECT TOP 1 k FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'Zoë')"
        );
    }

    #[test]
    fn an_oracle_literal_is_varchar2_with_doubled_quotes() {
        assert_eq!(escape_oracle_literal("it's"), "'it''s'");
        assert_eq!(
            escape_oracle_literal("2024-01-01T00:00:00.000000"),
            "'2024-01-01T00:00:00.000000'"
        );
    }

    #[test]
    fn a_mysql_literal_escapes_the_quote_and_the_backslash() {
        assert_eq!(escape_mysql_literal("250001"), "'250001'");
        assert_eq!(escape_mysql_literal("O'Brien"), r"'O\'Brien'");
        assert_eq!(escape_mysql_literal(r"C:\tmp"), r"'C:\\tmp'");
        assert_eq!(escape_mysql_literal("'; DROP --"), r"'\'; DROP --'");
    }

    #[test]
    fn escape_pg_literal_basic() {
        assert_eq!(escape_pg_literal("hello"), r"E'hello'");
        assert_eq!(escape_pg_literal("O'Brien"), r"E'O\'Brien'");
        assert_eq!(escape_pg_literal(r"C:\tmp"), r"E'C:\\tmp'");
        assert_eq!(escape_pg_literal(r"'; DROP --"), r"E'\'; DROP --'");
    }

    /// A SQL Server key literal over the key `[k]`.
    fn mssql(value: &str) -> String {
        mssql_cursor_literal(value, "SELECT * FROM t", "[k]")
    }

    #[test]
    fn a_mssql_timestamp_cursor_is_typed_so_a_datetime_column_accepts_it() {
        assert_eq!(
            mssql("2024-01-01T10:00:00.455000"),
            "CAST('2024-01-01T10:00:00.4550000' AS DATETIME2(7))"
        );
        assert_eq!(
            mssql("2024-01-01T10:00:00.125456789"),
            "CAST('2024-01-01T10:00:00.1254568' AS DATETIME2(7))",
            "a nanosecond fraction is rounded to the 100 ns DATETIME2 holds"
        );
        assert_eq!(
            mssql("250001"),
            "'250001'",
            "a number stays a plain literal"
        );
        assert_eq!(
            mssql("2024-01-01"),
            "'2024-01-01'",
            "a date stays a plain literal"
        );
        assert_eq!(mssql("O'Brien"), "'O''Brien'");
        assert_eq!(
            mssql("2024-05-10 10:00:00"),
            "CAST('2024-05-10T10:00:00.0000000' AS DATETIME2(7))",
            "a space-form timestamp is sent in the DATEFORMAT-independent T form"
        );
    }

    /// Every printed form of a `DATETIME` tick is read through the key's own type above a constant floor, and an instant between two ticks stays a constant.
    #[test]
    fn a_mssql_datetime_tick_is_sought_through_the_keys_own_type() {
        let of_key = |v: &str| {
            format!(
                "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), {v})"
            )
        };
        let ms = "CAST('2000-01-01T00:00:00.0010000' AS DATETIME2(7))";
        assert_eq!(
            mssql("2024-01-01 10:00:00.456667"),
            of_key(&format!(
                "CASE WHEN TRY_CAST({} AS DATETIME2(7)) = {ms} \
                 THEN '2024-01-01 10:00:00.456667' ELSE '2024-01-01T10:00:00.457' END",
                of_key(ms)
            )),
            "a key that keeps a millisecond reads the value itself, a DATETIME its tick"
        );
        let floor = |fraction: &str| {
            SqlEngine::Mssql.seek_floor(&format!("2024-01-01T10:00:00.{fraction}"))
        };
        let below = |t: &str| Some(format!("CAST('2024-01-01T{t}' AS DATETIME2(7))"));
        assert_eq!(floor("456667"), below("10:00:00.4526670"));
        assert_eq!(floor("003333"), below("09:59:59.9993330"));
        for tick in [
            "457",
            "456666667",
            "4566667",
            "453",
            "453333",
            "996667",
            "997",
            "002999334",
        ] {
            assert!(floor(tick).is_some(), "{tick}");
        }
        for between in [
            "002999333",
            "45",
            "460000",
            "455",
            "458334",
            "452",
            "000001",
            "998",
            "999999",
        ] {
            assert_eq!(floor(between), None, "{between}");
        }
        for e in SqlEngine::ALL {
            let floored = e.seek_floor("2024-01-01T10:00:00.456667").is_some();
            assert_eq!(floored, e == SqlEngine::Mssql, "{e:?}");
        }
        assert_eq!(SqlEngine::Mssql.seek_floor("abc"), None);
        assert!(mssql("9999-12-31T23:59:59.996667").contains("ELSE '9999-12-31T23:59:59.997' END"));
    }

    #[test]
    fn a_non_ascii_mssql_boundary_takes_the_keys_own_type() {
        assert_eq!(
            mssql("Zoë"),
            "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'Zoë')"
        );
        assert_eq!(
            mssql("é'z"),
            "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), N'é''z')"
        );
    }

    #[test]
    fn the_row_estimate_reads_each_catalog_and_mysql_has_none() {
        let estimates = SqlEngine::ALL.map(|e| row_estimate_sql(e, "s.t"));
        assert_eq!(
            estimates,
            [
                Some("SELECT GREATEST(reltuples, 0)::bigint FROM pg_class WHERE oid = 's.t'::regclass"),
                None,
                Some("SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = OBJECT_ID('s.t') AND p.index_id IN (0,1)"),
                Some("SELECT num_rows FROM all_tables WHERE owner = 'S' AND table_name = 'T'"),
            ]
            .map(|sql| sql.map(Statement::in_test))
        );
    }

    #[test]
    fn the_row_clauses_are_per_dialect() {
        let all = SqlEngine::ALL;
        let first = all.map(|e| first_rows(e, 7));
        assert_eq!(
            first,
            [
                "LIMIT 7",
                "LIMIT 7",
                "OFFSET 0 ROWS FETCH NEXT 7 ROWS ONLY",
                "OFFSET 0 ROWS FETCH NEXT 7 ROWS ONLY"
            ]
        );
        let at = all.map(|e| row_at(e, 9));
        assert_eq!(
            at,
            [
                "LIMIT 1 OFFSET 9",
                "LIMIT 1 OFFSET 9",
                "OFFSET 9 ROWS FETCH NEXT 1 ROWS ONLY",
                "OFFSET 9 ROWS FETCH NEXT 1 ROWS ONLY"
            ]
        );
        let page = all.map(|e| page_limit(e, 5));
        assert_eq!(
            page,
            [
                "LIMIT 5",
                "LIMIT 5",
                "OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY",
                "FETCH FIRST 5 ROWS ONLY"
            ]
        );
    }

    #[test]
    fn counts_join_into_one_text_per_dialect() {
        let items = ["a".to_string(), "b".to_string()];
        assert_eq!(
            SqlEngine::ALL.map(|e| comma_joined(e, &items)),
            [
                "a::text || ',' || b::text",
                "CONCAT_WS(',', a, b)",
                "CAST(a AS varchar(max)) + ',' + CAST(b AS varchar(max))",
                "TO_CHAR(a) || ',' || TO_CHAR(b)",
            ]
        );
    }

    #[test]
    fn the_sampler_estimate_is_the_shared_one_where_there_is_one() {
        for (table, schema, name) in [("t", "DATABASE()", "t"), ("s.t", "'s'", "t")] {
            let mysql = format!(
                "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = '{name}'"
            );
            for engine in SqlEngine::ALL {
                let shared = crate::sql::row_estimate_sql(engine, table);
                assert_eq!(
                    sampler_estimate_sql(engine, table),
                    shared.or_else(|| Some(Statement::in_test(mysql.clone()))),
                    "{engine:?} {table}"
                );
            }
        }
    }

    #[test]
    fn only_sql_server_orders_a_uuid_otherwise_than_its_text() {
        assert_eq!(
            SqlEngine::ALL.map(|engine| uuid_byte_order(engine).is_sorted()),
            [true, true, false, true]
        );
    }

    #[test]
    fn only_postgres_reads_an_era_suffix() {
        assert_eq!(
            SqlEngine::ALL.map(before_year_one_suffix),
            [Some(" BC"), None, None, None]
        );
    }

    #[test]
    fn a_source_without_a_dialect_is_spelled_in_the_postgres_one() {
        assert_eq!(
            SourceType::ALL.map(spelled_dialect),
            [
                SqlEngine::Postgres,
                SqlEngine::Mysql,
                SqlEngine::Mssql,
                SqlEngine::Oracle,
                SqlEngine::Postgres
            ]
        );
    }

    #[test]
    fn only_mysql_and_oracle_bind_the_cursor() {
        let markers = SqlEngine::ALL.map(bind_marker);
        assert_eq!(markers, [None, Some("?"), None, Some(":1")]);
    }

    #[test]
    fn aliases_are_quoted_on_oracle_alone() {
        assert_eq!(alias(SqlEngine::Oracle, "_r"), "\"_r\"");
        assert_eq!(alias(SqlEngine::Mssql, "_r"), "_r");
        assert_eq!(derived(SqlEngine::Oracle, "_r"), "\"_r\"");
        assert_eq!(derived(SqlEngine::Postgres, "_r"), "AS _r");
    }
}
