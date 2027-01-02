//! The dialect facts the four SQL engines share, keyed by [`SqlEngine`]: identifier quoting, derived-table aliases, the "first N rows" spellings, value literals and the source clock, the cursor bind marker, the count and row-estimate shapes, the uuid order and the era suffix, and the floors of the memory cap.

use crate::engine::SourceType;
use crate::sql::NamePart;
use crate::sql::lexis::Lexis;
use crate::sql::statement::Statement;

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

    /// The text of a key that is the whole number zero: MySQL reads `0` as the year 2000 beside a YEAR, and `0000` as zero beside every number.
    pub fn zero_key(self) -> &'static str {
        match self {
            Self::Mysql => seeded!("mysql-year-zero-read-as-2000", "0", "0000"),
            Self::Postgres | Self::Mssql | Self::Oracle => "0",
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

/// The right-hand side of a second compare with the cursor beside the one that binds it: the same marker where a bind value fills every one, `None` where the cursor is spelled again.
pub(crate) fn bound_again(engine: SqlEngine) -> Option<&'static str> {
    match engine {
        SqlEngine::Mysql => bind_marker(engine),
        SqlEngine::Postgres | SqlEngine::Mssql | SqlEngine::Oracle => None,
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

/// One row, `yes` where this engine compares the text in `column` of `query` the same in lower, upper and mixed case of a uuid's letters, read from no row.
pub fn uuid_text_in_any_case_sql(engine: SqlEngine, column: &str, query: &str) -> String {
    let (mixed, lower) = hex_pairs_in_every_case();
    let (one, held) = (derived(engine, "_rivet_one"), derived(engine, "_rivet_q"));
    let column = format!(
        "{}.{}",
        alias(engine, "_rivet_q"),
        quote_ident(engine, column)
    );
    let text = match engine {
        SqlEngine::Mssql => format!("CAST({column} AS NVARCHAR(400))"),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => column,
    };
    format!(
        "SELECT CASE WHEN COALESCE({text}, '{mixed}') = '{lower}' THEN 'yes' ELSE 'no' END \
         FROM (SELECT 1 AS one) {one} LEFT JOIN ({query}) {held} ON 1 = 0"
    )
}

/// The bytes in `column` as hex text, never NULL to this engine's catalog, as an operator writes it in `query:`.
pub fn bytes_as_hex(engine: SqlEngine, column: &str) -> String {
    match engine {
        SqlEngine::Postgres => format!("encode({column}, 'hex')"),
        SqlEngine::Mysql => format!("COALESCE(HEX({column}), '')"),
        SqlEngine::Mssql => format!("ISNULL(CONVERT(VARCHAR(64), {column}, 2), '')"),
        SqlEngine::Oracle => format!("RAWTOHEX({column})"),
    }
}

/// `name` as this engine stores it when a statement writes it without quotes.
pub fn unquoted(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Postgres => name.to_lowercase(),
        SqlEngine::Oracle => name.to_uppercase(),
        SqlEngine::Mysql | SqlEngine::Mssql => name.to_string(),
    }
}

/// Every pair of hex letters with one or both in upper case, and the same text in lower case: a language that sorts two letters as one shows here.
fn hex_pairs_in_every_case() -> (String, String) {
    let letters = || 'a'..='f';
    let pairs: Vec<String> = letters()
        .flat_map(|a| {
            letters().map(move |b| (a, b, a.to_ascii_uppercase(), b.to_ascii_uppercase()))
        })
        .map(|(a, b, x, y)| format!("{x}{y}0{x}{b}1{a}{y}2"))
        .collect();
    let mixed = pairs.concat();
    let lower = mixed.to_ascii_lowercase();
    (mixed, lower)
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

/// The condition that `key`, a column of `base_query`, holds `day` or a later one: a text key is compared with the ISO text of the day, any other with the day, whatever date settings the session has.
pub(crate) fn from_day(
    engine: SqlEngine,
    key: &str,
    base_query: &str,
    day: chrono::NaiveDate,
) -> String {
    let literal = day_literal(engine, key, base_query, day);
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => {
            format!("{key} >= {literal}")
        }
        SqlEngine::Mssql => format!(
            "{key} >= ' {}' AND {key} >= {literal}",
            day.format("%Y%m%d")
        ),
    }
}

/// The condition that `key`, a column of `base_query`, holds a day before `day`, compared as [`from_day`] compares it.
pub(crate) fn before_day(
    engine: SqlEngine,
    key: &str,
    base_query: &str,
    day: chrono::NaiveDate,
) -> String {
    let literal = day_literal(engine, key, base_query, day);
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => {
            format!("{key} < {literal}")
        }
        SqlEngine::Mssql => format!("{key} <= '{}' AND {key} < {literal}", day.format("%Y%m%d")),
    }
}

/// The condition that `key`, a column of `base_query`, lies in a window that opens with `day`: as [`from_day`], and on Oracle with an instant, which reads a text key as one.
pub(crate) fn since_day(
    engine: SqlEngine,
    key: &str,
    base_query: &str,
    day: chrono::NaiveDate,
) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => {
            from_day(engine, key, base_query, day)
        }
        SqlEngine::Oracle => format!("{key} >= TIMESTAMP '{} 00:00:00'", day.format("%Y-%m-%d")),
    }
}

/// Whether [`since_day`] has the server read a text key as a time in its own format, so a text in another one stops the read.
pub fn window_reads_text_as_time(engine: SqlEngine) -> bool {
    match engine {
        SqlEngine::Oracle => true,
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => false,
    }
}

/// `day` as the literal a key column of `base_query` is compared with: SQL Server reads `YYYYMMDD` under any `DATEFORMAT`, and its text key takes the ISO form.
fn day_literal(engine: SqlEngine, key: &str, base_query: &str, day: chrono::NaiveDate) -> String {
    let (iso, compact) = (day.format("%Y-%m-%d"), day.format("%Y%m%d"));
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => format!("'{iso}'"),
        SqlEngine::Mssql if seeded!("mssql-day-compared-as-text", true, false) => {
            format!("'{compact}'")
        }
        SqlEngine::Mssql => mssql_as_key(&format!("CAST('{compact}' AS DATE)"), base_query, key),
    }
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

/// What the catalog says `relation`, whose names are `parts`, is: `I` for a table with a whole, usable index that sorts `column` as the server does, `T` for any other table, no row for anything else, nor without `column` for a MySQL table of large values, which its derived rows would copy; `None` on Oracle, whose windows are not compared as text.
pub(crate) fn table_kind_sql(
    engine: SqlEngine,
    relation: &str,
    parts: &[NamePart],
    column: Option<&NamePart>,
) -> Option<Statement> {
    let kind = |sorted: Option<String>| match sorted {
        Some(exists) => format!("CASE WHEN EXISTS ({exists}) THEN 'I' ELSE 'T' END"),
        None => "'T'".to_string(),
    };
    Some(Statement::spelled(match engine {
        SqlEngine::Postgres => {
            let sorted = column.map(|c| {
                let name = match c.quoted {
                    true => c.name.clone(),
                    false => c.name.to_ascii_lowercase(),
                };
                format!(
                    "SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                     JOIN pg_class x ON x.oid = i.indexrelid JOIN pg_am m ON m.oid = x.relam \
                     JOIN pg_opclass o ON o.oid = i.indclass[0] \
                     WHERE i.indrelid = c.oid AND a.attname = {} AND i.indisvalid AND i.indpred IS NULL \
                     AND m.amname = 'btree' AND o.opcdefault AND i.indcollation[0] = a.attcollation",
                    escape_pg_literal(&name)
                )
            });
            format!(
                "SELECT {} FROM pg_class c WHERE c.oid = to_regclass({}) AND c.relkind IN ('r', 'p', 'm') AND NOT c.relrowsecurity",
                kind(sorted),
                escape_pg_literal(relation)
            )
        }
        SqlEngine::Mysql => {
            let (table, schema) = parts.split_last()?;
            let schema = schema.last().map_or_else(
                || "DATABASE()".to_string(),
                |s| escape_mysql_literal(&s.name),
            );
            let sorted = column.map(|c| {
                format!(
                    "SELECT 1 FROM information_schema.STATISTICS s WHERE s.TABLE_SCHEMA = t.TABLE_SCHEMA \
                     AND s.TABLE_NAME = t.TABLE_NAME AND s.COLUMN_NAME = {} AND s.SEQ_IN_INDEX = 1 \
                     AND s.INDEX_TYPE = 'BTREE' AND s.SUB_PART IS NULL /*!80000 AND s.IS_VISIBLE = 'YES' */",
                    escape_mysql_literal(&c.name)
                )
            });
            let copied = match column {
                Some(_) => "",
                None => {
                    " AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS l WHERE l.TABLE_SCHEMA = t.TABLE_SCHEMA \
                     AND l.TABLE_NAME = t.TABLE_NAME \
                     AND l.DATA_TYPE IN ('mediumblob', 'longblob', 'mediumtext', 'longtext', 'json'))"
                }
            };
            format!(
                "SELECT {} FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA = {schema} AND t.TABLE_NAME = {} AND t.TABLE_TYPE = 'BASE TABLE'{copied}",
                kind(sorted),
                escape_mysql_literal(&table.name)
            )
        }
        SqlEngine::Mssql => {
            let sorted = column.map(|c| {
                format!(
                    "SELECT 1 FROM sys.indexes i JOIN sys.index_columns k ON k.object_id = i.object_id AND k.index_id = i.index_id \
                     JOIN sys.columns c ON c.object_id = k.object_id AND c.column_id = k.column_id \
                     WHERE i.object_id = t.object_id AND c.name = {} AND k.key_ordinal = 1 AND i.type IN (1, 2) \
                     AND i.is_disabled = 0 AND i.is_hypothetical = 0 AND i.has_filter = 0",
                    escape_mssql_literal(&c.name)
                )
            });
            format!(
                "SELECT {} FROM sys.tables t WHERE t.object_id = OBJECT_ID({})",
                kind(sorted),
                escape_mssql_literal(relation)
            )
        }
        SqlEngine::Oracle => return None,
    }))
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

/// A T-SQL literal of the key's own type: a timestamp stays as written for a text key, keeps 100 ns for a key that holds a millisecond, and 1 ms for a coarser one, a `DATETIME`.
fn mssql_cursor_literal(value: &str, base_query: &str, key_expr: &str) -> String {
    let Some(at) = instant_of(value) else {
        return mssql_text_literal(value, base_query, key_expr);
    };
    let fine = escape_mssql_literal(&iso_rounded(at, 7));
    if seeded!("mssql-datetime-seek-off-its-tick", true, false) {
        return format!("CAST({fine} AS DATETIME2(7))");
    }
    let millisecond = "CAST('2000-01-01T00:00:00.0010000' AS DATETIME2(7))";
    let kept = mssql_as_key(millisecond, base_query, key_expr);
    let literal = format!(
        "CASE WHEN DATALENGTH({kept}) > 10 THEN {} \
         WHEN TRY_CAST({kept} AS DATETIME2(7)) = {millisecond} THEN {fine} ELSE {} END",
        escape_mssql_literal(value),
        escape_mssql_literal(&iso_rounded(at, 3)),
    );
    mssql_as_key(&literal, base_query, key_expr)
}

/// A constant at or below the literal of `value` where that literal is no constant, so the server still estimates the seek: the value cut to the millisecond, lower as text and as an instant.
fn mssql_seek_floor(value: &str) -> Option<String> {
    instant_of(value).filter(|_| value.contains('T'))?;
    Some(escape_mssql_literal(value.get(..23).unwrap_or(value)))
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
    use crate::sql::dialect::{
        SqlEngine, alias, before_year_one_suffix, bind_marker, bound_again, cap_floors,
        comma_joined, default_batch_rows, derived, escape_mysql_literal, escape_oracle_literal,
        escape_pg_literal, first_rows, mssql_cursor_literal, page_limit, quote_for_source,
        quote_ident, row_at, row_estimate_sql, sampler_estimate_sql, spelled_dialect,
    };
    use crate::sql::dialect::{bytes_as_hex, unquoted, uuid_byte_order, uuid_text_in_any_case_sql};

    /// MySQL alone repeats its bind marker, whose every place is filled with the one cursor.
    #[test]
    fn mysql_alone_binds_the_cursor_again() {
        let again = SqlEngine::ALL.map(bound_again);
        assert_eq!(again, [None, Some("?"), None, None]);
    }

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

    /// Only a timestamp is read through the key's own type: any other ASCII value is a plain literal, which takes that type by itself.
    #[test]
    fn a_mssql_value_that_is_no_timestamp_stays_a_plain_literal() {
        for plain in ["250001", "2024-01-01", "10:00:00", "abc"] {
            assert_eq!(mssql(plain), format!("'{plain}'"));
            assert_eq!(SqlEngine::Mssql.seek_floor(plain), None, "{plain}");
        }
        assert_eq!(mssql("O'Brien"), "'O''Brien'");
    }

    /// A timestamp is sent as the key's own type holds it: as written for a text, to 100 ns or to 1 ms for an instant, those in the `DATEFORMAT`-independent `T` form.
    #[test]
    fn a_mssql_timestamp_is_sought_through_the_keys_own_type() {
        let of_key = |v: &str| {
            format!(
                "ISNULL((SELECT TOP 1 [k] FROM (SELECT * FROM t) AS _rivet_ty WHERE 1 = 0), {v})"
            )
        };
        let ms = "CAST('2000-01-01T00:00:00.0010000' AS DATETIME2(7))";
        let kept = of_key(ms);
        for (value, fine, coarse) in [
            (
                "2024-01-01 10:00:00.456667",
                "2024-01-01T10:00:00.4566670",
                "2024-01-01T10:00:00.457",
            ),
            (
                "2024-05-10T10:00:00",
                "2024-05-10T10:00:00.0000000",
                "2024-05-10T10:00:00.000",
            ),
            (
                "2024-01-01T10:00:00.125456789",
                "2024-01-01T10:00:00.1254568",
                "2024-01-01T10:00:00.125",
            ),
            (
                "9999-12-31T23:59:59.996667",
                "9999-12-31T23:59:59.9966670",
                "9999-12-31T23:59:59.997",
            ),
        ] {
            assert_eq!(
                mssql(value),
                of_key(&format!(
                    "CASE WHEN DATALENGTH({kept}) > 10 THEN '{value}' \
                     WHEN TRY_CAST({kept} AS DATETIME2(7)) = {ms} THEN '{fine}' ELSE '{coarse}' END"
                ))
            );
        }
    }

    /// The floor of a `T`-form timestamp is its own head, which is below it as text too; the space form, read by `DATEFORMAT`, and every other engine have none.
    #[test]
    fn a_mssql_timestamp_in_t_form_has_a_constant_floor() {
        let floor = |v: &str| SqlEngine::Mssql.seek_floor(v);
        let head = |v: &str| Some(format!("'{v}'"));
        let whole = "2024-01-01T10:00:00";
        assert_eq!(floor(whole), head(whole));
        assert_eq!(
            floor("2024-01-01T10:00:00.456667"),
            head("2024-01-01T10:00:00.456")
        );
        assert_eq!(floor("2024-01-01 10:00:00.456667"), None);
        for e in SqlEngine::ALL {
            assert_eq!(
                e.seek_floor(whole).is_some(),
                e == SqlEngine::Mssql,
                "{e:?}"
            );
        }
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

    /// Only Oracle reads the text of a window's column as a time.
    #[test]
    fn a_window_reads_text_as_a_time_on_oracle_alone() {
        let reads = SqlEngine::ALL.map(crate::sql::dialect::window_reads_text_as_time);
        assert_eq!(reads, [false, false, false, true]);
    }

    /// The second column a refusal spells is named as the engine stores an unquoted name.
    #[test]
    fn a_name_without_quotes_is_folded_as_the_engine_stores_it() {
        let folded = SqlEngine::ALL.map(|e| unquoted(e, "K_text"));
        assert_eq!(folded, ["k_text", "K_text", "K_text", "K_TEXT"]);
        assert_eq!(bytes_as_hex(SqlEngine::Oracle, "K"), "RAWTOHEX(K)");
    }

    /// The question about uuid text holds every pair of hex letters in every case and touches no row.
    #[test]
    fn uuid_text_is_asked_about_in_every_case_and_over_no_row() {
        for (engine, held) in [
            (
                SqlEngine::Mysql,
                "COALESCE(_rivet_q.`k`, 'AA0Aa1aA2AB0Ab1aB2",
            ),
            (
                SqlEngine::Mssql,
                "COALESCE(CAST(_rivet_q.[k] AS NVARCHAR(400)), 'AA0Aa1aA2AB0",
            ),
        ] {
            let sql = uuid_text_in_any_case_sql(engine, "k", "SELECT k FROM t");
            assert!(sql.contains(held), "{sql}");
            assert!(sql.contains("FF0Ff1fF2') = 'aa0aa1aa2ab0ab1ab2"), "{sql}");
            assert!(
                sql.ends_with("LEFT JOIN (SELECT k FROM t) AS _rivet_q ON 1 = 0"),
                "{sql}"
            );
        }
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
