//! The dialect facts the four SQL engines share, keyed by [`SqlEngine`]: identifier quoting, derived-table aliases, the "first N rows" spellings, the cursor bind marker, the text join of counts, the sampler's row estimate, the uuid order and the era suffix, and the floors of the memory cap.

use crate::engine::SourceType;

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
pub fn alias(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Oracle => format!("\"{name}\""),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => name.to_string(),
    }
}

/// A derived table's alias as declared after `FROM (...)`: `AS name`, or the bare quoted name on Oracle, which rejects `AS` before a table alias.
pub fn derived(engine: SqlEngine, name: &str) -> String {
    match engine {
        SqlEngine::Oracle => alias(engine, name),
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Mssql => format!("AS {name}"),
    }
}

/// "The first `n` rows" clause after an `ORDER BY`, in the form the keyset sampler writes.
pub fn first_rows(engine: SqlEngine, n: impl std::fmt::Display) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT {n}"),
        SqlEngine::Mssql | SqlEngine::Oracle => format!("OFFSET 0 ROWS FETCH NEXT {n} ROWS ONLY"),
    }
}

/// "The single row at offset `off`" clause after an `ORDER BY`.
pub fn row_at(engine: SqlEngine, off: i64) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT 1 OFFSET {off}"),
        SqlEngine::Mssql | SqlEngine::Oracle => format!("OFFSET {off} ROWS FETCH NEXT 1 ROWS ONLY"),
    }
}

/// "The first `limit` rows" clause of a keyset page; Oracle spells it `FETCH FIRST` here and `OFFSET 0 ROWS FETCH NEXT` in [`first_rows`].
pub fn page_limit(engine: SqlEngine, limit: usize) -> String {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => format!("LIMIT {limit}"),
        SqlEngine::Mssql => format!("OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"),
        SqlEngine::Oracle => format!("FETCH FIRST {limit} ROWS ONLY"),
    }
}

/// The marker a cursor value is bound through, or `None` when the engine reads it as an inline literal.
pub fn bind_marker(engine: SqlEngine) -> Option<&'static str> {
    match engine {
        SqlEngine::Mysql => Some("?"),
        SqlEngine::Oracle => Some(":1"),
        SqlEngine::Postgres | SqlEngine::Mssql => None,
    }
}

/// One text value that joins the numeric expressions `items` with commas.
pub fn comma_joined(engine: SqlEngine, items: &[String]) -> String {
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
pub fn sampler_estimate_sql(engine: SqlEngine, table: &str) -> Option<String> {
    match engine {
        SqlEngine::Mysql => {
            let (schema, name) = table
                .split_once('.')
                .map_or(("DATABASE()".to_string(), table), |(s, t)| {
                    (format!("'{s}'"), t)
                });
            Some(format!(
                "SELECT TABLE_ROWS FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = '{name}'"
            ))
        }
        SqlEngine::Postgres | SqlEngine::Mssql | SqlEngine::Oracle => {
            super::row_estimate_sql(engine, table)
        }
    }
}

/// Whether a uuid key is ordered as its text reads; SQL Server orders `uniqueidentifier` by its last bytes first.
pub fn orders_uuid_as_text(engine: SqlEngine) -> bool {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql | SqlEngine::Oracle => true,
        SqlEngine::Mssql => false,
    }
}

/// The era suffix a date literal before year 1 is read back with, or `None` when the engine reads no such literal.
pub fn before_year_one_suffix(engine: SqlEngine) -> Option<&'static str> {
    match engine {
        SqlEngine::Postgres => Some(" BC"),
        SqlEngine::Mysql | SqlEngine::Mssql | SqlEngine::Oracle => None,
    }
}

/// What the memory cap holds for one engine: the fewest rows a batch is cut to, the narrowest row width it divides by, and whether an unset budget means the default one.
pub struct CapFloors {
    pub rows: usize,
    pub arrow_row_bytes: usize,
    pub default_budget: bool,
}

/// The floors of `engine`'s memory cap: Oracle 1 row, MySQL and MSSQL the probe size, Postgres 100 rows with no width floor and no default budget (`work_mem` holds it).
pub fn cap_floors(engine: SqlEngine) -> CapFloors {
    let (rows, arrow_row_bytes, default_budget) = match engine {
        SqlEngine::Postgres => (100, 1, false),
        SqlEngine::Mysql => (PROBE_BATCH_SIZE, 64, true),
        SqlEngine::Mssql => (PROBE_BATCH_SIZE, 64, true),
        SqlEngine::Oracle => (1, 64, true),
    };
    CapFloors {
        rows,
        arrow_row_bytes,
        default_budget,
    }
}

/// How one engine spells a date and a timestamp literal so it parses them whatever the session's date settings are.
struct TemporalForm {
    date_format: &'static str,
    timestamp_format: &'static str,
    date_keyword: &'static str,
    timestamp_keyword: &'static str,
}

/// `engine`'s date and timestamp literal spelling: SQL Server reads `YYYYMMDD` and ISO `T` under any `DATEFORMAT`, Oracle needs the `DATE` / `TIMESTAMP` keyword under any NLS setting.
fn temporal_form(engine: SqlEngine) -> TemporalForm {
    match engine {
        SqlEngine::Postgres | SqlEngine::Mysql => TemporalForm {
            date_format: "%Y-%m-%d",
            timestamp_format: "%Y-%m-%d %H:%M:%S",
            date_keyword: "",
            timestamp_keyword: "",
        },
        SqlEngine::Mssql => TemporalForm {
            date_format: "%Y%m%d",
            timestamp_format: "%Y-%m-%dT%H:%M:%S",
            date_keyword: "",
            timestamp_keyword: "",
        },
        SqlEngine::Oracle => TemporalForm {
            date_format: "%Y-%m-%d",
            timestamp_format: "%Y-%m-%d %H:%M:%S",
            date_keyword: "DATE ",
            timestamp_keyword: "TIMESTAMP ",
        },
    }
}

/// The `strftime` form of a date `engine` parses unambiguously inside a plain quoted literal.
pub fn date_format(engine: SqlEngine) -> &'static str {
    temporal_form(engine).date_format
}

/// A date as a SQL literal `engine` parses regardless of session settings.
pub fn date_literal(engine: SqlEngine, date: chrono::NaiveDate) -> String {
    let form = temporal_form(engine);
    format!("{}'{}'", form.date_keyword, date.format(form.date_format))
}

/// A timestamp as a SQL literal `engine` parses regardless of session settings.
pub fn timestamp_literal(engine: SqlEngine, at: chrono::NaiveDateTime) -> String {
    let form = temporal_form(engine);
    format!(
        "{}'{}'",
        form.timestamp_keyword,
        at.format(form.timestamp_format)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_engine_names_its_own_cap_floors() {
        let floors = |e| {
            let f = cap_floors(e);
            (f.rows, f.arrow_row_bytes, f.default_budget)
        };
        assert_eq!(floors(SqlEngine::Postgres), (100, 1, false));
        assert_eq!(floors(SqlEngine::Mysql), (500, 64, true));
        assert_eq!(floors(SqlEngine::Mssql), (500, 64, true));
        assert_eq!(floors(SqlEngine::Oracle), (1, 64, true));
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
                    shared.or_else(|| Some(mysql.clone())),
                    "{engine:?} {table}"
                );
            }
        }
    }

    #[test]
    fn only_sql_server_orders_a_uuid_otherwise_than_its_text() {
        assert_eq!(
            SqlEngine::ALL.map(orders_uuid_as_text),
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
