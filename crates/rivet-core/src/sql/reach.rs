//! A seek on the index of a column, where a query leaves it possible.

use crate::sql::dialect::{SqlEngine, index_of_column_sql, quote_ident};
use crate::sql::statement::Statement;
use crate::sql::{NamePart, bare_column_source, lone_relation, outer_relation};

/// A column of a query that reads every row of one relation and the column as it is, so an index of the relation serves it.
pub struct Indexed<'a> {
    engine: SqlEngine,
    relation: &'a str,
    parts: Vec<NamePart>,
    base: NamePart,
    column: &'a str,
}

impl<'a> Indexed<'a> {
    /// The relation's own column behind `column` of `query`; `None` when the query joins, filters, groups, cuts or computes, or names another database.
    pub fn of(engine: SqlEngine, query: &'a Statement, column: &'a str) -> Option<Self> {
        let query: &str = query;
        let (parts, rest) = lone_relation(query, false)?;
        let every_row = rest
            .trim_matches(|c: char| c.is_whitespace() || c == ';')
            .is_empty();
        if !every_row || parts.len() > 2 {
            return None;
        }
        Some(Self {
            engine,
            relation: query.get(outer_relation(query)?.1)?,
            parts,
            base: bare_column_source(query, column)?,
            column,
        })
    }

    /// The question to the catalog: a row when the relation is one plain table with a whole, usable index that sorts the column.
    pub fn index_sql(&self) -> Option<Statement> {
        index_of_column_sql(self.engine, self.relation, &self.parts, &self.base)
    }

    /// The column over every row of the table, for a seek on that index.
    pub fn rows(&self) -> Statement {
        let base = match self.base.quoted {
            true => quote_ident(self.engine, &self.base.name),
            false => self.base.name.clone(),
        };
        let out = quote_ident(self.engine, self.column);
        Statement::spelled(format!("SELECT {base} AS {out} FROM {}", self.relation))
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    use crate::sql::reach::Indexed;
    use crate::sql::statement::Statement;

    /// A query of every row of one table is asked over the table itself; any other is not asked about.
    #[test]
    fn only_every_row_of_one_table_is_asked() {
        let rows = |query: &str| {
            let query = Statement::in_test(query);
            Indexed::of(SqlEngine::Mssql, &query, "d").map(|i| i.rows().into_text())
        };
        for (query, want) in [
            (
                "SELECT id, x.at AS d FROM s.t x;",
                "SELECT at AS [d] FROM s.t",
            ),
            ("SELECT * FROM [T]", "SELECT [d] AS [d] FROM [T]"),
        ] {
            assert_eq!(rows(query).as_deref(), Some(want));
        }
        for query in [
            "SELECT d FROM t JOIN u ON u.id = t.id",
            "SELECT d FROM t WHERE a = 1",
            "SELECT d FROM t ORDER BY id OFFSET 5 ROWS",
            "SELECT TOP 5 d FROM t",
            "SELECT DISTINCT d FROM t",
            "SELECT lower(d) AS d FROM t",
            "WITH t AS (SELECT d FROM u) SELECT d FROM t WHERE 1 = 1",
            "SELECT d FROM a.b.t",
        ] {
            assert_eq!(rows(query), None, "{query}");
        }
    }

    /// The catalog is asked about the table and the base column, each as the query names it.
    #[test]
    fn the_catalog_is_asked_about_the_base_column() {
        let asked = |engine, query: &str| {
            let query = Statement::in_test(query);
            let found = Indexed::of(engine, &query, "d").unwrap().index_sql();
            found.map(Statement::into_text)
        };
        for (engine, query, named) in [
            (
                SqlEngine::Postgres,
                "SELECT At AS d FROM s.T",
                ["to_regclass(E's.T')", "= E'at'"],
            ),
            (
                SqlEngine::Postgres,
                "SELECT \"At\" AS d FROM s.T",
                ["to_regclass(E's.T')", "= E'At'"],
            ),
            (
                SqlEngine::Mysql,
                "SELECT At AS d FROM s.T",
                ["TABLE_SCHEMA = 's'", "= 'At'"],
            ),
            (
                SqlEngine::Mysql,
                "SELECT d FROM T",
                ["TABLE_SCHEMA = DATABASE()", "= 'd'"],
            ),
            (
                SqlEngine::Mssql,
                "SELECT At AS d FROM s.T",
                ["OBJECT_ID('s.T')", "= 'At'"],
            ),
        ] {
            let sql = asked(engine, query).unwrap();
            assert!(named.iter().all(|n| sql.contains(n)), "{sql}");
        }
        #[cfg(feature = "oracle")]
        assert_eq!(asked(SqlEngine::Oracle, "SELECT d FROM t"), None);
    }
}
