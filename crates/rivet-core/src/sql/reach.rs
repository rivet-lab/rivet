//! What may be asked of a text column before the read without one more pass over its table.

use crate::sql::dialect::{SqlEngine, quote_ident, table_kind_sql};
use crate::sql::statement::Statement;
use crate::sql::{
    NamePart, bare_column_source, ends_relation, lone_relation, outer_relation, relations_read,
    rows_of_one_relation, skip_blank,
};

/// Rows of the table [`Reach::head`] reads.
const HEAD: usize = 100;

/// The one relation a query reads, and the column of it that one of its output columns is.
pub struct Reach<'a> {
    engine: SqlEngine,
    before: &'a str,
    relation: &'a str,
    after: &'a str,
    parts: Vec<NamePart>,
    base: Option<NamePart>,
    column: &'a str,
}

impl<'a> Reach<'a> {
    /// The relation behind `column` of `query`; `None` when the query reads more than one, groups, or names another database.
    pub fn of(engine: SqlEngine, query: &'a Statement, column: &'a str) -> Option<Self> {
        let query: &str = query;
        let (parts, rest) = lone_relation(query, false)?;
        let (_, at) = outer_relation(query)?;
        if parts.len() > 2 || relations_read(query).len() != 1 || !rows_of_one_relation(query) {
            return None;
        }
        let every_row = rest
            .trim_matches(|c: char| c.is_whitespace() || c == ';')
            .is_empty();
        Some(Self {
            engine,
            before: query.get(..at.start)?,
            relation: query.get(at.clone())?,
            after: query.get(at.end..)?,
            parts,
            base: every_row
                .then(|| bare_column_source(query, column))
                .flatten(),
            column,
        })
    }

    /// The question what the relation is: `I` for a table with an index that sorts the column over every row the query reads, `T` for any other table, no row for a view.
    pub fn kind_sql(&self) -> Option<Statement> {
        table_kind_sql(self.engine, self.relation, &self.parts, self.base.as_ref())
    }

    /// The column alone under its output name, as a read of the relation spells it.
    fn bare(&self, base: &NamePart) -> String {
        let (base, out) = (
            spelled(self.engine, base),
            quote_ident(self.engine, self.column),
        );
        format!("{base} AS {out} FROM {}", self.relation)
    }

    /// The column over every row of the table, for a seek on the index that sorts it.
    pub fn every_row(&self) -> Option<Statement> {
        let base = self.base.as_ref()?;
        Some(Statement::spelled(format!("SELECT {}", self.bare(base))))
    }

    /// The query over the first [`HEAD`] rows of its table, as the server meets them.
    pub fn head(&self) -> Option<Statement> {
        let first = |body: &str| self.engine.select_first(HEAD, true, body);
        if let Some(base) = &self.base {
            return Some(Statement::spelled(first(&self.bare(base))));
        }
        let alias = match ends_relation(skip_blank(self.after)) {
            true => format!(" {}", spelled(self.engine, self.parts.last()?)),
            false => String::new(),
        };
        let rows = first(&format!("* FROM {}", self.relation));
        Some(Statement::spelled(format!(
            "{}({rows}){alias}{}",
            self.before, self.after
        )))
    }
}

/// `name` as the query spells it: a part it leaves bare stays bare.
fn spelled(engine: SqlEngine, name: &NamePart) -> String {
    match name.quoted {
        true => quote_ident(engine, &name.name),
        false => name.name.clone(),
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    use crate::sql::reach::Reach;
    use crate::sql::statement::Statement;

    /// What is asked about `d` of `query` on `engine`: every row, and the head.
    fn asked(engine: SqlEngine, query: &str) -> Option<(Option<String>, String)> {
        let query = Statement::in_test(query);
        let reach = Reach::of(engine, &query, "d")?;
        let every = reach.every_row().map(Statement::into_text);
        Some((every, reach.head()?.into_text()))
    }

    /// A query of one table is asked over the table itself or over its first rows; a join, a subquery, a group and another database are not asked about.
    #[test]
    fn only_one_table_is_asked_and_a_filter_keeps_to_its_first_rows() {
        let (pg, ms) = (SqlEngine::Postgres, SqlEngine::Mssql);
        let (every, head) = asked(pg, "SELECT id, x.at AS d FROM s.t x;").unwrap();
        assert_eq!(every.unwrap(), "SELECT at AS \"d\" FROM s.t");
        assert_eq!(head, "SELECT at AS \"d\" FROM s.t LIMIT 100");
        for (engine, query, want) in [
            (
                pg,
                "SELECT d FROM s.t WHERE t.a = 1",
                "SELECT d FROM (SELECT * FROM s.t LIMIT 100) t WHERE t.a = 1",
            ),
            (
                pg,
                "SELECT lower(d) AS d FROM \"T\" AS x",
                "SELECT lower(d) AS d FROM (SELECT * FROM \"T\" LIMIT 100) AS x",
            ),
            (
                ms,
                "SELECT d FROM [T] ORDER BY d",
                "SELECT d FROM (SELECT TOP (100) * FROM [T]) [T] ORDER BY d",
            ),
        ] {
            assert_eq!(asked(engine, query).unwrap(), (None, want.to_string()));
        }
        for query in [
            "SELECT d FROM t JOIN u ON u.id = t.id",
            "SELECT d FROM t WHERE id IN (SELECT id FROM u)",
            "SELECT (SELECT max(d) FROM u) AS d FROM t",
            "WITH t AS (SELECT d FROM u) SELECT d FROM t",
            "SELECT d FROM t GROUP BY d",
            "SELECT d FROM a.b.t",
            "SELECT 1 AS d",
        ] {
            assert!(asked(ms, query).is_none(), "{query}");
        }
    }

    /// The catalog is asked for an index only when the query reads every row of the bare column.
    #[test]
    fn an_index_counts_only_for_every_row_of_a_bare_column() {
        let kind = |engine, query: &str| {
            let query = Statement::in_test(query);
            let asked = Reach::of(engine, &query, "d").unwrap().kind_sql();
            asked.map(Statement::into_text)
        };
        for (engine, named) in [
            (SqlEngine::Postgres, ["to_regclass(E's.T')", "= E'at'"]),
            (SqlEngine::Mysql, ["TABLE_SCHEMA = 's'", "= 'At'"]),
            (SqlEngine::Mssql, ["OBJECT_ID('s.T')", "= 'At'"]),
        ] {
            let every = kind(engine, "SELECT At AS d FROM s.T").unwrap();
            assert!(named.iter().all(|n| every.contains(n)), "{every}");
            let some = kind(engine, "SELECT At AS d FROM s.T WHERE a = 1").unwrap();
            assert!(!some.contains(named[1]) && some.contains("'T'"), "{some}");
        }
        let some = kind(SqlEngine::Mysql, "SELECT d FROM t WHERE a = 1").unwrap();
        assert!(some.contains("'longblob'"), "{some}");
        let here = kind(SqlEngine::Mysql, "SELECT d FROM t").unwrap();
        assert!(!here.contains("'longblob'"), "{here}");
        assert!(here.contains("TABLE_SCHEMA = DATABASE()"), "{here}");
        #[cfg(feature = "oracle")]
        assert_eq!(kind(SqlEngine::Oracle, "SELECT d FROM t"), None);
    }
}
