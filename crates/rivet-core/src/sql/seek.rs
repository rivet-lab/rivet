//! The reads that find where an ordered key can be cut: a seek past a key, a window probed for how many rows it holds, a row percentile.

use crate::sql::dialect::{SqlEngine, derived, first_rows, quote_ident, row_at};
use crate::sql::statement::Statement;

/// Which side of a key's value a read keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySide {
    Past,
    From,
    UpTo,
    Below,
}

impl KeySide {
    /// The operator that keeps this side.
    fn operator(self) -> &'static str {
        match self {
            Self::Past => ">",
            Self::From => ">=",
            Self::UpTo => "<=",
            Self::Below => "<",
        }
    }
}

/// One end of the keys a read keeps: the side of `at` it keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyBound {
    pub side: KeySide,
    pub at: String,
}

impl KeyBound {
    /// The keys on `side` of `at`.
    pub fn new(side: KeySide, at: impl Into<String>) -> Self {
        Self {
            side,
            at: at.into(),
        }
    }
}

/// The reads of one key column over the rows of a query.
#[derive(Clone)]
pub struct KeySeeks<'a> {
    engine: SqlEngine,
    base: &'a Statement,
    key: String,
}

impl<'a> KeySeeks<'a> {
    /// The reads of `column` over the rows of `base`.
    pub fn of(engine: SqlEngine, base: &'a Statement, column: &str) -> Self {
        Self {
            engine,
            base,
            key: quote_ident(engine, column),
        }
    }

    /// The comparisons of the key with `bounds`.
    fn within(&self, bounds: &[KeyBound]) -> Vec<String> {
        let compare = |b: &KeyBound| {
            let at = self.engine.key_literal(&b.at, self.base, &self.key);
            format!("{} {} {at}", self.key, b.side.operator())
        };
        bounds.iter().map(compare).collect()
    }

    /// The keys inside `bounds` in key order, before a row clause.
    fn ordered(&self, bounds: &[KeyBound]) -> String {
        let k = &self.key;
        let mut preds = self.within(bounds);
        preds.push(format!("{k} IS NOT NULL"));
        format!(
            "SELECT {k} FROM ({}) {} WHERE {} ORDER BY {k}",
            self.base,
            derived(self.engine, "_rivet_pk"),
            preds.join(" AND ")
        )
    }

    /// The first key inside `bounds`.
    pub fn first(&self, bounds: &[KeyBound]) -> Statement {
        let row = first_rows(self.engine, 1);
        Statement::spelled(format!("{} {row}", self.ordered(bounds)))
    }

    /// The last key inside `bounds`.
    pub fn last(&self, bounds: &[KeyBound]) -> Statement {
        let row = [" DESC ", &first_rows(self.engine, 1)].concat();
        Statement::spelled(self.ordered(bounds) + &row)
    }

    /// The key `skipped` rows after the first one inside `bounds`.
    pub fn skipping(&self, bounds: &[KeyBound], skipped: i64) -> Statement {
        let row = row_at(self.engine, skipped);
        Statement::spelled(format!("{} {row}", self.ordered(bounds)))
    }

    /// How many keys are inside `bounds`, counted over at most `cap` of them.
    pub fn counted_to(&self, bounds: &[KeyBound], cap: i64) -> Statement {
        Statement::spelled(format!(
            "SELECT COUNT(*) FROM ({} {}) {}",
            self.ordered(bounds),
            first_rows(self.engine, cap),
            derived(self.engine, "_rivet_n")
        ))
    }

    /// `bounds` as the WHERE clause of a row percentile, empty without one.
    fn clause(&self, bounds: &[KeyBound]) -> String {
        match bounds.is_empty() {
            true => String::new(),
            false => format!("WHERE {}", self.within(bounds).join(" AND ")),
        }
    }

    /// How many rows are inside `bounds`.
    pub fn row_count(&self, bounds: &[KeyBound]) -> Statement {
        Statement::spelled(format!(
            "SELECT COUNT(*) FROM ({}) {} {}",
            self.base,
            derived(self.engine, "_rivet_pk_cnt"),
            self.clause(bounds)
        ))
    }

    /// The key of the row `offset` rows after the first one inside `bounds`.
    pub fn at_row(&self, bounds: &[KeyBound], offset: i64) -> Statement {
        let k = &self.key;
        Statement::spelled(format!(
            "SELECT {k} FROM ({}) {} {} ORDER BY {k} {}",
            self.base,
            derived(self.engine, "_rivet_pk"),
            self.clause(bounds),
            row_at(self.engine, offset)
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine;
    use crate::sql::seek::{KeyBound, KeySeeks, KeySide};
    use crate::sql::statement::Statement;

    /// Every read of a key names its literal, its derived table and its row clause as the dialect does.
    #[test]
    fn the_reads_of_a_key_are_spelled_per_dialect() {
        let base = Statement::in_test("SELECT * FROM t");
        let bounds = [
            KeyBound::new(KeySide::Past, "1"),
            KeyBound::new(KeySide::UpTo, "9"),
        ];
        let pg = KeySeeks::of(SqlEngine::Postgres, &base, "id");
        let window = "SELECT \"id\" FROM (SELECT * FROM t) AS _rivet_pk \
                      WHERE \"id\" > E'1' AND \"id\" <= E'9' AND \"id\" IS NOT NULL ORDER BY \"id\"";
        assert_eq!(pg.first(&bounds), format!("{window} LIMIT 1"));
        assert_eq!(pg.last(&bounds), format!("{window} DESC LIMIT 1"));
        assert_eq!(
            pg.skipping(&bounds, 200),
            format!("{window} LIMIT 1 OFFSET 200")
        );
        assert_eq!(
            pg.counted_to(&bounds, 200),
            format!("SELECT COUNT(*) FROM ({window} LIMIT 200) AS _rivet_n")
        );
        let my = KeySeeks::of(SqlEngine::Mysql, &base, "id");
        assert_eq!(
            my.row_count(&bounds),
            "SELECT COUNT(*) FROM (SELECT * FROM t) AS _rivet_pk_cnt WHERE `id` > '1' AND `id` <= '9'"
        );
        let ms = KeySeeks::of(SqlEngine::Mssql, &base, "id");
        let half = [
            KeyBound::new(KeySide::From, "1"),
            KeyBound::new(KeySide::Below, "9"),
        ];
        assert_eq!(
            ms.first(&half),
            "SELECT [id] FROM (SELECT * FROM t) AS _rivet_pk WHERE [id] >= '1' AND [id] < '9' \
             AND [id] IS NOT NULL ORDER BY [id] OFFSET 0 ROWS FETCH NEXT 1 ROWS ONLY"
        );
        let ora = KeySeeks::of(SqlEngine::Oracle, &base, "ID");
        assert_eq!(
            ora.at_row(&[], 250),
            "SELECT \"ID\" FROM (SELECT * FROM t) \"_rivet_pk\"  ORDER BY \"ID\" \
             OFFSET 250 ROWS FETCH NEXT 1 ROWS ONLY"
        );
    }
}
