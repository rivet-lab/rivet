//! The tables of [`TableShape`] on each SQL engine, and the rows' own answer to what a catalog says of them.

use crate::common::SqlEngine;

rivet_core::enum_with_all! {
/// How a table comes to have, or to seem to have, a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableShape {
    /// A primary key the server enforces.
    Keyed,
    /// A key enforced in each of the tables one read returns the rows of, not across them.
    KeyOfOnePart,
    /// A key that is declared and switched off.
    KeyOff,
    /// A key the server enforces for new rows and never proved for the old ones.
    KeyUnproven,
    /// A unique index over some of the rows.
    UniqueOverSomeRows,
    /// A unique index over the start of a value.
    UniqueOverAPrefix,
    /// A unique index over an expression of the column.
    UniqueOverAnExpression,
    /// A unique index over a column that holds NULL.
    UniqueWithNulls,
    /// A unique index the column is only the first part of.
    UniqueWithAnother,
    /// NOT NULL enforced for new rows and never proved for the old ones.
    NotNullUnproven,
}
}

/// A table whose key column is `k`, and the table whose rows it gives beside its own, which is dropped first.
pub struct Shaped {
    pub table: String,
    _part: Option<Box<dyn std::any::Any>>,
    _table: Box<dyn std::any::Any>,
}

/// What makes a shape: the type and constraint of `k`, what follows `v` in the list of columns, and the statements over `{t}` before its rows and after them.
#[derive(Default)]
struct Recipe {
    key: &'static str,
    beside: &'static str,
    /// The statement that makes `{p}`, a table of the same columns, a part of `{t}`.
    part: Option<&'static str>,
    first: &'static [&'static str],
    rows: &'static [(Option<i64>, i64)],
    then: &'static [&'static str],
    /// A statement the server refuses at the end, leaving half of its work behind.
    stopped: Option<&'static str>,
}

const APART: &[(Option<i64>, i64)] = &[(Some(101), 1), (Some(102), 2)];
const REPEATED: &[(Option<i64>, i64)] = &[(Some(1), 1), (Some(1), 2)];
const WITH_NULL: &[(Option<i64>, i64)] = &[(Some(1), 1), (None, 2)];

/// Over `k NOT NULL` with a repeated value, the unique index `index`.
fn indexed(index: &'static [&'static str]) -> Option<Recipe> {
    Some(Recipe {
        key: "{int} NOT NULL",
        first: index,
        rows: REPEATED,
        ..Recipe::default()
    })
}

/// How `engine` comes to a key that is declared and switched off; `None` where it cannot be.
fn switched_off(engine: SqlEngine) -> Option<Recipe> {
    let (key, rows, first, stopped): (_, _, &[&str], _) = match engine {
        SqlEngine::Pg => (
            "{int} NOT NULL",
            REPEATED,
            &[],
            Some("CREATE UNIQUE INDEX CONCURRENTLY ON {t} (k)"),
        ),
        SqlEngine::Mysql => return None,
        SqlEngine::Mssql => (
            "{int} NOT NULL PRIMARY KEY NONCLUSTERED",
            REPEATED,
            &["ALTER INDEX ALL ON {t} DISABLE"],
            None,
        ),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (
            "{int} PRIMARY KEY DISABLE",
            &[(Some(1), 1), (Some(1), 2), (None, 3)],
            &[],
            None,
        ),
    };
    Some(Recipe {
        key,
        first,
        rows,
        stopped,
        ..Recipe::default()
    })
}

/// How `engine` comes to a key over rows it was never checked on; `None` where it cannot.
fn unproven(engine: SqlEngine) -> Option<Recipe> {
    match engine {
        SqlEngine::Pg => Some(Recipe {
            key: "{int} NOT NULL",
            beside: ") PARTITION BY RANGE (k",
            part: Some("ALTER TABLE {t} ATTACH PARTITION {p} DEFAULT"),
            rows: REPEATED,
            then: &["ALTER TABLE ONLY {t} ADD PRIMARY KEY (k)"],
            ..Recipe::default()
        }),
        SqlEngine::Mysql | SqlEngine::Mssql => None,
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => Some(Recipe {
            key: "{int}",
            first: &["CREATE INDEX {t}_i ON {t} (k)"],
            rows: REPEATED,
            then: &["ALTER TABLE {t} ADD PRIMARY KEY (k) USING INDEX {t}_i ENABLE NOVALIDATE"],
            ..Recipe::default()
        }),
    }
}

/// How `engine` makes `shape`; `None` where it has no such table.
fn recipe(engine: SqlEngine, shape: TableShape) -> Option<Recipe> {
    let whole = |key, beside, rows| {
        Some(Recipe {
            key,
            beside,
            rows,
            ..Recipe::default()
        })
    };
    match shape {
        TableShape::Keyed => whole("{int} PRIMARY KEY", "", APART),
        TableShape::UniqueWithNulls => whole("{int} UNIQUE", "", WITH_NULL),
        TableShape::UniqueWithAnother => whole("{int} NOT NULL", ", UNIQUE (k, v)", REPEATED),
        TableShape::KeyOff => switched_off(engine),
        TableShape::KeyUnproven => unproven(engine),
        TableShape::KeyOfOnePart => matches!(engine, SqlEngine::Pg).then(|| Recipe {
            key: "{int} PRIMARY KEY",
            part: Some("ALTER TABLE {p} INHERIT {t}"),
            rows: APART,
            ..Recipe::default()
        }),
        TableShape::UniqueOverSomeRows => match engine {
            SqlEngine::Pg | SqlEngine::Mssql => {
                indexed(&["CREATE UNIQUE INDEX {t}_i ON {t} (k) WHERE v > 1"])
            }
            SqlEngine::Mysql => None,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => None,
        },
        TableShape::UniqueOverAPrefix => match engine {
            SqlEngine::Mysql => whole("VARCHAR(20) NOT NULL", ", UNIQUE (k(3))", APART),
            SqlEngine::Pg | SqlEngine::Mssql => None,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => None,
        },
        TableShape::UniqueOverAnExpression => match engine {
            SqlEngine::Pg | SqlEngine::Mysql => {
                indexed(&["CREATE UNIQUE INDEX {t}_i ON {t} ((k + v))"])
            }
            SqlEngine::Mssql => indexed(&[
                "ALTER TABLE {t} ADD e AS (k + v)",
                "CREATE UNIQUE INDEX {t}_i ON {t} (e)",
            ]),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => indexed(&["CREATE UNIQUE INDEX {t}_i ON {t} (k + v)"]),
        },
        TableShape::NotNullUnproven => match engine {
            SqlEngine::Pg => None,
            SqlEngine::Mysql | SqlEngine::Mssql => None,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => Some(Recipe {
                key: "{int}",
                rows: WITH_NULL,
                then: &["ALTER TABLE {t} MODIFY (k NOT NULL ENABLE NOVALIDATE)"],
                ..Recipe::default()
            }),
        },
    }
}

impl SqlEngine {
    /// A fresh table of `shape`; `None` where the engine has none.
    pub fn shaped(self, shape: TableShape) -> Option<Shaped> {
        let made = recipe(self, shape)?;
        let int = self.range_int();
        let key = made.key.replace("{int}", int);
        let columns = format!("k {key}, v {int} NOT NULL");
        let (table, guard) = self.create("shape", &format!("{columns}{}", made.beside));
        let of = |sql: &str| sql.replace("{t}", &table);
        let part = made.part.map(|attach| {
            let (part, guard) = self.create("shape", &columns);
            self.exec(&of(attach).replace("{p}", &part));
            (part, guard)
        });
        made.first.iter().for_each(|sql| self.exec(&of(sql)));
        for (k, v) in made.rows {
            self.add_shaped(&table, *k, *v);
        }
        if let (Some((part, _)), TableShape::KeyOfOnePart) = (&part, shape) {
            for (k, v) in made.rows {
                self.add_shaped(part, *k, v + 10);
            }
        }
        made.then.iter().for_each(|sql| self.exec(&of(sql)));
        if let Some(sql) = made.stopped {
            crate::common::pg_connect()
                .batch_execute(&of(sql))
                .expect_err("the server refuses it");
        }
        Some(Shaped {
            table,
            _part: part.map(|(_, guard)| guard),
            _table: guard,
        })
    }

    /// One row of a shaped table.
    pub fn add_shaped(self, table: &str, k: Option<i64>, v: i64) {
        let k = k.map_or("NULL".to_string(), |k| k.to_string());
        self.insert_rows(table, "k, v", 1..=1, |_| format!("({k}, {v})"));
    }

    /// The one number `sql` selects, read by the test's own client.
    pub fn count(self, sql: &str) -> i64 {
        use mysql::prelude::Queryable as _;
        let text = |rows: Vec<String>| rows[0].parse().expect("a count");
        match self {
            SqlEngine::Mysql => crate::common::mysql_connect()
                .query_first(sql)
                .expect("mysql count")
                .expect("a row"),
            SqlEngine::Pg => crate::common::pg_connect()
                .query_one(sql, &[])
                .expect("pg count")
                .get(0),
            SqlEngine::Mssql => text(crate::common::mssql_query_strings(&format!(
                "SELECT CONVERT(varchar(20), n) FROM ({sql}) AS c(n)"
            ))),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let rows =
                    crate::common::ora_text_rows(&format!("SELECT TO_CHAR(({sql})) FROM dual"));
                text(rows.into_iter().flatten().flatten().collect())
            }
        }
    }
}
