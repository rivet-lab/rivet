//! Queries over one table put together from the parts of a `SELECT`, so that no list of queries is kept by hand, and the server's own count of the NULLs they return.

use crate::common::SqlEngine;

rivet_core::enum_with_all! {
/// What the query reads the table with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum From {
    Alone,
    Inner,
    Left,
    Right,
}
}

rivet_core::enum_with_all! {
/// What the cursor column is in the select list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cursor {
    Own,
    /// The column of the other side of the join.
    Joined,
    Expression,
    Subquery,
}
}

rivet_core::enum_with_all! {
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grouping {
    Not,
    By,
    Rollup,
}
}

rivet_core::enum_with_all! {
/// What the query ends with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Not,
    Filtered,
    UnionOfNull,
    /// Oracle's `MODEL`, whose rule adds a row.
    Model,
}
}

rivet_core::enum_with_all! {
/// How the export names the query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    AsIs,
    Distinct,
    Derived,
    With,
    View,
}
}

/// One query over a table `(id, c, d)` whose `c` is NOT NULL: each part that can make NULL of `c` does so for the rows past id 3 and for no other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MadeQuery {
    pub from: From,
    pub cursor: Cursor,
    pub grouping: Grouping,
    pub ending: Ending,
    pub read: Read,
}

impl MadeQuery {
    /// Every query the parts make that means something.
    pub fn all() -> Vec<Self> {
        let mut made = Vec::new();
        for from in From::ALL {
            for cursor in Cursor::ALL {
                for grouping in Grouping::ALL {
                    for ending in Ending::ALL {
                        for read in Read::ALL {
                            made.push(Self {
                                from,
                                cursor,
                                grouping,
                                ending,
                                read,
                            });
                        }
                    }
                }
            }
        }
        made.retain(|q| q.from != From::Alone || q.cursor != Cursor::Joined);
        made
    }

    /// The query of each part that makes NULL, with no other such part, sent as it is and read from a view.
    pub fn one_for_each_null() -> Vec<[Self; 2]> {
        let plain = Self {
            from: From::Alone,
            cursor: Cursor::Own,
            grouping: Grouping::Not,
            ending: Ending::Not,
            read: Read::AsIs,
        };
        [
            Self {
                from: From::Left,
                cursor: Cursor::Joined,
                ..plain
            },
            Self {
                cursor: Cursor::Expression,
                ..plain
            },
            Self {
                cursor: Cursor::Subquery,
                ..plain
            },
            Self {
                grouping: Grouping::Rollup,
                ..plain
            },
            Self {
                ending: Ending::UnionOfNull,
                ..plain
            },
        ]
        .map(|q| {
            [
                q,
                Self {
                    read: Read::View,
                    ..q
                },
            ]
        })
        .to_vec()
    }

    /// The select over `t` before it is read in any other way.
    fn select(self, engine: SqlEngine, t: &str) -> String {
        let from = match self.from {
            From::Alone => format!("{t} a"),
            From::Inner => format!("{t} a JOIN {t} b ON b.id = a.id"),
            From::Left => format!("{t} a LEFT JOIN {t} b ON b.id = a.id AND b.id < 4"),
            From::Right => format!("{t} b RIGHT JOIN {t} a ON b.id = a.id AND b.id < 4"),
        };
        let cursor = match self.cursor {
            Cursor::Own => "a.c".to_string(),
            Cursor::Joined => "b.c".to_string(),
            Cursor::Expression => "CASE WHEN a.id < 4 THEN a.c END".to_string(),
            Cursor::Subquery => {
                format!("(SELECT s.c FROM {t} s WHERE s.id = a.id AND s.id < 4)")
            }
        };
        let whole = |id: &str| match engine.folds_upper() {
            true => format!("CAST({id} AS NUMBER(18))"),
            false => id.to_string(),
        };
        let grouped = |by: &str, having: &str| {
            let (id, last) = (whole("MAX(a.id)"), "MAX(a.d) AS d");
            match self.cursor {
                Cursor::Own | Cursor::Joined => {
                    let by = by.replace("{c}", &cursor);
                    let having = having.replace("{c}", &cursor);
                    format!(
                        "SELECT {id} AS id, {cursor} AS c, {last} FROM {from} GROUP BY {by}{having}"
                    )
                }
                Cursor::Expression | Cursor::Subquery => {
                    let by = by.replace("{c}", "a.c");
                    let having = having.replace("{c}", "a.c");
                    format!(
                        "SELECT {id} AS id, a.c AS c, {last} FROM \
                         (SELECT a.id AS id, {cursor} AS c, a.d AS d FROM {from}) a GROUP BY {by}{having}"
                    )
                }
            }
        };
        match self.grouping {
            Grouping::Not => format!("SELECT a.id AS id, {cursor} AS c, a.d AS d FROM {from}"),
            Grouping::By => grouped("{c}", ""),
            Grouping::Rollup => grouped(
                match engine {
                    SqlEngine::Mysql => "{c} WITH ROLLUP",
                    SqlEngine::Pg | SqlEngine::Mssql => "ROLLUP ({c})",
                    #[cfg(feature = "oracle")]
                    SqlEngine::Oracle => "ROLLUP ({c})",
                },
                " HAVING {c} IS NOT NULL OR MAX(a.id) > 3",
            ),
        }
    }

    /// The query over `t`, and the view it reads with the statement that makes it; `None` where `engine` cannot read such a query as a derived table, which an export does.
    pub fn sql(self, engine: SqlEngine, t: &str) -> Option<(String, Option<String>)> {
        let select = self.select(engine, t);
        let whole = match self.ending {
            Ending::Not => select,
            Ending::Filtered => match self.grouping {
                Grouping::Not => format!("{select} WHERE a.id > 0"),
                Grouping::By | Grouping::Rollup => return None,
            },
            Ending::Model => {
                let alone = self.from == From::Alone && self.cursor == Cursor::Own;
                if !engine.folds_upper() || !alone || self.grouping != Grouping::Not {
                    return None;
                }
                format!(
                    "SELECT id, c, d FROM {t} WHERE id > 0 MODEL DIMENSION BY (id) MEASURES (c, d) \
                     RULES UPSERT ALL (c[999] = NULL, d[999] = d[1])"
                )
            }
            Ending::UnionOfNull => {
                let null = match engine.folds_upper() {
                    true => "CAST(NULL AS TIMESTAMP(6))",
                    false => "NULL",
                };
                format!("{select} UNION ALL SELECT u.id, {null}, u.d FROM {t} u WHERE u.id > 3")
            }
        };
        Some(match self.read {
            Read::AsIs => (whole, None),
            Read::Distinct => {
                let rest = whole.strip_prefix("SELECT ")?;
                (format!("SELECT DISTINCT {rest}"), None)
            }
            Read::Derived => (format!("SELECT r.id, r.c, r.d FROM ({whole}) r"), None),
            Read::With if matches!(engine, SqlEngine::Mssql) => return None,
            Read::With => (format!("WITH r AS ({whole}) SELECT id, c, d FROM r"), None),
            Read::View => (
                format!("SELECT * FROM {t}_v"),
                Some(format!("CREATE VIEW {t}_v AS {whole}")),
            ),
        })
    }
}

impl SqlEngine {
    /// The rows of `query` that hold NULL in `column`, counted by the server for the test's own client.
    pub fn nulls_in(self, query: &str, column: &str) -> i64 {
        use mysql::prelude::Queryable as _;
        let sql = format!("SELECT COUNT(*) AS n FROM ({query}) nulls_in WHERE {column} IS NULL");
        match self {
            SqlEngine::Pg => crate::common::pg_connect()
                .query_one(&sql, &[])
                .expect("pg count")
                .get(0),
            SqlEngine::Mysql => crate::common::mysql_connect()
                .query_first(&sql)
                .expect("mysql count")
                .expect("a row"),
            SqlEngine::Mssql => {
                let text = sql.replacen("COUNT(*)", "CONVERT(varchar(20), COUNT(*))", 1);
                crate::common::mssql_query_strings(&text)[0]
                    .parse()
                    .expect("a count")
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let text = sql.replacen("COUNT(*)", "TO_CHAR(COUNT(*))", 1);
                let rows = crate::common::ora_text_rows(&text);
                rows.concat()[0]
                    .as_deref()
                    .expect("a count")
                    .parse()
                    .expect("a count")
            }
        }
    }
}
