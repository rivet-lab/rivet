//! Which tables a mined DDL statement takes rows from, or gives rows to, without row changes.

/// One lexical unit of a DDL statement: a bare word upper-cased, a quoted name as spelled, or a mark.
#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    Mark(char),
}

impl Token {
    /// The identifier this token spells, as the catalog stores it.
    fn name(&self) -> Option<&str> {
        match self {
            Token::Word(s) | Token::Quoted(s) => Some(s),
            Token::Mark(_) => None,
        }
    }
}

/// The statement's tokens, without comments and string literals.
fn tokens(sql: &str) -> Vec<Token> {
    let mut out = Vec::new();
    let mut rest = sql;
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        let after = chars.as_str();
        if let Some(comment) = rest.strip_prefix("/*") {
            rest = comment.split_once("*/").map_or("", |(_, t)| t);
        } else if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.split_once('\n').map_or("", |(_, t)| t);
        } else if c == '\'' {
            rest = after.split_once('\'').map_or("", |(_, t)| t);
        } else if c == '"' {
            let (name, tail) = after.split_once('"').unwrap_or((after, ""));
            out.push(Token::Quoted(name.to_string()));
            rest = tail;
        } else if c.is_alphanumeric() {
            let end = rest
                .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '$' | '#')))
                .unwrap_or(rest.len());
            let (word, tail) = rest.split_at_checked(end).unwrap_or((rest, ""));
            out.push(Token::Word(word.to_uppercase()));
            rest = tail;
        } else {
            if !c.is_whitespace() {
                out.push(Token::Mark(c));
            }
            rest = after;
        }
        chars = rest.chars();
    }
    out
}

/// Whether the tokens at `at` are exactly these bare words.
fn words_at(tokens: &[Token], at: usize, words: &[&str]) -> bool {
    words
        .iter()
        .zip(at..)
        .all(|(w, i)| matches!(tokens.get(i), Some(Token::Word(t)) if t == w))
}

/// A table a statement names: its schema when spelled, and its name.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Named {
    pub(crate) schema: Option<String>,
    pub(crate) table: String,
}

/// The table name that starts at `at`.
fn named_at(tokens: &[Token], at: usize) -> Option<Named> {
    let first = tokens.get(at)?.name()?.to_string();
    let second = match tokens.get(at.saturating_add(1)) {
        Some(Token::Mark('.')) => tokens.get(at.saturating_add(2)).and_then(Token::name),
        Some(_) | None => None,
    };
    Some(match second {
        Some(table) => Named {
            schema: Some(first),
            table: table.to_string(),
        },
        None => Named {
            schema: None,
            table: first,
        },
    })
}

/// A statement that changes which rows a table holds and writes no row change for them.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowMove {
    /// The tables the statement names; empty when it names none this reader can read.
    pub(crate) tables: Vec<Named>,
    /// Whether it also reaches the tables that reference the first one.
    pub(crate) reaches_children: bool,
    /// Whether it says `CASCADE`.
    pub(crate) cascade: bool,
    /// Whether it is a `TRUNCATE`, of a table or of a partition.
    pub(crate) truncate: bool,
}

/// Whether the statement drops a cluster with its tables, none of which it or LogMiner names.
fn drops_cluster(tokens: &[Token]) -> bool {
    words_at(tokens, 0, &["DROP", "CLUSTER"])
        && (0..tokens.len()).any(|i| words_at(tokens, i, &["INCLUDING", "TABLES"]))
}

/// Remembers a cluster dropped with its tables, so a table created after it is known to replace one.
#[derive(Debug, Default)]
pub(crate) struct DdlReader {
    cluster_dropped: bool,
}

impl DdlReader {
    /// [`row_move`] of the next statement in commit order, a table created again after its cluster was dropped included.
    pub(crate) fn read(&mut self, sql: &str) -> Option<RowMove> {
        let t = tokens(sql);
        self.cluster_dropped |= drops_cluster(&t);
        if self.cluster_dropped && words_at(&t, 0, &["CREATE", "TABLE"]) {
            return Some(RowMove {
                tables: Vec::new(),
                reaches_children: false,
                cascade: false,
                truncate: false,
            });
        }
        row_move(sql)
    }
}

/// The row move `sql` makes, or `None` for a DDL that leaves every table's rows as they were.
pub(crate) fn row_move(sql: &str) -> Option<RowMove> {
    let t = tokens(sql);
    let partition = |i: usize| {
        ["PARTITION", "PARTITIONS", "SUBPARTITION", "SUBPARTITIONS"]
            .iter()
            .any(|p| words_at(&t, i, &[p]))
    };
    let find = |words: &[&str]| (0..t.len()).find(|&i| words_at(&t, i, words));
    let on_partition = |word: &str| {
        (0..t.len()).any(|i| words_at(&t, i, &[word]) && partition(i.saturating_add(1)))
    };
    let made = |at: usize, other: Option<usize>, reaches_children: bool, truncate: bool| {
        Some(RowMove {
            tables: [Some(at), other]
                .into_iter()
                .flatten()
                .filter_map(|at| named_at(&t, at))
                .collect(),
            reaches_children,
            cascade: find(&["CASCADE"]).is_some(),
            truncate,
        })
    };
    if words_at(&t, 0, &["TRUNCATE"]) {
        return made(2, None, true, true);
    }
    if words_at(&t, 0, &["DROP", "TABLE"]) {
        let named = if words_at(&t, 2, &["IF", "EXISTS"]) {
            4
        } else {
            2
        };
        return made(named, None, false, false);
    }
    if drops_cluster(&t) {
        return made(2, None, true, false);
    }
    let to_recycle_bin = |to: usize| {
        t.get(to)
            .and_then(Token::name)
            .is_some_and(|n| n.starts_with("BIN$"))
    };
    if words_at(&t, 0, &["RENAME"]) {
        return made(1, None, false, false);
    }
    if !words_at(&t, 0, &["ALTER", "TABLE"]) {
        return None;
    }
    if on_partition("TRUNCATE") {
        return made(2, None, true, true);
    }
    if on_partition("DROP") {
        return made(2, None, true, false);
    }
    if on_partition("EXCHANGE") {
        return made(
            2,
            find(&["WITH", "TABLE"]).map(|i| i.saturating_add(2)),
            true,
            false,
        );
    }
    if find(&["INCLUDING", "ROWS"]).is_some() {
        return made(2, None, true, false);
    }
    let renamed = find(&["RENAME", "TO"]).filter(|&i| !to_recycle_bin(i.saturating_add(2)));
    renamed.and_then(|_| made(2, None, false, false))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tables a statement moves rows of, `schema.table` or `table`, with its flags.
    fn told(sql: &str) -> Option<(Vec<String>, bool, bool, bool)> {
        row_move(sql).map(|m| {
            let tables = m
                .tables
                .into_iter()
                .map(|n| match n.schema {
                    Some(s) => format!("{s}.{}", n.table),
                    None => n.table,
                })
                .collect();
            (tables, m.reaches_children, m.cascade, m.truncate)
        })
    }

    #[test]
    fn a_statement_that_moves_rows_without_row_changes_names_its_tables() {
        let cases: [(&str, &[&str], bool, bool, bool); 21] = [
            ("TRUNCATE TABLE ptrunc;", &["PTRUNC"], true, false, true),
            (
                "truncate table   \"RIVET\".\"pTrunc2\" drop storage;",
                &["RIVET.pTrunc2"],
                true,
                false,
                true,
            ),
            (
                "  /* nightly */ -- reset\n TRUNCATE TABLE t REUSE STORAGE",
                &["T"],
                true,
                false,
                true,
            ),
            ("TRUNCATE TABLE a.t CASCADE;", &["A.T"], true, true, true),
            (
                "ALTER TABLE t TRUNCATE PARTITION p1;",
                &["T"],
                true,
                false,
                true,
            ),
            (
                "alter table t truncate subpartition sp1 update indexes",
                &["T"],
                true,
                false,
                true,
            ),
            (
                "ALTER TABLE t TRUNCATE PARTITIONS p1, p2 CASCADE",
                &["T"],
                true,
                true,
                true,
            ),
            (
                "ALTER TABLE t DROP PARTITION p1 UPDATE INDEXES",
                &["T"],
                true,
                false,
                false,
            ),
            (
                "ALTER TABLE t DROP SUBPARTITIONS s1, s2",
                &["T"],
                true,
                false,
                false,
            ),
            (
                "ALTER TABLE a.t EXCHANGE PARTITION FOR (5) WITH TABLE b.\"Stage\" INCLUDING INDEXES",
                &["A.T", "B.Stage"],
                true,
                false,
                false,
            ),
            (
                "ALTER TABLE t EXCHANGE/**/SUBPARTITION s1 WITH TABLE x",
                &["T", "X"],
                true,
                false,
                false,
            ),
            (
                "ALTER TABLE t MOVE INCLUDING ROWS WHERE id <= 10",
                &["T"],
                true,
                false,
                false,
            ),
            (
                "ALTER TABLE t MERGE PARTITIONS p1, p2 INCLUDING ROWS WHERE id > 1",
                &["T"],
                true,
                false,
                false,
            ),
            ("DROP TABLE dpar PURGE;", &["DPAR"], false, false, false),
            (
                "DROP TABLE DPAR AS \"BIN$Y2SDeb33Dh/gYwUAEqz7ag==$0\" ;",
                &["DPAR"],
                false,
                false,
                false,
            ),
            (
                "drop table \"DUSR\".\"DPAR\" cascade constraints purge force;",
                &["DUSR.DPAR"],
                false,
                true,
                false,
            ),
            ("DROP TABLE IF EXISTS a.t", &["A.T"], false, false, false),
            ("RENAME DPAR TO DOLD;", &["DPAR"], false, false, false),
            (
                "ALTER TABLE a.t RENAME TO t_old",
                &["A.T"],
                false,
                false,
                false,
            ),
            ("TRUNCATE CLUSTER c", &["C"], true, false, true),
            ("TRUNCATE", &[], true, false, true),
        ];
        for (sql, tables, children, cascade, truncate) in cases {
            let want = tables.iter().map(|t| t.to_string()).collect();
            assert_eq!(
                told(sql),
                Some((want, children, cascade, truncate)),
                "{sql}"
            );
        }
    }

    #[test]
    fn a_table_created_after_its_cluster_was_dropped_replaces_it() {
        let made = "CREATE TABLE t (id NUMBER)";
        let mut reader = DdlReader::default();
        assert_eq!(reader.read(made), None);
        assert_eq!(reader.read("DROP CLUSTER c"), None);
        assert_eq!(reader.read(made), None);
        let dropped = reader.read("DROP CLUSTER s.c INCLUDING TABLES CASCADE CONSTRAINTS");
        assert_eq!(
            dropped.map(|m| (m.tables, m.reaches_children)),
            Some((
                vec![Named {
                    schema: Some("S".into()),
                    table: "C".into()
                }],
                true
            ))
        );
        assert!(reader.read(made).is_some_and(|m| m.tables.is_empty()));
        assert_eq!(reader.read("CREATE INDEX i ON t (id)"), None);
    }

    #[test]
    fn a_statement_that_leaves_every_row_moves_none() {
        for sql in [
            "",
            "CREATE TABLE truncate_log (id NUMBER)",
            "ALTER TABLE ptrunc ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;",
            "ALTER TABLE t ADD (truncate NUMBER)",
            "ALTER TABLE t ADD (note VARCHAR2(40) DEFAULT 'TRUNCATE PARTITION p1')",
            "ALTER TABLE t DROP COLUMN partition",
            "ALTER TABLE t DROP (\"PARTITION\")",
            "ALTER TABLE t MOVE",
            "ALTER TABLE t MOVE PARTITION p1 UPDATE INDEXES",
            "ALTER TABLE t SPLIT PARTITION p1 AT (5) INTO (PARTITION a, PARTITION b)",
            "ALTER TABLE t COALESCE PARTITION",
            "ALTER TABLE t SHRINK SPACE CASCADE",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t RENAME PARTITION p1 TO p2",
            "ALTER TABLE \"RIVET\".\"T\" RENAME CONSTRAINT \"C\" TO \"BIN$a==$0\"",
            "ALTER TABLE \"RIVET\".\"T\" RENAME TO \"BIN$Y2SDeb33Dh/gYwUAEqz7ag==$0\" ;",
            "FLASHBACK TABLE \"BIN$Y2SDrCOHDr/gYwUAEqweVg==$0\" TO BEFORE DROP;",
            "COMMENT ON TABLE t IS 'TRUNCATE PARTITION nightly'",
            "CREATE UNIQUE INDEX \"RIVET\".\"SYS_C1\" on \"RIVET\".\"T\"(\"ID\")",
            "DROP INDEX i",
        ] {
            assert_eq!(told(sql), None, "{sql}");
        }
    }
}
