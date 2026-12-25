//! Which statements naming a captured table a `columns_from: grants` stream reads on through: those that rename, drop, retype or hide no column and change no stored value.

use super::cdc::{significant, table_name_at, word_is};
use super::statement::{SqlMode, Tok};

/// The words that open an index or a constraint after `ADD`; the server reserves them all, so none is a bare column name.
const INDEX_WORDS: [&str; 5] = ["index", "key", "unique", "fulltext", "spatial"];

/// The column types whose nullable column without a default is NULL in every row the table already holds.
const NULL_BY_DEFAULT: [&str; 34] = [
    "tinyint",
    "smallint",
    "mediumint",
    "int",
    "integer",
    "bigint",
    "decimal",
    "numeric",
    "dec",
    "float",
    "double",
    "real",
    "bit",
    "bool",
    "boolean",
    "char",
    "varchar",
    "binary",
    "varbinary",
    "tinytext",
    "text",
    "mediumtext",
    "longtext",
    "tinyblob",
    "blob",
    "mediumblob",
    "longblob",
    "date",
    "time",
    "datetime",
    "year",
    "json",
    "enum",
    "set",
];

/// The table options that change no column and no row.
const OPTIONS: [&str; 9] = [
    "comment",
    "auto_increment",
    "algorithm",
    "lock",
    "row_format",
    "key_block_size",
    "stats_persistent",
    "stats_auto_recalc",
    "stats_sample_pages",
];

/// Whether every column keeps its name, its type and its stored values across the logged statement `raw`; `false` for anything not read in full.
pub(super) fn is_harmless(raw: &[u8], mode: SqlMode) -> bool {
    let Some(sql) = plain_text(raw) else {
        return false;
    };
    let toks = significant(sql, mode);
    let unread = |t: &Tok<'_>| matches!(t, Tok::Quoted { closed: false, .. } | Tok::Punct(';'));
    if toks.iter().any(unread) {
        return false;
    }
    if opens(&toks, &["alter", "table"]) {
        return table_name_at(&toks, 2)
            .and_then(|(_, _, end)| specs(toks.get(end..)?))
            .is_some_and(|all| {
                seeded!(
                    "column-grants-one-harmless-spec-passes-the-statement",
                    all.iter().any(|s| spec_is_harmless(s)),
                    all.into_iter().all(spec_is_harmless)
                )
            });
    }
    creates_index(&toks) || drops_index(&toks) || maintains_tables(&toks)
}

/// `raw` as text when the server lexes it exactly as `tokens` does in every client character set and `sql_mode`.
fn plain_text(raw: &[u8]) -> Option<&str> {
    let plain = |b: &u8| matches!(b, b'\t' | b'\n' | b'\r' | b' '..=b'~') && !b"\\\"#".contains(b);
    let sql = std::str::from_utf8(raw).ok()?;
    let executable = ["/*!", "/*+", "/*M", "--"];
    (raw.iter().all(plain) && !executable.iter().any(|m| sql.contains(m))).then_some(sql)
}

/// Whether `toks` starts with the unquoted `words`.
fn opens(toks: &[Tok<'_>], words: &[&str]) -> bool {
    words.iter().enumerate().all(|(i, w)| word_is(toks, i, w))
}

/// Whether the piece at `at` is one of the unquoted `words`.
fn is_one_of(toks: &[Tok<'_>], at: usize, words: &[&str]) -> bool {
    words.iter().any(|w| word_is(toks, at, w))
}

/// Whether the piece at `at` is an identifier, quoted or not.
fn is_name(toks: &[Tok<'_>], at: usize) -> bool {
    toks.get(at)
        .is_some_and(|t| matches!(t, Tok::Word(_)) || t.identifier().is_some())
}

/// Whether the piece at `at` names an index other than the primary key.
fn is_index_name(toks: &[Tok<'_>], at: usize) -> bool {
    let quoted_primary = toks
        .get(at)
        .and_then(Tok::identifier)
        .is_some_and(|n| n.eq_ignore_ascii_case("primary"));
    is_name(toks, at) && !quoted_primary && !word_is(toks, at, "primary")
}

/// The index past the parenthesised group that opens at `at`; `at` when none opens there, `None` when it never closes.
fn past_group(toks: &[Tok<'_>], at: usize) -> Option<usize> {
    if toks.get(at) != Some(&Tok::Punct('(')) {
        return Some(at);
    }
    let mut depth = 0usize;
    for (i, tok) in toks.iter().enumerate().skip(at) {
        if *tok == Tok::Punct('(') {
            depth = depth.saturating_add(1);
        } else if *tok == Tok::Punct(')') {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return i.checked_add(1);
            }
        }
    }
    None
}

/// The specifications of an `ALTER TABLE`, cut at the commas outside parentheses; `None` when the parentheses do not match.
fn specs<'t, 's>(toks: &'t [Tok<'s>]) -> Option<Vec<&'t [Tok<'s>]>> {
    let (mut out, mut from, mut at) = (Vec::new(), 0usize, 0usize);
    while let Some(tok) = toks.get(at) {
        if *tok == Tok::Punct(')') {
            return None;
        }
        if *tok == Tok::Punct(',') {
            out.push(toks.get(from..at)?);
            from = at.saturating_add(1);
        }
        at = past_group(toks, at)?.max(at.saturating_add(1));
    }
    out.push(toks.get(from..)?);
    Some(out)
}

/// Whether one specification of an `ALTER TABLE` is harmless.
fn spec_is_harmless(spec: &[Tok<'_>]) -> bool {
    adds_index(spec)
        || adds_null_column(spec)
        || drops_index_spec(spec)
        || changes_index(spec)
        || changes_default(spec)
        || sets_options(spec)
}

/// Whether `toks` holds the clause that repartitions the table, outside parentheses or in them.
fn repartitions(toks: &[Tok<'_>]) -> bool {
    (0..toks.len()).any(|i| is_one_of(toks, i, &["partition", "partitioning"]))
}

/// `ADD` of an index, a unique key or a check; not of a primary key, nor of a foreign key, whose cascades MySQL does not log.
fn adds_index(spec: &[Tok<'_>]) -> bool {
    if !word_is(spec, 0, "add") || repartitions(spec) {
        return false;
    }
    let kinds = ["unique", "check"];
    if word_is(spec, 1, "constraint") {
        return is_one_of(spec, 2, &kinds)
            || (!is_one_of(spec, 2, &["primary", "foreign"]) && is_one_of(spec, 3, &kinds));
    }
    is_one_of(spec, 1, &INDEX_WORDS) || word_is(spec, 1, "check")
}

/// `ADD [COLUMN]` of a nullable column without a default: every row the table holds reads NULL in it.
fn adds_null_column(spec: &[Tok<'_>]) -> bool {
    let name = if word_is(spec, 1, "column") { 2 } else { 1 };
    if !word_is(spec, 0, "add")
        || !is_name(spec, name)
        || !is_one_of(spec, name.saturating_add(1), &NULL_BY_DEFAULT)
    {
        return false;
    }
    let Some(mut at) = past_group(spec, name.saturating_add(2)) else {
        return false;
    };
    let single = [
        "unsigned",
        "signed",
        "zerofill",
        "precision",
        "null",
        "first",
    ];
    while at < spec.len() {
        at = at.saturating_add(if is_one_of(spec, at, &single) {
            1
        } else if (word_is(spec, at, "default") && word_is(spec, at.saturating_add(1), "null"))
            || (is_one_of(spec, at, &["charset", "collate", "after"])
                && is_name(spec, at.saturating_add(1)))
            || (word_is(spec, at, "comment") && is_text(spec, at.saturating_add(1)))
        {
            2
        } else if word_is(spec, at, "character")
            && word_is(spec, at.saturating_add(1), "set")
            && is_name(spec, at.saturating_add(2))
        {
            3
        } else {
            return false;
        });
    }
    true
}

/// Whether the piece at `at` is a string literal.
fn is_text(toks: &[Tok<'_>], at: usize) -> bool {
    matches!(toks.get(at), Some(Tok::Quoted { quote: '\'', .. }))
}

/// `DROP` of an index, a foreign key or a check; not of the primary key.
fn drops_index_spec(spec: &[Tok<'_>]) -> bool {
    let named = (opens(spec, &["drop", "foreign", "key"]) && is_name(spec, 3)).then_some(4);
    let named = named.or_else(|| {
        (word_is(spec, 0, "drop")
            && is_one_of(spec, 1, &["index", "key", "check"])
            && is_index_name(spec, 2))
        .then_some(3)
    });
    named == Some(spec.len())
}

/// `RENAME INDEX a TO b`, or `ALTER INDEX a VISIBLE | INVISIBLE`.
fn changes_index(spec: &[Tok<'_>]) -> bool {
    let renames = word_is(spec, 0, "rename")
        && is_one_of(spec, 1, &["index", "key"])
        && is_name(spec, 2)
        && word_is(spec, 3, "to")
        && is_name(spec, 4)
        && spec.len() == 5;
    renames
        || (opens(spec, &["alter", "index"])
            && is_name(spec, 2)
            && is_one_of(spec, 3, &["visible", "invisible"])
            && spec.len() == 4)
}

/// `ALTER [COLUMN] c SET DEFAULT v`, or `ALTER [COLUMN] c DROP DEFAULT`: only rows written later differ, and the log carries them whole.
fn changes_default(spec: &[Tok<'_>]) -> bool {
    let name = if word_is(spec, 1, "column") { 2 } else { 1 };
    word_is(spec, 0, "alter")
        && is_name(spec, name)
        && is_one_of(spec, name.saturating_add(1), &["set", "drop"])
        && word_is(spec, name.saturating_add(2), "default")
}

/// A run of table options, each read in full; an engine change only to InnoDB.
fn sets_options(spec: &[Tok<'_>]) -> bool {
    if opens(spec, &["force"]) && spec.len() == 1 {
        return true;
    }
    let mut at = 0;
    while at < spec.len() {
        let next = at.saturating_add(1);
        let value = next.saturating_add(usize::from(spec.get(next) == Some(&Tok::Punct('='))));
        let harmless = if word_is(spec, at, "engine") {
            word_is(spec, value, "innodb")
        } else {
            is_one_of(spec, at, &OPTIONS)
                && (is_text(spec, value) || matches!(spec.get(value), Some(Tok::Word(_))))
        };
        if !harmless {
            return false;
        }
        at = value.saturating_add(1);
    }
    !spec.is_empty()
}

/// `CREATE [UNIQUE | FULLTEXT | SPATIAL] INDEX`.
fn creates_index(toks: &[Tok<'_>]) -> bool {
    let index = if is_one_of(toks, 1, &["unique", "fulltext", "spatial"]) {
        2
    } else {
        1
    };
    word_is(toks, 0, "create") && word_is(toks, index, "index")
}

/// `DROP INDEX name ON table`; not of the primary key.
fn drops_index(toks: &[Tok<'_>]) -> bool {
    opens(toks, &["drop", "index"]) && is_index_name(toks, 2) && word_is(toks, 3, "on")
}

/// `ANALYZE TABLE` or `OPTIMIZE TABLE` with nothing but table names after it.
fn maintains_tables(toks: &[Tok<'_>]) -> bool {
    let table = if is_one_of(toks, 1, &["local", "no_write_to_binlog"]) {
        2
    } else {
        1
    };
    if !is_one_of(toks, 0, &["analyze", "optimize"]) || !word_is(toks, table, "table") {
        return false;
    }
    let mut at = table.saturating_add(1);
    while let Some((_, _, end)) = table_name_at(toks, at) {
        if end == toks.len() {
            return true;
        }
        if toks.get(end) != Some(&Tok::Punct(',')) {
            return false;
        }
        at = end.saturating_add(1);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> bool {
        is_harmless(sql.as_bytes(), SqlMode::default())
    }

    #[test]
    fn a_statement_that_touches_no_column_and_no_row_is_harmless() {
        for sql in [
            "ALTER TABLE t ADD INDEX ix (a)",
            "alter table `s`.`t` add key (a, b desc), algorithm=inplace, lock=none;",
            "ALTER TABLE t ADD INDEX ix ((lower(a)))",
            "ALTER TABLE t ADD UNIQUE (a)",
            "ALTER TABLE t ADD UNIQUE KEY u (a) COMMENT 'x, DROP COLUMN b'",
            "ALTER TABLE t ADD FULLTEXT INDEX f (a)",
            "ALTER TABLE t ADD SPATIAL INDEX f (a)",
            "ALTER TABLE t ADD CONSTRAINT u UNIQUE (a)",
            "ALTER TABLE t ADD CONSTRAINT UNIQUE (a)",
            "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)",
            "ALTER TABLE t ADD CHECK (a > 0)",
            "ALTER TABLE t DROP INDEX ix",
            "ALTER TABLE t DROP KEY `ix`",
            "ALTER TABLE t DROP FOREIGN KEY fk",
            "ALTER TABLE t DROP CHECK c",
            "ALTER TABLE t RENAME INDEX a TO b",
            "ALTER TABLE t RENAME KEY a TO b",
            "ALTER TABLE t ALTER INDEX a INVISIBLE",
            "ALTER TABLE t ALTER INDEX a VISIBLE",
            "ALTER TABLE t ALTER a SET DEFAULT 5",
            "ALTER TABLE t ALTER COLUMN a DROP DEFAULT",
            "ALTER TABLE t COMMENT = 'RENAME COLUMN a TO b'",
            "ALTER TABLE t COMMENT 'x' AUTO_INCREMENT = 100",
            "ALTER TABLE t ENGINE = InnoDB",
            "ALTER TABLE t FORCE",
            "/* app */ ALTER TABLE t /* x */ ADD INDEX (a)",
            "CREATE INDEX ix ON t (a)",
            "CREATE UNIQUE INDEX ix ON t (a)",
            "CREATE FULLTEXT INDEX ix ON t (a)",
            "CREATE SPATIAL INDEX ix ON t (a)",
            "DROP INDEX ix ON t",
            "ANALYZE TABLE t",
            "OPTIMIZE LOCAL TABLE s.t, u",
            "ANALYZE NO_WRITE_TO_BINLOG TABLE t",
        ] {
            assert!(read(sql), "{sql}");
        }
    }

    #[test]
    fn an_added_column_is_harmless_only_when_every_held_row_reads_null_in_it() {
        for sql in [
            "ALTER TABLE t ADD COLUMN c INT",
            "ALTER TABLE t ADD c VARCHAR(10) NULL",
            "ALTER TABLE t ADD `key` DECIMAL(10, 2) UNSIGNED ZEROFILL DEFAULT NULL AFTER a",
            "ALTER TABLE t ADD COLUMN c DOUBLE PRECISION SIGNED FIRST",
            "ALTER TABLE t ADD c ENUM('a','b') CHARACTER SET utf8mb4 COLLATE utf8mb4_bin COMMENT 'x'",
            "ALTER TABLE t ADD c TEXT CHARSET latin1, ADD INDEX (a)",
        ] {
            assert!(read(sql), "{sql}");
        }
        for sql in [
            "ALTER TABLE t ADD COLUMN c INT NOT NULL",
            "ALTER TABLE t ADD COLUMN c INT DEFAULT 5",
            "ALTER TABLE t ADD COLUMN c TIMESTAMP",
            "ALTER TABLE t ADD COLUMN c SERIAL",
            "ALTER TABLE t ADD COLUMN c INT AUTO_INCREMENT UNIQUE",
            "ALTER TABLE t ADD COLUMN c INT KEY",
            "ALTER TABLE t ADD COLUMN c INT AS (a + 1)",
            "ALTER TABLE t ADD COLUMN c INT GENERATED ALWAYS AS (a) STORED",
            "ALTER TABLE t ADD COLUMN c INT INVISIBLE",
            "ALTER TABLE t ADD COLUMN c INT COMMENT",
            "ALTER TABLE t ADD COLUMN c INT AFTER",
            "ALTER TABLE t ADD COLUMN c VARCHAR(5) CHARACTER latin1",
            "ALTER TABLE t ADD COLUMN c VARCHAR(5) CHARACTER SET",
            "ALTER TABLE t ADD COLUMN c VARCHAR(5",
            "ALTER TABLE t ADD COLUMN (c INT, d INT)",
            "ALTER TABLE t ADD COLUMN 'c' INT",
        ] {
            assert!(!read(sql), "{sql}");
        }
    }

    #[test]
    fn a_statement_that_can_change_a_column_a_row_or_the_key_is_not_harmless() {
        for sql in [
            "ALTER TABLE t",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t ADD INDEX (a), RENAME COLUMN a TO b",
            "ALTER TABLE t CHANGE a b INT",
            "ALTER TABLE t CHANGE a a INT",
            "ALTER TABLE t MODIFY a BIGINT",
            "ALTER TABLE t DROP COLUMN a",
            "ALTER TABLE t DROP a",
            "ALTER TABLE t RENAME TO u",
            "ALTER TABLE t RENAME INDEX a TO b c",
            "ALTER TABLE t RENAME INDEX a b c",
            "ALTER TABLE t ALTER COLUMN a SET INVISIBLE",
            "ALTER TABLE t ALTER INDEX a SET",
            "ALTER TABLE t ALTER INDEX a VISIBLE x",
            "ALTER TABLE t CONVERT TO CHARACTER SET latin1",
            "ALTER TABLE t ADD PRIMARY KEY (a)",
            "ALTER TABLE t ADD CONSTRAINT p PRIMARY KEY (a)",
            "ALTER TABLE t ADD CONSTRAINT PRIMARY KEY (a)",
            "ALTER TABLE t DROP PRIMARY KEY",
            "ALTER TABLE t DROP INDEX `PRIMARY`",
            "ALTER TABLE t DROP INDEX PRIMARY",
            "ALTER TABLE t DROP INDEX a b",
            "ALTER TABLE t DROP CONSTRAINT `PRIMARY`",
            "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES u (a) ON DELETE CASCADE",
            "ALTER TABLE t ADD CONSTRAINT f FOREIGN KEY (a) REFERENCES u (a)",
            "ALTER TABLE t TRUNCATE PARTITION p0",
            "ALTER TABLE t ADD INDEX (a) PARTITION BY HASH (a)",
            "ALTER TABLE t ADD INDEX (a) REMOVE PARTITIONING",
            "ALTER TABLE t ENGINE = BLACKHOLE",
            "ALTER TABLE t COMMENT = 'x' ENGINE = BLACKHOLE",
            "ALTER TABLE t COMMENT = 'x' UNION = (u)",
            "ALTER TABLE t COMMENT =",
            "ALTER TABLE t FORCE x",
            "ALTER TABLE t DISCARD TABLESPACE",
            "ALTER TABLE t ADD INDEX (a), ",
            "ALTER TABLE t ADD INDEX (a",
            "ALTER TABLE t ADD INDEX (a)), DROP COLUMN b",
            "ALTER IGNORE TABLE t ADD UNIQUE (a)",
            "ALTER VIEW t AS SELECT 1",
            "CREATE TABLE u LIKE t",
            "CREATE TABLE unique_index (a INT)",
            "DROP INDEX `PRIMARY` ON t",
            "DROP INDEX ix",
            "DROP TABLE t",
            "TRUNCATE TABLE t",
            "ANALYZE TABLE t UPDATE HISTOGRAM ON a",
            "ANALYZE TABLE t,",
            "REPAIR TABLE t",
            "GRANT SELECT ON t TO u",
            "",
        ] {
            assert!(!read(sql), "{sql}");
        }
    }

    #[test]
    fn text_the_server_may_lex_another_way_is_not_read() {
        for sql in [
            "/*!80000 ALTER TABLE t ADD INDEX (a) */",
            "ALTER TABLE t ADD INDEX (a) /*!, DROP COLUMN b */",
            "ALTER TABLE t ADD INDEX (a) /*M!100000 , DROP COLUMN b */",
            "ALTER TABLE t ADD INDEX (a) /*+ x */",
            "ALTER TABLE t ADD INDEX (a) -- x",
            "ALTER TABLE t ADD INDEX (a) # x",
            "ALTER TABLE t ADD INDEX (a); DROP TABLE t",
            "ALTER TABLE t COMMENT 'a\\', DROP COLUMN b, COMMENT 'c'",
            "ALTER TABLE t COMMENT \"a\"",
            "ALTER TABLE t COMMENT 'a",
            "ALTER TABLE t COMMENT '\u{e9}'",
            "ALTER TABLE t ADD\u{b}INDEX (a)",
            "ALTER TABLE t ADD INDEX (a)\0",
        ] {
            assert!(!read(sql), "{sql:?}");
        }
        assert!(!is_harmless(
            b"ALTER TABLE t COMMENT '\xe9'",
            SqlMode::default()
        ));
    }
}
