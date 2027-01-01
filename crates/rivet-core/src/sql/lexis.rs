//! What only one engine reads as a comment or a string, taken out of a query before the engine-neutral readers of [`crate::sql`] scan it.

use crate::sql::dialect::SqlEngine;
use std::borrow::Cow;

/// The comments and strings of an engine that the shared readers do not know.
pub(crate) struct Lexis {
    /// `#` starts a comment, `--` starts one only before whitespace, and a backslash escapes in a string.
    pub(crate) mysql_text: bool,
    /// `E'…'` with backslash escapes, and `$tag$…$tag$`.
    pub(crate) postgres_strings: bool,
    /// `q'[…]'`.
    pub(crate) oracle_q_strings: bool,
    /// A `/* */` comment ends at its first `*/`.
    pub(crate) flat_comments: bool,
    /// `"…"` is a string, or may be one by a session setting.
    pub(crate) quoted_strings: bool,
    /// `[…]` is a name.
    pub(crate) bracket_names: bool,
    /// What a parameter starts with, where its name may begin with a digit.
    pub(crate) parameter_mark: &'static str,
}

/// `query` with every comment and string only `engine` knows replaced by a blank or an empty string, for a reader of the relations it names.
pub fn shared_text(engine: SqlEngine, query: &str) -> Cow<'_, str> {
    let lexis = engine.lexis();
    let mut out = String::new();
    let mut rest = query;
    let mut in_word = false;
    while let Some(c) = rest.chars().next() {
        let (len, instead) = lexis.token(rest, c, in_word);
        let (token, tail) = rest
            .split_at_checked(len.max(c.len_utf8()))
            .unwrap_or((rest, ""));
        out.push_str(instead.unwrap_or(token));
        in_word = instead.is_none() && token.len() == c.len_utf8() && word_char(c);
        rest = tail;
    }
    if out == query {
        return Cow::Borrowed(query);
    }
    Cow::Owned(out)
}

/// The word an account's password follows, in several dialects without quotes.
const PASSWORD_FOLLOWS: &str = "IDENTIFIED";

/// `query` with `?` for every string and number it spells out, without its comments, and cut after [`PASSWORD_FOLLOWS`]; text left open is hidden to its end.
pub fn without_values(engine: SqlEngine, query: &str) -> String {
    let lexis = engine.lexis();
    let mut out = String::new();
    let mut rest = query;
    let (mut in_word, mut named) = (false, false);
    while let Some(c) = rest.chars().next() {
        let (len, instead) = lexis.masked(rest, c, in_word, named);
        let (token, tail) = rest
            .split_at_checked(len.max(c.len_utf8()))
            .unwrap_or((rest, ""));
        out.push_str(instead.unwrap_or(token));
        in_word = instead.is_none() && token.len() == c.len_utf8() && word_char(c);
        named = token == lexis.parameter_mark;
        rest = tail;
    }
    out
}

/// Whether the first word of `rest` is `word`, in any case.
fn starts_with_word(rest: &str, word: &str) -> bool {
    let (head, tail) = rest.split_at_checked(word.len()).unwrap_or(("", ""));
    head.eq_ignore_ascii_case(word) && !tail.starts_with(word_char)
}

/// Byte length of the number `rest` starts with, its exponent or hex digits included.
fn number(rest: &str) -> usize {
    rest.find(|c: char| !word_char(c) && c != '.')
        .unwrap_or(rest.len())
}

/// Byte length of the `[…]` name `rest` starts with, where `]]` is a bracket inside it.
fn bracket_name(rest: &str) -> usize {
    let mut chars = rest.char_indices().skip(1).peekable();
    while let Some((at, c)) = chars.next() {
        if c == ']' && chars.next_if(|(_, next)| *next == ']').is_none() {
            return at + 1;
        }
    }
    rest.len()
}

/// Whether `c` may stand inside an unquoted word, so the next character does not start a token.
fn word_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '$')
}

/// Byte length of `rest` up to and with the first `end` at or after `from`; all of `rest` when there is none.
fn through(rest: &str, from: usize, end: &str) -> usize {
    rest.get(from..)
        .and_then(|tail| tail.find(end))
        .map_or(rest.len(), |at| from + at + end.len())
}

/// Byte length of the string `rest` starts with, closed by its first character, where a backslash escapes the next one.
fn escaped_string(rest: &str) -> usize {
    let mut chars = rest.char_indices();
    let Some((_, close)) = chars.next() else {
        return 0;
    };
    while let Some((at, c)) = chars.next() {
        if c == '\\' {
            chars.next();
        } else if c == close {
            return at + 1;
        }
    }
    rest.len()
}

/// The `$tag$` that opens the dollar-quoted string `rest` starts with, if it starts one.
fn dollar_tag(rest: &str) -> Option<&str> {
    let end = rest.get(1..)?.find('$')? + 2;
    let tag = rest.get(..end)?;
    let name = tag.get(1..end - 1)?;
    let plain = name.chars().all(|c| c.is_alphanumeric() || c == '_');
    (plain && !name.starts_with(|c: char| c.is_ascii_digit())).then_some(tag)
}

/// Byte length of the `q'[…]'` string `rest` starts with, if it starts one.
fn q_string(rest: &str) -> Option<usize> {
    let body = rest.strip_prefix(['q', 'Q'])?.strip_prefix('\'')?;
    let open = body.chars().next().filter(|c| !c.is_whitespace())?;
    let close = match open {
        '[' => ']',
        '{' => '}',
        '(' => ')',
        '<' => '>',
        other => other,
    };
    Some(through(rest, 2 + open.len_utf8(), &format!("{close}'")))
}

/// What a shared reader gets instead of a comment.
const BLANK: Option<&str> = Some(" ");

/// What a shared reader gets instead of a string.
const STRING: Option<&str> = Some("''");

impl Lexis {
    /// Byte length of the token `rest` starts with, and what stands for it in a statement shown without its values; the digits of a parameter (`named`) are its name.
    fn masked(
        &self,
        rest: &str,
        c: char,
        in_word: bool,
        named: bool,
    ) -> (usize, Option<&'static str>) {
        const VALUE: Option<&str> = Some("?");
        if !in_word && starts_with_word(rest, PASSWORD_FOLLOWS) {
            return (rest.len(), Some("IDENTIFIED ?"));
        }
        if !in_word && c.is_ascii_digit() {
            return (number(rest), VALUE.filter(|_| !named));
        }
        if self.bracket_names && c == '[' {
            return (bracket_name(rest), None);
        }
        let (len, instead) = self.token(rest, c, in_word);
        let comment = instead == BLANK || rest.starts_with("--") || rest.starts_with("/*");
        let string = instead == STRING || c == '\'' || (self.quoted_strings && c == '"');
        match (comment, string) {
            (true, _) => (len, BLANK),
            (false, true) => (len, VALUE),
            (false, false) => (len, instead),
        }
    }

    /// Byte length of the token `rest` starts with, and what a shared reader gets instead of it; `c` is its first character.
    fn token(&self, rest: &str, c: char, in_word: bool) -> (usize, Option<&'static str>) {
        if self.mysql_text && c == '#' {
            return (rest.find('\n').unwrap_or(rest.len()), BLANK);
        }
        if let Some(after) = rest.strip_prefix("--") {
            let comment = !self.mysql_text || after.chars().next().is_none_or(char::is_whitespace);
            return match comment {
                true => (rest.find('\n').unwrap_or(rest.len()), None),
                false => (2, BLANK),
            };
        }
        if rest.starts_with("/*") {
            return match self.flat_comments {
                true => (through(rest, 2, "*/"), BLANK),
                false => (crate::sql::comment_len(rest.as_bytes()), None),
            };
        }
        if self.postgres_strings && !in_word {
            if rest.starts_with("E'") || rest.starts_with("e'") {
                let string = rest.get(1..).unwrap_or_default();
                return (1 + escaped_string(string), STRING);
            }
            if let Some(tag) = dollar_tag(rest).filter(|_| c == '$') {
                return (through(rest, tag.len(), tag), STRING);
            }
        }
        if self.oracle_q_strings
            && !in_word
            && let Some(len) = q_string(rest)
        {
            return (len, STRING);
        }
        if self.mysql_text && matches!(c, '\'' | '"') {
            let len = escaped_string(rest);
            let escapes = rest.get(..len).is_some_and(|s| s.contains('\\'));
            return (len, escapes.then_some("''"));
        }
        if matches!(c, '\'' | '"' | '`') {
            let close = c.encode_utf8(&mut [0; 4]).to_string();
            return (through(rest, 1, &close), None);
        }
        (c.len_utf8(), None)
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::dialect::SqlEngine::{self, Mssql, Mysql, Oracle, Postgres};
    use crate::sql::lexis::{shared_text, without_values};
    use crate::sql::{relations_read, single_relation};

    /// The tables a reader finds in `query` as `engine` reads it.
    fn tables(engine: SqlEngine, query: &str) -> Vec<String> {
        relations_read(&shared_text(engine, query))
            .iter()
            .map(|parts| {
                let names: Vec<&str> = parts.iter().map(|p| p.name.as_str()).collect();
                names.join(".")
            })
            .collect()
    }

    /// A `from` inside a string or comment only its engine knows names no table.
    #[test]
    fn a_from_inside_the_text_of_one_engine_names_no_table() {
        for (engine, query) in [
            (Postgres, r"SELECT E'it\'s from w x' AS n FROM t"),
            (Postgres, r"SELECT e'a\\', 1 FROM t"),
            (Postgres, "SELECT $$it's from w x$$ AS n FROM t"),
            (Postgres, "SELECT $q_1$ $$ ' from w x$q_1$ FROM t"),
            (Postgres, "SELECT /* a /* b */ from w */ 1 FROM t"),
            (Mysql, r"SELECT 'it\'s from w x' AS n FROM t"),
            (Mysql, r#"SELECT "it\"s from w x" AS n FROM t"#),
            (Mysql, "SELECT id # it's from w x\nFROM t"),
            (Mysql, "SELECT id# from w\nFROM t"),
            (Mysql, "SELECT 5--1 FROM t"),
            (Mysql, "SELECT id -- it's from w\nFROM t"),
            (Mysql, "SELECT /* a /* b */ id FROM t"),
            (Oracle, "SELECT q'[it's from w x]' FROM t"),
            (Oracle, "SELECT Q'!it's from w x!' FROM t"),
            (Oracle, "SELECT q'!' from w x!' FROM t"),
            (
                Oracle,
                "SELECT q'{it's }from w x}', q'(a')', q'<b'>' FROM t",
            ),
            (Oracle, "SELECT /* a /* b */ id FROM t"),
        ] {
            assert_eq!(tables(engine, query), ["t"], "{engine:?}: {query}");
        }
    }

    /// Text every engine reads alike, and text another engine would read differently, is left as written.
    #[test]
    fn a_query_without_text_of_its_engine_is_unchanged() {
        for (engine, query) in [
            (
                Postgres,
                r"SELECT a # b, '\', type'x', c$1$ FROM t WHERE x = $1 AND y = $2",
            ),
            (Postgres, "SELECT 'q''s # $$' AS \"E'\" -- $$ '\n FROM t"),
            (Mysql, "SELECT 'a''b # c', `d#e`, \"f#g\", $$ FROM t"),
            (Mssql, r"SELECT '\', [a'b] FROM #t -- it's"),
            (Oracle, r"SELECT '\', seq'x', q'  FROM t"),
            (Oracle, "SELECT a$b# FROM t"),
            (Postgres, "SELECT $1$, 1 FROM t WHERE $1$ = 1"),
            (Postgres, "SELECT 'größe', \"größe\" FROM t"),
        ] {
            assert_eq!(shared_text(engine, query), query, "{engine:?}");
        }
    }

    /// Text left open runs to the end of the query, and what follows a replaced one is kept.
    #[test]
    fn an_open_string_or_comment_runs_to_the_end() {
        for (engine, query, read) in [
            (Postgres, "SELECT E'a", "SELECT ''"),
            (Postgres, "SELECT $$a", "SELECT ''"),
            (Mysql, r"SELECT 'a\", "SELECT ''"),
            (Mysql, "SELECT 1 # a", "SELECT 1  "),
            (Mysql, "SELECT 1 /* a", "SELECT 1  "),
            (Oracle, "SELECT q'[a", "SELECT ''"),
            (Postgres, "E'ß'E'x'y", "''''y"),
        ] {
            assert_eq!(shared_text(engine, query), read, "{engine:?}: {query}");
        }
    }

    /// The one relation of a query is found past such text.
    #[test]
    fn the_one_relation_is_found_past_a_string_of_its_engine() {
        let query = r"SELECT E'it\'s from w' AS n FROM s.t WHERE a = 1";
        let read = shared_text(Postgres, query);
        let parts = single_relation(&read, true).unwrap();
        assert_eq!([parts[0].name.as_str(), parts[1].name.as_str()], ["s", "t"]);
    }

    /// A secret is hidden wherever a statement spells it, whole or cut at any byte.
    #[test]
    fn no_cut_of_a_statement_shows_its_secret() {
        for (engine, query) in [
            (
                Postgres,
                "ALTER ROLE r WITH LOGIN PASSWORD 'secret' VALID UNTIL 'x'",
            ),
            (
                Postgres,
                "CREATE SERVER s FOREIGN DATA WRAPPER w OPTIONS (password 'secret', user 'u')",
            ),
            (
                Postgres,
                "COPY t FROM PROGRAM 'fetch -u u:secret -H \"Authorization: Bearer secret\" https://h'",
            ),
            (
                Postgres,
                "SELECT dblink('host=h password=secret', $q$SELECT 'secret'$q$) /* secret */ -- secret",
            ),
            (
                Postgres,
                "INSERT INTO keys (aws_secret_access_key) VALUES (E'\\'secret')",
            ),
            (Mysql, "SET PASSWORD FOR 'u'@'%' = 'secret'"),
            (
                Mysql,
                "ALTER USER u IDENTIFIED WITH caching_sha2_password BY \"secret\" # secret",
            ),
            (
                Mssql,
                "CREATE LOGIN l WITH PASSWORD = N'secret', CHECK_POLICY = OFF",
            ),
            (
                Mssql,
                "EXEC sp_addlinkedsrvlogin @rmtpassword = \"secret\" -- secret",
            ),
            (
                Oracle,
                "ALTER USER u IDENTIFIED BY \"secret\" REPLACE secret",
            ),
            (
                Oracle,
                "CREATE DATABASE LINK l CONNECT TO u IDENTIFIED BY secret USING q'{secret}'",
            ),
        ] {
            let query = query.replace("secret_access", "s_access");
            for (cut, _) in query.char_indices().chain([(query.len(), ' ')]) {
                let shown = without_values(engine, &query[..cut]);
                assert!(!shown.contains("secr"), "{engine:?} at {cut}: {shown}");
            }
        }
    }

    /// No value of a statement is shown, whatever its engine writes a string like, and its names stay.
    #[test]
    fn a_statement_shown_without_values_keeps_its_names() {
        for (engine, query, shown) in [
            (
                Postgres,
                "UPDATE t1 SET a = 'it''s', b=$1 WHERE id=4111",
                "UPDATE t1 SET a = ??, b=$1 WHERE id=?",
            ),
            (
                Postgres,
                r#"SELECT E'it\'s x', $$it's$$, "a'b" -- secret"#,
                r#"SELECT ?, ?, "a'b"  "#,
            ),
            (
                Postgres,
                "SELECT 1e-5, 0x1F, .5 /* secret */",
                "SELECT ?-?, ?, .?  ",
            ),
            (
                Postgres,
                "CREATE ROLE r PASSWORD 'secret'",
                "CREATE ROLE r PASSWORD ?",
            ),
            (
                Mysql,
                r#"SELECT 'it\'s x', "secret", `a'b` # secret"#,
                "SELECT ?, ?, `a'b`  ",
            ),
            (
                Mysql,
                "CREATE USER u identified BY 'secret'",
                "CREATE USER u IDENTIFIED ?",
            ),
            (
                Oracle,
                "ALTER USER u IDENTIFIED BY secret",
                "ALTER USER u IDENTIFIED ?",
            ),
            (
                Oracle,
                "SELECT q'[it's x]', \"A'b\" FROM t",
                "SELECT ?, \"A'b\" FROM t",
            ),
            (
                Mssql,
                "SELECT [a]]'b] FROM [t'] WHERE x = N'secret' AND \"y\" = 5",
                "SELECT [a]]'b] FROM [t'] WHERE x = N? AND ? = ?",
            ),
            (
                Mssql,
                "SELECT unidentified, identified2 FROM t",
                "SELECT unidentified, identified2 FROM t",
            ),
            (Mssql, "SELECT [open 'secret", "SELECT [open 'secret"),
        ] {
            assert_eq!(without_values(engine, query), shown, "{engine:?}: {query}");
        }
    }

    /// A value cut off by the server is hidden to its end on every engine.
    #[test]
    fn a_value_left_open_is_hidden_to_its_end() {
        for engine in SqlEngine::ALL {
            let shown = without_values(engine, "INSERT INTO t VALUES (7, 'secret and mo");
            assert_eq!(shown, "INSERT INTO t VALUES (?, ?", "{engine:?}");
        }
    }
}
