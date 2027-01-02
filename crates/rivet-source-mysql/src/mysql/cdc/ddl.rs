//! What a statement of the binlog names: the tables it drops, renames, truncates or writes.

use crate::mysql::folded_name;
use crate::mysql::statement::{SqlMode, Tok, tokens};
use mysql::binlog::events::{QueryEvent, StatusVarVal, StatusVarsIterator};

/// The `sql_mode` a QUERY event was logged under; the default lexing when the event carries none.
pub(in crate::mysql) fn event_mode(qe: &QueryEvent<'_>) -> SqlMode {
    mode_of(seeded!("cdc-sql-mode-not-read", &[], qe.status_vars_raw()))
}

/// The `sql_mode` among the raw status variables of a QUERY event; the default lexing when there is none.
fn mode_of(status_vars: &[u8]) -> SqlMode {
    StatusVarsIterator::new(status_vars)
        .find_map(|var| match var.get_value() {
            Ok(StatusVarVal::SqlMode(flags)) => Some(SqlMode::from_bits(flags.0)),
            _ => None,
        })
        .unwrap_or_default()
}

/// The pieces of `sql` that are not blanks, without the semicolons that end it.
pub(in crate::mysql) fn significant(sql: &str, mode: SqlMode) -> Vec<Tok<'_>> {
    let mut toks: Vec<_> = tokens(sql, mode)
        .into_iter()
        .filter(|t| !matches!(t, Tok::Blank(_)))
        .collect();
    while toks.last() == Some(&Tok::Punct(';')) {
        toks.pop();
    }
    toks
}

/// Whether the piece at `at` is the unquoted word `w`, in any case.
pub(in crate::mysql) fn word_is(toks: &[Tok<'_>], at: usize, w: &str) -> bool {
    matches!(toks.get(at), Some(Tok::Word(t)) if t.eq_ignore_ascii_case(w))
}

/// The table name read at `at` as `(schema when given, table, index past it)`; `None` when no name stands there.
pub(in crate::mysql) fn table_name_at(
    toks: &[Tok<'_>],
    at: usize,
) -> Option<(Option<String>, String, usize)> {
    let part = |i: usize| {
        let tok = toks.get(i)?;
        if let Tok::Word(w) = tok {
            Some((*w).to_string())
        } else {
            tok.identifier()
        }
    };
    let first = part(at)?;
    match toks.get(at + 1) {
        Some(Tok::Punct('.')) => Some((Some(first), part(at + 2)?, at + 3)),
        _ => Some((None, first, at + 1)),
    }
}

/// The `(schema, table)` a name read by [`table_name_at`] stands for, given the event's database.
pub(super) fn qualified(schema: Option<String>, table: String, event_db: &str) -> (String, String) {
    (schema.unwrap_or_else(|| event_db.to_string()), table)
}

/// The table a `TRUNCATE` QUERY event names, as `(schema, table)`.
pub(crate) fn truncate_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<(String, String)> {
    let toks = significant(sql, mode);
    if !word_is(&toks, 0, "truncate") {
        return None;
    }
    let at = 1 + usize::from(word_is(&toks, 1, "table"));
    let (schema, table, end) = table_name_at(&toks, at)?;
    (end == toks.len()).then(|| qualified(schema, table, event_db))
}

/// One token of an `ALTER TABLE` statement: a word (`true` when it was backticked), a quoted string, or one punctuation character.
#[derive(Debug, PartialEq, Eq)]
enum AlterToken {
    Word(String, bool),
    Text,
    Punct(char),
}

/// `sql` cut into [`AlterToken`]s; `None` for an unterminated quote.
fn alter_tokens(sql: &str, mode: SqlMode) -> Option<Vec<AlterToken>> {
    let mut out = Vec::new();
    for tok in tokens(sql, mode) {
        match tok {
            Tok::Blank(_) => {}
            Tok::Word(w) => out.push(AlterToken::Word(w.to_string(), false)),
            Tok::Punct(c) => out.push(AlterToken::Punct(c)),
            Tok::Quoted { closed: false, .. } => return None,
            quoted @ Tok::Quoted { closed: true, .. } => out.push(match quoted.identifier() {
                Some(name) => AlterToken::Word(name, true),
                None => AlterToken::Text,
            }),
        }
    }
    Some(out)
}

/// Whether the token at `i` is the unquoted word `w`, in any case.
fn alter_word(tokens: &[AlterToken], i: usize, w: &str) -> bool {
    matches!(tokens.get(i), Some(AlterToken::Word(t, false)) if t.eq_ignore_ascii_case(w))
}

/// The word at `i`, quoted or not.
fn alter_name(tokens: &[AlterToken], i: usize) -> Option<String> {
    match tokens.get(i) {
        Some(AlterToken::Word(t, _)) => Some(t.clone()),
        _ => None,
    }
}

/// The table name read at `at` as `((schema, table), index past it)`.
fn alter_table_name(
    tokens: &[AlterToken],
    at: usize,
    event_db: &str,
) -> Option<((String, String), usize)> {
    let first = alter_name(tokens, at)?;
    if tokens.get(at + 1) == Some(&AlterToken::Punct('.')) {
        Some(((first, alter_name(tokens, at + 2)?), at + 3))
    } else {
        Some(((event_db.to_string(), first), at + 1))
    }
}

/// The table `ALTER [IGNORE] TABLE name` alters and the index of its first specification.
fn alter_header(tokens: &[AlterToken], event_db: &str) -> Option<((String, String), usize)> {
    let mut at = 0;
    if !alter_word(tokens, at, "alter") {
        return None;
    }
    at += 1;
    if alter_word(tokens, at, "ignore") {
        at += 1;
    }
    if !alter_word(tokens, at, "table") {
        return None;
    }
    alter_table_name(tokens, at + 1, event_db)
}

/// The index at which each comma-separated specification of an `ALTER TABLE` starts, from `at` on.
fn alter_spec_starts(tokens: &[AlterToken], at: usize) -> Vec<usize> {
    let (mut depth, mut starts) = (0usize, vec![at]);
    for (i, tok) in tokens.iter().enumerate().skip(at) {
        match tok {
            AlterToken::Punct('(') => depth += 1,
            AlterToken::Punct(')') => depth -= usize::from(depth > 0),
            AlterToken::Punct(',') if depth == 0 => starts.push(i + 1),
            AlterToken::Punct(_) | AlterToken::Word(..) | AlterToken::Text => {}
        }
    }
    starts
}

/// The `(schema, table)` an `ALTER TABLE` QUERY event gives a column a new name; `None` for any other statement.
pub(crate) fn column_rename_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<(String, String)> {
    let tokens = alter_tokens(
        seeded!(
            "column-rename-in-an-executable-comment-missed",
            sql.split("/*").next().unwrap_or(""),
            sql
        ),
        mode,
    )?;
    let (table, at) = alter_header(&tokens, event_db)?;
    alter_spec_starts(&tokens, at)
        .into_iter()
        .any(|start| {
            if alter_word(&tokens, start, "rename") && alter_word(&tokens, start + 1, "column") {
                true
            } else if alter_word(&tokens, start, "change") {
                let from = start + 1 + usize::from(alter_word(&tokens, start + 1, "column"));
                match (alter_name(&tokens, from), alter_name(&tokens, from + 1)) {
                    (Some(old), Some(new)) => !old.eq_ignore_ascii_case(&new),
                    _ => false,
                }
            } else {
                false
            }
        })
        .then_some(table)
}

/// Every table a `RENAME TABLE` or an `ALTER TABLE ...
pub(crate) fn renamed_tables(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    let tokens = alter_tokens(sql, mode)?;
    let of_tables = alter_word(&tokens, 1, "table") || alter_word(&tokens, 1, "tables");
    if alter_word(&tokens, 0, "rename") && of_tables {
        let (mut out, mut at) = (Vec::new(), 2);
        loop {
            let Some((from, next)) = alter_table_name(&tokens, at, event_db) else {
                out.push(None);
                break;
            };
            out.push(Some(from));
            if !alter_word(&tokens, next, "to") {
                out.push(None);
                break;
            }
            let Some((to, next)) = alter_table_name(&tokens, next + 1, event_db) else {
                out.push(None);
                break;
            };
            out.push(Some(to));
            if tokens.get(next) != Some(&AlterToken::Punct(',')) {
                break;
            }
            at = next + 1;
        }
        return Some(out);
    }
    let (table, at) = alter_header(&tokens, event_db)?;
    let mut out = vec![Some(table)];
    for start in alter_spec_starts(&tokens, at) {
        if !alter_word(&tokens, start, "rename") {
            continue;
        }
        let mut from = start + 1;
        if alter_word(&tokens, from, "to") || alter_word(&tokens, from, "as") {
            from += 1;
        } else if ["column", "index", "key"]
            .iter()
            .any(|k| alter_word(&tokens, from, k))
        {
            continue;
        }
        out.push(alter_table_name(&tokens, from, event_db).map(|(to, _)| to));
    }
    (out.len() > 1).then_some(out)
}

/// The longest table name MySQL holds; the schema-change tools cut a copy's name to it.
const LONGEST_NAME: usize = 64;

/// Whether `copy` is the name gh-ost (`_<table>_gho`) or pt-online-schema-change (`_<table>_new`, with more leading underscores when the name is taken) gives the copy it swaps in for `table`.
pub(in crate::mysql) fn is_schema_change_copy(copy: &str, table: &str) -> bool {
    let cut = copy.chars().count() == LONGEST_NAME;
    let copies = |stem: &str| stem == table || (cut && !stem.is_empty() && table.starts_with(stem));
    let gh_ost = copy
        .strip_prefix('_')
        .and_then(|c| c.strip_suffix("_gho"))
        .is_some_and(copies);
    gh_ost
        || copy.strip_suffix("_new").is_some_and(|stem| {
            let led = stem.bytes().take_while(|&b| b == b'_').count();
            (1..=led.min(10)).any(|n| stem.get(n..).is_some_and(copies))
        })
}

/// The tables a `DROP TABLE` QUERY event removes (`None` for an unreadable name).
pub(crate) fn drop_table_targets(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    dropped_tables(&significant(sql, mode), event_db)
}

/// The tables the `DROP TABLE` of the words `toks` removes.
pub(super) fn dropped_tables(
    toks: &[Tok<'_>],
    event_db: &str,
) -> Option<Vec<Option<(String, String)>>> {
    if !(word_is(toks, 0, "drop") && word_is(toks, 1, "table")) {
        return None;
    }
    let at = 2 + 2 * usize::from(word_is(toks, 2, "if") && word_is(toks, 3, "exists"));
    Some(
        toks.get(at..)
            .unwrap_or_default()
            .split(|t| *t == Tok::Punct(','))
            .map(|group| {
                let group = match group {
                    [rest @ .., Tok::Word(k)]
                        if (k.eq_ignore_ascii_case("restrict")
                            || k.eq_ignore_ascii_case("cascade"))
                            && !matches!(rest.last(), None | Some(Tok::Punct('.'))) =>
                    {
                        rest
                    }
                    _ => group,
                };
                let (schema, table, end) = table_name_at(group, 0)?;
                (end == group.len()).then(|| qualified(schema, table, event_db))
            })
            .collect(),
    )
}

/// The database a `DROP DATABASE` or `DROP SCHEMA` QUERY event removes (`None` for an unreadable name).
pub(crate) fn drop_database_target(sql: &str, mode: SqlMode) -> Option<Option<String>> {
    let toks = significant(sql, mode);
    if !(word_is(&toks, 0, "drop")
        && (word_is(&toks, 1, "database") || word_is(&toks, 1, "schema")))
    {
        return None;
    }
    let at = 2 + 2 * usize::from(word_is(&toks, 2, "if") && word_is(&toks, 3, "exists"));
    Some(match table_name_at(&toks, at) {
        Some((None, name, end)) if end == toks.len() => Some(name),
        _ => None,
    })
}

/// The tables an `ALTER TABLE` QUERY event takes rows from or gives rows to without a row event: `TRUNCATE`, `DROP` and `EXCHANGE PARTITION`, `DISCARD` and `IMPORT TABLESPACE`.
pub(crate) fn partition_rows_targets(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    let tokens = alter_tokens(sql, mode)?;
    let (table, at) = alter_header(&tokens, event_db)?;
    let mut out = Vec::new();
    for start in alter_spec_starts(&tokens, at) {
        let of_partitions = alter_word(&tokens, start + 1, "partition");
        let of_files = of_partitions || alter_word(&tokens, start + 1, "tablespace");
        if alter_word(&tokens, start, "discard") || alter_word(&tokens, start, "import") {
            if of_files && seeded!("cdc-tablespace-change-not-refused", false, true) {
                out.push(Some(table.clone()));
            }
            continue;
        }
        if !of_partitions {
            continue;
        }
        if alter_word(&tokens, start, "truncate") || alter_word(&tokens, start, "drop") {
            out.push(Some(table.clone()));
        } else if alter_word(&tokens, start, "exchange") {
            out.push(Some(table.clone()));
            let other = (alter_word(&tokens, start + 3, "with")
                && alter_word(&tokens, start + 4, "table"))
            .then(|| alter_table_name(&tokens, start + 5, event_db))
            .flatten();
            out.push(other.map(|(t, _)| t));
        }
    }
    (!out.is_empty()).then_some(out)
}

/// The table a statement-logged DML event writes.
pub(crate) fn statement_dml_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Option<(String, String)>> {
    let toks = significant(sql, mode);
    let Some(Tok::Word(verb)) = toks.first() else {
        return None;
    };
    let skip: &[&str] = match verb.to_ascii_lowercase().as_str() {
        "insert" | "replace" => &["low_priority", "delayed", "high_priority", "ignore", "into"],
        "update" => &["low_priority", "ignore"],
        "delete" => &["low_priority", "quick", "ignore", "from"],
        "load" => return Some(None),
        _ => return None,
    };
    let at = toks
        .iter()
        .skip(1)
        .take_while(
            |t| matches!(t, Tok::Word(w) if skip.contains(&w.to_ascii_lowercase().as_str())),
        )
        .count()
        + 1;
    if at >= toks.len() {
        return None;
    }
    let Some((schema, table, end)) = table_name_at(&toks, at) else {
        return Some(None);
    };
    if toks.get(end) == Some(&Tok::Punct(',')) {
        return Some(None);
    }
    Some(Some(qualified(schema, table, event_db)))
}

/// Whether a transaction is open after this statement, and whether the statement marks a grants re-read.
pub(crate) fn statement_frame(in_transaction: bool, raw: &[u8]) -> (bool, bool) {
    match raw {
        b"BEGIN" => (true, false),
        b"ROLLBACK" => (false, false),
        _ => (
            in_transaction,
            seeded!(
                "column-grants-statement-in-a-transaction-re-read",
                !is_transaction_control(raw),
                !in_transaction && !is_transaction_control(raw)
            ),
        ),
    }
}

/// A statement the server writes to frame a transaction, in the exact form it writes it.
pub(crate) fn is_transaction_control(raw: &[u8]) -> bool {
    matches!(raw, b"BEGIN" | b"COMMIT" | b"ROLLBACK")
        || [
            &b"XA START "[..],
            b"XA END ",
            b"XA PREPARE ",
            b"XA COMMIT ",
            b"XA ROLLBACK ",
            b"SAVEPOINT ",
            b"ROLLBACK TO ",
        ]
        .iter()
        .any(|prefix| raw.starts_with(prefix))
}

/// The first captured table whose bare name occurs in the statement bytes in any case, none for a frame of a transaction.
pub(crate) fn statement_mentions<'a>(
    fold: bool,
    raw: &[u8],
    configured: &'a [String],
) -> Option<&'a str> {
    if is_transaction_control(raw) {
        return None;
    }
    configured.iter().map(String::as_str).find(|name| {
        let bare = name.rsplit('.').next().unwrap_or(name);
        folded_name::mentions_name(fold, bare, raw)
    })
}

/// Does this QUERY event close a transaction?
pub(super) fn is_commit_statement(sql: &str) -> bool {
    let t = sql.trim().trim_end_matches(';').trim();
    if t.eq_ignore_ascii_case("commit") {
        return true;
    }
    let mut w = t.split_whitespace();
    matches!(
        (w.next(), w.next()),
        (Some(a), Some(b)) if a.eq_ignore_ascii_case("xa") && b.eq_ignore_ascii_case("commit")
    )
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::ddl::{
        AlterToken, alter_spec_starts, alter_tokens, column_rename_target, drop_table_targets,
        is_commit_statement, is_schema_change_copy, is_transaction_control, mode_of,
        partition_rows_targets, renamed_tables, statement_dml_target, statement_mentions,
        truncate_target,
    };
    use crate::mysql::statement::SqlMode;

    /// A bracket that nothing opened leaves the commas after it between specifications.
    #[test]
    fn an_unmatched_bracket_does_not_hide_the_next_specification() {
        use crate::mysql::cdc::ddl::AlterToken::Punct;
        let tokens = [Punct(')'), Punct(','), Punct('('), Punct(','), Punct(')')];
        assert_eq!(alter_spec_starts(&tokens, 0), [0, 2]);
    }

    #[test]
    fn a_statement_that_gives_a_column_a_new_name_names_its_table() {
        let t = |sql: &str| column_rename_target(sql, "shop", SqlMode::default());
        let orders = Some(("shop".to_string(), "orders".to_string()));
        for renames in [
            "ALTER TABLE orders RENAME COLUMN name TO nm",
            "alter table `orders` rename column `name` to `nm`",
            "ALTER TABLE shop.orders CHANGE name nm VARCHAR(20)",
            "ALTER TABLE orders CHANGE COLUMN name nm VARCHAR(20) NOT NULL",
            "ALTER TABLE orders ADD COLUMN x INT, RENAME COLUMN name TO nm",
            "ALTER TABLE orders ALGORITHM=INPLACE, CHANGE `name` `Name2` INT",
            "ALTER IGNORE TABLE orders /* c */ RENAME COLUMN name TO nm;",
            "ALTER TABLE orders ADD COLUMN c VARCHAR(5) DEFAULT 'a,b', CHANGE name nm INT",
        ] {
            assert_eq!(t(renames), orders, "{renames}");
        }
        let other = t("ALTER TABLE `odd.name` RENAME COLUMN a TO b");
        assert_eq!(other, Some(("shop".to_string(), "odd.name".to_string())));
        assert_eq!(
            t("ALTER TABLE données RENAME COLUMN a TO b"),
            Some(("shop".to_string(), "données".to_string()))
        );
        for not_a_rename in [
            "ALTER TABLE orders ADD COLUMN extra INT",
            "ALTER TABLE orders DROP COLUMN name",
            "ALTER TABLE orders RENAME TO orders2",
            "ALTER TABLE orders RENAME INDEX a TO b",
            "ALTER TABLE orders CHANGE name NAME VARCHAR(30)",
            "ALTER TABLE orders MODIFY COLUMN name VARCHAR(30)",
            "ALTER TABLE orders ADD COLUMN c VARCHAR(5) COMMENT 'RENAME COLUMN a TO b'",
            "ALTER TABLE orders ADD (a INT, change INT)",
            "ALTER TABLE orders ADD COLUMN `rename` INT, ADD COLUMN `column` INT",
            "CREATE TABLE t (a INT, `change` INT)",
            "UPDATE orders SET name = 'RENAME COLUMN a TO b'",
            "ALTER TABLE orders RENAME COLUMN `unterminated",
            "",
        ] {
            assert_eq!(t(not_a_rename), None, "{not_a_rename}");
        }
    }

    #[test]
    fn every_scan_of_a_statement_reads_an_executable_comment_as_the_server_runs_it() {
        let orders = Some(("shop".to_string(), "orders".to_string()));
        for wrapped in [
            "/*!80000 ALTER TABLE orders RENAME COLUMN name TO nm */",
            "/*!ALTER TABLE orders CHANGE name nm VARCHAR(20) */",
            "ALTER TABLE orders /*!80000 RENAME COLUMN name TO nm */",
            "/* app */ /*!80000 ALTER TABLE orders RENAME COLUMN name TO nm */ /* xid=7 */",
        ] {
            assert_eq!(
                column_rename_target(wrapped, "shop", SqlMode::default()),
                orders,
                "{wrapped}"
            );
        }
        assert_eq!(
            truncate_target(
                "/*!50000 TRUNCATE TABLE orders */",
                "shop",
                SqlMode::default()
            ),
            orders
        );
        assert_eq!(
            drop_table_targets("/*!50000 DROP TABLE orders */", "shop", SqlMode::default()),
            Some(vec![orders.clone()])
        );
        assert_eq!(
            statement_dml_target(
                "/*!50000 INSERT INTO orders VALUES (1) */",
                "shop",
                SqlMode::default()
            ),
            Some(orders)
        );
        for plain_comment in [
            "/* ALTER TABLE orders RENAME COLUMN name TO nm */",
            "ALTER TABLE orders ADD COLUMN x INT /* RENAME COLUMN name TO nm */",
        ] {
            assert_eq!(
                column_rename_target(plain_comment, "shop", SqlMode::default()),
                None,
                "{plain_comment}"
            );
        }
        assert_eq!(
            truncate_target("/* TRUNCATE TABLE orders */", "shop", SqlMode::default()),
            None
        );
    }

    fn bare(t: &str) -> AlterToken {
        AlterToken::Word(t.to_string(), false)
    }

    fn ticked(t: &str) -> AlterToken {
        AlterToken::Word(t.to_string(), true)
    }

    #[test]
    fn an_alter_statement_is_cut_into_names_strings_and_punctuation_whatever_it_holds() {
        use AlterToken::{Punct, Text};
        let cut = |sql: &str| alter_tokens(sql, SqlMode::default());
        assert_eq!(cut("`a` x"), Some(vec![ticked("a"), bare("x")]));
        assert_eq!(cut("`a``b` x"), Some(vec![ticked("a`b"), bare("x")]));
        assert_eq!(cut("`a b.c`"), Some(vec![ticked("a b.c")]));
        assert_eq!(cut("`a``"), None, "a doubled tick opens nothing new");
        assert_eq!(cut("`ab"), None);
        assert_eq!(cut("'a''b' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("\"a'b\" x"), Some(vec![ticked("a'b"), bare("x")]));
        assert_eq!(cut("\"a\"\"b\" x"), Some(vec![ticked("a\"b"), bare("x")]));
        assert_eq!(cut("\"ab"), None);
        assert_eq!(cut("'a\\'b' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("'a,b' , c"), Some(vec![Text, Punct(','), bare("c")]));
        assert_eq!(cut("'' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("'abc"), None);
        assert_eq!(cut("'a\\"), None);
        assert_eq!(
            cut("a.b,(c)"),
            Some(vec![
                bare("a"),
                Punct('.'),
                bare("b"),
                Punct(','),
                Punct('('),
                bare("c"),
                Punct(')')
            ])
        );
        for start in ["a", "7", "_", "$", "\u{20ac}", "\u{540d}"] {
            let word = format!("{start}x_$\u{20ac}\u{540d}1");
            assert_eq!(
                cut(&format!("{word} y")),
                Some(vec![bare(&word), bare("y")]),
                "a word starting with {start:?}"
            );
        }
    }

    #[test]
    fn a_renamed_column_is_found_in_any_spec_of_an_alter_statement_and_nowhere_else() {
        let at = |s: &str, t: &str| Some((s.to_string(), t.to_string()));
        for (sql, want) in [
            (
                "ALTER TABLE orders RENAME COLUMN a TO b",
                at("shop", "orders"),
            ),
            (
                "alter ignore table orders rename column a to b;",
                at("shop", "orders"),
            ),
            ("ALTER TABLE s.t CHANGE a b INT", at("s", "t")),
            ("ALTER TABLE t CHANGE COLUMN a b INT", at("shop", "t")),
            ("ALTER TABLE t CHANGE `a` `b` INT", at("shop", "t")),
            ("ALTER TABLE t ADD x INT, CHANGE a b INT", at("shop", "t")),
            (
                "ALTER TABLE t ADD x INT, RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD y INT DEFAULT (f(1, 2)), CHANGE a b INT",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE `my.db`.`o``rd` RENAME COLUMN a TO b",
                at("my.db", "o`rd"),
            ),
            (
                "ALTER TABLE \u{8868} CHANGE \u{540d} \u{540d}\u{524d} INT",
                at("shop", "\u{8868}"),
            ),
            (
                "/* app */ ALTER /* x */ TABLE t /* y */ RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE db.t -- c\nRENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE db.t # c\nRENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE db.t --\tc\nRENAME COLUMN a TO b",
                at("db", "t"),
            ),
            (
                "/*!80000 ALTER TABLE db.t /* c */ RENAME COLUMN name TO nm */",
                at("db", "t"),
            ),
            (
                "/*!80000 ALTER TABLE t -- c\nRENAME COLUMN a TO b */",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE \"db\".\"t\" RENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE t CHANGE \"name\" \"nm\" VARCHAR(20)",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE \"o\"\"rd\" RENAME COLUMN \"a\" TO \"b\"",
                at("shop", "o\"rd"),
            ),
            (
                "ALTER TABLE \"\u{8868}\" CHANGE \"\u{540d}\" \"\u{540d}\u{524d}\" INT",
                at("shop", "\u{8868}"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT 'a -- b', CHANGE a b INT",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT '#', RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT '/*', RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT \"it's\", RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
        ] {
            assert_eq!(
                column_rename_target(sql, "shop", SqlMode::default()),
                want,
                "{sql}"
            );
        }
        for sql in [
            "ALTER TABLE t CHANGE a a INT",
            "ALTER TABLE t CHANGE COLUMN a A INT",
            "ALTER TABLE t CHANGE `a` a VARCHAR(5)",
            "ALTER TABLE t CHANGE",
            "ALTER TABLE t CHANGE COLUMN",
            "ALTER TABLE t RENAME TO u",
            "ALTER TABLE t RENAME u",
            "ALTER TABLE t ADD INDEX i (a, change b c)",
            "ALTER TABLE t ADD c VARCHAR(5) COMMENT 'rename column a to b'",
            "ALTER TABLE t ADD x INT /* RENAME COLUMN a TO b */",
            "ALTER TABLE t ADD x INT -- RENAME COLUMN a TO b",
            "ALTER TABLE t ADD x INT # RENAME COLUMN a TO b",
            "ALTER TABLE t ADD x INT /*! -- RENAME COLUMN a TO b\n*/",
            "ALTER TABLE t \"rename\" \"column\" a to b",
            "ALTER TABLE t CHANGE \"a\" \"a\" INT",
            "ALTER TABLE t ADD \"x",
            "ALTER TABLE t `rename` `column` a to b",
            "ALTER TABLE t ADD `x",
            "ALTER TABLE",
            "ALTER TABLE .t RENAME COLUMN a TO b",
            "ALTER VIEW v RENAME COLUMN a TO b",
            "CREATE TABLE t (rename column a to b)",
            "UPDATE t SET a = 'alter table t rename column a to b'",
            "",
        ] {
            assert_eq!(
                column_rename_target(sql, "shop", SqlMode::default()),
                None,
                "{sql}"
            );
        }
    }

    const ANSI: SqlMode = SqlMode {
        no_backslash_escapes: false,
        ansi_quotes: true,
    };

    const NO_BACKSLASH: SqlMode = SqlMode {
        no_backslash_escapes: true,
        ansi_quotes: false,
    };

    fn sql_mode_var(bits: u64) -> Vec<u8> {
        [&[1u8][..], &bits.to_le_bytes()].concat()
    }

    #[test]
    fn a_sql_mode_status_var_is_read_from_the_event_and_found_among_others() {
        assert_eq!(mode_of(&sql_mode_var(0x4)), ANSI);
        assert_eq!(mode_of(&sql_mode_var(0x10_0000)), NO_BACKSLASH);
        assert_eq!(mode_of(&sql_mode_var(0)), SqlMode::default());
        let after_flags2 = [&[0u8, 0, 0, 0, 0][..], &sql_mode_var(0x4)].concat();
        assert_eq!(mode_of(&after_flags2), ANSI);
    }

    #[test]
    fn an_event_with_no_sql_mode_status_var_is_read_with_the_default_lexing() {
        assert_eq!(mode_of(&[]), SqlMode::default());
        assert_eq!(mode_of(&[0u8, 0, 0, 0, 0]), SqlMode::default());
        assert_eq!(
            mode_of(&sql_mode_var(0x4)[..5]),
            SqlMode::default(),
            "a sql_mode cut short is no sql_mode"
        );
    }

    #[test]
    fn a_rename_behind_a_quote_the_mode_makes_a_name_or_a_plain_string_is_found() {
        let at = Some(("shop".to_string(), "orders".to_string()));
        let cases = [
            (
                "ALTER TABLE orders COMMENT = 'x\\', RENAME COLUMN a TO b",
                NO_BACKSLASH,
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'x\\', RENAME COLUMN a TO b",
                SqlMode::default(),
                None,
            ),
            (
                "ALTER TABLE orders ADD COLUMN \"x\\\" INT, RENAME COLUMN a TO b",
                ANSI,
                at.clone(),
            ),
            (
                "ALTER TABLE orders ADD COLUMN \"x\\\" INT, RENAME COLUMN a TO b",
                SqlMode::default(),
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                SqlMode::default(),
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                ANSI,
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                NO_BACKSLASH,
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'x\\', ADD COLUMN extra INT",
                NO_BACKSLASH,
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'rename column a to b'",
                NO_BACKSLASH,
                None,
            ),
        ];
        for (sql, mode, want) in cases {
            assert_eq!(
                column_rename_target(sql, "shop", mode),
                want,
                "{sql} {mode:?}"
            );
        }
    }

    #[test]
    fn a_rename_of_a_table_is_read_from_both_statements_that_carry_one() {
        let at = |d: &str, n: &str| Some((d.to_string(), n.to_string()));
        let t = |sql: &str| renamed_tables(sql, "shop", SqlMode::default());
        assert_eq!(
            t("RENAME TABLE orders TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("rename table `shop`.`orders` to `shop`.`orders_old`, orders_new to orders"),
            Some(vec![
                at("shop", "orders"),
                at("shop", "orders_old"),
                at("shop", "orders_new"),
                at("shop", "orders")
            ])
        );
        assert_eq!(
            t("/*!80000 RENAME TABLE a.t -- c\n TO b.t */"),
            Some(vec![at("a", "t"), at("b", "t")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME TO archive.orders"),
            Some(vec![at("shop", "orders"), at("archive", "orders")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME AS orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("ALTER TABLE orders ADD COLUMN k INT, RENAME TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("RENAME TABLE orders orders_old"),
            Some(vec![at("shop", "orders"), None])
        );
        assert_eq!(
            t("RENAME TABLE orders TO"),
            Some(vec![at("shop", "orders"), None])
        );
        assert_eq!(t("RENAME TABLE"), Some(vec![None]));
        assert_eq!(
            t("RENAME TABLES orders TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
    }

    #[test]
    fn a_copy_is_told_by_the_name_the_tool_gives_it_for_this_table() {
        let long = "t".repeat(64);
        let cut_gho = format!("_{}_gho", "t".repeat(59));
        let cut_new = format!("_{}_new", "t".repeat(59));
        for (copy, table) in [
            ("_orders_gho", "orders"),
            ("_orders_new", "orders"),
            ("__________orders_new", "orders"),
            ("__a_new", "_a"),
            ("__a_gho", "_a"),
            (cut_gho.as_str(), long.as_str()),
            (cut_new.as_str(), long.as_str()),
        ] {
            assert!(is_schema_change_copy(copy, table), "{copy} of {table}");
        }
        for (copy, table) in [
            ("orders_gho", "orders"),
            ("_xorders_new", "orders"),
            ("orders_new", "orders"),
            ("__orders_gho", "orders"),
            ("___________orders_new", "orders"),
            ("_order_gho", "orders"),
            ("_order_new", "orders"),
            ("_orders", "orders"),
            ("_orders_old", "orders"),
            ("_new", ""),
            ("_gho", "orders"),
            (cut_gho.as_str(), "orders"),
        ] {
            assert!(!is_schema_change_copy(copy, table), "{copy} of {table}");
        }
    }

    #[test]
    fn a_statement_that_renames_no_table_is_not_read_as_one() {
        let t = |sql: &str, mode: SqlMode| renamed_tables(sql, "shop", mode);
        for sql in [
            "ALTER TABLE orders RENAME COLUMN a TO b",
            "ALTER TABLE orders RENAME INDEX a TO b",
            "ALTER TABLE orders RENAME KEY a TO b",
            "ALTER TABLE orders ADD COLUMN `rename` INT",
            "ALTER TABLE orders COMMENT = 'rename to somewhere'",
            "ALTER TABLE orders ADD COLUMN k INT COMMENT 'x', ADD INDEX (a)",
            "ALTER TABLE orders PARTITION BY HASH (rename) PARTITIONS 2",
            "ALTER TABLE orders ADD CONSTRAINT c CHECK (rename = 1)",
            "ALTER TABLE orders /* RENAME TO x */ ADD COLUMN k INT",
            "ALTER TABLE orders ADD COLUMN k INT -- RENAME TO x",
            "RENAME USER a TO b",
            "RENAME ROLE a TO b",
            "CREATE TABLE rename (a INT)",
            "SELECT 'RENAME TABLE a TO b'",
            "DROP TABLE orders",
            "TRUNCATE orders",
            "",
            "ALTER TABLE",
            "ALTER TABLE `unclosed RENAME TO x",
        ] {
            assert_eq!(t(sql, SqlMode::default()), None, "{sql}");
        }
        assert_eq!(
            t(
                "ALTER TABLE orders COMMENT = 'x\\', RENAME TO y",
                NO_BACKSLASH
            ),
            Some(vec![
                Some(("shop".to_string(), "orders".to_string())),
                Some(("shop".to_string(), "y".to_string()))
            ]),
            "a backslash is no escape under NO_BACKSLASH_ESCAPES"
        );
        assert_eq!(
            t(
                "ALTER TABLE orders COMMENT = 'x\\', RENAME TO y",
                SqlMode::default()
            ),
            None,
            "a backslash escapes the quote by default, so the rest is one string"
        );
    }

    #[test]
    fn truncate_drop_and_statement_writes_read_their_names_the_same_as_before_for_plain_and_backticked_names()
     {
        let at = |d: &str, n: &str| (d.to_string(), n.to_string());
        let names = [
            ("t", at("shop", "t")),
            ("Orders", at("shop", "Orders")),
            ("rivet.t", at("rivet", "t")),
            ("`t`", at("shop", "t")),
            ("`rivet`.`t`", at("rivet", "t")),
            ("rivet.`t`", at("rivet", "t")),
            ("`odd.name`", at("shop", "odd.name")),
            ("`a``b`", at("shop", "a`b")),
            ("`a`.`b``c`", at("a", "b`c")),
            ("donn\u{e9}es", at("shop", "donn\u{e9}es")),
            ("`\u{540d}`.`\u{8868}`", at("\u{540d}", "\u{8868}")),
            ("$t", at("shop", "$t")),
        ];
        let m = SqlMode::default();
        for (name, want) in names {
            for tail in ["", " /* c */", " -- c", " # c"] {
                for head in [
                    "TRUNCATE ",
                    "TRUNCATE TABLE ",
                    "/* c */ truncate table ",
                    "/*!50000 TRUNCATE */ ",
                ] {
                    let sql = format!("{head}{name}{tail}");
                    assert_eq!(
                        truncate_target(&sql, "shop", m),
                        Some(want.clone()),
                        "{sql}"
                    );
                }
                for head in ["DROP TABLE ", "drop table if exists "] {
                    let sql = format!("{head}{name}{tail}");
                    assert_eq!(
                        drop_table_targets(&sql, "shop", m),
                        Some(vec![Some(want.clone())]),
                        "{sql}"
                    );
                }
                for (head, rest) in [
                    ("INSERT INTO ", " VALUES (1)"),
                    ("INSERT IGNORE INTO ", " (id) VALUES (1)"),
                    ("REPLACE INTO ", " SELECT 1"),
                    ("UPDATE ", " SET v = 1"),
                    ("UPDATE LOW_PRIORITY IGNORE ", " SET v = 1"),
                    ("DELETE FROM ", " WHERE id = 1"),
                    ("DELETE QUICK FROM ", " WHERE id = 1"),
                ] {
                    let sql = format!("{head}{name}{rest}{tail}");
                    assert_eq!(
                        statement_dml_target(&sql, "shop", m),
                        Some(Some(want.clone())),
                        "{sql}"
                    );
                }
            }
        }
    }

    #[test]
    fn truncate_drop_and_statement_writes_read_double_quoted_names_as_identifiers() {
        let at = |d: &str, n: &str| (d.to_string(), n.to_string());
        for mode in [ANSI, SqlMode::default()] {
            assert_eq!(
                truncate_target("TRUNCATE \"rivet\".\"t\"", "shop", mode),
                Some(at("rivet", "t"))
            );
            assert_eq!(
                truncate_target("TRUNCATE TABLE \"t\"", "shop", mode),
                Some(at("shop", "t"))
            );
            assert_eq!(
                truncate_target("TRUNCATE \"a\"\"b\"", "shop", mode),
                Some(at("shop", "a\"b"))
            );
            assert_eq!(
                drop_table_targets(
                    "DROP TABLE IF EXISTS \"rivet\".\"t\", \"u\" RESTRICT",
                    "shop",
                    mode
                ),
                Some(vec![Some(at("rivet", "t")), Some(at("shop", "u"))])
            );
            assert_eq!(
                statement_dml_target("UPDATE \"rivet\".\"t\" SET v = 1", "shop", mode),
                Some(Some(at("rivet", "t")))
            );
            assert_eq!(
                statement_dml_target("INSERT INTO \"t\" (id) VALUES (1)", "shop", mode),
                Some(Some(at("shop", "t")))
            );
        }
    }

    #[test]
    fn a_name_that_cannot_be_read_whole_is_not_a_truncate_drop_or_write_target() {
        let m = SqlMode::default();
        for sql in [
            "TRUNCATE",
            "TRUNCATE TABLE",
            "TRUNCATE `unclosed",
            "TRUNCATE a b",
            "TRUNCATE a, b",
            "TRUNCATE a.b.c",
            "TRUNCATE .t",
            "TRUNCATE a.",
        ] {
            assert_eq!(truncate_target(sql, "shop", m), None, "{sql}");
        }
        assert_eq!(
            drop_table_targets("DROP TABLE", "shop", m),
            Some(vec![None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE `unclosed", "shop", m),
            Some(vec![None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE a, b c", "shop", m),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE restrict", "shop", m),
            Some(vec![Some(("shop".to_string(), "restrict".to_string()))])
        );
        assert_eq!(
            drop_table_targets("DROP TEMPORARY TABLE a", "shop", m),
            None
        );
        assert_eq!(statement_dml_target("UPDATE", "shop", m), None);
        assert_eq!(statement_dml_target("UPDATE (", "shop", m), Some(None));
        assert_eq!(
            statement_dml_target("UPDATE a,b SET v = 1", "shop", m),
            Some(None)
        );
    }

    #[test]
    fn an_executable_comment_is_statement_text_and_every_other_comment_is_a_space() {
        for (sql, want) in [
            ("", ""),
            ("plain", "plain"),
            ("a/* c */b", "a b"),
            ("/*!80000 REVOKE x */", "  REVOKE x  "),
            ("/*!ALTER*/ t", " ALTER  t"),
            ("/*!*/", "  "),
            ("/*!50000*/", "  "),
            ("/*a*//*!b*/", "  b "),
            ("/* a /* b */ c */", "  c */"),
            ("x /*!80000 DROP", "x   DROP"),
            ("x /* y", "x  "),
            ("\u{e9}/*\u{fc}*/\u{f6}", "\u{e9} \u{f6}"),
            ("/*!80000 \u{540d} */", "  \u{540d}  "),
            ("a /*!80000 b */ c /* d */ e", "a   b   c   e"),
        ] {
            assert_eq!(
                crate::mysql::statement::executable_text(sql, SqlMode::default()),
                want,
                "{sql:?}"
            );
        }
    }

    #[test]
    fn a_drop_table_names_every_table_it_removes() {
        let t = |sql: &str| drop_table_targets(sql, "shop", SqlMode::default());
        let at = |d: &str, n: &str| Some((d.to_string(), n.to_string()));
        assert_eq!(
            t("DROP TABLE `orders` /* generated by server */"),
            Some(vec![at("shop", "orders")])
        );
        assert_eq!(
            t("drop table if exists a, `b`.`c`, `odd, name`"),
            Some(vec![at("shop", "a"), at("b", "c"), at("shop", "odd, name")])
        );
        assert_eq!(
            t("DROP TABLE orders CASCADE"),
            Some(vec![at("shop", "orders")])
        );
        assert_eq!(t("DROP DATABASE shop"), None);
        assert_eq!(t("DROP TABLESPACE ts"), None);
        assert_eq!(t("TRUNCATE orders"), None);
    }

    #[test]
    fn a_statement_logged_dml_names_the_table_it_writes() {
        let t = |sql: &str| statement_dml_target(sql, "shop", SqlMode::default());
        let at = |d: &str, n: &str| Some(Some((d.to_string(), n.to_string())));
        assert_eq!(t("INSERT INTO orders VALUES (1)"), at("shop", "orders"));
        assert_eq!(
            t("insert ignore into rivet.orders(id) values (1)"),
            at("rivet", "orders")
        );
        assert_eq!(
            t("/* app */ REPLACE INTO `odd name` VALUES (1)"),
            at("shop", "odd name"),
            "a quoted name is read whole, spaces and all"
        );
        assert_eq!(t("UPDATE `odd, name` SET v = 1"), at("shop", "odd, name"));
        assert_eq!(
            t("UPDATE `a`.`b`.`c` SET v = 1"),
            at("a", "b"),
            "a third part is not read"
        );
        assert_eq!(t("UPDATE `unclosed SET v = 1"), Some(None));
        assert_eq!(t("UPDATE orders , items SET v = 1"), Some(None));
        assert_eq!(t("DELETE"), None);
        assert_eq!(t("UPDATE `a`.`b` SET v = 1"), at("a", "b"));
        assert_eq!(t("DELETE FROM orders WHERE id = 1"), at("shop", "orders"));
        assert_eq!(
            t("UPDATE orders, items SET v = 1"),
            Some(None),
            "multi-table is unknown"
        );
        assert_eq!(t("LOAD DATA INFILE 'x' INTO TABLE orders"), Some(None));
        assert_eq!(t("BEGIN"), None);
        assert_eq!(t("COMMIT"), None);
        assert_eq!(
            t("CREATE TABLE orders (id INT)"),
            None,
            "DDL is not row data"
        );
        assert_eq!(t("TRUNCATE orders"), None, "TRUNCATE has its own refusal");
    }

    /// MySQL's TRUNCATE parser had ZERO offline coverage while the evidence matrix claimed it was graded by `a_mysql_truncate_statement_resolves_the_table_it_names`.
    #[test]
    fn a_mysql_truncate_statement_resolves_the_table_it_names() {
        let t = |sql: &str| truncate_target(sql, "shop", SqlMode::default());

        assert_eq!(t("TRUNCATE orders"), Some(("shop".into(), "orders".into())));
        assert_eq!(
            t("TRUNCATE TABLE orders"),
            Some(("shop".into(), "orders".into())),
            "the optional TABLE keyword is not part of the name"
        );
        assert_eq!(
            t("truncate table Orders;"),
            Some(("shop".into(), "Orders".into())),
            "the keyword is case-insensitive and the trailing semicolon is not a token; \
             the NAME's case is preserved because MySQL table names can be \
             case-sensitive depending on lower_case_table_names"
        );

        assert_eq!(
            t("TRUNCATE archive.orders"),
            Some(("archive".into(), "orders".into())),
            "an explicit database must win over the event's — routing it to `shop` \
             would refuse the wrong export, or none"
        );
        assert_eq!(
            t("TRUNCATE TABLE `archive`.`odd name`"),
            Some(("archive".into(), "odd name".into())),
            "backticks are quoting, not part of the identifier"
        );

        assert_eq!(
            t("TRUNCATE TABLE orders /* xid=42 */"),
            Some(("shop".into(), "orders".into()))
        );
        assert_eq!(
            t("/* app='api' */ TRUNCATE TABLE orders"),
            Some(("shop".into(), "orders".into()))
        );

        for not_one in [
            "DELETE FROM orders",
            "DROP TABLE orders",
            "TRUNCATE",
            "TRUNCATE TABLE",
            "SELECT 'TRUNCATE orders'",
            "CREATE TABLE truncate_log(id int)",
        ] {
            assert_eq!(t(not_one), None, "{not_one} is not a truncate of a table");
        }

        assert_eq!(
            t("TRUNCATE TABLE a, b"),
            None,
            "MySQL does not accept a list here, and inventing an answer for an \
             unrecognised shape is how a reader refuses an export it should not"
        );

        assert_eq!(
            t("TRUNCATE TABLE `odd.name`"),
            Some(("shop".into(), "odd.name".into())),
            "a quoted dot is a character in the identifier"
        );
        assert_eq!(
            t("TRUNCATE TABLE `db.x`.`t.y`"),
            Some(("db.x".into(), "t.y".into())),
            "...and the qualifier splits on the dot BETWEEN the quoted parts"
        );
        assert_eq!(
            t("TRUNCATE TABLE `we``ird`"),
            Some(("shop".into(), "we`ird".into()))
        );
        assert_eq!(t("TRUNCATE TABLE `unclosed"), None);
    }

    /// `Xid` is written only by a transactional engine's own commit.
    #[test]
    fn a_commit_query_closes_a_transaction_but_a_prepare_does_not() {
        for yes in [
            "COMMIT",
            "commit",
            "  COMMIT ;",
            "XA COMMIT 'x1'",
            "xa commit 0x01",
        ] {
            assert!(
                is_commit_statement(yes),
                "`{yes}` must close the transaction"
            );
        }
        for no in [
            "BEGIN",
            "XA START 'x1'",
            "XA PREPARE 'x1'",
            "XA ROLLBACK 'x1'",
            "ROLLBACK",
            "SAVEPOINT s1",
            "COMMIT_LOG_ENTRY",
            "INSERT INTO commit VALUES (1)",
        ] {
            assert!(
                !is_commit_statement(no),
                "`{no}` must NOT release a transaction — releasing an uncommitted or \
                 unrelated statement publishes rows that may never be committed"
            );
        }
    }

    #[test]
    fn a_frame_of_a_transaction_is_told_by_its_exact_text_only() {
        for frame in [
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "XA START X'31',X'',1",
            "XA END X'31',X'',1",
            "XA PREPARE X'31',X'',1",
            "XA COMMIT X'31',X'',1",
            "XA ROLLBACK X'31',X'',1",
            "SAVEPOINT `orders`",
            "ROLLBACK TO `orders`",
        ] {
            assert!(is_transaction_control(frame.as_bytes()), "{frame}");
        }
        for text in [
            "",
            "begin",
            "commit",
            "BEGIN ",
            "COMMIT;",
            "/* x */ COMMIT",
            "BEGIN WORK",
            "XA",
            "SAVEPOINT",
            "ROLLBACK WORK",
            "GRANT SELECT ON t TO u",
            "ALTER TABLE orders ADD INDEX i (id)",
        ] {
            assert!(!is_transaction_control(text.as_bytes()), "{text}");
        }
    }

    #[test]
    fn a_statement_mentions_a_captured_table_by_its_bare_name_in_any_case_and_any_place() {
        let configured = vec!["shop.orders".to_string(), "Items".to_string()];
        let hit = |sql: &[u8]| statement_mentions(false, sql, &configured);
        for (sql, table) in [
            ("ALTER TABLE orders ADD INDEX i (id)", "shop.orders"),
            ("alter table ORDERS add index i (id)", "shop.orders"),
            ("ALTER TABLE other.Orders RENAME TO x", "shop.orders"),
            ("RENAME TABLE a TO `orders_old`", "shop.orders"),
            ("DROP TABLE /*!80000 orders */", "shop.orders"),
            ("DROP TABLE ord/**/ers, items", "Items"),
            ("DELETE x --\u{1}\n, y FROM ITEMS", "Items"),
            ("TRUNCATE neworders", "shop.orders"),
        ] {
            assert_eq!(hit(sql.as_bytes()), Some(table), "{sql}");
        }
        assert_eq!(hit(b"SAVEPOINT `orders`"), None);
        assert_eq!(hit(b"BEGIN"), None);
        assert_eq!(hit(b"CREATE TABLE ord_ers (id INT)"), None);
        assert_eq!(hit(b"GRANT SELECT ON shop.other TO u"), None);
        assert_eq!(hit(b"ALTER TABLE orde\xffrs ADD INDEX i (id)"), None);
        assert_eq!(hit(b""), None);
        assert_eq!(
            statement_mentions(false, b"ALTER TABLE orders ADD INDEX i (id)", &[]),
            None
        );
    }

    #[test]
    fn an_exchange_names_its_other_table_only_after_with_table() {
        let t = |sql: &str| partition_rows_targets(sql, "shop", SqlMode::default());
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 WITH TABLE b"),
            Some(vec![
                Some(("shop".to_string(), "a".to_string())),
                Some(("shop".to_string(), "b".to_string()))
            ])
        );
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 BOGUS TABLE b"),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 WITH b c"),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
    }
}
