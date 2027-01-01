//! What the redo log says was made of the columns of one table, and which changes of a type keep every value.

use std::time::Duration;

use crate::error::Result;
use crate::source::catalog::{ColumnAlter, ColumnMark};
use crate::source::oracle::cdc::tables::bound_columns_sql;
use crate::source::oracle::ddl::{Token, tokens, words_at};
use crate::source::oracle::{
    OracleSource, TextRows, captured_relation, object_sql, owner_and_table, rows_about,
};
use crate::sql::TableName;

/// The marks of the columns of `table`: each with its type, and all with the second the columns were last altered in, which is over when they are read.
pub(super) fn marks(src: &mut OracleSource, table: TableName<'_>) -> Result<Vec<ColumnMark>> {
    let Some((owner, name)) = owner_and_table(&captured_relation(table.as_written())) else {
        return Ok(Vec::new());
    };
    let (object, columns) = (object_sql(), bound_columns_sql());
    let ask = |sql: &str| rows_about(&src.conn, sql, owner.as_deref(), &name);
    marks_of(&mut || ask(&object), &mut || ask(&columns), &mut || {
        std::thread::sleep(Duration::from_secs(1))
    })
}

/// The marks from the rows of `columns`, which count only between two equal answers of `object` to when the table was last altered; `wait` passes while that second is not over.
fn marks_of(
    object: &mut dyn FnMut() -> Result<TextRows>,
    columns: &mut dyn FnMut() -> Result<TextRows>,
    wait: &mut dyn FnMut(),
) -> Result<Vec<ColumnMark>> {
    let mut altered = last_altered(object()?);
    loop {
        let Some((second, over)) = altered else {
            return Ok(Vec::new());
        };
        if !over {
            wait();
        }
        let described = columns()?;
        altered = last_altered(object()?);
        if altered
            .as_ref()
            .is_some_and(|(now, over)| *over && *now == second)
        {
            return Ok(described
                .into_iter()
                .filter_map(|row| mark(row, &second))
                .collect());
        }
    }
}

/// The second a table was last altered in, and whether it is over, from its [`object_sql`] rows; `None` for anything but a table.
fn last_altered(rows: TextRows) -> Option<(String, bool)> {
    let mut cells = rows.into_iter().next()?.into_iter().skip(1);
    let second = cells.next()??;
    Some((second, cells.next().flatten().as_deref() == Some("Y")))
}

/// The mark of one [`bound_columns_sql`] row of a table last altered in `second`; a fixed-length text type is told with its length.
fn mark(row: Vec<Option<String>>, second: &str) -> Option<ColumnMark> {
    let mut cells = row.into_iter().skip(2);
    let column = cells.next()??;
    let name = cells.next()??;
    let mut length = cells.skip(2);
    let n = length.next().flatten().unwrap_or_default();
    let unit = match length.next().flatten().as_deref() {
        Some("C") => "CHAR",
        Some(_) | None => "BYTE",
    };
    let native = match name.as_str() {
        "CHAR" => format!("CHAR({n} {unit})"),
        "NCHAR" => format!("NCHAR({n})"),
        _ => name,
    };
    Some(ColumnMark {
        column,
        number: None,
        definition: type_at(&tokens(&native), 0).unwrap_or(native),
        rows: second.to_string(),
        signs: None,
    })
}

/// What the statement `sql` makes of the columns of the table it alters.
pub(super) fn alter_of(sql: &str) -> ColumnAlter {
    let toks = tokens(sql);
    let mut alter = ColumnAlter::default();
    if !words_at(&toks, 0, &["ALTER", "TABLE"]) {
        return alter;
    }
    for at in 0..toks.len() {
        clause(&toks, at, &mut alter);
    }
    alter
}

/// Note what the clause that starts at `at` makes of the columns; the server reserves every word that starts one.
fn clause(toks: &[Token], at: usize, alter: &mut ColumnAlter) {
    let is = |words: &[&str]| words_at(toks, at, words);
    if is(&["RENAME", "COLUMN"]) {
        if let (Some(from), Some(to)) = (name_at(toks, at + 2), name_at(toks, at + 4)) {
            alter.renamed.push((from, to));
        }
        return;
    }
    let gone = [&["DROP"][..], &["SET", "UNUSED"][..]]
        .into_iter()
        .find(|words| is(words));
    if let Some(words) = gone {
        let next = at + words.len();
        let one = words_at(toks, next, &["COLUMN"]);
        if one || toks.get(next) == Some(&Token::Mark('(')) {
            let names = columns(toks, next + usize::from(one));
            alter
                .dropped
                .extend(names.iter().filter_map(|c| name_at(c, 0)));
        }
    } else if is(&["ADD"]) {
        let added = columns(toks, at + 1);
        let named = added.iter().filter(|c| !is_no_column(c));
        for column in named {
            let Some(name) = name_at(column, 0) else {
                continue;
            };
            if fills(column) {
                alter.filled.push(name.clone());
            }
            alter.added.push(name);
        }
    } else if is(&["MODIFY"]) {
        for column in columns(toks, at + 1) {
            let Some(name) = name_at(column, 0) else {
                continue;
            };
            if let Some(to) = type_at(column, 1) {
                alter.retyped.push((name.clone(), to));
            }
            if (1..column.len()).any(|i| words_at(column, i, &["INVISIBLE"])) {
                alter.dropped.push(name);
            } else if (1..column.len()).any(|i| words_at(column, i, &["VISIBLE"])) {
                alter.added.push(name);
            }
        }
    }
}

/// The column clauses from `at` on: each of a list in parentheses, or the one there is.
fn columns(toks: &[Token], at: usize) -> Vec<&[Token]> {
    let rest = toks.get(at..).unwrap_or_default();
    let Some((Token::Mark('('), inside)) = rest.split_first() else {
        return vec![rest];
    };
    let (mut found, mut start, mut depth) = (Vec::new(), 0, 0_u32);
    for (i, tok) in inside.iter().enumerate() {
        match (tok, depth) {
            (Token::Mark('('), _) => depth += 1,
            (Token::Mark(','), 0) => {
                found.extend(inside.get(start..i));
                start = i + 1;
            }
            (Token::Mark(')'), 0) => {
                found.extend(inside.get(start..i));
                break;
            }
            (Token::Mark(')'), _) => depth -= 1,
            (Token::Mark(_) | Token::Word(_) | Token::Quoted(_), _) => {}
        }
    }
    found
}

/// Whether the definition of an added column gives the rows there are a value: a default other than NULL or a generated value.
fn fills(column: &[Token]) -> bool {
    let is = |i: usize, word: &str| words_at(column, i, &[word]);
    let mut depth = 0_u32;
    let outside = |i: &usize| {
        if column.get(*i) == Some(&Token::Mark('(')) {
            depth += 1;
        } else if column.get(*i) == Some(&Token::Mark(')')) && depth > 0 {
            depth -= 1;
        }
        depth == 0
    };
    (1..column.len())
        .filter(outside)
        .any(|i| is(i, "GENERATED") || is(i, "AS") || (is(i, "DEFAULT") && !is(i + 1, "NULL")))
}

/// Whether what an `ADD` adds is not a column.
fn is_no_column(added: &[Token]) -> bool {
    [
        "CONSTRAINT",
        "PRIMARY",
        "UNIQUE",
        "FOREIGN",
        "CHECK",
        "SUPPLEMENTAL",
        "PARTITION",
        "SUBPARTITION",
        "PERIOD",
    ]
    .iter()
    .any(|w| words_at(added, 0, &[w]))
}

/// The column name at `at`, an `IF [NOT] EXISTS` before it passed over.
fn name_at(toks: &[Token], at: usize) -> Option<String> {
    let guards = [&["IF", "EXISTS"][..], &["IF", "NOT", "EXISTS"][..]];
    let guard = guards.into_iter().find(|g| words_at(toks, at, g));
    let at = at + guard.map_or(0, <[&str]>::len);
    toks.get(at)?.name().map(str::to_string)
}

/// The type that starts at `at` in the spelling [`keeps_values`] judges, a length left out where the server refuses to cut a value; `None` for what is no type.
fn type_at(toks: &[Token], at: usize) -> Option<String> {
    let is = |words: &[&str]| words_at(toks, at, words);
    let Token::Word(first) = toks.get(at)? else {
        return None;
    };
    let digits = |from: usize| {
        let open = toks.get(from) == Some(&Token::Mark('('));
        open.then(|| toks.get(from + 1)?.name()).flatten()
    };
    let national = usize::from(is(&["NATIONAL"]));
    if national == 1 || ["CHAR", "CHARACTER", "NCHAR"].contains(&&**first) {
        let n = if national == 1 || first == "NCHAR" {
            "N"
        } else {
            ""
        };
        if words_at(toks, at + national + 1, &["VARYING"]) {
            return Some(format!("{n}VARCHAR2"));
        }
        let length = digits(at + national + 1).unwrap_or("1");
        let unit = match toks.get(at + national + 3) {
            Some(Token::Word(unit)) => format!(" {unit}"),
            Some(Token::Quoted(_) | Token::Mark(_)) | None => String::new(),
        };
        return Some(format!("{n}CHAR({length}{unit})"));
    }
    if is(&["TIMESTAMP"]) {
        let given = digits(at + 1);
        let zone = at + 1 + if given.is_some() { 3 } else { 0 };
        let zone = [&["WITH", "TIME"][..], &["WITH", "LOCAL"][..]]
            .into_iter()
            .find(|words| words_at(toks, zone, words))
            .map_or(String::new(), |words| format!(" {}", words.join(" ")));
        return Some(format!("TIMESTAMP({}){zone}", given.unwrap_or("6")));
    }
    if is(&["INTERVAL"]) {
        let marks = |t: &Token| match t {
            Token::Word(s) | Token::Quoted(s) => s.clone(),
            Token::Mark(c) => c.to_string(),
        };
        let ends = |t: &&Token| !matches!(t, Token::Word(w) if w == "DEFAULT" || w == "NOT");
        let spelled = toks.iter().skip(at).take_while(ends).map(marks);
        return Some(spelled.collect::<Vec<_>>().join(" "));
    }
    if is(&["LONG", "RAW"]) {
        return Some("LONG RAW".to_string());
    }
    let one = match &**first {
        "VARCHAR" => "VARCHAR2",
        "DECIMAL" | "DEC" | "NUMERIC" | "INTEGER" | "INT" | "SMALLINT" | "FLOAT" | "REAL"
        | "DOUBLE" => "NUMBER",
        known if ONE_WORD_TYPES.contains(&known) => known,
        _ => return None,
    };
    Some(one.to_string())
}

/// The types that are one word, their other spellings undone.
const ONE_WORD_TYPES: &[&str] = &[
    "VARCHAR2",
    "NVARCHAR2",
    "NUMBER",
    "DATE",
    "RAW",
    "LONG",
    "CLOB",
    "NCLOB",
    "BLOB",
    "BFILE",
    "ROWID",
    "UROWID",
    "BINARY_FLOAT",
    "BINARY_DOUBLE",
    "BOOLEAN",
    "JSON",
    "XMLTYPE",
    "VECTOR",
];

/// Whether every value of a column of the type `from` is the same after the server altered it to `to`: it refuses to cut a value or an interval's precision, but pads a CHAR and rounds a fraction of a second.
pub(super) fn keeps_values(from: &str, to: &str) -> bool {
    let fraction = |name: &str| {
        let (digits, zone) = name.strip_prefix("TIMESTAMP(")?.split_once(')')?;
        Some((digits.parse::<u8>().ok()?, zone.to_string()))
    };
    if let (Some((had, zone)), Some((has, to_zone))) = (fraction(from), fraction(to)) {
        return had <= has && zone == to_zone;
    }
    let interval = |unit: &str| [from, to].iter().all(|name| name.starts_with(unit));
    from == to
        || interval("INTERVAL YEAR")
        || interval("INTERVAL DAY")
        || match from {
            "DATE" => fraction(to).is_some_and(|(_, zone)| zone.is_empty()),
            "LONG" => to == "CLOB" || to == "NCLOB",
            "LONG RAW" => to == "BLOB",
            _ => {
                (from.starts_with("CHAR(") && to == "VARCHAR2")
                    || (from.starts_with("NCHAR(") && to == "NVARCHAR2")
            }
        }
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::column_alters::{alter_of, keeps_values, marks_of, type_at};
    use crate::source::oracle::ddl::tokens;
    use std::cell::RefCell;

    /// A catalog row of `cells`, `-` for NULL.
    fn row(cells: &str) -> Vec<Option<String>> {
        let cell = |c: &str| (c != "-").then(|| c.to_string());
        cells.split('|').map(cell).collect()
    }

    /// The marks read where the table answers each of `stamps` in turn, with what was asked in order: `o` the object, `c` the columns, `w` a wait.
    fn marked(stamps: &[&str], columns: &[&str]) -> (Vec<String>, String) {
        let asked = RefCell::new(String::new());
        let mut stamps = stamps.iter();
        let marks = marks_of(
            &mut || {
                asked.borrow_mut().push('o');
                Ok(stamps.next().map(|s| row(s)).into_iter().collect())
            },
            &mut || {
                asked.borrow_mut().push('c');
                Ok(columns.iter().map(|c| row(c)).collect())
            },
            &mut || asked.borrow_mut().push('w'),
        )
        .unwrap();
        let shown = |m: crate::source::catalog::ColumnMark| {
            format!("{} {} {}", m.column, m.definition, m.rows)
        };
        (marks.into_iter().map(shown).collect(), asked.into_inner())
    }

    /// An added column is filled by a default, unless that is NULL, and by a generated value.
    #[test]
    fn a_statement_tells_which_columns_it_filled() {
        for (sql, want) in [
            ("ADD (c NUMBER(9))", ""),
            ("ADD (c NUMBER(9) DEFAULT NULL)", ""),
            ("ADD c RAW(16) DEFAULT SYS_GUID()", "C"),
            ("ADD (c NUMBER, v NUMBER DEFAULT ON NULL 7 NOT NULL)", "V"),
            (
                "ADD (c NUMBER GENERATED ALWAYS AS IDENTITY, v INT AS (k + 1))",
                "C;V",
            ),
            ("ADD (c NUMBER(9) CHECK (CAST(c AS NUMBER) > 0))", ""),
            ("ADD (c NUMBER(9) CHECK (c > 0) DEFAULT 7)", "C"),
            ("MODIFY (c DEFAULT 7)", ""),
        ] {
            let told = alter_of(&format!("ALTER TABLE t {sql}"));
            assert_eq!(told.filled.join(";"), want, "{sql}");
        }
    }

    /// The columns count only between two equal stamps whose second is over.
    #[test]
    fn marks_are_taken_between_two_equal_stamps_of_a_second_that_is_over() {
        let column = ["A|T|C|NUMBER|NO|NO|0|-"];
        let at = |second: &str| vec![format!("C NUMBER {second}")];
        for (stamps, second, asked) in [
            (&["A|s1|Y", "A|s1|Y"][..], "s1", "oco"),
            (&["A|s1|-", "A|s1|Y"][..], "s1", "owco"),
            (&["A|s1|Y", "A|s2|Y", "A|s2|Y"][..], "s2", "ococo"),
            (&["A|s1|-", "A|s1|-", "A|s1|Y"][..], "s1", "owcowco"),
        ] {
            assert_eq!(marked(stamps, &column), (at(second), asked.to_string()));
        }
        for gone in [&[][..], &["A|-|-"][..], &["-|-|-"][..]] {
            assert_eq!(marked(gone, &column), (Vec::new(), "o".to_string()));
        }
    }

    /// A fixed-length text type is told with its length and unit, any other as the catalog names it.
    #[test]
    fn a_mark_tells_the_length_of_a_fixed_length_text_type_only() {
        for (described, told) in [
            ("CHAR|NO|NO|10|C", "CHAR(10 CHAR)"),
            ("CHAR|NO|NO|10|B", "CHAR(10 BYTE)"),
            ("NCHAR|NO|NO|7|C", "NCHAR(7)"),
            ("VARCHAR2|NO|NO|20|C", "VARCHAR2"),
            ("NUMBER|YES|NO|0|-", "NUMBER"),
        ] {
            let definition = type_at(&tokens(told), 0).unwrap();
            let (marks, _) = marked(&["A|s|Y", "A|s|Y"], &[&format!("A|T|C|{described}")]);
            assert_eq!(marks, [format!("C {definition} s")]);
        }
    }

    /// One statement as `renamed | dropped | added | retyped`.
    fn shown(sql: &str) -> String {
        let alter = alter_of(sql);
        let pairs = |of: &[(String, String)]| {
            let pairs: Vec<_> = of.iter().map(|(a, b)| format!("{a}>{b}")).collect();
            pairs.join(";")
        };
        let (dropped, added) = (alter.dropped.join(";"), alter.added.join(";"));
        let (renamed, retyped) = (pairs(&alter.renamed), pairs(&alter.retyped));
        format!("{renamed}|{dropped}|{added}|{retyped}")
    }

    /// Every way Oracle spells a change of a column, and the clauses that change none.
    #[test]
    fn a_statement_tells_what_became_of_the_columns() {
        for (clauses, want) in [
            ("rename column w to x", "W>X|||"),
            ("RENAME COLUMN \"w\" TO \"x y\"", "w>x y|||"),
            ("DROP COLUMN w CASCADE CONSTRAINTS", "|W||"),
            ("DROP (w, \"v\")", "|W;v||"),
            ("DROP COLUMN IF EXISTS w", "|W||"),
            ("SET UNUSED COLUMN w", "|W||"),
            ("SET UNUSED (w, v) ONLINE", "|W;V||"),
            ("DROP UNUSED COLUMNS", "|||"),
            ("DROP CONSTRAINT c", "|||"),
            ("DROP PRIMARY KEY", "|||"),
            ("ADD w NUMBER(9,2) DEFAULT 1", "||W|"),
            ("ADD (w NUMBER(9,2), v VARCHAR2(3) DEFAULT 'a,b')", "||W;V|"),
            (
                "ADD (w INT, CONSTRAINT c CHECK (w > 1), UNIQUE (w))",
                "||W|",
            ),
            ("ADD CONSTRAINT c PRIMARY KEY (w)", "|||"),
            ("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", "|||"),
            ("ADD PARTITION p VALUES LESS THAN (3)", "|||"),
            (
                "ADD (w INT) MODIFY (v VARCHAR(9), id NOT NULL)",
                "||W|V>VARCHAR2",
            ),
            ("MODIFY w CHAR(5 CHAR)", "|||W>CHAR(5 CHAR)"),
            ("MODIFY w NULL", "|||"),
            ("MODIFY PARTITION p UNUSABLE LOCAL INDEXES", "|||"),
            ("MODIFY w INVISIBLE", "|W||"),
            ("MODIFY (w VISIBLE)", "||W|"),
            ("ADD p INT REFERENCES q ON DELETE SET NULL", "||P|"),
            ("MOVE ONLINE", "|||"),
        ] {
            assert_eq!(
                shown(&format!("alter table t {clauses};")),
                want,
                "{clauses}"
            );
        }
        assert_eq!(shown("COMMENT ON COLUMN t.w IS 'DROP COLUMN w'"), "|||");
        assert_eq!(shown("CREATE TABLE t (w INT)"), "|||");
    }

    /// Every spelling of a type is one the catalog gives.
    #[test]
    fn a_type_is_spelled_as_the_catalog_gives_it() {
        for (sql, want) in [
            ("VARCHAR2(9 CHAR)", "VARCHAR2"),
            ("CHARACTER VARYING(9)", "VARCHAR2"),
            ("NATIONAL CHARACTER VARYING(9)", "NVARCHAR2"),
            ("NCHAR VARYING(9)", "NVARCHAR2"),
            ("CHAR", "CHAR(1)"),
            ("character(3)", "CHAR(3)"),
            ("NCHAR(4)", "NCHAR(4)"),
            ("NATIONAL CHAR(4)", "NCHAR(4)"),
            ("DOUBLE PRECISION", "NUMBER"),
            ("INTEGER", "NUMBER"),
            ("LONG RAW", "LONG RAW"),
            ("LONG", "LONG"),
            ("TIMESTAMP", "TIMESTAMP(6)"),
            ("TIMESTAMP(3) DEFAULT SYSDATE", "TIMESTAMP(3)"),
            ("TIMESTAMP(3) WITH TIME ZONE", "TIMESTAMP(3) WITH TIME"),
            ("TIMESTAMP WITH LOCAL TIME ZONE", "TIMESTAMP(6) WITH LOCAL"),
            (
                "INTERVAL DAY(2) TO SECOND(6) NOT NULL",
                "INTERVAL DAY ( 2 ) TO SECOND ( 6 )",
            ),
        ] {
            assert_eq!(type_at(&tokens(sql), 0).as_deref(), Some(want), "{sql}");
        }
        assert_eq!(type_at(&tokens("DEFAULT 5"), 0), None);
        assert_eq!(type_at(&tokens("\"DATE\""), 0), None);
    }

    /// The server cuts no value, but it pads a CHAR and rounds a fraction of a second.
    #[test]
    fn a_padded_and_a_rounded_value_are_not_kept() {
        for (from, to) in [
            ("VARCHAR2", "VARCHAR2"),
            ("CHAR(3 BYTE)", "VARCHAR2"),
            ("NCHAR(3)", "NVARCHAR2"),
            ("DATE", "TIMESTAMP(0)"),
            ("TIMESTAMP(3)", "TIMESTAMP(6)"),
            ("TIMESTAMP(3) WITH TIME", "TIMESTAMP(3) WITH TIME"),
            ("LONG", "CLOB"),
            ("LONG RAW", "BLOB"),
            ("INTERVAL YEAR(2) TO MONTH", "INTERVAL YEAR ( 4 ) TO MONTH"),
            (
                "INTERVAL DAY(2) TO SECOND(6)",
                "INTERVAL DAY(4) TO SECOND(9)",
            ),
        ] {
            assert!(keeps_values(from, to), "{from} to {to}");
        }
        for (from, to) in [
            ("CHAR(3 BYTE)", "CHAR(5 BYTE)"),
            ("VARCHAR2", "CHAR(5 BYTE)"),
            ("NCHAR(3)", "VARCHAR2"),
            ("TIMESTAMP(6)", "TIMESTAMP(3)"),
            ("TIMESTAMP(6)", "DATE"),
            ("TIMESTAMP(6)", "TIMESTAMP(6) WITH LOCAL"),
            ("DATE", "TIMESTAMP(6) WITH TIME"),
            ("LONG", "BLOB"),
            ("INTERVAL YEAR(2) TO MONTH", "INTERVAL DAY(2) TO SECOND(6)"),
        ] {
            assert!(!keeps_values(from, to), "{from} to {to}");
        }
    }
}
