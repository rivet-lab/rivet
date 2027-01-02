//! Texts whose bytes are not UTF-8: LogMiner drops a character cut at the end of a value, and the driver cannot read one inside it.

use crate::error::Result;
use crate::scalar::to_u32;
use crate::source::oracle::Ora;
use crate::source::oracle::cdc::query::lit;
use crate::source::oracle::cdc::redo_text::{NoUtf8, Printed};
use crate::source::oracle::cdc::statement::{Ask, Side, is, length_slot, mined_column};
use crate::source::oracle::cdc::tables::Captured;
use oracledb::Row;

/// The characters of `SQL_REDO` one piece of its marked form holds, so that the form fits 4,000 bytes.
const PIECE: usize = 2_000;

/// The name of a table's function in the contents query, ahead of the table's number.
const FUNCTION: &str = "rivet_lengths_";

/// What the server puts in the place of bytes that are no character.
const MARK: char = '\u{FFFD}';

/// The database character set that keeps a text as UTF-8 bytes, as `USERENV` names it after the territory.
const UTF8_DATABASE: &str = ".AL32UTF8";

/// The columns of `types` whose texts the database keeps as UTF-8 bytes, by index; `language` is the session's.
pub(super) fn byte_texts<'a>(
    language: Option<&str>,
    types: impl Iterator<Item = Option<&'a str>>,
) -> Vec<usize> {
    if !language.is_some_and(|l| l.ends_with(UTF8_DATABASE)) {
        return Vec::new();
    }
    types
        .enumerate()
        .filter(|(_, t)| matches!(t, Some("VARCHAR2" | "CHAR")))
        .map(|(j, _)| j)
        .collect()
}

/// The SQL text of a change as `ask` reads it: as it is, or its first piece with every broken character marked.
pub(super) fn first_piece(ask: Ask) -> String {
    match ask {
        Ask::Marked => format!("TO_NCHAR(SUBSTR(SQL_REDO, 1, {PIECE}))"),
        Ask::Text | Ask::Calls => "SQL_REDO".into(),
    }
}

/// The select expression of the second piece of the marked form.
pub(super) fn second_piece() -> String {
    format!("TO_NCHAR(SUBSTR(SQL_REDO, {}))", PIECE + 1)
}

/// The functions the contents query declares, one a table with byte texts: a character a text, whose code is one more than the bytes the database stores.
pub(super) fn functions(tables: &[Captured]) -> String {
    let each: String = with_byte_texts(tables)
        .map(|(i, t)| {
            let lengths: Vec<String> = t
                .byte_texts
                .iter()
                .filter_map(|j| t.columns.get(*j))
                .map(|(c, _)| {
                    let spec = lit(&mined_column(&t.owner, &t.table, c));
                    format!("NCHR(1 + NVL(LENGTHB(SYS.DBMS_LOGMNR.MINE_VALUE(v, {spec})), 0))")
                })
                .collect();
            format!(
                "FUNCTION {FUNCTION}{i}(v NUMBER) RETURN NVARCHAR2 IS PRAGMA UDF; \
                 BEGIN RETURN {}; END; ",
                lengths.join(" || ")
            )
        })
        .collect();
    match each.is_empty() {
        true => String::new(),
        false => format!("WITH {each}"),
    }
}

/// The select expression of the byte lengths `side` stores for the byte texts of each table, asked once a change, on the last row of its text.
pub(super) fn lengths_of(tables: &[Captured], side: Side) -> String {
    let (values, without) = match side {
        Side::Redo => ("REDO_VALUE", "DELETE"),
        Side::Undo => ("UNDO_VALUE", "INSERT"),
    };
    let arms: String = with_byte_texts(tables)
        .map(|(i, t)| format!(" WHEN {} THEN {FUNCTION}{i}({values})", is(t)))
        .collect();
    match arms.is_empty() {
        true => "NULL".into(),
        false => format!("CASE WHEN CSF <> 0 OR OPERATION = '{without}' THEN NULL{arms} END"),
    }
}

/// The tables with byte texts, each with the number its function is named by.
fn with_byte_texts(tables: &[Captured]) -> impl Iterator<Item = (usize, &Captured)> {
    tables
        .iter()
        .enumerate()
        .filter(|(_, t)| !t.byte_texts.is_empty())
}

/// The driver cannot read a text of the log: bytes of it are no character.
#[derive(Debug)]
pub(super) struct Unreadable;

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "oracle cdc: the redo log holds a text that is not valid in its character set"
        )
    }
}

/// What the driver read, or its failure marked [`Unreadable`] when it met bytes that are no character.
pub(super) fn legible<T>(read: std::result::Result<T, oracledb::Error>) -> Result<T> {
    let broken = matches!(&read, Err(e) if e.kind() == &oracledb::ErrorKind::InvalidEncodedString);
    let read = read.ora();
    match broken {
        true => read.map_err(|e| e.context(Unreadable)),
        false => read,
    }
}

/// The byte lengths one image stores for the byte texts of a table.
pub(super) struct Stored<'a> {
    columns: &'a [usize],
    lengths: Vec<u32>,
    /// Whether the text was read with its broken characters marked.
    marked: bool,
}

impl<'a> Stored<'a> {
    /// The lengths `row`, the last of the change, answers for the byte texts of `t` in the image of `side`.
    pub(super) fn of(t: &'a Captured, row: &Row, side: Side, ask: Ask) -> Result<Self> {
        let answer = row.get::<Option<String>>(length_slot(side)).ora()?;
        Ok(Self::read(
            &t.byte_texts,
            answer.as_deref(),
            ask == Ask::Marked,
        ))
    }

    /// The lengths `answer` holds for `columns`, one character each; a NULL is empty.
    fn read(columns: &'a [usize], answer: Option<&str>, marked: bool) -> Self {
        let lengths = answer
            .unwrap_or_default()
            .chars()
            .map(|c| u32::from(c).saturating_sub(1))
            .collect();
        Self {
            columns,
            lengths,
            marked,
        }
    }

    /// The printed value of column `j`, refused when the database stores bytes of it that are no character.
    pub(super) fn whole(&self, j: usize, printed: Option<Printed>) -> Option<Printed> {
        let Some(at) = self.columns.iter().position(|c| *c == j) else {
            return printed;
        };
        let stored = self.lengths.get(at).copied().unwrap_or(0);
        printed.map(|value| {
            let value = value?;
            let text = value.as_deref().unwrap_or_default();
            let cut = seeded!(
                "oracle-cdc-cut-text-delivered",
                false,
                to_u32(text.len()) < stored
            );
            if cut || (self.marked && text.contains(MARK)) {
                return Err(NoUtf8::Bytes);
            }
            Ok(value)
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc::byte_text::{Stored, Unreadable, byte_texts, legible};
    use crate::source::oracle::cdc::redo_text::NoUtf8;

    /// Only a VARCHAR2 and a CHAR of an AL32UTF8 database are UTF-8 bytes.
    #[test]
    fn the_byte_texts_are_the_database_texts_of_a_utf8_database() {
        let types = ["NUMBER", "VARCHAR2", "NVARCHAR2", "CHAR", "RAW"];
        let of = |language| byte_texts(language, types.iter().map(|t| Some(*t)).chain([None]));
        assert_eq!(of(Some("AMERICAN_AMERICA.AL32UTF8")), [1, 3]);
        assert!(of(Some("AMERICAN_AMERICA.UTF8")).is_empty());
        assert!(of(None).is_empty());
    }

    /// A value shorter than what the database stores is refused, and a marked one only where the text was read marked.
    #[test]
    fn a_value_shorter_than_the_stored_one_or_marked_is_refused() {
        let columns = [1, 3];
        let value = |text: &str| Some(Ok(Some(text.to_string())));
        let refused = Some(Err(NoUtf8::Bytes));
        let plain = Stored::read(&columns, Some("\u{5}\u{1}"), false);
        assert_eq!(plain.whole(1, value("Jos")), refused);
        assert_eq!(plain.whole(1, value("Jos\u{e9}")), value("Jos\u{e9}"));
        assert_eq!(plain.whole(1, Some(Ok(None))), refused);
        assert_eq!(plain.whole(3, Some(Ok(None))), Some(Ok(None)));
        assert_eq!(plain.whole(2, value("")), value(""));
        assert_eq!(plain.whole(1, None), None);
        assert_eq!(plain.whole(1, value("a\u{fffd}")), value("a\u{fffd}"));
        let marked = Stored::read(&columns, Some("\u{5}\u{3}"), true);
        assert_eq!(marked.whole(1, value("a\u{fffd}")), refused);
        assert_eq!(marked.whole(3, value("ab")), value("ab"));
        assert_eq!(
            plain.whole(1, Some(Err(NoUtf8::HalfPair))),
            Some(Err(NoUtf8::HalfPair))
        );
    }

    /// Only a failure to read bytes as text asks for the marked form.
    #[test]
    fn only_bytes_that_are_no_text_are_unreadable() {
        let broken = String::from_utf8(vec![0xe9]).unwrap_err();
        let failed = |e: oracledb::Error| legible::<()>(Err(e)).unwrap_err();
        assert!(failed(broken.into()).is::<Unreadable>());
        assert!(!failed("x".parse::<u8>().unwrap_err().into()).is::<Unreadable>());
        assert_eq!(legible(Ok(7)).unwrap(), 7);
    }
}
