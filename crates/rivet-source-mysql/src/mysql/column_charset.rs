//! UTF-8 text of a column kept in another character set: the binlog carries the column's own bytes, the batch export the server's conversion of them.

use crate::mysql::errors::My as _;
use std::collections::HashMap;
use std::sync::Arc;

use mysql::binlog::events::{OptionalMetaExtractor, TableMapEvent};
use mysql::prelude::Queryable;

use crate::error::Result;
use crate::mysql::folded_name::Spelling;
use crate::source::cdc::value::RivetValue;

/// The collations of `ascii`, whose bytes are UTF-8 as they are.
const ASCII_COLLATIONS: [u16; 2] = [11, 65];

/// The most bytes one character takes in a character set whose characters the server is asked for.
const LONGEST: usize = 4;

/// The hex digits `d.h` runs over in a query for every code of a pattern.
const DIGITS: &str = "(SELECT '0' h UNION ALL SELECT '1' UNION ALL SELECT '2' UNION ALL SELECT '3' UNION ALL SELECT '4' UNION ALL SELECT '5' UNION ALL SELECT '6' UNION ALL SELECT '7' UNION ALL SELECT '8' UNION ALL SELECT '9' UNION ALL SELECT 'A' UNION ALL SELECT 'B' UNION ALL SELECT 'C' UNION ALL SELECT 'D' UNION ALL SELECT 'E' UNION ALL SELECT 'F')";

/// How the bytes of one character set read as UTF-8.
#[derive(Debug)]
pub(super) enum Charset {
    /// Two-byte units, big-endian (`ucs2`, `utf16`) or little-endian (`utf16le`).
    Utf16(fn([u8; 2]) -> u16),
    /// Four-byte units.
    Utf32,
    /// The server's own conversion of every character the set has, but for the ones past U+FFFF of `gb18030`.
    Table(HashMap<Vec<u8>, String>),
}

/// The character sets of one table's columns by position, `None` where the bytes are UTF-8 or no text.
pub(super) type ColumnCharsets = Arc<[Option<Arc<Charset>>]>;

/// The collation id of the `binary` character set.
pub(super) const BINARY_COLLATION: u16 = 63;

/// Whether the text of a column of collation `id` is not UTF-8 as it is stored.
fn is_foreign(id: u16) -> bool {
    Spelling::of_collation(Some(id)) != Spelling::Utf8 && !ASCII_COLLATIONS.contains(&id)
}

/// The collation of each column of `tme` whose stored bytes may not be the UTF-8 of its text, by position: a column of another character set, or a binary one.
pub(super) fn foreign_collations(tme: &TableMapEvent<'_>) -> Vec<(usize, u16)> {
    let columns = usize::try_from(tme.columns_count()).unwrap_or(usize::MAX);
    let text = (0..columns)
        .filter(|&i| matches!(tme.get_column_type(i), Ok(Some(t)) if t.is_character_type()));
    let Ok(meta) = OptionalMetaExtractor::new(tme.iter_optional_meta()) else {
        return Vec::new();
    };
    text.zip(meta.iter_charset())
        .filter_map(|(i, id)| Some((i, id.ok()?)))
        .filter(|(_, id)| is_foreign(*id) || *id == BINARY_COLLATION)
        .collect()
}

/// What a column is now, as far as the bytes written before its type changed depend on it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum HeldNow {
    /// A binary column: it holds the bytes as they were stored.
    Bytes,
    /// A text column of this collation.
    Text(u16),
}

impl HeldNow {
    /// What a column of the catalog's type `kind` and of `collation` is, `None` for one that is neither text nor binary.
    fn of(kind: &str, collation: Option<u16>) -> Option<Self> {
        let binary = kind.ends_with("binary") || kind.ends_with("blob");
        collation.map(Self::Text).or(binary.then_some(Self::Bytes))
    }
}

impl HeldNow {
    /// Whether a column delivered as `read` may still be what it was: bytes against bytes, text against text.
    pub(super) fn agrees_with(self, read: &crate::types::RivetType) -> bool {
        use crate::types::RivetType::{Binary, String, Text};
        match self {
            Self::Bytes => !matches!(read, String | Text),
            Self::Text(_) => !matches!(read, Binary),
        }
    }
}

/// What each binary or text column of a table is now, by name.
pub(super) fn held_now(
    conn: &mut mysql::Conn,
    schema: &str,
    table: &str,
) -> Result<HashMap<String, HeldNow>> {
    let named = (schema.to_string(), table.to_string());
    let held = held_by_table(conn, std::slice::from_ref(&named))?;
    Ok(held.into_values().next().unwrap_or_default())
}

/// The columns of each table of a question, by schema and name.
pub(super) type HeldByTable = HashMap<(String, String), HashMap<String, HeldNow>>;

/// The most tables one question names.
const TABLES_IN_A_QUESTION: usize = 50;

/// What each binary or text column of `tables` is now; a table the server does not show is absent.
pub(super) fn held_by_table(
    conn: &mut mysql::Conn,
    tables: &[(String, String)],
) -> Result<HeldByTable> {
    let verbatim = conn.no_backslash_escape();
    let of = |(schema, table): &(String, String)| {
        let [schema, table] = [schema, table].map(|n| mysql::Value::from(n).as_sql(verbatim));
        format!(
            "(SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, LOWER(c.DATA_TYPE), l.ID \
             FROM information_schema.COLUMNS c \
             LEFT JOIN information_schema.COLLATIONS l ON l.COLLATION_NAME = c.COLLATION_NAME \
             WHERE c.TABLE_SCHEMA = {schema} AND c.TABLE_NAME = {table})"
        )
    };
    let mut held = HeldByTable::new();
    for asked in tables.chunks(TABLES_IN_A_QUESTION) {
        let sql = asked.iter().map(of).collect::<Vec<_>>().join(" UNION ALL ");
        let columns: Vec<(String, String, String, String, Option<u16>)> = conn.query(sql).my()?;
        for (schema, table, name, kind, collation) in columns {
            let now = HeldNow::of(&kind, collation).map(|now| (name, now));
            held.entry((schema, table)).or_default().extend(now);
        }
    }
    Ok(held)
}

/// The collations in `held` whose text is not UTF-8 as it is stored.
pub(super) fn foreign_in(held: &HeldByTable) -> std::collections::BTreeSet<u16> {
    let columns = held.values().flat_map(HashMap::values);
    columns
        .filter_map(|now| match now {
            HeldNow::Text(id) => is_foreign(*id).then_some(*id),
            HeldNow::Bytes => None,
        })
        .collect()
}

/// Whether a column written under `written` is now what it was then.
pub(super) fn held_since(written: u16, now: Option<HeldNow>) -> bool {
    match now {
        Some(HeldNow::Bytes) => written == BINARY_COLLATION,
        Some(HeldNow::Text(id)) => written == id,
        None => false,
    }
}

/// The collation the bytes of a column written under `written` read by, `None` where they are delivered as they are.
pub(super) fn read_by(written: u16, now: Option<HeldNow>) -> Option<u16> {
    if seeded!("mysql-cdc-text-turned-binary-converted", true, false) {
        return Some(written).filter(|id| is_foreign(*id));
    }
    let id = match (written, now) {
        (BINARY_COLLATION, Some(HeldNow::Text(id))) => id,
        (BINARY_COLLATION, _) | (_, Some(HeldNow::Bytes)) => return None,
        (written, _) => written,
    };
    is_foreign(id).then_some(id)
}

/// The code patterns, one class of hex digits per half byte, that hold every character of `charset` the server is asked for.
fn code_patterns(charset: &str, longest: u64) -> Vec<&'static [&'static str]> {
    const ANY: &str = "0123456789ABCDEF";
    const HIGH: &str = "89ABCDEF";
    let mut patterns: Vec<&'static [&'static str]> = vec![&[ANY, ANY]];
    if longest >= 2 {
        patterns.push(&[HIGH, ANY, ANY, ANY]);
    }
    if longest == 3 {
        patterns.push(&["8", "F", HIGH, ANY, HIGH, ANY]);
    }
    if charset == "gb18030" {
        patterns.push(&["8", "1234", "3", ANY, HIGH, ANY, "3", ANY]);
    }
    patterns
}

/// The query for every code of `charset` that matches `pattern` and has a text: the code and its UTF-8.
fn characters_query(charset: &str, pattern: &[&str]) -> String {
    let each = |f: &dyn Fn(usize, &str) -> String, by: &str| {
        let parts: Vec<String> = pattern.iter().enumerate().map(|(i, d)| f(i, d)).collect();
        parts.join(by)
    };
    let code = each(&|i, _| format!("d{i}.h"), ", ");
    let from = each(&|i, _| format!("{DIGITS} d{i}"), ", ");
    let only = each(
        &|i, digits| format!("LOCATE(d{i}.h, '{digits}') > 0"),
        " AND ",
    );
    format!(
        "SELECT UNHEX(CONCAT({code})) code, \
         CONVERT(CONVERT(UNHEX(CONCAT({code})) USING {charset}) USING utf8mb4) text \
         FROM {from} WHERE {only} HAVING LENGTH(text) > 0"
    )
}

impl Charset {
    /// The character set of collation `id`, its characters read from the server on `conn`.
    pub(super) fn read(conn: &mut mysql::Conn, id: u16) -> Result<Self> {
        let named: Option<(String, u64)> = conn.exec_first(
            "SELECT s.CHARACTER_SET_NAME, s.MAXLEN FROM information_schema.COLLATIONS c \
             JOIN information_schema.CHARACTER_SETS s ON s.CHARACTER_SET_NAME = c.CHARACTER_SET_NAME \
             WHERE c.ID = ?",
            (id,),
        ).my()?;
        let Some((name, longest)) = named else {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
                "mysql cdc: the server does not name the character set of collation {id}, so the text of its columns cannot be read"
            );
        };
        if let Some(fixed) = Self::of_units(&name) {
            return Ok(fixed);
        }
        let mut characters = HashMap::new();
        for pattern in code_patterns(&name, longest) {
            let rows: Vec<(Vec<u8>, String)> = conn.query(characters_query(&name, pattern)).my()?;
            characters.extend(rows);
        }
        Ok(Self::Table(characters))
    }

    /// The character set `name` when its codes are Unicode's own in units of a fixed width.
    fn of_units(name: &str) -> Option<Self> {
        let sets = [
            ("ucs2", Self::Utf16(u16::from_be_bytes)),
            ("utf16", Self::Utf16(u16::from_be_bytes)),
            ("utf16le", Self::Utf16(u16::from_le_bytes)),
            ("utf32", Self::Utf32),
        ];
        sets.into_iter()
            .find_map(|(n, set)| (n == name).then_some(set))
    }

    /// `bytes` as UTF-8, `None` where they are no text of this character set.
    pub(super) fn text(&self, bytes: &[u8]) -> Option<String> {
        match self {
            Self::Utf16(unit) => {
                let (units, rest) = bytes.as_chunks::<2>();
                let text = char::decode_utf16(units.iter().map(|u| unit(*u)));
                rest.is_empty()
                    .then(|| text.collect::<std::result::Result<_, _>>().ok())?
            }
            Self::Utf32 => {
                let (units, rest) = bytes.as_chunks::<4>();
                let text = units.iter().map(|u| char::from_u32(u32::from_be_bytes(*u)));
                rest.is_empty().then(|| text.collect())?
            }
            Self::Table(characters) => {
                let mut text = String::with_capacity(bytes.len());
                let mut rest = bytes;
                while !rest.is_empty() {
                    let known = (1..=LONGEST.min(rest.len())).rev().find_map(|n| {
                        let (code, left) = rest.split_at(n);
                        Some((characters.get(code)?.as_str(), left))
                    });
                    if let Some((character, left)) = known {
                        text.push_str(character);
                        rest = left;
                    } else {
                        let (code, left) = rest.split_at_checked(LONGEST)?;
                        text.push(gb18030_plane(code)?);
                        rest = left;
                    }
                }
                Some(text)
            }
        }
    }
}

/// The character past U+FFFF a four-byte `gb18030` code names; the standard numbers them in order from 90 30 81 30.
fn gb18030_plane(code: &[u8]) -> Option<char> {
    let &[
        a @ 0x90..=0xE3,
        b @ 0x30..=0x39,
        c @ 0x81..=0xFE,
        d @ 0x30..=0x39,
    ] = code
    else {
        return None;
    };
    let nth = [(a, 0x90, 10), (b, 0x30, 126), (c, 0x81, 10), (d, 0x30, 1)]
        .into_iter()
        .fold(0, |n, (byte, first, next)| {
            (n + u32::from(byte - first)) * next
        });
    char::from_u32(0x1_0000 + nth)
}

/// `row` with the text of each column `charsets` names turned into UTF-8; the position of the first that is no text of its set otherwise.
pub(super) fn into_utf8(
    row: &mut [RivetValue],
    charsets: &[Option<Arc<Charset>>],
) -> std::result::Result<(), usize> {
    for (at, (cell, charset)) in row.iter_mut().zip(charsets).enumerate() {
        if let (RivetValue::Bytes(bytes), Some(charset)) = (&mut *cell, charset) {
            *cell = RivetValue::Bytes(charset.text(bytes).ok_or(at)?.into_bytes());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::mysql::column_charset::{
        BINARY_COLLATION, Charset, HeldNow, characters_query, code_patterns, held_now, held_since,
        into_utf8, read_by,
    };
    use crate::source::cdc::value::RivetValue;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// A column with a collation is text, one of a binary type holds bytes, and a server that does not say what its columns are is an error.
    #[test]
    fn a_column_is_text_binary_or_neither() {
        for (kind, collation, want) in [
            ("varchar", Some(8), Some(HeldNow::Text(8))),
            ("enum", Some(8), Some(HeldNow::Text(8))),
            ("varbinary", None, Some(HeldNow::Bytes)),
            ("mediumblob", None, Some(HeldNow::Bytes)),
            ("int", None, None),
        ] {
            assert_eq!(HeldNow::of(kind, collation), want, "{kind}");
        }
        let url = crate::mysql::fake_server::scripted(&[("c.COLUMN_NAME", Err(1142))]);
        let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
        assert!(held_now(&mut conn, "db", "t").is_err());
    }

    /// A column is what it was when its bytes, or its text in the same collation, are still written so.
    #[test]
    fn a_column_of_another_collation_or_kind_is_another_one() {
        for (written, now, same) in [
            (BINARY_COLLATION, Some(HeldNow::Bytes), true),
            (8, Some(HeldNow::Text(8)), true),
            (BINARY_COLLATION, Some(HeldNow::Text(8)), false),
            (8, Some(HeldNow::Bytes), false),
            (8, Some(HeldNow::Text(28)), false),
            (8, None, false),
        ] {
            assert_eq!(held_since(written, now), same, "{written} {now:?}");
        }
    }

    /// Bytes read by the character set they were written in, by the one the column has now when they were written as binary, and as they are when the column is binary now.
    #[test]
    fn a_retyped_columns_bytes_read_as_the_server_converts_them() {
        use HeldNow::{Bytes, Text};
        for (written, now, want) in [
            (8, None, Some(8)),
            (8, Some(Text(8)), Some(8)),
            (8, Some(Text(45)), Some(8)),
            (8, Some(Bytes), None),
            (45, Some(Text(8)), None),
            (BINARY_COLLATION, Some(Text(8)), Some(8)),
            (BINARY_COLLATION, Some(Text(45)), None),
            (BINARY_COLLATION, Some(Bytes), None),
            (BINARY_COLLATION, None, None),
        ] {
            assert_eq!(read_by(written, now), want, "{written} {now:?}");
        }
    }

    /// A character reads by the longest code the table holds (in `eucjpms` 8F is a character and leads others), and a code it does not hold is no text.
    #[test]
    fn a_text_reads_by_the_servers_characters() {
        let known = [
            (&b"a"[..], "a"),
            (b"\\", "\u{a5}"),
            (b"\xb1", "\u{ff71}"),
            (b"\x82\xa0", "\u{3042}"),
            (b"\x8f\xa2\xaf", "\u{2d8}"),
            (b"\x8f", "\u{8f}"),
            (b"\x81\x30\x81\x30", "\u{80}"),
        ];
        let table = Charset::Table(
            known
                .iter()
                .map(|(code, text)| (code.to_vec(), text.to_string()))
                .collect(),
        );
        let (codes, text): (Vec<&[u8]>, Vec<&str>) = known.into_iter().unzip();
        assert_eq!(table.text(&codes.concat()), Some(text.concat()));
        assert_eq!(table.text(b""), Some(String::new()));
        for bad in [&b"a\x82"[..], b"\xff", b"\x81\x30\x81\x31"] {
            assert_eq!(table.text(bad), None, "{bad:?}");
        }
    }

    /// The four-byte codes past U+FFFF are numbered in order, to the last character Unicode has.
    #[test]
    fn a_gb18030_code_past_the_first_plane_is_counted_out() {
        let table = Charset::Table(HashMap::new());
        for (code, want) in [
            (b"\x90\x30\x81\x30", Some("\u{10000}")),
            (b"\x90\x30\x81\x39", Some("\u{10009}")),
            (b"\x94\x39\xda\x33", Some("\u{1f4a9}")),
            (b"\xe3\x32\x9a\x35", Some("\u{10ffff}")),
            (b"\xe3\x32\x9a\x36", None),
            (b"\x8f\x30\x81\x30", None),
        ] {
            assert_eq!(table.text(code).as_deref(), want, "{code:?}");
        }
    }

    /// A set of Unicode's own units reads in its byte order, and half a unit or half a pair is no text.
    #[test]
    fn unicode_units_read_in_their_byte_order() {
        let of = |name| Charset::of_units(name).unwrap();
        let grin = "a\u{1f600}";
        for (name, bytes) in [
            ("utf16", &b"\0a\xd8\x3d\xde\0"[..]),
            ("ucs2", b"\0a\xd8\x3d\xde\0"),
            ("utf16le", b"a\0\x3d\xd8\0\xde"),
            ("utf32", b"\0\0\0a\0\x01\xf6\0"),
        ] {
            assert_eq!(of(name).text(bytes).as_deref(), Some(grin), "{name}");
            assert_eq!(of(name).text(&bytes[..bytes.len() - 1]), None, "{name}");
        }
        assert_eq!(of("utf16").text(b"\xd8\x3d"), None);
        assert!(Charset::of_units("latin1").is_none());
    }

    /// Each character set is asked for the lengths of code it has, and every half byte of a code joins the query.
    #[test]
    fn a_charset_is_asked_for_the_code_lengths_it_has() {
        for (charset, longest, digits) in [
            ("latin1", 1, &[2][..]),
            ("gbk", 2, &[2, 4]),
            ("ujis", 3, &[2, 4, 6]),
            ("gb18030", 4, &[2, 4, 8]),
        ] {
            let patterns = code_patterns(charset, longest);
            assert!(patterns.iter().map(|p| p.len()).eq(digits.iter().copied()));
        }
        let query = characters_query("gbk", &["8", "AB"]);
        for part in [
            "UNHEX(CONCAT(d0.h, d1.h)) USING gbk)",
            "LOCATE(d0.h, '8') > 0 AND LOCATE(d1.h, 'AB') > 0",
        ] {
            assert!(query.contains(part), "{query}");
        }
    }

    /// Only the text cells of a named column change; a cell that is no text of its set is named by its position.
    #[test]
    fn a_row_takes_utf8_in_the_named_columns_only() {
        let latin1 = Arc::new(Charset::Table(HashMap::from([(
            vec![0xE9],
            "\u{e9}".to_string(),
        )])));
        let bytes = |b: &[u8]| RivetValue::Bytes(b.to_vec());
        let charsets = [None, Some(latin1.clone()), Some(latin1)];
        let mut row = vec![bytes(b"\xe9"), bytes(b"\xe9\xe9"), RivetValue::Null];
        assert_eq!(into_utf8(&mut row, &charsets), Ok(()));
        assert_eq!(
            row,
            vec![
                bytes(b"\xe9"),
                bytes("\u{e9}\u{e9}".as_bytes()),
                RivetValue::Null
            ]
        );
        assert_eq!(
            into_utf8(&mut [bytes(b""), bytes(b"\xfe")], &charsets),
            Err(1)
        );
    }
}
