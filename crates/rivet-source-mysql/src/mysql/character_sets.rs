//! The character sets of text columns, and which of them has every letter of another.

use mysql::prelude::Queryable as _;

use crate::error::Result;
use crate::mysql::cdc::ddl::word_is;
use crate::mysql::errors::My as _;
use crate::mysql::statement::Tok;

/// What stands between a type and its character set in the mark of a column.
const MARK: &str = " character set ";

/// The type `of` with the character set `set`, as a mark spells it.
pub(super) fn of_type(of: &str, set: &str) -> String {
    let (of, _) = cut(of);
    let set = set.to_ascii_lowercase();
    let set = if set == "utf8" { "utf8mb3" } else { &set };
    format!("{of}{MARK}{set}")
}

/// A mark cut into its type and its character set; a label of an ENUM that reads like one is the type's own.
pub(super) fn cut(mark: &str) -> (&str, Option<&str>) {
    match mark.rsplit_once(MARK) {
        Some((of, set)) if !set.contains('\'') => (of, Some(set)),
        Some(_) | None => (mark, None),
    }
}

/// The mark `definition` with its character set under the one name rivet keeps: a server before 8.0.30 calls `utf8mb3` `utf8`.
pub(super) fn spelled_once(definition: String) -> String {
    match cut(&definition) {
        (of, Some(set)) => of_type(of, set),
        (_, None) => definition,
    }
}

/// The character set a specification names, by itself or through a collation; `None` for none, and for the default.
pub(super) fn named(spec: &[Tok<'_>]) -> Option<String> {
    let word = |at: usize| match spec.get(at) {
        Some(Tok::Word(w)) => Some(w.to_ascii_lowercase()),
        Some(Tok::Quoted { .. }) => spec.get(at).and_then(Tok::identifier),
        Some(Tok::Blank(_) | Tok::Punct(_)) | None => None,
    };
    let after = |at: usize| {
        let assigned = spec.get(at) == Some(&Tok::Punct('='));
        word(at + usize::from(assigned))
    };
    let set = (0..spec.len()).find_map(|at| {
        if word_is(spec, at, "charset") {
            return after(at + 1);
        }
        let written = ["character", "char"].iter().any(|w| word_is(spec, at, w));
        (written && word_is(spec, at + 1, "set")).then(|| after(at + 2))?
    });
    let collated = || {
        let at = (0..spec.len()).find(|&at| word_is(spec, at, "collate"))?;
        Some(of_collation(&after(at + 1)?).to_string())
    };
    set.or_else(collated).filter(|set| set != "default")
}

/// The character set of the collation `name`.
fn of_collation(name: &str) -> &str {
    name.split_once('_').map_or(name, |(set, _)| set)
}

/// The character set a column added to `table` gets, and the text columns it has with their types.
pub(super) fn of_table(
    conn: &mut mysql::Conn,
    schema: &str,
    table: &str,
) -> Result<(String, Vec<(String, String)>)> {
    let collation: Option<Option<String>> = conn
        .exec_first(
            "SELECT TABLE_COLLATION FROM information_schema.TABLES \
              WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, table),
        )
        .my()?;
    let texts = conn
        .exec(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS \
              WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CHARACTER_SET_NAME IS NOT NULL \
                AND DATA_TYPE NOT IN ('enum', 'set')",
            (schema, table),
        )
        .my()?;
    let collation = collation.flatten().unwrap_or_default();
    Ok((of_collation(&collation).to_string(), texts))
}

/// Whether the character set `to` has every letter `from` can hold.
pub(super) fn holds_all(from: &str, to: &str) -> bool {
    let every = |set: &str| ["utf8mb4", "utf16", "utf16le", "utf32", "gb18030"].contains(&set);
    let most = |set: &str| ["utf8mb3", "ucs2"].contains(&set);
    from == to || every(to) || (most(to) && !every(from)) || (from == "ascii" && to != "swe7")
}

#[cfg(test)]
mod tests {
    use crate::mysql::character_sets::{cut, holds_all, of_type, spelled_once};

    /// A set of Unicode has the letters of every other one, one without the supplementary planes all but theirs, and a set of one region its own and those of ASCII.
    #[test]
    fn a_character_set_holds_its_own_letters_and_those_of_a_smaller_one() {
        for (from, to, holds) in [
            ("latin1", "latin1", true),
            ("latin1", "utf8mb4", true),
            ("latin1", "utf8mb3", true),
            ("sjis", "ucs2", true),
            ("utf8mb3", "ucs2", true),
            ("utf8mb3", "utf16", true),
            ("ascii", "latin1", true),
            ("utf8mb4", "gb18030", true),
            ("utf8mb4", "utf8mb3", false),
            ("utf32", "ucs2", false),
            ("utf8mb4", "latin1", false),
            ("latin1", "latin2", false),
            ("latin1", "ascii", false),
            ("ascii", "swe7", false),
        ] {
            assert_eq!(holds_all(from, to), holds, "{from} to {to}");
        }
    }

    /// A mark gives back its type and its set, and a label of an ENUM is never one.
    #[test]
    fn a_mark_is_cut_where_its_character_set_begins() {
        assert_eq!(of_type("text", "UTF8"), "text character set utf8mb3");
        assert_eq!(of_type("text character set a", "b"), "text character set b");
        assert_eq!(cut("char(3) character set big5"), ("char(3)", Some("big5")));
        let old = spelled_once("text character set utf8".to_string());
        assert_eq!(old, of_type("text", "utf8mb3"));
        assert_eq!(cut("int"), ("int", None));
        let label = "enum('a character set b')";
        assert_eq!(cut(label), (label, None));
    }
}
