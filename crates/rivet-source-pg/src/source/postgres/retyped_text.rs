//! The `test_decoding` half of [`retyped`](super::retyped): a printed cell cast by the server to the type its column has now.

use crate::config::dial::postgres::Pg as _;
use std::collections::{BTreeMap, HashMap, HashSet};

use postgres::Client;
use postgres::types::Type;

use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::cdc::ChangeEvent;
use crate::source::postgres::cdc::spill::BROKEN;
use crate::source::postgres::pgoutput::{Cell, retyped_refusal};
use crate::source::postgres::retyped::{Asked, Cast, TypeNow, place, print_casts};
use crate::source::postgres::td_line::{Line, LineOp, RawColumn, split_qualified_ident, tokenize};

/// The columns of `$1`.`$2` as the catalog holds them, each with the label a log line gives its type.
const COLUMNS_NOW_SQL: &str = "\
    SELECT a.attname::pg_catalog.text, pg_catalog.format_type(a.atttypid, NULL), a.atttypid, \
           a.atttypmod, pg_catalog.format_type(a.atttypid, a.atttypmod) \
      FROM pg_catalog.pg_attribute a \
      JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $1::pg_catalog.text AND c.relname = $2::pg_catalog.text \
       AND a.attnum > 0 AND NOT a.attisdropped";

/// The built-in types a log line labels as one of `$1`; their labels never change their meaning.
const BUILT_IN_SQL: &str = "\
    SELECT pg_catalog.format_type(t.oid, NULL), t.oid, pg_catalog.format_type(t.oid, -1) \
      FROM pg_catalog.pg_type t \
     WHERE t.oid < 16384 AND pg_catalog.format_type(t.oid, NULL) = ANY($1::pg_catalog.text[])";

/// The type a column has now, and the label a log line gives it.
#[derive(Debug, Clone)]
struct Now {
    label: String,
    of: TypeNow,
}

/// A built-in type by its label.
#[derive(Debug, Clone)]
struct BuiltIn {
    oid: u32,
    name: String,
}

/// A cell as asked of the server: the label it was written under, the type wanted, its text.
type Key = (String, String, String);

/// What names the type a cell of `schema`, `table` was written under, `None` when nothing does.
type Written<'a> = &'a dyn Fn(&str, &str, &RawColumn) -> Option<String>;

/// The types the captured columns have now, and the cells of the batch in hand cast to them.
#[derive(Debug, Default)]
pub(crate) struct RetypedText {
    now: HashMap<(String, String), HashMap<String, Now>>,
    read_again: HashSet<(String, String)>,
    built_in: HashMap<String, Option<BuiltIn>>,
    done: HashMap<Key, std::result::Result<String, String>>,
}

/// The columns of a line the server has no value for, by the image they stand in.
#[derive(Debug, Default)]
pub(crate) struct Refused {
    new: Vec<String>,
    old: Vec<String>,
}

impl Refused {
    /// `change` with the refusal of each image that holds such a column.
    pub(crate) fn on(self, change: Option<ChangeEvent>) -> Option<ChangeEvent> {
        let mut change = change?;
        let why = |columns: &[String]| {
            (!columns.is_empty()).then(|| retyped_refusal(&change.schema, &change.table, columns))
        };
        let (new, old) = (why(&self.new), why(&self.old));
        change.poison = new.or(change.poison);
        change.before_poison = old.or(change.before_poison);
        Some(change)
    }
}

/// Whether a cell carries a value the server can cast: not NULL, not the unchanged-TOAST marker, and no text with bytes that are not UTF-8.
fn holds_a_value(c: &RawColumn) -> bool {
    !c.value.contains(BROKEN)
        && (c.quoted || (c.value != "null" && c.value != "unchanged-toast-datum"))
}

/// The digits after the decimal point of a number or a time.
fn fraction_digits(text: &str) -> i32 {
    let digits = text.split_once('.').map_or(0, |(_, rest)| {
        rest.bytes().take_while(u8::is_ascii_digit).count()
    });
    i32::try_from(digits).unwrap_or(i32::MAX)
}

/// Whether `text` of the type `now` is already as its length, scale or precision prints it.
fn fits(now: &TypeNow, text: &str) -> bool {
    let m = now.modifier;
    if m < 0 {
        return true;
    }
    let oid = |t: Type| t.oid() == now.oid;
    let long = |n: usize| i32::try_from(n).unwrap_or(i32::MAX);
    let chars = || long(text.chars().count());
    if oid(Type::VARCHAR) || oid(Type::VARCHAR_ARRAY) {
        return chars() <= m - 4;
    }
    if oid(Type::VARBIT) {
        return long(bits(text).len()) <= m;
    }
    if oid(Type::NUMERIC) {
        let scale = (((m - 4) & 0x7ff) ^ 1024) - 1024;
        return !text.ends_with(|c: char| c.is_ascii_digit()) || fraction_digits(text) == scale;
    }
    if oid(Type::TIME) || oid(Type::TIMETZ) || oid(Type::TIMESTAMP) || oid(Type::TIMESTAMPTZ) {
        return fraction_digits(text) <= m;
    }
    if oid(Type::BPCHAR) {
        return chars() == m - 4;
    }
    oid(Type::BIT) && long(bits(text).len()) == m
}

/// The digits of a bit string printed as `B'0101'`.
fn bits(text: &str) -> &str {
    text.strip_prefix("B'")
        .and_then(|t| t.strip_suffix('\''))
        .unwrap_or(text)
}

/// The type a cell must be cast from, by its label, when its column has another now; `None` when it stands as it is.
fn wants(now: &Now, written: Option<String>, c: &RawColumn) -> Option<String> {
    if !holds_a_value(c) || (c.typ == now.label && fits(&now.of, &c.value)) {
        return None;
    }
    match written {
        None => (now.of.oid == Type::BPCHAR.oid()).then(|| "text".to_string()),
        some => some,
    }
}

/// The key of a cell asked under `label`.
fn key(label: String, now: &Now, c: &RawColumn) -> Key {
    (label, now.of.name.clone(), c.value.clone())
}

impl RetypedText {
    /// Forget the cells of the batch before.
    pub(crate) fn next_batch(&mut self) {
        self.done.clear();
        self.read_again.clear();
    }

    /// Read the types of the line's columns: once a table, or, when `follow`, once more a batch that shows another label.
    fn learn(
        &mut self,
        client: &mut Client,
        at: &(String, String),
        line: &Line<'_>,
        follow: bool,
    ) -> Result<()> {
        let moved = |now: &HashMap<String, Now>| {
            line.new
                .iter()
                .chain(line.old.iter().flatten())
                .any(|c| now.get(&c.name).is_some_and(|n| n.label != c.typ))
        };
        let unread = match self.now.get(at) {
            None => true,
            Some(now) => follow && moved(now) && !self.read_again.contains(at),
        };
        if !unread {
            return Ok(());
        }
        self.read_again.insert(at.clone());
        let rows = read_pinned_text(client, |c| c.query(COLUMNS_NOW_SQL, &[&at.0, &at.1])).pg()?;
        let columns = rows
            .iter()
            .map(|r| {
                let of = TypeNow {
                    oid: r.get(2),
                    modifier: r.get(3),
                    name: r.get(4),
                };
                (
                    r.get(0),
                    Now {
                        label: r.get(1),
                        of,
                    },
                )
            })
            .collect();
        self.now.insert(at.clone(), columns);
        Ok(())
    }

    /// The cells of `line` to cast, each with its column's type now.
    fn wanted(
        &self,
        at: &(String, String),
        line: &Line<'_>,
        keep: Option<&[String]>,
        written: Written<'_>,
    ) -> Vec<(Key, TypeNow)> {
        let Some(now) = self.now.get(at) else {
            return Vec::new();
        };
        line.new
            .iter()
            .chain(line.old.iter().flatten())
            .filter(|c| keep.is_none_or(|k| k.contains(&c.name)))
            .filter_map(|c| {
                let now = now.get(&c.name)?;
                let label = wants(now, written(&at.0, &at.1, c), c)?;
                Some((key(label, now, c), now.of.clone()))
            })
            .filter(|(key, _)| !matches!(self.built_in.get(&key.0), Some(None)))
            .collect()
    }

    /// Have the server cast the retyped cells of `line`, and with them those of the lines `ahead`; whether the line has any.
    pub(crate) fn ask(
        &mut self,
        client: &mut Client,
        line: &Line<'_>,
        ahead: &[(String, String)],
        keep: Option<&[String]>,
        written: Written<'_>,
        follow: bool,
    ) -> Result<bool> {
        let at = split_qualified_ident(line.relations);
        self.learn(client, &at, line, follow)?;
        let mine = self.wanted(&at, line, keep, written);
        if mine.iter().all(|(key, _)| self.done.contains_key(key)) {
            return Ok(!mine.is_empty());
        }
        let mut cells: BTreeMap<Key, TypeNow> = mine.into_iter().collect();
        for (_, row) in ahead {
            let Some(next) = tokenize(row) else {
                continue;
            };
            if split_qualified_ident(next.relations) == at {
                cells.extend(self.wanted(&at, &next, keep, written));
            }
        }
        cells.retain(|key, _| !self.done.contains_key(key));
        self.learn_built_in(client, &cells)?;
        self.cast(client, cells)?;
        Ok(true)
    }

    /// Look up the labels of `cells` not met before among the built-in types.
    fn learn_built_in(
        &mut self,
        client: &mut Client,
        cells: &BTreeMap<Key, TypeNow>,
    ) -> Result<()> {
        let unmet: HashSet<&String> = cells
            .keys()
            .map(|(label, _, _)| label)
            .filter(|l| !self.built_in.contains_key(*l))
            .collect();
        if unmet.is_empty() {
            return Ok(());
        }
        let labels: Vec<&String> = unmet.into_iter().collect();
        let rows = read_pinned_text(client, |c| c.query(BUILT_IN_SQL, &[&labels])).pg()?;
        self.built_in
            .extend(labels.into_iter().map(|l| (l.clone(), None)));
        for r in rows {
            let of = BuiltIn {
                oid: r.get(1),
                name: r.get(2),
            };
            self.built_in.insert(r.get(0), Some(of));
        }
        Ok(())
    }

    /// Cast `cells` and hold each answer; a cell of a type that is not built in is left as it is.
    fn cast(&mut self, client: &mut Client, cells: BTreeMap<Key, TypeNow>) -> Result<()> {
        let mut casts: Vec<Cast> = Vec::new();
        let mut keys: BTreeMap<Asked, Key> = BTreeMap::new();
        for (key, to) in cells {
            let Some(Some(from)) = self.built_in.get(&key.0) else {
                continue;
            };
            let cast = Cast {
                from: from.oid,
                from_name: from.name.clone(),
                to,
            };
            let text = if key.0.starts_with("bit") {
                bits(&key.2)
            } else {
                &key.2
            };
            let asked = (place(&mut casts, cast), true, text.as_bytes().to_vec());
            keys.insert(asked, key);
        }
        let mut printed = print_casts(client, &casts, keys.keys().cloned().collect())?;
        for (asked, key) in keys {
            let answer = match printed.remove(&asked) {
                Some(Cell::Text(text)) => Ok(String::from_utf8_lossy(&text).into_owned()),
                Some(Cell::Refused(why)) => Err(why),
                None | Some(Cell::Null | Cell::ToastUnchanged | Cell::Binary(_)) => continue,
            };
            self.done.insert(key, answer);
        }
        Ok(())
    }

    /// Put the cast cells of `line` in place under their columns' labels now, and name those the server has no value for.
    pub(crate) fn apply(&self, line: &mut Line<'_>, written: Written<'_>) -> Refused {
        let mut refused = Refused::default();
        let at = split_qualified_ident(line.relations);
        let Some(now) = self.now.get(&at).filter(|_| !self.done.is_empty()) else {
            return refused;
        };
        let bring = |cells: &mut Vec<RawColumn>, refused: &mut Vec<String>| {
            for c in cells {
                let Some(now) = now.get(&c.name) else {
                    continue;
                };
                let Some(label) = wants(now, written(&at.0, &at.1, c), c) else {
                    continue;
                };
                match self.done.get(&key(label, now, c)) {
                    Some(Ok(text)) => {
                        c.typ.clone_from(&now.label);
                        c.value.clone_from(text);
                        c.quoted = true;
                        if now.of.oid == Type::BIT.oid() || now.of.oid == Type::VARBIT.oid() {
                            c.value = format!("B'{text}'");
                        }
                    }
                    Some(Err(why)) => refused.push(format!("{} ({why})", c.name)),
                    None => {}
                }
            }
        };
        bring(&mut line.new, &mut refused.new);
        if let Some(old) = line.old.as_mut() {
            let of = if line.op == LineOp::Delete {
                &mut refused.new
            } else {
                &mut refused.old
            };
            bring(old, of);
        }
        refused
    }
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::spill::BROKEN;
    use crate::source::postgres::retyped_text::holds_a_value;
    use crate::source::postgres::td_line::RawColumn;

    /// NULL and an unchanged TOAST are told from the same words in quotes, and a broken text is never cast.
    #[test]
    fn only_a_whole_value_is_cast() {
        let broken = format!("c{BROKEN}");
        for (value, quoted, holds) in [
            ("null", false, false),
            ("null", true, true),
            ("unchanged-toast-datum", false, false),
            ("unchanged-toast-datum", true, true),
            ("7", false, true),
            (broken.as_str(), true, false),
            (broken.as_str(), false, false),
        ] {
            let c = RawColumn {
                name: "v".into(),
                typ: "text".into(),
                value: value.into(),
                quoted,
            };
            assert_eq!(holds_a_value(&c), holds, "{value} {quoted}");
        }
    }
}
