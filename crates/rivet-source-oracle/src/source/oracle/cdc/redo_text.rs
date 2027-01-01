//! Column values read from the SQL text LogMiner prints for one row change.

use crate::source::oracle::cdc::statement::Side;

/// What one image holds of each captured column: `None` when the text does not name it, `Some(None)` for NULL.
type Image = Vec<Option<Printed>>;

/// One value of the SQL text: `Ok(None)` for NULL.
pub(super) type Printed = Result<Option<String>, NoUtf8>;

/// A text with half of a surrogate pair, which has no UTF-8 form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct NoUtf8;

/// The SQL text of a change has a shape this reader does not know.
#[derive(Debug)]
pub(super) struct UnreadText {
    pub(super) owner: String,
    pub(super) table: String,
}

impl std::fmt::Display for UnreadText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "oracle cdc: the SQL text LogMiner printed for a change to `{}.{}` has a shape rivet \
             does not know; the values are asked for column by column, which is slower",
            self.owner, self.table
        )
    }
}

impl std::error::Error for UnreadText {}

impl crate::error::Coded for UnreadText {
    fn code(&self) -> crate::error::Code {
        crate::error::codes::SOURCE_CDC_UNDECODABLE
    }
}

/// The two images of one change.
#[derive(Debug, PartialEq)]
pub(super) struct Images {
    undo: Image,
    redo: Image,
}

impl Images {
    /// Column `j` of `side`.
    pub(super) fn take(&mut self, j: usize, side: Side) -> Option<Printed> {
        let image = match side {
            Side::Redo => &mut self.redo,
            Side::Undo => &mut self.undo,
        };
        image.get_mut(j)?.take()
    }
}

/// The part of a statement not read yet.
struct Rest<'a>(&'a str);

impl Rest<'_> {
    /// Step over `word`, or stay.
    fn eat(&mut self, word: &str) -> Option<()> {
        self.0 = self.0.trim_start().strip_prefix(word)?;
        Some(())
    }

    /// The text between two `quote` marks, a doubled mark inside being one.
    fn quoted(&mut self, quote: char) -> Option<String> {
        let mut out = String::new();
        let mut rest = self.0.trim_start().strip_prefix(quote)?;
        loop {
            let (head, tail) = rest.split_once(quote)?;
            out.push_str(head);
            match tail.strip_prefix(quote) {
                Some(more) => {
                    out.push(quote);
                    rest = more;
                }
                None => {
                    self.0 = tail;
                    return Some(out);
                }
            }
        }
    }

    /// The `"owner"."table"` of the statement.
    fn table(&mut self) -> Option<()> {
        self.quoted('"')?;
        self.eat(".")?;
        self.quoted('"').map(drop)
    }

    /// A value: NULL, or one or more literals joined by `||`; the pieces of `UNISTR` are read as one, because a character can be split between two.
    fn value(&mut self) -> Option<Printed> {
        if self.eat("NULL").is_some() {
            return Some(Ok(None));
        }
        let mut units: Vec<u16> = Vec::new();
        let mut out = String::new();
        let mut whole = true;
        loop {
            let escaped = self.eat("UNISTR(").is_some();
            if escaped {
                units.extend(unistr(&self.quoted('\'')?)?);
                self.eat(")")?;
            } else {
                whole &= read_into(&mut out, &mut units);
                out.push_str(&self.literal()?);
            }
            if self.eat("||").is_none() {
                break;
            }
        }
        whole &= read_into(&mut out, &mut units);
        let whole = seeded!("oracle-cdc-broken-text-replaced", true, whole);
        Some(whole.then_some(Some(out)).ok_or(NoUtf8))
    }

    /// One quoted text, or the first argument of a conversion LogMiner prints around it.
    fn literal(&mut self) -> Option<String> {
        if let Some(text) = self.quoted('\'') {
            return Some(text);
        }
        [
            "TO_DATE(",
            "TO_TIMESTAMP(",
            "TO_TIMESTAMP_TZ(",
            "HEXTORAW(",
            "TO_YMINTERVAL(",
            "TO_DSINTERVAL(",
        ]
        .iter()
        .find_map(|call| self.eat(call))?;
        let text = self.quoted('\'')?;
        if self.eat(",").is_some() {
            self.quoted('\'')?;
        }
        self.eat(")")?;
        Some(text)
    }

    /// Give `set` the name and the value of each column the `where` clause names.
    fn conditions(&mut self, mut set: impl FnMut(&str, Printed)) -> Option<()> {
        self.eat("where")?;
        loop {
            if self.eat("ROWID").is_some() {
                self.eat("=")?;
                self.quoted('\'')?;
            } else {
                let name = self.quoted('"')?;
                let value = match self.eat("IS NULL") {
                    Some(()) => Ok(None),
                    None => {
                        self.eat("=")?;
                        self.value()?
                    }
                };
                set(&name, value);
            }
            if self.eat("and").is_none() {
                return Some(());
            }
        }
    }
}

/// The values of the columns `key` in the block LogMiner prints to open a large value of one row; `None` for a text of another shape or without one of them.
pub(super) fn locator_key(sql: &str, key: &[&str]) -> Option<Vec<String>> {
    let (_, select) = sql.split_once("BEGIN")?;
    let mut rest = Rest(select);
    rest.eat("select")?;
    rest.quoted('"')?;
    rest.eat("into")?;
    ["loc_c", "loc_b", "loc_nc"]
        .iter()
        .find_map(|variable| rest.eat(variable))?;
    rest.eat("from")?;
    rest.table()?;
    let mut values = vec![None; key.len()];
    rest.conditions(|name, value| {
        let named = key.iter().zip(&mut values).find(|(k, _)| **k == name);
        if let (Some((_, slot)), Ok(value)) = (named, value) {
            *slot = value;
        }
    })?;
    rest.eat("for update")?;
    if !ends(&rest) {
        return None;
    }
    values.into_iter().collect()
}

/// Move the text of `units` to the end of `out`; `false` when they hold half of a surrogate pair.
fn read_into(out: &mut String, units: &mut Vec<u16>) -> bool {
    let read = String::from_utf16(units);
    out.push_str(
        &read
            .as_ref()
            .map_or_else(|_| String::from_utf16_lossy(units), Clone::clone),
    );
    units.clear();
    read.is_ok()
}

/// The UTF-16 units `UNISTR` makes: `\XXXX` is one and `\\` a backslash.
fn unistr(text: &str) -> Option<Vec<u16>> {
    let mut parts = text.split('\\');
    let mut units: Vec<u16> = parts.next()?.encode_utf16().collect();
    while let Some(part) = parts.next() {
        if part.is_empty() {
            units.push(u16::from(b'\\'));
            units.extend(parts.next()?.encode_utf16());
            continue;
        }
        let (hex, plain) = part.split_at_checked(4)?;
        units.push(u16::from_str_radix(hex, 16).ok()?);
        units.extend(plain.encode_utf16());
    }
    Some(units)
}

/// Read an `insert`, `update` or `delete` LogMiner printed for a table with `columns`; `None` for a text of another shape.
pub(super) fn images(sql: &str, columns: &[String]) -> Option<Images> {
    let mut images = Images {
        undo: vec![None; columns.len()],
        redo: vec![None; columns.len()],
    };
    let mut hint = 0;
    let mut set = |image: &mut Image, name: &str, value: Printed| {
        if columns.get(hint).is_none_or(|c| c != name) {
            hint = columns.iter().position(|c| c == name).unwrap_or(usize::MAX);
        }
        if let Some(slot) = image.get_mut(hint) {
            *slot = Some(value);
        }
        hint = hint.wrapping_add(1);
    };
    let mut rest = Rest(sql);
    if rest.eat("insert into").is_some() {
        rest.table()?;
        rest.eat("(")?;
        let mut names = vec![rest.quoted('"')?];
        while rest.eat(",").is_some() {
            names.push(rest.quoted('"')?);
        }
        rest.eat(")")?;
        rest.eat("values")?;
        rest.eat("(")?;
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                rest.eat(",")?;
            }
            set(&mut images.redo, name, rest.value()?);
        }
        rest.eat(")")?;
        return ends(&rest).then_some(images);
    }
    if rest.eat("update").is_some() {
        rest.table()?;
        rest.eat("set")?;
        loop {
            let name = rest.quoted('"')?;
            rest.eat("=")?;
            set(&mut images.redo, &name, rest.value()?);
            if rest.eat(",").is_none() {
                break;
            }
        }
    } else {
        rest.eat("delete from")?;
        rest.table()?;
    }
    rest.conditions(|name, value| set(&mut images.undo, name, value))?;
    ends(&rest).then_some(images)
}

/// Whether nothing but the closing `;` is left.
fn ends(rest: &Rest<'_>) -> bool {
    matches!(rest.0.trim(), "" | ";")
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc::redo_text::{NoUtf8, images, locator_key, unistr};
    use crate::source::oracle::cdc::statement::Side;

    /// Each column of `sql` as `(redo, undo)`: `-` is not named, `NULL` is NULL.
    fn read(sql: &str, columns: &[&str]) -> Option<Vec<(String, String)>> {
        let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
        let mut images = images(sql, &columns)?;
        let mut side = |j, side| match images.take(j, side) {
            None => "-".to_string(),
            Some(Ok(None)) => "NULL".to_string(),
            Some(Ok(Some(text))) => format!("[{text}]"),
            Some(Err(NoUtf8)) => "no UTF-8".to_string(),
        };
        Some(
            (0..columns.len())
                .map(|j| (side(j, Side::Redo), side(j, Side::Undo)))
                .collect(),
        )
    }

    /// The block LogMiner prints to open the large value of the row `of` names.
    fn block(of: &str) -> String {
        format!(
            "DECLARE \n loc_c CLOB; \n buf_c VARCHAR2(6192); \nBEGIN\n select \"C\" into loc_c from \
             \"RIVET\".\"T\" where {of} for update;\n"
        )
    }

    #[test]
    fn the_block_that_opens_a_large_value_names_its_row_by_key() {
        let of = "\"ID\" = '7' and \"V\" = 'it''s\n for update' and \"W\" IS NULL and \"K\" = UNISTR('\\00e9')";
        let key = |names: &[&str]| locator_key(&block(of), names);
        assert_eq!(key(&["ID"]), Some(vec!["7".into()]));
        assert_eq!(key(&["K", "ID"]), Some(vec!["é".into(), "7".into()]));
        assert_eq!(key(&["W"]), None, "a NULL names no row");
        assert_eq!(key(&["ABSENT"]), None);
        let blob = block(of).replace("into loc_c", "into loc_b");
        assert_eq!(locator_key(&blob, &["ID"]), Some(vec!["7".into()]));
        for cut in [
            "\"ID\" = '7' and \"V\" = 'x",
            "\"ID\" = '7' or",
            "\"ID\" = TRUE",
        ] {
            assert_eq!(locator_key(&block(cut), &["ID"]), None, "{cut}");
        }
        let goes_on = block(of).replace("for update;", "for update; x");
        assert_eq!(locator_key(&goes_on, &["ID"]), None);
        let half = block(r#""ID" = UNISTR('\D83D')"#);
        assert_eq!(locator_key(&half, &["ID"]), None);
    }

    /// The literals below are LogMiner's own of 26ai and 21c under the session settings of the stream.
    #[test]
    fn every_literal_logminer_prints_is_read_as_its_value() {
        for (literal, value) in [
            ("'-.5'", "[-.5]"),
            ("'1.00E+125'", "[1.00E+125]"),
            ("'Nan'", "[Nan]"),
            (
                r#"TO_DATE('-0044-03-15T00:00:00.000000', 'SYYYY-MM-DD"T"HH24:MI:SS".000000"')"#,
                "[-0044-03-15T00:00:00.000000]",
            ),
            (
                "TO_TIMESTAMP(' 2020-01-01T00:00:00.123456789')",
                "[ 2020-01-01T00:00:00.123456789]",
            ),
            (
                "TO_TIMESTAMP_TZ(' 2020-01-01T00:00:00.500000 +05:30')",
                "[ 2020-01-01T00:00:00.500000 +05:30]",
            ),
            (r#"'it''s "x" and'"#, r#"[it's "x" and]"#),
            ("'q'''", "[q']"),
            ("''", "[]"),
            ("'a' || 'b'", "[ab]"),
            (
                "UNISTR('\\0416\\4E2D') || UNISTR('\\D83D\\DE00 ''')",
                "[\u{416}中😀 ']",
            ),
            (
                "UNISTR('\\0416\\D83D') || UNISTR('\\DE00') || 'x' || UNISTR('\\0416')",
                "[\u{416}😀x\u{416}]",
            ),
            ("HEXTORAW('00ff')", "[00ff]"),
            ("TO_YMINTERVAL('-000000000-01')", "[-000000000-01]"),
            (
                "TO_DSINTERVAL('+999999999 01:02:03.500000000')",
                "[+999999999 01:02:03.500000000]",
            ),
            ("NULL", "NULL"),
        ] {
            let sql = format!(
                r#"insert into "O"."we'ird"("ID","sp, x","Z") values ('1',{literal},'2');"#
            );
            let redo: Vec<String> = read(&sql, &["ID", "sp, x", "Z"])
                .unwrap_or_else(|| panic!("{sql}"))
                .into_iter()
                .map(|(redo, undo)| format!("{redo}{undo}"))
                .collect();
            assert_eq!(redo, ["[1]-".into(), format!("{value}-"), "[2]-".into()]);
        }
    }

    #[test]
    fn an_update_and_a_delete_carry_what_their_clauses_name() {
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        let update = "update \"O\".\"T\" set \"N\" = '5', \"V\" = NULL where \"ID\" = '1' and \"N\" IS NULL \
                      and \"V\" = 'a and \"N\" = ''7''\n;' and ROWID = 'AAASe/AAYAADJGNAAA';";
        assert_eq!(
            read(update, &["ID", "N", "V", "GONE"]).unwrap(),
            [
                pair("-", "[1]"),
                pair("[5]", "NULL"),
                pair("NULL", "[a and \"N\" = '7'\n;]"),
                pair("-", "-")
            ]
        );
        let delete = r#"delete from "O"."T" where "ID" = '1' and "HIDDEN" = HEXTORAW('00') and "V" IS NULL and ROWID = 'A';"#;
        assert_eq!(
            read(delete, &["V", "ID"]).unwrap(),
            [pair("-", "NULL"), pair("-", "[1]")]
        );
    }

    #[test]
    fn a_text_of_another_shape_is_not_read() {
        for sql in [
            "",
            "Unsupported",
            r#"insert into "O"."T"("ID") values ('1"#,
            r#"insert into "O"."T"("ID","V") values ('1');"#,
            r#"insert into "O"."T"("ID") values (EMPTY_CLOB());"#,
            r#"insert into "O"."T"("ID") values ('1') returning 1;"#,
            r#"update "O"."T" set "ID" = Unsupported Type where "ID" = '1';"#,
            r#"update "O"."T" set "ID" = '1';"#,
            r#"delete from "O"."T" where "ID" = '1' or 1 = 1;"#,
        ] {
            assert_eq!(read(sql, &["ID", "V"]), None, "{sql}");
        }
    }

    /// Half of a surrogate pair is told apart from a text of another shape, in its own column only.
    #[test]
    fn half_of_a_surrogate_pair_has_no_utf8_form() {
        for literal in [
            r"UNISTR('\D83D')",
            r"UNISTR('\DE00x')",
            r"UNISTR('\D83D') || 'x' || UNISTR('\DE00')",
            r"'x' || UNISTR('\D83D')",
            r"UNISTR('\D83D') || 'x'",
        ] {
            let sql = format!(r#"insert into "O"."T"("ID","V") values ('1',{literal});"#);
            let read = read(&sql, &["ID", "V"]).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!([&read[0].0, &read[1].0], ["[1]", "no UTF-8"], "{sql}");
        }
    }

    #[test]
    fn unistr_reads_units_and_a_doubled_backslash() {
        let text = |escaped: &str| String::from_utf16(&unistr(escaped)?).ok();
        assert_eq!(text(r"a\\b\005Cc").as_deref(), Some(r"a\b\c"));
        assert_eq!(text(r"\\\\0416").as_deref(), Some(r"\\0416"));
        for bad in [r"\041", r"\zzzz", r"\"] {
            assert_eq!(unistr(bad), None, "{bad}");
        }
    }
}
