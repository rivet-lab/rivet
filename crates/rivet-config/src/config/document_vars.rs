//! `${name}` placeholders of a config document: each is filled inside the YAML scalar that holds it, so a value never adds a key, a list item or a comment, and a placeholder in a comment is text.

use serde_yaml_ng::Value;
use std::collections::BTreeMap;

use crate::config::resolve::{substitute, value_of};
use crate::error::Result;

type Params = BTreeMap<String, String>;

/// The marks around the number that stands for one placeholder while the document is parsed.
const MARK: (char, char) = ('\u{E002}', '\u{E003}');

/// The mark of the placeholder `i`.
fn mark(i: usize) -> String {
    format!("{}{i}{}", MARK.0, MARK.1)
}

/// `text` with the mark of each placeholder replaced by `with(i)`; what is put in is not read again.
fn filled(text: &str, with: impl Fn(usize) -> String) -> String {
    let mut out = String::with_capacity(text.len());
    let mut pieces = text.split(MARK.0);
    out.push_str(pieces.next().unwrap_or_default());
    for piece in pieces {
        let marked = piece.split_once(MARK.1);
        match marked.and_then(|(i, rest)| Some((i.parse().ok()?, rest))) {
            Some((i, rest)) => {
                out.push_str(&with(i));
                out.push_str(rest);
            }
            None => {
                out.push(MARK.0);
                out.push_str(piece);
            }
        }
    }
    out
}

/// The placeholders marked in `text`, in order.
fn marks_in(text: &str) -> Vec<usize> {
    let pieces = text.split(MARK.0).skip(1);
    pieces
        .filter_map(|p| p.split_once(MARK.1)?.0.parse().ok())
        .collect()
}

/// How YAML reads the scalar a placeholder stands in.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Style {
    Plain,
    Single,
    Double,
    Block,
}

/// A config document with its placeholders numbered, and the scalars that hold them.
pub(super) struct Document {
    text: String,
    names: Vec<String>,
    tree: Value,
    scalars: Vec<String>,
}

impl Document {
    /// Read `written`; `None` when it is no YAML while its placeholders hold no structure.
    pub(super) fn read(written: &str) -> Option<Self> {
        let mut names = Vec::new();
        let marked = substitute(written, |name| {
            names.push(name.to_string());
            Ok::<_, std::convert::Infallible>(mark(names.len() - 1))
        });
        let Ok(text) = marked;
        let tree: Value = serde_yaml_ng::from_str(&text).ok()?;
        let mut scalars = Vec::new();
        strings(&tree, &mut |s| {
            if s.contains(MARK.0) {
                scalars.push(s.to_string());
            }
        });
        Some(Self {
            text,
            names,
            tree,
            scalars,
        })
    }

    /// The names of the placeholders a scalar holds, in the order of the document; one in a comment is not among them.
    fn names(&self) -> Vec<&str> {
        let mut held: Vec<usize> = self.scalars.iter().flat_map(|s| marks_in(s)).collect();
        held.sort_unstable();
        held.into_iter().map(|i| self.name(i)).collect()
    }

    fn name(&self, i: usize) -> &str {
        self.names.get(i).map_or("", String::as_str)
    }

    /// The document with each placeholder of a scalar replaced by its value from `params`, else from the environment.
    pub(super) fn resolved(&self, params: Option<&Params>) -> Result<String> {
        let mut values = BTreeMap::new();
        for name in self.names() {
            values.insert(name.to_string(), value_of(name, params)?);
        }
        let value = |i: usize| values.get(self.name(i)).cloned().unwrap_or_default();
        let mut text = self.text.clone();
        let mut put: BTreeMap<usize, String> = BTreeMap::new();
        for scalar in &self.scalars {
            let held = marks_in(scalar);
            let whole = filled(scalar, value);
            if held.iter().all(|i| is_bare(&value(*i))) {
                put.extend(held.iter().map(|i| (*i, value(*i))));
                continue;
            }
            match self.style(scalar) {
                Style::Double => {
                    put.extend(held.iter().map(|i| (*i, escaped(&value(*i)))));
                }
                Style::Block => put.extend(held.iter().map(|i| {
                    let margin = format!("\n{}", self.margin(scalar, *i));
                    (*i, value(*i).replace('\n', &margin))
                })),
                style @ (Style::Plain | Style::Single) => {
                    let plain = style == Style::Plain;
                    let whole = match plain {
                        true => whole.trim_end_matches(['\n', '\r']),
                        false => &whole,
                    };
                    let spelled = match plain {
                        true => scalar.clone(),
                        false => format!("'{}'", scalar.replace('\'', "''")),
                    };
                    let id = self.names.len() + put.len();
                    if let Some((before, own, after)) = around(&text, &spelled) {
                        let quoted = match plain && is_bare(whole) {
                            true => whole.to_string(),
                            false => format!("\"{}{}\"", breaks_of(own), escaped(whole)),
                        };
                        text = format!("{before}{}{after}", mark(id));
                        put.insert(id, quoted);
                    }
                }
            }
        }
        let out = filled(&text, |i| match put.get(&i) {
            Some(v) => v.clone(),
            None => format!("${{{}}}", self.name(i)),
        });
        self.refuse_an_altered_value(&out, &values)?;
        Ok(out)
    }

    /// The scalar that holds the placeholder `i` once `after` is written behind its mark.
    fn read_with(&self, i: usize, after: &str) -> Option<String> {
        let probe = self.text.replacen(&mark(i), &(mark(i) + after), 1);
        let tree: Value = serde_yaml_ng::from_str(&probe).ok()?;
        let mut found = None;
        strings(&tree, &mut |s| {
            if s.contains(&mark(i)) {
                found = Some(s.to_string());
            }
        });
        found
    }

    /// The style of `scalar`, told by how the parser reads a doubled quote, an escape and a comment written into it.
    fn style(&self, scalar: &str) -> Style {
        let Some(&i) = marks_in(scalar).first() else {
            return Style::Plain;
        };
        let reads = |after: &str, as_: &str| {
            self.read_with(i, after)
                .is_some_and(|s| s.contains(&(mark(i) + as_)))
        };
        if reads("\\x41", "A") {
            Style::Double
        } else if !reads("''", "''") {
            Style::Single
        } else if reads(" #", " #") {
            Style::Block
        } else {
            Style::Plain
        }
    }

    /// The indent of the block `scalar` at the line of the placeholder `i`.
    fn margin(&self, scalar: &str, i: usize) -> String {
        let indent = |text: &str| {
            let line = text.lines().find(|l| l.contains(&mark(i)));
            let spaces = line.map_or(0, |l| l.chars().take_while(|c| *c == ' ').count());
            " ".repeat(spaces)
        };
        let all = indent(&self.text);
        let own = indent(scalar);
        all.strip_prefix(&own).unwrap_or_default().to_string()
    }

    /// Refuse a document that `out` no longer reads as written with the `values` in place: the scalar cannot hold one of them.
    fn refuse_an_altered_value(&self, out: &str, values: &BTreeMap<String, String>) -> Result<()> {
        let value = |i: usize| values.get(self.name(i)).cloned().unwrap_or_default();
        let odd = values.iter().filter(|(_, v)| !is_bare(v));
        let mut odd: Vec<String> = odd.map(|(name, _)| format!("`${{{name}}}`")).collect();
        match serde_yaml_ng::from_str::<Value>(out) {
            Ok(read) if same(&self.tree, &read, &value) => return Ok(()),
            Ok(_) if odd.is_empty() => {
                odd = values.keys().map(|n| format!("`${{{n}}}`")).collect();
            }
            Err(_) if odd.is_empty() => return Ok(()),
            _ => {}
        }
        crate::config_bail!(
            crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
            "the value of {} would change the config around it: the YAML text it stands in cannot \
             hold it as a value. Write the whole value of that key in double quotes on one line, \
             as in `key: \"...${{name}}...\"`.",
            odd.join(" or ")
        )
    }
}

/// The length of the start of `text` that spells `scalar`, a run of blanks and line breaks in one standing for any run in the other.
fn spelled_in(text: &str, scalar: &str) -> Option<usize> {
    let (mut left, mut want) = (text, scalar);
    while let Some(c) = want.chars().next() {
        if c.is_whitespace() {
            let rest = left.trim_start();
            if rest.len() == left.len() {
                return None;
            }
            (left, want) = (rest, want.trim_start());
        } else {
            (left, want) = (left.strip_prefix(c)?, want.strip_prefix(c)?);
        }
    }
    text.len().checked_sub(left.len())
}

/// `text` cut before and after the place that spells `scalar`, which YAML may have folded from several lines.
fn around<'t>(text: &'t str, scalar: &str) -> Option<(&'t str, &'t str, &'t str)> {
    text.char_indices().find_map(|(at, _)| {
        let (before, rest) = text.split_at(at);
        let (own, after) = rest.split_at(spelled_in(rest, scalar)?);
        Some((before, own, after))
    })
}

/// The line breaks of `own` as escaped ones a double-quoted scalar drops, so every later line keeps its number.
fn breaks_of(own: &str) -> String {
    let Some((_, last)) = own.rsplit_once('\n') else {
        return String::new();
    };
    let indent: String = last.chars().take_while(|c| *c == ' ').collect();
    format!("\\\n{indent}").repeat(own.matches('\n').count())
}

/// Whether `value` reads the same inside a scalar of any style, and as a whole plain scalar keeps the type YAML gives it.
fn is_bare(value: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '/' | '+' | '-');
    let signed = value.strip_prefix(['-', '+']);
    let first = signed.unwrap_or(value).chars().next();
    let opens = first.is_none_or(|c| match signed {
        Some(_) => c.is_ascii_digit(),
        None => c.is_ascii_alphanumeric() || matches!(c, '_' | '/' | '.'),
    });
    opens && value.chars().all(plain) && signed != Some("") && !value.starts_with("...")
}

/// `value` as the text between the quotes of a double-quoted scalar.
fn escaped(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if c.is_alphanumeric() {
            out.push(c);
        } else {
            out.push_str(&format!("\\U{:08X}", u32::from(c)));
        }
    }
    out
}

/// Call `f` with every string of `tree`, a mapping's keys and a tagged value's included.
fn strings(tree: &Value, f: &mut impl FnMut(&str)) {
    match tree {
        Value::String(s) => f(s),
        Value::Sequence(items) => items.iter().for_each(|v| strings(v, f)),
        Value::Mapping(map) => map.iter().for_each(|(k, v)| {
            strings(k, f);
            strings(v, f);
        }),
        Value::Tagged(t) => strings(&t.value, f),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// Whether `read` is `written` with the value of each placeholder in its place and nothing else changed.
fn same(written: &Value, read: &Value, value: &impl Fn(usize) -> String) -> bool {
    match (written, read) {
        (Value::String(w), read) => {
            let want = filled(w, value);
            match read {
                Value::String(r) => {
                    r.trim_end_matches(['\n', '\r']) == want.trim_end_matches(['\n', '\r'])
                }
                typed @ (Value::Null
                | Value::Bool(_)
                | Value::Number(_)
                | Value::Sequence(_)
                | Value::Mapping(_)
                | Value::Tagged(_)) => {
                    serde_yaml_ng::from_str::<Value>(&want).is_ok_and(|v| v == *typed)
                }
            }
        }
        (Value::Sequence(w), Value::Sequence(r)) => {
            w.len() == r.len() && w.iter().zip(r).all(|(w, r)| same(w, r, value))
        }
        (Value::Mapping(w), Value::Mapping(r)) => {
            let pairs = || w.iter().zip(r);
            w.len() == r.len()
                && pairs().all(|((wk, wv), (rk, rv))| same(wk, rk, value) && same(wv, rv, value))
        }
        (Value::Tagged(w), Value::Tagged(r)) => w.tag == r.tag && same(&w.value, &r.value, value),
        (w, r) => std::mem::discriminant(w) == std::mem::discriminant(r),
    }
}

/// The text of a config document with the placeholders of its scalars filled from `params`, else from the environment; each only as the value it stands for.
pub fn resolve_document(written: &str, params: Option<&Params>) -> Result<String> {
    match Document::read(written) {
        Some(document) => document.resolved(params),
        None => Err(not_yaml(written, params)),
    }
}

/// The names of the placeholders in the scalars of `written` that the environment does not resolve, each once.
pub fn unset_vars(written: &str) -> Vec<String> {
    let document = Document::read(written);
    let names = document.iter().flat_map(Document::names);
    let unset: std::collections::BTreeSet<&str> =
        names.filter(|name| value_of(name, None).is_err()).collect();
    unset.into_iter().map(str::to_string).collect()
}

/// Warn about each of `params` that no scalar of `written` names.
pub(super) fn warn_unused_params(written: &str, params: Option<&Params>) {
    let Some(document) = Document::read(written) else {
        return;
    };
    let spelled = document.names().into_iter().map(|n| format!("${{{n}}}"));
    let spelled: Vec<String> = spelled.collect();
    crate::config::resolve::warn_unused_params(&spelled.join(" "), params);
}

/// Why `written` is no YAML document: its placeholders stand where keys or items would, or the text is broken by itself.
fn not_yaml(written: &str, params: Option<&Params>) -> anyhow::Error {
    let code = crate::error::codes::CONFIG_YAML_INVALID;
    let pasted = crate::config::resolve_vars(written, params);
    if pasted.is_ok_and(|text| serde_yaml_ng::from_str::<Value>(&text).is_ok()) {
        return crate::error::coded(
            code,
            "a `${name}` placeholder stands where the config needs keys or list items. A \
             placeholder is replaced as one value and never adds to the config itself: write the \
             keys out, and keep placeholders for their values.",
        );
    }
    let said = crate::config::Config::from_yaml(&crate::config::resolve::masked(written));
    let said = said.err().map(|e| format!("{e:#}")).unwrap_or_default();
    crate::error::coded(code, crate::config::resolve::unmasked(&said))
}

#[cfg(test)]
mod tests {
    use crate::config::document_vars::{Params, resolve_document, same, unset_vars};
    use serde_yaml_ng::Value;

    fn params(pairs: &[(&str, &str)]) -> Params {
        let own = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
        pairs.iter().map(own).collect()
    }

    /// `written` with `A` filled by `value`, read as YAML.
    fn read(written: &str, value: &str) -> Value {
        let text = resolve_document(written, Some(&params(&[("A", value)])))
            .unwrap_or_else(|e| panic!("{written:?} with {value:?}: {e:#}"));
        serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("{text:?}: {e}"))
    }

    const ODD: &[&str] = &[
        "x",
        "a: b",
        "a #b",
        "#",
        "- a",
        "-",
        "'",
        "\"",
        "''\"\"",
        "\\",
        "\\n",
        "a\\",
        "{a: b}",
        "[a, b]",
        "a, b]",
        "}",
        "*a",
        "&a b",
        "!t",
        "%x",
        "@x",
        "`x`",
        "|",
        ">",
        "? a",
        "...",
        "---",
        " padded ",
        "a\nb",
        "a\n  b\nc: d",
        "\tt",
        "${B}",
        "${A}",
        "\u{85}\u{2028}\u{feff}\u{441}\u{1f30d}",
        "\u{1}\u{7f}",
        "p@ss:w/rd?#&=+%",
        "a\nexports: []",
    ];

    /// A value of any content stays the value of its key in a plain, single-quoted and double-quoted scalar, in a flow collection and in a key.
    #[test]
    fn a_value_of_any_content_is_the_value_and_nothing_else() {
        for value in ODD {
            let text = |s: &str| Value::String(s.to_string());
            for (written, around) in [
                ("k: ${A}\nz: 1", ("", "")),
                ("k: u:${A}@h # ${NOT_SET}\nz: 1", ("u:", "@h")),
                ("k: '${A}'\nz: 1", ("", "")),
                ("k: 'it''s ${A} '\nz: 1", ("it's ", " ")),
                ("k: \"${A}\"\nz: 1", ("", "")),
                ("k: \"\\t${A}\\\\\"\nz: 1", ("\t", "\\")),
            ] {
                let doc = read(written, value);
                let want = format!("{}{value}{}", around.0, around.1);
                assert_eq!(doc["k"], text(&want), "{written:?} with {value:?}");
                assert_eq!(doc["z"], Value::from(1), "{written:?} with {value:?}");
                assert_eq!(doc.as_mapping().unwrap().len(), 2);
            }
            let flow = read("k: [${A}, 'q', {n: ${A}}]\n\"${A}\": 1", value);
            assert_eq!(flow["k"][0], text(value), "{value:?}");
            assert_eq!(flow["k"][2]["n"], text(value), "{value:?}");
            assert_eq!(flow["k"].as_sequence().unwrap().len(), 3);
            assert_eq!(flow[*value], Value::from(1), "{value:?}");
        }
    }

    /// A value in a block scalar keeps its lines, at the indent of the block.
    #[test]
    fn a_value_of_several_lines_stays_inside_its_block() {
        let written = "q: |\n  select 1\n    and ${A}\n  -- end\nz: 1";
        for value in ["a\nb", "a\n  b: c\nz: 2", "it's \"x\" # y", "\\"] {
            let doc = read(written, value);
            let want = format!("select 1\n  and {value}\n-- end\n");
            assert_eq!(doc["q"], Value::from(want), "{value:?}");
            assert_eq!(doc["z"], Value::from(1));
        }
        let folded = read("q: >\n  a\n  ${A}\nz: 1", "b # c");
        assert_eq!(folded["q"], Value::from("a b # c\n"));
    }

    /// A plain or single-quoted scalar YAML folds from several lines takes a value of any content, and the lines after it keep their numbers.
    #[test]
    fn a_value_goes_into_a_scalar_of_several_lines() {
        for value in ODD.iter().copied().chain(["2024-01-02 00:00:00"]) {
            for (written, around) in [
                (
                    "q: SELECT 1\n  WHERE a >= '${A}'\nz: 1",
                    ("SELECT 1 WHERE a >= '", "'"),
                ),
                ("q:\n  a\n\n  b ${A}\n    c # d\nz: 1", ("a\nb ", " c")),
                ("q: 'it''s\n  ${A}\n  b'\nz: 1", ("it's ", " b")),
                ("k: [x, a\n  ${A} b]\nq: a\n  ${A} b\nz: 1", ("a ", " b")),
            ] {
                let doc = read(written, value);
                let want = format!("{}{value}{}", around.0, around.1);
                assert_eq!(doc["q"], Value::from(want), "{written:?} with {value:?}");
                assert_eq!(doc["z"], Value::from(1), "{written:?} with {value:?}");
                let text = resolve_document(written, Some(&params(&[("A", value)]))).unwrap();
                assert_eq!(text.lines().count(), written.lines().count(), "{text}");
            }
        }
    }

    /// A plain placeholder that is a whole scalar keeps the type YAML gives its value; a quoted one is text.
    #[test]
    fn a_plain_value_is_typed_and_a_quoted_one_is_text() {
        for (value, typed) in [
            ("4", Value::from(4)),
            ("-4", Value::from(-4)),
            ("1.5", Value::from(1.5)),
            ("true", Value::from(true)),
            ("", Value::Null),
        ] {
            assert_eq!(read("k: ${A}", value)["k"], typed, "{value:?}");
            assert_eq!(read("k: '${A}'", value)["k"], Value::from(value));
            assert_eq!(read("k: \"${A}\"", value)["k"], Value::from(value));
        }
        assert_eq!(read("k: ${A}", "4\n")["k"], Value::from(4));
        assert_eq!(read("k: ${A}", "pass:\n")["k"], Value::from("pass:"));
    }

    /// A placeholder in a comment is text: its variable need not be set, and its value is not written.
    #[test]
    fn a_placeholder_in_a_comment_is_left_as_written() {
        let written = "# ${NOT_SET_A}\nk: ${A} # ${NOT_SET_B}\nq: 'a # ${A}'\n";
        let text = resolve_document(written, Some(&params(&[("A", "v")]))).unwrap();
        assert_eq!(text, "# ${NOT_SET_A}\nk: v # ${NOT_SET_B}\nq: 'a # v'\n");
        let text = resolve_document("# ${X}\nk: ${A}", Some(&params(&[("A", "a: b")]))).unwrap();
        assert!(text.starts_with("# ${X}\n"), "{text}");
        assert_eq!(unset_vars("# ${NOT_SET_A}\nk: ${NOT_SET_B}"), ["NOT_SET_B"]);
        let err = resolve_document("k: ${NOT_SET_B}", None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SECRET_UNSET", 1);
    }

    /// Placeholders with a plain value leave every other byte of the document as it was.
    #[test]
    fn a_document_of_plain_values_changes_only_at_its_placeholders() {
        let written = "a: &x [ 'q' , ${A} ]\nb: *x\nc: {p: u_${A}_${A}, r: \"${A}\"}   # end\n\n";
        let text = resolve_document(written, Some(&params(&[("A", "v1")]))).unwrap();
        assert_eq!(text, written.replace("${A}", "v1"));
    }

    /// What a scalar cannot hold is refused by code, and the value is not told.
    #[test]
    fn a_value_its_scalar_cannot_hold_is_refused_and_not_told() {
        for (written, value) in [
            ("q: >\n  a ${A} b\nz: 1", "sec\nret"),
            ("q: |\n  ${A}\nz: 1", "\u{1}secret"),
            ("${A}- x: 1", ""),
        ] {
            let filled = params(&[("A", value)]);
            let err = resolve_document(written, Some(&filled)).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_VALUE_OUT_OF_RANGE", 1);
            let said = format!("{err:#}");
            assert!(said.contains("`${A}`"), "{said}");
            assert!(!said.contains("ret"), "{said}");
        }
    }

    /// A refusal names only the value that could not be held, and a fault the values did not bring is left to the parser.
    #[test]
    fn a_refusal_names_the_value_at_fault_alone() {
        let filled = params(&[("A", "sec\nret"), ("B", "x")]);
        let err = resolve_document("q: >\n  a ${A} ${B} b\nz: 1", Some(&filled)).unwrap_err();
        let said = format!("{err:#}");
        assert!(said.contains("`${A}`") && !said.contains("${B}"), "{said}");
        let twice = params(&[("A", "x"), ("B", "x")]);
        let text = resolve_document("${A}: 1\n${B}: 2", Some(&twice)).unwrap();
        assert_eq!(text, "x: 1\nx: 2");
    }

    /// A document read with another length, tag or kind is not the one that was written.
    #[test]
    fn a_read_of_another_shape_is_not_the_same() {
        let read = |text: &str| serde_yaml_ng::from_str::<Value>(text).unwrap();
        for (written, other, equal) in [
            ("[a, b]", "[a, b]", true),
            ("[a]", "[a, b]", false),
            ("[a, b]", "[a, c]", false),
            ("{a: 1}", "{a: 1, b: 2}", false),
            ("!t a", "!t a", true),
            ("!t a", "!u a", false),
            ("!t a", "!t b", false),
        ] {
            let got = same(&read(written), &read(other), &|_| String::new());
            assert_eq!(got, equal, "{written} and {other}");
        }
    }

    /// A placeholder in the place of keys or items is refused with that cause; broken YAML is told as it is written.
    #[test]
    fn a_placeholder_that_would_add_structure_is_refused_with_its_cause() {
        let filled = params(&[("A", "z: 1")]);
        let err = resolve_document("k: 1\n${A}\n", Some(&filled)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_YAML_INVALID", 1);
        assert!(format!("{err:#}").contains("never adds to the config itself"));
        let err = resolve_document("k: ${A}\n bad: [", Some(&filled)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_YAML_INVALID", 1);
        assert!(format!("{err:#}").contains("line"), "{err:#}");
    }
}
