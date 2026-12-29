//! A name or a comment as text that YAML reads back unchanged.

/// Maximum column width for scaffolded comment lines.
pub(super) const COMMENT_WRAP_WIDTH: usize = 100;

/// Whether a YAML parser reads `c` as a line break or refuses it as non-printable.
pub(super) fn is_yaml_special(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}' | '\u{2029}' | '\u{FEFF}' | '\u{FFFE}' | '\u{FFFF}'
        )
}

/// `text` as one comment line: every line break or non-printable character becomes a space.
pub(super) fn one_line_comment(text: &str) -> String {
    text.chars()
        .map(|c| if is_yaml_special(c) { ' ' } else { c })
        .collect()
}

/// Word-wrap every comment in the scaffolded YAML so no line exceeds [`COMMENT_WRAP_WIDTH`].
pub(super) fn wrap_comments(yaml: &str) -> String {
    let mut out = String::with_capacity(yaml.len());
    let mut in_query = false;
    for line in yaml.split_inclusive('\n') {
        let nl = line.ends_with('\n');
        let content = line.strip_suffix('\n').unwrap_or(line);
        let body = content.trim_start();
        let indent = content.len() - body.len();
        if in_query && indent > 4 {
            out.push_str(line);
            continue;
        }
        in_query = body == "query: >";
        if body.starts_with("query: \"") || content.chars().count() <= COMMENT_WRAP_WIDTH {
            out.push_str(line);
            continue;
        }
        match comment_split(content) {
            Some((prefix, comment)) => {
                let indent: String = content.chars().take_while(|c| *c == ' ').collect();
                out.push_str(&wrap_comment(prefix, &indent, comment));
                if nl {
                    out.push('\n');
                }
            }
            None => out.push_str(line),
        }
    }
    out
}

/// Split a line at the start of a YAML comment that is NOT inside a quoted scalar → `(prefix, comment_text)`, where `prefix` is everything up to (not including) the `#` and `comment_text` is the comment with its `#` and one leading space stripped.
fn comment_split(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim_start();
    if let Some(rest) = trimmed.strip_prefix('#') {
        let prefix = line.strip_suffix(trimmed).unwrap_or_default();
        return Some((prefix, rest.trim_start()));
    }
    let (mut in_s, mut in_d, mut in_bt, mut brackets) = (false, false, false, 0usize);
    let bytes = line.as_bytes();
    for (i, &c) in bytes.iter().enumerate() {
        let quoted = in_s || in_d || in_bt || brackets > 0;
        match c {
            b'\'' if !in_d && !in_bt => in_s = !in_s,
            b'"' if !in_s && !in_bt => in_d = !in_d,
            b'`' if !in_s && !in_d => in_bt = !in_bt,
            b'[' if !in_s && !in_d && !in_bt => brackets += 1,
            b']' if !in_s && !in_d && !in_bt => brackets -= usize::from(brackets > 0),
            b'#' if !quoted && line.get(..i).is_some_and(|head| head.ends_with(' ')) => {
                return Some((line.get(..i)?, line.get(i + 1..)?.trim_start()));
            }
            _ => {}
        }
    }
    None
}

/// Greedily word-wrap `comment` so the first line is `prefix# …` and each continuation line is `indent# …`, none exceeding [`COMMENT_WRAP_WIDTH`] (except a single word longer than the budget, which takes its own line).
fn wrap_comment(prefix: &str, indent: &str, comment: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mut cur = format!("{prefix}# ");
    let mut has_word = false;
    for word in comment.split_whitespace() {
        let extra = usize::from(has_word) + word.chars().count();
        if has_word && cur.chars().count() + extra > COMMENT_WRAP_WIDTH {
            lines.push(cur);
            cur = format!("{indent}# {word}");
        } else {
            if has_word {
                cur.push(' ');
            }
            cur.push_str(word);
        }
        has_word = true;
    }
    lines.push(cur);
    lines.join("\n")
}

/// Emit a YAML scalar that is unambiguous for any plain-text value the user could pass via `--gcs-bucket` / `--s3-region` / `--gcs-credentials-file`.
pub(in crate::init) fn yaml_quote_if_needed(v: &str) -> String {
    if needs_yaml_quoting(v) {
        yaml_double_quote(v)
    } else {
        v.to_string()
    }
}

fn needs_yaml_quoting(v: &str) -> bool {
    if v.is_empty() {
        return true;
    }
    if v.trim() != v {
        return true;
    }
    let lower = v.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "null" | "~"
    ) {
        return true;
    }
    if v.parse::<i64>().is_ok() || v.parse::<f64>().is_ok() {
        return true;
    }
    if let Some(first) = v.chars().next()
        && matches!(
            first,
            '!' | '&'
                | '*'
                | '@'
                | '`'
                | '|'
                | '>'
                | '%'
                | '?'
                | ':'
                | '-'
                | '['
                | ']'
                | '{'
                | '}'
                | ','
                | '#'
                | '\''
                | '"'
        )
    {
        return true;
    }
    let bytes: Vec<char> = v.chars().collect();
    for (i, c) in bytes.iter().enumerate() {
        if is_yaml_special(*c) {
            return true;
        }
        if matches!(c, '[' | ']' | '{' | '}' | ',' | '"' | '\'' | '\\' | '\t') {
            return true;
        }
        let after_blank = bytes
            .get(..i)
            .and_then(<[char]>::last)
            .is_some_and(|p| p.is_whitespace());
        if *c == '#' && after_blank {
            return true;
        }
        if *c == ':' {
            let next = bytes.get(i + 1);
            if next.is_none_or(|n| n.is_whitespace()) {
                return true;
            }
        }
    }
    false
}

pub(super) fn yaml_double_quote(v: &str) -> String {
    let mut s = String::with_capacity(v.len() + 2);
    s.push('"');
    for c in v.chars() {
        match c {
            '\\' => s.push_str("\\\\"),
            '"' => s.push_str("\\\""),
            '\n' => s.push_str("\\n"),
            '\r' => s.push_str("\\r"),
            '\t' => s.push_str("\\t"),
            c if is_yaml_special(c) && u32::from(c) <= 0xFF => {
                s.push_str(&format!("\\x{:02X}", u32::from(c)));
            }
            c if is_yaml_special(c) => s.push_str(&format!("\\u{:04X}", u32::from(c))),
            c => s.push(c),
        }
    }
    s.push('"');
    s
}

#[cfg(test)]
mod tests {
    use crate::init::yaml_scaffold::yaml_text::{
        COMMENT_WRAP_WIDTH, comment_split, wrap_comments, yaml_double_quote, yaml_quote_if_needed,
    };
    use proptest::strategy::Strategy;

    #[test]
    fn wrap_long_standalone_comment_by_words() {
        let yaml = "exports:\n    # auto: this is a very long generated comment that goes well beyond one hundred columns so it has to wrap onto several lines\n    mode: full\n";
        let out = wrap_comments(yaml);
        for l in out.lines() {
            assert!(l.chars().count() <= COMMENT_WRAP_WIDTH, "over width: {l:?}");
        }
        assert!(
            out.starts_with("exports:\n    # auto: "),
            "first comment line kept"
        );
        assert!(
            out.contains("\n    # "),
            "continuation comment at the same indent"
        );
        assert!(out.contains("    mode: full\n"), "value line untouched");
    }

    #[test]
    fn wrap_leaves_quoted_value_with_hash_untouched() {
        let long = "x".repeat(140);
        let yaml = format!("    query: \"SELECT '{long}' -- not # a real comment\"\n");
        assert_eq!(
            wrap_comments(&yaml),
            yaml,
            "a quoted scalar containing # must stay byte-identical"
        );
    }

    #[test]
    fn wrap_long_inline_comment_continues_below() {
        let yaml = "    chunk_checkpoint: true  # record per-chunk progress so the resume command can finish a crashed run without redoing work\n";
        let out = wrap_comments(yaml);
        for l in out.lines() {
            assert!(l.chars().count() <= COMMENT_WRAP_WIDTH, "over width: {l:?}");
        }
        assert!(
            out.starts_with("    chunk_checkpoint: true  # "),
            "value + first comment chunk stay inline"
        );
        assert!(
            out.contains("\n    # "),
            "continuation comment at line indent"
        );
    }

    #[test]
    fn wrap_leaves_short_comment_untouched() {
        let yaml = "    mode: full  # full table scan\n";
        assert_eq!(wrap_comments(yaml), yaml);
    }

    #[test]
    fn wrap_leaves_a_folded_query_body_and_wraps_the_comment_after_it() {
        let long = "w ".repeat(70);
        let body = format!("      SELECT a ,  # {long}\n      FROM t\n");
        let comment = format!("    # {long}\n");
        let out = wrap_comments(&format!("    query: >\n{body}{comment}    mode: full\n"));
        assert!(
            out.starts_with(&format!("    query: >\n{body}")),
            "body untouched"
        );
        let tail = out.strip_prefix(&format!("    query: >\n{body}")).unwrap();
        assert!(
            tail.lines().count() > 2,
            "the comment after the block wraps: {tail:?}"
        );
        assert!(
            tail.lines()
                .all(|l| l.chars().count() <= COMMENT_WRAP_WIDTH),
            "{tail:?}"
        );
        let mid = format!("    query: >\n{body}    key: v  # {long}\n");
        assert!(
            wrap_comments(&mid)
                .lines()
                .skip(3)
                .all(|l| l.chars().count() <= COMMENT_WRAP_WIDTH),
            "a line at the block's own indent is wrapped again"
        );
    }

    #[test]
    fn yaml_double_quote_escapes_each_special_character_in_one_fixed_form() {
        assert_eq!(
            yaml_double_quote("\u{85}\u{1}\u{7f}\u{2028}\u{2029}\u{FEFF}\u{FFFE}\u{FFFF}"),
            "\"\\x85\\x01\\x7F\\u2028\\u2029\\uFEFF\\uFFFE\\uFFFF\""
        );
    }

    /// A `#` inside brackets is text, and one after them, closed or unmatched, starts the comment.
    #[test]
    fn a_comment_starts_after_the_brackets_it_follows() {
        let at = |line| comment_split(line);
        assert_eq!(at("a: [1 # 2] # note"), Some(("a: [1 # 2] ", "note")));
        assert_eq!(at("a: 1] # note"), Some(("a: 1] ", "note")));
        assert_eq!(at("a: [1 # 2"), None);
    }

    /// The comment wrapper must not read a ` #` inside an engine's identifier quotes as a YAML comment.
    #[test]
    fn a_hash_inside_backticks_or_brackets_is_not_a_comment() {
        let long = " ".repeat(40);
        let mysql = format!("    query: SELECT `qty # ea`, `b`{long} FROM t");
        assert_eq!(comment_split(&mysql), None, "{mysql}");
        let mssql = format!("    query: SELECT [qty # ea], [b]{long} FROM t");
        assert_eq!(comment_split(&mssql), None, "{mssql}");
        let trailing = format!("    query: SELECT `qty # ea` FROM t{long} # a real comment");
        let (prefix, comment) = comment_split(&trailing).expect("the trailing comment");
        assert!(
            prefix.ends_with("FROM t") || prefix.ends_with(' '),
            "{prefix:?}"
        );
        assert_eq!(comment, "a real comment");
        assert!(wrap_comments(&format!("{mysql}\n")).contains("`qty # ea`, `b`"));
    }

    proptest::proptest! {
        /// Any text quoted as a YAML scalar parses back to itself, line breaks and non-printable characters included.
        #[test]
        fn any_text_quoted_for_yaml_parses_back_to_itself(
            s in proptest::collection::vec(
                proptest::prop_oneof![
                    proptest::char::any(),
                    proptest::sample::select(vec![
                        '\n', '\r', '\u{85}', '\u{2028}', '\u{2029}', '\u{feff}',
                        '"', '\\', ' ', ':', '#', '\t',
                    ]),
                ],
                0..10,
            )
            .prop_map(|v| v.into_iter().collect::<String>())
        ) {
            for quoted in [yaml_double_quote(&s), yaml_quote_if_needed(&s)] {
                let doc: serde_yaml_ng::Value =
                    serde_yaml_ng::from_str(&format!("k: {quoted}")).expect("parses");
                proptest::prop_assert_eq!(doc["k"].as_str(), Some(s.as_str()));
            }
        }
    }
}
