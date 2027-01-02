//! What the YAML parser says of a document it refuses, which it says in words alone.

/// The facts in the message of a refused document.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct YamlWords {
    /// A `{` opened a mapping where the document goes on as text.
    pub(super) breaks_a_mapping: bool,
    /// The line a tab is refused on.
    pub(super) tab_on_line: Option<usize>,
    /// A field no struct has, and the fields it has.
    pub(super) unknown_field: Option<(String, Vec<String>)>,
    /// A field that has to be there.
    pub(super) missing_field: Option<String>,
}

impl From<&serde_yaml_ng::Error> for YamlWords {
    fn from(e: &serde_yaml_ng::Error) -> Self {
        Self::read(&e.to_string())
    }
}

impl YamlWords {
    /// The facts in `words`, the parser's message.
    fn read(words: &str) -> Self {
        const MAPPING: [&str; 4] = [
            "did not find expected ',' or '}'",
            "while parsing a flow mapping",
            "invalid type: map, expected a string",
            "did not find expected key",
        ];
        let tab = words.contains("tab character");
        Self {
            breaks_a_mapping: MAPPING.iter().any(|m| words.contains(m)),
            tab_on_line: tab.then(|| first_line(words)).flatten(),
            unknown_field: unknown_field(words),
            missing_field: missing_field(words),
        }
    }
}

/// The first line number in `words`.
fn first_line(words: &str) -> Option<usize> {
    let (_, rest) = words.split_once("line ")?;
    rest.split([' ', ',']).next()?.parse().ok()
}

/// The field of serde's "missing field" message.
fn missing_field(words: &str) -> Option<String> {
    let (_, named) = words.split_once("missing field `")?;
    named.split('`').next().map(str::to_string)
}

/// The field of serde's "unknown field" message and the fields it lists.
fn unknown_field(words: &str) -> Option<(String, Vec<String>)> {
    let (_, rest) = words.split_once("unknown field `")?;
    let (unknown, after_unknown) = rest.split_once('`')?;
    let (_, after_expected) = after_unknown.split_once("expected ")?;
    let after_expected = after_expected
        .strip_prefix("one of ")
        .unwrap_or(after_expected);

    let mut expected: Vec<String> = Vec::new();
    let mut cursor = after_expected;
    while let Some((_, after_open)) = cursor.split_once('`') {
        let (name, tail) = after_open.split_once('`')?;
        expected.push(name.to_string());
        cursor = tail;
    }
    if expected.is_empty() {
        return None;
    }
    Some((unknown.to_string(), expected))
}

#[cfg(test)]
mod tests {
    use crate::config::yaml_words::YamlWords;

    /// Each message of the parser gives its fact and no other.
    #[test]
    fn each_message_gives_its_own_fact() {
        let named = |field: &str, known: [&str; 2]| {
            let known = known.map(String::from).to_vec();
            Some((field.to_string(), known))
        };
        let mapping = YamlWords {
            breaks_a_mapping: true,
            ..Default::default()
        };
        for (words, want) in [
            (
                "did not find expected ',' or '}' at line 3 column 1",
                &mapping,
            ),
            ("while parsing a flow mapping at line 3 column 1", &mapping),
            (
                "x: invalid type: map, expected a string at line 3",
                &mapping,
            ),
            ("did not find expected key at line 3 column 1", &mapping),
            (
                "found a tab character at line 7 column 1, while scanning",
                &YamlWords {
                    tab_on_line: Some(7),
                    ..Default::default()
                },
            ),
            (
                "unknown field `foo`, expected one of `a`, `b` at line 12 column 5",
                &YamlWords {
                    unknown_field: named("foo", ["a", "b"]),
                    ..Default::default()
                },
            ),
            (
                "unknown field `foo`, expected `a` or `b`",
                &YamlWords {
                    unknown_field: named("foo", ["a", "b"]),
                    ..Default::default()
                },
            ),
            (
                "missing field `source` at line 1 column 1",
                &YamlWords {
                    missing_field: Some("source".into()),
                    ..Default::default()
                },
            ),
            (
                "invalid type: integer `42`, expected a string at line 3 column 5",
                &YamlWords::default(),
            ),
        ] {
            assert_eq!(&YamlWords::read(words), want, "{words}");
        }
    }
}
