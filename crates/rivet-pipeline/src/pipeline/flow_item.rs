//! Fields written into an export the config holds on one line, `- { name: orders, mode: full }`.

/// A one-line `- { … }` list item, cut into its entries.
pub(super) struct FlowItem<'a> {
    /// The text up to and with the `{`.
    head: &'a str,
    entries: Vec<&'a str>,
    /// The text from the `}` on.
    tail: &'a str,
}

/// The key and the bare value of the entry `text`.
fn key_and_value(text: &str) -> (&str, &str) {
    let bare = |s: &'_ str| -> (usize, usize) {
        let inner = s.trim();
        let start = s.len() - s.trim_start().len();
        let quoted = inner.len() > 1
            && inner.starts_with(['"', '\''])
            && inner.chars().next() == inner.chars().last();
        let cut = usize::from(quoted);
        (start + cut, start + inner.len() - cut)
    };
    let (key, value) = text.split_once(':').unwrap_or((text, ""));
    let (k, v) = (bare(key), bare(value));
    (
        key.get(k.0..k.1).unwrap_or(key),
        value.get(v.0..v.1).unwrap_or(value),
    )
}

/// Byte offsets, in the text after a `{`, of the commas between its entries and of the `}` that closes it; `None` when it does not close there.
fn cuts(body: &str) -> Option<(Vec<usize>, usize)> {
    let (mut commas, mut depth, mut before) = (Vec::new(), 0usize, '{');
    let mut chars = body.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        if matches!(c, '"' | '\'') && matches!(before, '{' | '[' | ',' | ':') {
            while let Some((_, inner)) = chars.next() {
                let doubled = c == '\'' && chars.peek().is_some_and(|(_, next)| *next == c);
                if inner == '\\' && c == '"' || inner == c && doubled {
                    chars.next();
                } else if inner == c {
                    break;
                }
            }
            before = c;
            continue;
        }
        match c {
            '{' | '[' => depth += 1,
            '}' if depth == 0 => return Some((commas, at)),
            '}' | ']' => depth = depth.checked_sub(1)?,
            ',' if depth == 0 => commas.push(at),
            '#' if body.get(..at).is_some_and(|b| b.ends_with(' ')) => return None,
            _ => {}
        }
        if !c.is_whitespace() {
            before = c;
        }
    }
    None
}

impl<'a> FlowItem<'a> {
    /// The item `line` holds, when it is a whole one.
    pub(super) fn of(line: &'a str) -> Option<Self> {
        let item = line.trim_start().strip_prefix("- ")?.trim_start();
        let body = item.strip_prefix('{')?;
        let (commas, close) = cuts(body)?;
        let (inside, tail) = body.split_at_checked(close)?;
        let mut entries = Vec::new();
        let mut from = 0;
        for comma in commas {
            entries.push(inside.get(from..comma)?);
            from = comma + 1;
        }
        let last = inside.get(from..)?;
        if !last.trim().is_empty() {
            entries.push(last);
        }
        let head = line.get(..line.len() - body.len())?;
        Some(Self {
            head,
            entries,
            tail,
        })
    }

    /// The value of its `name:`.
    pub(super) fn name(&self) -> Option<&'a str> {
        self.entries
            .iter()
            .map(|e| key_and_value(e))
            .find_map(|(key, value)| (key == "name" && !value.is_empty()).then_some(value))
    }

    /// The line with `fields` after its `name:`, in place of the ones it held.
    pub(super) fn with(&self, fields: &[(&'static str, String)]) -> String {
        let mut entries: Vec<String> = Vec::new();
        for entry in &self.entries {
            let key = key_and_value(entry).0;
            if fields.iter().any(|(field, _)| *field == key) {
                continue;
            }
            entries.push(entry.trim().to_string());
            if key == "name" {
                entries.extend(
                    fields
                        .iter()
                        .map(|(field, value)| format!("{field}: {value}")),
                );
            }
        }
        format!("{} {} {}", self.head, entries.join(", "), self.tail)
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::flow_item::FlowItem;

    /// The line with `wave: 2` and `parallel_safe: true` for the export it names.
    fn annotated(line: &str) -> Option<(String, String)> {
        let item = FlowItem::of(line)?;
        let fields = [
            ("wave", "2".to_string()),
            ("parallel_safe", "true".to_string()),
        ];
        Some((item.name()?.to_string(), item.with(&fields)))
    }

    /// The fields follow the name, replace old ones, and everything else reads as it did.
    #[test]
    fn the_fields_are_written_into_the_line_and_the_rest_reads_as_before() {
        for line in [
            "  - { name: orders, table: t, mode: full }",
            "- {name: orders, wave: 9, parallel_safe: false, table: t}",
            "  - { table: t, wave: 9, name: orders }  # the orders, all of them",
            "  -   { 'name': \"orders\", \"wave\": 9, table: t, }",
            "  - { name: orders, query: \"SELECT a, '}' FROM t -- \\\" , wave: 1\", mode: full }",
            "  - { name: orders, query: 'it''s, } { a', tags: [a, {b: c, wave: 5}], mode: full }",
            "  - { name: orders, note: it's, destination: { type: local, path: './o' } }",
        ] {
            let (name, out) = annotated(line).expect(line);
            assert_eq!(name, "orders", "{line}");
            let read = |text: &str| -> serde_yaml_ng::Mapping {
                let list: Vec<serde_yaml_ng::Mapping> = serde_yaml_ng::from_str(text).expect(text);
                list[0].clone()
            };
            let mut want = read(line);
            want.insert("wave".into(), 2.into());
            want.insert("parallel_safe".into(), true.into());
            assert_eq!(read(&out), want, "{out}");
        }
        assert_eq!(
            annotated("  - { name: orders, mode: full }  # all")
                .unwrap()
                .1,
            "  - { name: orders, wave: 2, parallel_safe: true, mode: full }  # all"
        );
    }

    /// A line that is no whole one-line item with a name is left to the caller.
    #[test]
    fn a_line_that_is_no_whole_item_is_not_read() {
        for line in [
            "  - name: orders",
            "  { name: orders }",
            "  - { name: orders,",
            "  - { name: orders # } a comment",
            "  - { name: 'orders }",
            "  - { name: orders ] }",
            "  - { table: name }",
            "  - { name: }",
            "  - {}",
        ] {
            assert!(annotated(line).is_none(), "{line}");
        }
    }
}
