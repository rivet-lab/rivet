//! How a config file spells what names a change stream.

use std::collections::BTreeMap;

use crate::config::resolve;
use serde_yaml_ng::Value;

/// How a config file spells the three parts that name a stream, each as a mark of its text with the placeholders in place, and which variables its name and its destination take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Spelling {
    /// The export's name, the source and the destination.
    pub parts: [String; 3],
    /// The names of the variables.
    pub variables: String,
    /// Their values.
    pub values: String,
}

/// A mark that tells `text` from another.
fn mark(text: &str) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()))
}

impl Spelling {
    /// The spelling of a name, a source and a destination read from the masked document, with the variables `params` and the environment give values to.
    pub(super) fn of(
        parts: [Option<&Value>; 3],
        params: Option<&BTreeMap<String, String>>,
    ) -> Self {
        let spelled = parts.map(|part| serde_yaml_ng::to_string(&part).unwrap_or_default());
        let [name, _, destination] = &spelled;
        let mut taken = BTreeMap::new();
        resolve::each_var(
            &resolve::unmasked(&format!("{name}{destination}")),
            |name| {
                let value = resolve::value_of(name, params).unwrap_or_default();
                taken.insert(name.to_string(), value);
            },
        );
        let (names, values): (Vec<_>, Vec<_>) = taken.into_iter().unzip();
        let all = |of: &[String]| match of {
            [] => String::new(),
            of => mark(&serde_json::json!(of).to_string()),
        };
        Self {
            parts: spelled.each_ref().map(|part| mark(part)),
            variables: all(&names),
            values: all(&values),
        }
    }

    /// Whether this spelling and `other` take the same variables with other values, so the two are read side by side.
    pub fn is_beside(&self, other: &Self) -> bool {
        self.variables == other.variables && self.values != other.values
    }

    /// Whether the two take the same variables, at least one, with the same values.
    pub fn takes_the_values_of(&self, other: &Self) -> bool {
        !self.values.is_empty()
            && (&self.variables, &self.values) == (&other.variables, &other.values)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::config::spelling::Spelling;

    /// The spelling of the one export of a config that delivers to `out`, whose comment is `said`.
    fn spelled(said: &str, out: &str, tenant: &str) -> Spelling {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        let yaml = format!(
            "# {said}\nsource: {{type: postgres, url: 'postgres://u:p@h/${{T}}'}}\nexports:\n  - name: o\n    \
             query: SELECT 1\n    mode: full\n    format: csv\n    destination: {{type: local, path: '{out}'}}\n"
        );
        std::fs::write(&path, yaml).unwrap();
        let params = [("T", tenant)].map(|(k, v)| (k.to_string(), v.to_string()));
        let params = params.into_iter().collect();
        let config = Config::load_with_params(&path.display().to_string(), Some(&params)).unwrap();
        config.exports[0].spelling.clone()
    }

    /// A comment changes no spelling, another value of a variable changes the values alone, and a new place its own part.
    #[test]
    fn a_spelling_tells_an_edit_from_another_value() {
        let one = spelled("one", "./out_${T}", "a");
        assert_eq!(one, spelled("two", "./out_${T}", "a"));
        let other = spelled("one", "./out_${T}", "b");
        assert_eq!(one.parts, other.parts);
        assert!(one.is_beside(&other) && !one.takes_the_values_of(&other));
        let moved = spelled("one", "./new_${T}", "a");
        assert_eq!(one.parts[..2], moved.parts[..2]);
        assert_ne!(one.parts[2], moved.parts[2]);
        assert!(!one.is_beside(&moved) && one.takes_the_values_of(&moved));
        let plain = spelled("one", "./out", "a");
        assert_eq!(
            plain,
            spelled("one", "./out", "b"),
            "a variable of the source is not asked"
        );
        assert!(!plain.is_beside(&one) && !plain.takes_the_values_of(&plain));
    }
}
