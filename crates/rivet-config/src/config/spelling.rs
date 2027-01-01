//! How a config file spells what names a change stream.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::resolve;
use chrono::Datelike as _;
use serde_yaml_ng::Value;

/// How a config file spells the three parts that name a stream, each as a mark of its text with the placeholders in place, and which variables its name and its destination take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Spelling {
    /// The export's name, the source and the destination.
    pub parts: [String; 3],
    /// The variables, a mark of the value by a mark of the name.
    pub variables: BTreeMap<String, String>,
    /// The variables whose value is a date, by a mark of the name; known of the config that runs alone.
    pub dated: BTreeSet<String>,
    /// Whether `cdc.checkpoint` names one file for every value, so the values are places of one stream; known of the config that runs alone.
    pub one_position: bool,
}

/// A mark that tells `text` from another.
fn mark(text: &str) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()))
}

/// Whether `value` begins with a day, as 2027-01-31, 2027/01/31, 2027_01_31 or 20270131.
fn is_a_date(value: &str) -> bool {
    ["%Y-%m-%d", "%Y/%m/%d", "%Y_%m_%d", "%Y%m%d"]
        .iter()
        .any(|form| {
            chrono::NaiveDate::parse_and_remainder(value, form).is_ok_and(|(day, rest)| {
                (1970..2200).contains(&day.year())
                    && !rest.starts_with(|c: char| c.is_ascii_digit())
            })
        })
}

/// Whether the masked `text` takes no variable.
fn takes_no_variable(text: &str) -> bool {
    let mut none = true;
    resolve::each_var(&resolve::unmasked(text), |_| none = false);
    none
}

impl Spelling {
    /// The spelling of a name, a source and a destination read from the masked document, with the variables `params` and the environment give values to.
    pub(super) fn of(
        parts: [Option<&Value>; 3],
        checkpoint: Option<&Value>,
        params: Option<&BTreeMap<String, String>>,
    ) -> Self {
        let spelled = parts.map(|part| serde_yaml_ng::to_string(&part).unwrap_or_default());
        let [name, _, destination] = &spelled;
        let (mut taken, mut dated) = (BTreeMap::new(), BTreeSet::new());
        resolve::each_var(
            &resolve::unmasked(&format!("{name}{destination}")),
            |name| {
                let value = resolve::value_of(name, params).unwrap_or_default();
                taken.insert(mark(name), mark(&value));
                if is_a_date(&value) {
                    dated.insert(mark(name));
                }
            },
        );
        Self {
            parts: spelled.each_ref().map(|part| mark(part)),
            variables: taken,
            dated,
            one_position: checkpoint
                .and_then(Value::as_str)
                .is_some_and(takes_no_variable),
        }
    }

    /// Whether this spelling and `other` give one variable two values, so the two may be read side by side.
    pub fn is_beside(&self, other: &Self) -> bool {
        let differs = |(name, value)| other.variables.get(name).is_some_and(|v| v != value);
        self.variables.iter().any(differs)
    }

    /// Whether whatever `other` named is named by this spelling now: it takes no variable `other` did not, and gives each the same value or one that comes after: a date, or any where the config keeps one position for all.
    pub fn takes_all_of(&self, other: &Self) -> bool {
        self.variables.iter().all(|(name, value)| {
            other
                .variables
                .get(name)
                .is_some_and(|was| was == value || self.one_position || self.dated.contains(name))
        })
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
        let params = [("T", tenant), ("U", "eu")].map(|(k, v)| (k.to_string(), v.to_string()));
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
        assert!(one.is_beside(&other));
        let moved = spelled("one", "./new_${T}", "a");
        assert_eq!(one.parts[..2], moved.parts[..2]);
        assert_ne!(one.parts[2], moved.parts[2]);
        assert!(!one.is_beside(&moved));
        let plain = spelled("one", "./out", "a");
        assert_eq!(
            plain,
            spelled("one", "./out", "b"),
            "a variable of the source is not asked"
        );
        let more = spelled("one", "./${U}/out_${T}", "a");
        assert!(!plain.is_beside(&one) && !more.is_beside(&one));
        assert!(more.is_beside(&other), "the variable they share");
        assert!(plain.takes_all_of(&one) && one.takes_all_of(&more));
        assert!(
            !one.takes_all_of(&plain),
            "another value may come from there too"
        );
        let day = |value: &str| spelled("one", "./out_${T}", value);
        for (value, follows) in [
            ("2027-01-02", true),
            ("20270102T03", true),
            ("2027/01/02/03", true),
            ("b", false),
            ("17", false),
            ("20270102033", false),
            ("2027-13-02", false),
        ] {
            assert_eq!(
                day(value).takes_all_of(&day("2027-01-01")),
                follows,
                "{value}"
            );
        }
    }
}
