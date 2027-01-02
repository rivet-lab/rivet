//! How a config file spells what names a change stream.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::resolve;
use chrono::Datelike as _;
use serde_yaml_ng::Value;

/// How a config file spells the three parts that name a stream, each as a mark of its text with the placeholders in place, and which variables its name, its destination and its checkpoint take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Spelling {
    /// The export's name, the source and the destination.
    pub parts: [String; 3],
    /// The variables, a mark of the value by a mark of the name.
    pub variables: BTreeMap<String, String>,
    /// The variables, by a mark of the name, whose next value goes on from the one before: a date, and any the `cdc.checkpoint` of the config does not take; known of the config that runs alone.
    pub followed: BTreeSet<String>,
    /// The variables `cdc.checkpoint` takes, no date among them: each value has a position of its own; known of the config that runs alone.
    pub apart: BTreeSet<String>,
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

/// The variables the masked `text` takes, by a mark of the name.
fn taken_by(text: &str) -> BTreeSet<String> {
    let mut taken = BTreeSet::new();
    resolve::each_var(&resolve::unmasked(text), |name| {
        taken.insert(mark(name));
    });
    taken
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
        let file = checkpoint.and_then(Value::as_str);
        let kept_by = file.map(taken_by);
        let (mut taken, mut followed) = (BTreeMap::new(), BTreeSet::new());
        resolve::each_var(
            &resolve::unmasked(&format!("{name}{destination}{}", file.unwrap_or_default())),
            |name| {
                let value = resolve::value_of(name, params).unwrap_or_default();
                taken.insert(mark(name), mark(&value));
                let in_no_file = |files: &BTreeSet<String>| !files.contains(&mark(name));
                if is_a_date(&value) || kept_by.as_ref().is_some_and(in_no_file) {
                    followed.insert(mark(name));
                }
            },
        );
        Self {
            parts: Self::marks(parts),
            variables: taken,
            apart: &kept_by.unwrap_or_default() - &followed,
            followed,
        }
    }

    /// The name, the source and the destination of each change stream the config `text` names, as marks of its text; `None` when it is no YAML document.
    pub fn parts_of_streams(text: &str) -> Option<Vec<[String; 3]>> {
        let doc = serde_yaml_ng::from_str::<Value>(&resolve::masked(text)).ok()?;
        let exports = doc.get("exports").and_then(Value::as_sequence);
        let of_streams = exports.into_iter().flatten().filter(|e| {
            e.get("cdc").is_some() || e.get("mode").and_then(Value::as_str) == Some("cdc")
        });
        let parts = |e| Self::marks(Self::named_by(&doc, e));
        Some(of_streams.map(parts).collect())
    }

    /// What names the stream of `export` in `doc`: its name, the source and its destination.
    pub(super) fn named_by<'d>(doc: &'d Value, export: &'d Value) -> [Option<&'d Value>; 3] {
        [
            export.get("name"),
            doc.get("source"),
            export.get("destination"),
        ]
    }

    /// The marks of `parts`.
    fn marks(parts: [Option<&Value>; 3]) -> [String; 3] {
        parts.map(|part| mark(&serde_yaml_ng::to_string(&part).unwrap_or_default()))
    }

    /// Whether this spelling and `other` give one variable two values, so the two may be read side by side.
    pub fn is_beside(&self, other: &Self) -> bool {
        let differs = |(name, value)| other.variables.get(name).is_some_and(|v| v != value);
        self.variables.iter().any(differs)
    }

    /// Whether this config keeps the stream `other` names a position of its own, beside the one of this spelling.
    pub fn keeps_apart(&self, other: &Self) -> bool {
        let differs = |name| {
            let (ours, theirs) = (self.variables.get(name), other.variables.get(name));
            ours.is_some() && theirs.is_some() && ours != theirs
        };
        self.apart.iter().any(differs)
    }

    /// Whether whatever `other` named is named by this spelling now: it takes no variable `other` did not, and gives each the same value or one that comes after.
    pub fn takes_all_of(&self, other: &Self) -> bool {
        self.variables.iter().all(|(name, value)| {
            other
                .variables
                .get(name)
                .is_some_and(|was| was == value || self.followed.contains(name))
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::config::spelling::Spelling;

    /// The variables the checkpoint takes keep their values apart, a date follows wherever it stands, and without a checkpoint a date alone does.
    #[test]
    fn the_checkpoint_says_which_variables_tell_streams_apart() {
        let of = |checkpoint: Option<&str>, tenant: &str, run: &str| {
            let [name, out] = ["o", "./${T}/${RUN}"].map(serde_yaml_ng::Value::from);
            let kept = checkpoint.map(serde_yaml_ng::Value::from);
            let params = [("T", tenant), ("D", tenant), ("RUN", run)];
            let params = params.map(|(k, v)| (k.into(), v.into()));
            let params = params.into_iter().collect();
            Spelling::of(
                [Some(&name), None, Some(&out)],
                kept.as_ref(),
                Some(&params),
            )
        };
        for (checkpoint, tenant, run, apart, follows) in [
            (Some("./ck_${T}"), "b", "1", true, false),
            (Some("./ck_${T}"), "a", "2", false, true),
            (Some("./ck_${T}"), "2027-01-02", "1", false, true),
            (Some("./ck_${D}"), "b", "1", true, false),
            (Some("./ck_${D}"), "a", "2", false, true),
            (Some("./ck"), "b", "2", false, true),
            (None, "b", "1", false, false),
            (None, "a", "2", false, false),
            (None, "a", "2027-01-02", false, true),
        ] {
            let (was, is) = (of(checkpoint, "a", "1"), of(checkpoint, tenant, run));
            let said = (is.keeps_apart(&was), is.takes_all_of(&was));
            assert_eq!(said, (apart, follows), "{checkpoint:?}, {tenant}, {run}");
        }
    }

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
