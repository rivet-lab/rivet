//! Lint passes that turn serde's unknown-field errors into a one-line "Did you mean" hint.

use crate::config::yaml_words::YamlWords;

/// Wrap a serde_yaml_ng parse error with a "Did you mean ...?" hint when the unknown field has a close-enough lexical match in the expected-fields list embedded in the error message.
pub(crate) fn enhance_parse_error(
    err: serde_yaml_ng::Error,
    noted: Option<crate::config::ConfigRule>,
) -> anyhow::Error {
    let raw = err.to_string();
    let words = YamlWords::from(&err);
    let meant = words
        .unknown_field
        .and_then(|(unknown, expected)| closest_match(&unknown, &expected));
    if let Some(hint) = meant {
        return yaml_invalid_by(noted, format!("{raw}\n  Did you mean `{hint}`?"));
    }
    if let Some(hint) = words.missing_field.as_deref().and_then(missing_field_hint) {
        return yaml_invalid_by(noted, format!("{raw}\n  Hint: {hint}"));
    }
    yaml_invalid_by(noted, raw)
}

/// A YAML parse or shape error, coded `RIVET_CONFIG_YAML_INVALID`.
pub(crate) fn yaml_invalid(message: impl Into<String>) -> anyhow::Error {
    crate::error::coded(crate::error::codes::CONFIG_YAML_INVALID, message)
}

/// A YAML shape error, the refusal of `rule` when a deserializer noted one.
pub(crate) fn yaml_invalid_by(
    rule: Option<crate::config::ConfigRule>,
    message: impl Into<String>,
) -> anyhow::Error {
    match rule {
        Some(rule) => rule.refuse(message),
        None => yaml_invalid(message),
    }
}

/// A remediation line for serde's `missing field \`x\`` errors on the few top-level fields a newcomer is most likely to omit.
fn missing_field_hint(field: &str) -> Option<&'static str> {
    match field {
        "source" => Some(
            "every config needs a `source:` block (type + url/url_env). Run `rivet init` to scaffold one.",
        ),
        "exports" => Some(
            "every config needs an `exports:` list with at least one export. Run `rivet init` to scaffold one.",
        ),
        "name" => Some("each export needs a `name:` (used in output filenames and state keys)."),
        "query" => {
            Some("each export needs a `query:` — or the `table:` shortcut — to select rows.")
        }
        _ => None,
    }
}

/// Find the closest match for `needle` in `candidates` by case-insensitive Levenshtein distance, with one shortcut.
fn closest_match(needle: &str, candidates: &[String]) -> Option<String> {
    let needle_lower = needle.to_ascii_lowercase();

    let mut best: Option<(usize, &String)> = None;
    for c in candidates {
        let d = levenshtein(&needle_lower, &c.to_ascii_lowercase());
        match best {
            Some((bd, _)) if d >= bd => {}
            _ => best = Some((d, c)),
        }
    }
    if let Some((dist, hit)) = best {
        let longer = needle.len().max(hit.len());
        let threshold = (longer / 3).max(2);
        if dist <= threshold {
            return Some(hit.clone());
        }
    }

    const SUBSTR_MIN_LEN: usize = 3;
    let mut substring_hit: Option<&String> = None;
    for c in candidates {
        if c.len() < SUBSTR_MIN_LEN {
            continue;
        }
        let cl = c.to_ascii_lowercase();
        if needle_lower.contains(&cl) || cl.contains(&needle_lower) {
            substring_hit = match substring_hit {
                Some(prev) if prev.len() >= c.len() => Some(prev),
                _ => Some(c),
            };
        }
    }
    substring_hit.cloned()
}

/// Classic Wagner–Fischer Levenshtein distance over ASCII / byte- aligned strings.
fn levenshtein(a: &str, b: &str) -> usize {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.is_empty() {
        return b.len();
    }
    if b.is_empty() {
        return a.len();
    }
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, &ai) in a.iter().enumerate() {
        let mut left = i + 1;
        let mut curr = vec![left];
        for (&bj, &[diagonal, above]) in b.iter().zip(prev.array_windows()) {
            let cost = usize::from(ai != bj);
            left = (left + 1).min(above + 1).min(diagonal + cost);
            curr.push(left);
        }
        prev = curr;
    }
    prev.last().copied().unwrap_or(a.len())
}

#[cfg(test)]
mod tests {
    use crate::config::lints::{closest_match, levenshtein};

    #[test]
    fn levenshtein_identical_is_zero() {
        assert_eq!(levenshtein("password", "password"), 0);
    }

    #[test]
    fn levenshtein_single_typo_is_one() {
        assert_eq!(levenshtein("paswword", "password"), 1);
    }

    #[test]
    fn levenshtein_insert_is_one() {
        assert_eq!(levenshtein("acccess_key_env", "access_key_env"), 1);
    }

    #[test]
    fn closest_match_picks_obvious_typo() {
        let candidates = vec![
            "access_key_env".into(),
            "secret_key_env".into(),
            "bucket".into(),
        ];
        assert_eq!(
            closest_match("acccess_key_env", &candidates).as_deref(),
            Some("access_key_env"),
        );
    }

    #[test]
    fn closest_match_returns_none_when_too_far() {
        let candidates = vec!["a".into(), "b".into(), "c".into()];
        assert!(closest_match("totally_unrelated", &candidates).is_none());
    }

    #[test]
    fn closest_match_is_case_insensitive() {
        let candidates = vec!["bucket".into()];
        assert_eq!(
            closest_match("BUCKET", &candidates).as_deref(),
            Some("bucket"),
        );
    }

    #[test]
    fn closest_match_prefers_near_typo_over_longer_substring() {
        let candidates = vec![
            "source".into(),
            "exports".into(),
            "parallel_exports".into(),
            "parallel_export_processes".into(),
        ];
        assert_eq!(
            closest_match("export", &candidates).as_deref(),
            Some("exports"),
        );
    }

    #[test]
    fn closest_match_substring_fallback_still_works() {
        let candidates = vec!["bucket".into(), "prefix".into()];
        assert_eq!(
            closest_match("bucket_name", &candidates).as_deref(),
            Some("bucket"),
        );
    }

    #[test]
    fn a_misspelled_field_suggests_the_closest_and_a_strange_one_nothing() {
        let expected = ["bucket", "access_key_env", "secret_key_env"].map(String::from);
        let meant = |field| closest_match(field, &expected);
        assert_eq!(meant("acccess_key_env").as_deref(), Some("access_key_env"));
        assert_eq!(meant("flux_capacitor"), None);
    }
}
