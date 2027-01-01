use crate::scalar::{to_f64, whole_u64};
/// Replaces `${VAR}` patterns with values from `params` (if provided) or environment variables.
pub fn resolve_vars(
    input: &str,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> crate::error::Result<String> {
    substitute(input, |var_name| value_of(var_name, params))
}

/// Note every variable this config takes a credential from: one a `*_env` key of `doc` names, and a `${name}` of `written` whose value rivet masks.
pub(super) fn note_credential_vars(doc: &serde_yaml_ng::Value, written: &str) {
    note_env_keys(doc);
    each_var(written, |name| {
        if crate::host_env::operator_var(name)
            .is_ok_and(|value| crate::redact::redact_secrets(&value) != value)
        {
            crate::host_env::note_credential(name);
        }
    });
}

/// Note the variable named by each `*_env` key under `node`.
fn note_env_keys(node: &serde_yaml_ng::Value) {
    for (key, value) in node.as_mapping().into_iter().flatten() {
        match (key.as_str(), value.as_str()) {
            (Some(key), Some(name)) if key.ends_with("_env") => {
                crate::host_env::note_credential(name);
            }
            (_, _) => note_env_keys(value),
        }
    }
    for item in node.as_sequence().into_iter().flatten() {
        note_env_keys(item);
    }
}

/// The value of `${var_name}`: from `params` if it is there, else from the environment; refused when neither has it.
pub(super) fn value_of(
    var_name: &str,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> crate::error::Result<String> {
    let value = if let Some(v) = params.and_then(|p| p.get(var_name)) {
        v.clone()
    } else {
        match crate::host_env::operator_var(var_name) {
            Ok(v) => v,
            Err(_) => crate::config_bail!(
                crate::error::codes::CONFIG_SECRET_UNSET,
                "'${{{var_name}}}' in the config is unresolved — set it with \
                 `--param {var_name}=<value>` (`-p`, which wins over the environment) or export \
                 the environment variable '{var_name}'. (A missing value would silently become \
                 an empty string, so rivet refuses.)"
            ),
        }
    };
    if value.contains('\0') {
        crate::config_bail!(
            crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
            "value for '${{{var_name}}}' contains a NUL byte; refusing to substitute it \
             (check the parameter/environment source)"
        );
    }
    Ok(value)
}

/// `input` with every `${name}` replaced by `value_of(name)`, the one scan of the placeholder grammar; a name ends on its own line.
pub(super) fn substitute<E>(
    input: &str,
    mut value_of: impl FnMut(&str) -> std::result::Result<String, E>,
) -> std::result::Result<String, E> {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some((before, opened)) = rest.split_once("${") {
        let Some((var_name, after)) = opened.split_once('}') else {
            break;
        };
        result.push_str(before);
        if var_name.contains('\n') {
            result.push_str("${");
            rest = opened;
            continue;
        }
        if !var_name.is_empty() {
            result.push_str(&value_of(var_name)?);
        }
        rest = after;
    }
    result.push_str(rest);
    Ok(result)
}

/// [`substitute`] with a `value_of` that has an answer for every name.
fn replaced(input: &str, mut value_of: impl FnMut(&str) -> String) -> String {
    let Ok(text) = substitute(input, |name| {
        Ok::<_, std::convert::Infallible>(value_of(name))
    });
    text
}

/// Tell `see` the name of every `${name}` of `input`.
pub(super) fn each_var(input: &str, mut see: impl FnMut(&str)) {
    replaced(input, |name| {
        see(name);
        String::new()
    });
}

/// The marks that stand for the `${` and the `}` of a placeholder in [`masked`] text.
const MASK: (char, char) = ('\u{E000}', '\u{E001}');

/// `input` with every `${name}` held between two private-use marks.
pub(super) fn masked(input: &str) -> String {
    replaced(input, |name| format!("{}{name}{}", MASK.0, MASK.1))
}

/// A value read from a [`masked`] document, its placeholders spelled `${name}` again.
pub(super) fn unmasked(value: &str) -> String {
    value.replace(MASK.0, "${").replace(MASK.1, "}")
}

/// The text of `template` around its `${name}` placeholders, in order; `None` when it holds none.
pub fn literal_parts(template: &str) -> Option<Vec<String>> {
    let cut = replaced(template, |_| MASK.0.to_string());
    let parts = cut.split(MASK.0).map(str::to_string);
    cut.contains(MASK.0).then(|| parts.collect())
}

/// Convenience wrapper: resolve `${VAR}` from environment only.
pub(crate) fn resolve_env_vars(input: &str) -> crate::error::Result<String> {
    resolve_vars(input, None)
}

/// Return the names of `--param key=value` entries whose `${key}` placeholder does not appear in `haystack`.
pub(crate) fn find_unused_params(
    haystack: &str,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> Vec<String> {
    let Some(p) = params else {
        return Vec::new();
    };
    let mut unused: Vec<String> = p
        .keys()
        .filter(|k| !haystack.contains(&format!("${{{k}}}")))
        .cloned()
        .collect();
    unused.sort();
    unused
}

/// F10 (0.7.5 audit): warn loudly when `--param key=value` was passed but `${key}` never appears anywhere the resolver searched.
pub(crate) fn warn_unused_params(
    haystack: &str,
    params: Option<&std::collections::BTreeMap<String, String>>,
) {
    for key in find_unused_params(haystack, params) {
        log::warn!(target: "rivet::config::resolve",
            "--param '{}' was not referenced by any `${{{}}}` placeholder in the config — \
             check the parameter name (case-sensitive) or remove the unused --param",
            key,
            key
        );
    }
}

/// Parse a human-readable file size like "512MB", "1GB", "100KB" into bytes.
pub(crate) fn parse_file_size(s: &str) -> crate::error::Result<u64> {
    let s = s.trim().to_uppercase();
    let (num, multiplier) = if let Some(n) = s.strip_suffix("GB") {
        (n.trim(), 1024u64 * 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("MB") {
        (n.trim(), 1024u64 * 1024)
    } else if let Some(n) = s.strip_suffix("KB") {
        (n.trim(), 1024u64)
    } else if let Some(n) = s.strip_suffix('B') {
        (n.trim(), 1u64)
    } else {
        (s.as_str(), 1u64)
    };
    let value: f64 = num.parse().map_err(|_not_a_number| {
        crate::error::coded(
            crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
            format!(
                "invalid file size: '{}' — expected a number with an optional unit \
                 B/KB/MB/GB (e.g. '512MB', '1.5GB', or a bare byte count like '1048576'); \
                 a fractional value is allowed and units are binary (KB = 1024 bytes)",
                s
            ),
        )
    })?;
    let bytes = whole_u64(value * to_f64(multiplier));
    if bytes == 0 {
        crate::config_bail!(
            crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
            "invalid file size: '{}' — must be at least 1 byte; a zero, negative, or \
             sub-byte rotation threshold would split the output after every row",
            s
        );
    }
    Ok(bytes)
}

pub fn format_bytes(b: u64) -> String {
    let bytes = to_f64(b);
    if b >= 1_073_741_824 {
        format!("{:.1} GB", bytes / 1_073_741_824.0)
    } else if b >= 1_048_576 {
        format!("{:.1} MB", bytes / 1_048_576.0)
    } else if b >= 1024 {
        format!("{:.1} KB", bytes / 1024.0)
    } else {
        format!("{} B", b)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::resolve::{
        find_unused_params, literal_parts, masked, note_credential_vars, parse_file_size,
        resolve_env_vars, resolve_vars, unmasked, warn_unused_params,
    };
    use std::collections::BTreeMap;

    #[test]
    fn no_placeholders_returned_verbatim() {
        assert_eq!(resolve_vars("SELECT 1", None).unwrap(), "SELECT 1");
    }

    #[test]
    fn empty_string_returned_verbatim() {
        assert_eq!(resolve_vars("", None).unwrap(), "");
    }

    #[test]
    fn param_substitutes_placeholder() {
        let mut p = BTreeMap::new();
        p.insert("TABLE".into(), "orders".into());
        let result = resolve_vars("SELECT * FROM ${TABLE}", Some(&p)).unwrap();
        assert_eq!(result, "SELECT * FROM orders");
    }

    #[test]
    fn param_takes_precedence_over_env() {
        crate::host_env::set("RIVET_TEST_OVERRIDE_VAR", "from_env");
        let mut p = BTreeMap::new();
        p.insert("RIVET_TEST_OVERRIDE_VAR".into(), "from_param".into());
        let result = resolve_vars("${RIVET_TEST_OVERRIDE_VAR}", Some(&p)).unwrap();
        crate::host_env::remove("RIVET_TEST_OVERRIDE_VAR");
        assert_eq!(result, "from_param");
    }

    #[test]
    fn multiple_placeholders_all_substituted() {
        let mut p = BTreeMap::new();
        p.insert("A".into(), "hello".into());
        p.insert("B".into(), "world".into());
        let result = resolve_vars("${A} ${B}", Some(&p)).unwrap();
        assert_eq!(result, "hello world");
    }

    #[test]
    fn sec_param_value_with_nul_rejected() {
        let mut p = BTreeMap::new();
        p.insert("x".into(), "1\0injected".into());
        let err = resolve_vars("${x}", Some(&p)).expect_err("a NUL value must be rejected");
        assert!(err.to_string().contains('x'), "must name the param: {err}");
        assert!(
            !err.to_string().contains("injected"),
            "must not echo the value: {err}"
        );
    }

    #[test]
    fn sec_param_value_newline_passes_through_guard() {
        let mut p = BTreeMap::new();
        p.insert("frag".into(), "a\nb".into());
        let result = resolve_vars("X=${frag}", Some(&p)).unwrap();
        assert_eq!(result, "X=a\nb");
    }

    #[test]
    fn sec_normal_param_value_substitutes_fine_guard() {
        let mut p = BTreeMap::new();
        p.insert("id_min".into(), "100".into());
        let result = resolve_vars("WHERE id >= ${id_min}", Some(&p)).unwrap();
        assert_eq!(result, "WHERE id >= 100");
    }

    #[test]
    fn sec_normal_param_value_with_spaces_and_quotes_substitutes_fine_guard() {
        let mut p = BTreeMap::new();
        p.insert("filter".into(), "name = 'o''brien'".into());
        let result = resolve_vars("WHERE ${filter}", Some(&p)).unwrap();
        assert_eq!(result, "WHERE name = 'o''brien'");
    }

    #[test]
    fn env_var_substituted_when_set() {
        crate::host_env::set("RIVET_TEST_RESOLVE_VAR", "secret123");
        let result = resolve_vars("pass=${RIVET_TEST_RESOLVE_VAR}", None).unwrap();
        crate::host_env::remove("RIVET_TEST_RESOLVE_VAR");
        assert_eq!(result, "pass=secret123");
    }

    /// A variable is a credential when a `*_env` key at any depth names it or its `${name}` value is one rivet masks, and no other is.
    #[test]
    fn the_variables_a_config_takes_a_credential_from_are_noted_and_no_other() {
        crate::host_env::set("NOTED_URL", "postgresql://u:hunter2secret@db/x");
        crate::host_env::set("PLAIN_TABLE", "orders");
        let written = "source: { password_env: NOTED_TOP, url: \"${NOTED_URL}\" }\n\
                       exports:\n  - { name: PLAIN_NAME, table: \"${PLAIN_TABLE}\", to: { key_env: NOTED_DEEP } }\n";
        note_credential_vars(&serde_yaml_ng::from_str(written).unwrap(), written);
        let withheld = crate::host_env::withheld_from_a_child();
        for name in ["NOTED_TOP", "NOTED_URL", "NOTED_DEEP"] {
            assert!(withheld.contains(name), "{name} would reach the child");
        }
        for name in ["PLAIN_NAME", "PLAIN_TABLE"] {
            assert!(!withheld.contains(name), "{name} is no credential");
        }
    }

    #[test]
    fn missing_env_var_returns_error() {
        crate::host_env::remove("RIVET_DEFINITELY_NOT_SET_VAR_XYZ");
        let err = resolve_vars("${RIVET_DEFINITELY_NOT_SET_VAR_XYZ}", None).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("RIVET_DEFINITELY_NOT_SET_VAR_XYZ"),
            "got: {msg}"
        );
    }

    #[test]
    fn empty_placeholder_expands_to_empty_string() {
        let result = resolve_vars("pre${}post", None).unwrap();
        assert_eq!(result, "prepost");
    }

    /// A masked document keeps every placeholder, names it again when unmasked, and holds no brace a flow collection would end a scalar at.
    #[test]
    fn a_masked_placeholder_holds_no_brace_and_is_spelled_again_when_unmasked() {
        let written = "q: [${A}, 'x ${B} y'] ${UNCLOSED";
        let hidden = masked(written);
        assert_eq!(
            hidden,
            "q: [\u{E000}A\u{E001}, 'x \u{E000}B\u{E001} y'] ${UNCLOSED"
        );
        assert_eq!(unmasked(&hidden), written);
        assert_eq!(masked("pre${}post"), "prepost");
        assert_eq!(unmasked("plain"), "plain");
    }

    #[test]
    fn literal_parts_are_the_text_around_each_placeholder() {
        let parts = |t: &str| literal_parts(t);
        let own = |p: &[&str]| Some(p.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(
            parts("where a = ${x} and b = '${y}'"),
            own(&["where a = ", " and b = '", "'"])
        );
        assert_eq!(parts("${x}"), own(&["", ""]));
        assert_eq!(parts("where a = 1"), None);
        assert_eq!(parts("pre${}post ${UNCLOSED"), None);
    }

    /// A `${` left open on one line does not take the placeholder of the next one.
    #[test]
    fn a_placeholder_left_open_ends_with_its_line() {
        let p = BTreeMap::from([("A".to_string(), "1".to_string())]);
        let got = resolve_vars("# the ${ of a shell\nn: ${A}", Some(&p)).unwrap();
        assert_eq!(got, "# the ${ of a shell\nn: 1");
    }

    #[test]
    fn unclosed_placeholder_left_as_is() {
        let result = resolve_vars("${UNCLOSED", None).unwrap();
        assert_eq!(result, "${UNCLOSED");
    }

    #[test]
    fn find_unused_params_returns_empty_when_no_params() {
        assert!(find_unused_params("SELECT 1", None).is_empty());
    }

    #[test]
    fn find_unused_params_used_key_not_flagged() {
        let mut p = BTreeMap::new();
        p.insert("max_id".into(), "20".into());
        let unused = find_unused_params("SELECT * FROM t WHERE id <= ${max_id}", Some(&p));
        assert!(unused.is_empty(), "got: {unused:?}");
    }

    #[test]
    fn find_unused_params_unused_key_flagged_once() {
        let mut p = BTreeMap::new();
        p.insert("typo_id".into(), "20".into());
        let unused = find_unused_params("SELECT * FROM t WHERE id <= ${max_id}", Some(&p));
        assert_eq!(unused, vec!["typo_id".to_string()]);
    }

    #[test]
    fn find_unused_params_mixed_used_and_unused() {
        let mut p = BTreeMap::new();
        p.insert("col".into(), "id".into());
        p.insert("typo".into(), "x".into());
        let unused = find_unused_params("SELECT ${col} FROM t", Some(&p));
        assert_eq!(unused, vec!["typo".to_string()]);
    }

    #[test]
    fn find_unused_params_partial_match_does_not_count() {
        let mut p = BTreeMap::new();
        p.insert("max".into(), "20".into());
        let unused = find_unused_params("SELECT * FROM t WHERE id <= ${max_id}", Some(&p));
        assert_eq!(unused, vec!["max".to_string()]);
    }

    /// An unused `--param` is warned about by name, and a used one is not.
    #[test]
    fn an_unused_param_is_warned_about_by_name_and_a_used_one_is_not() {
        rivet_core::facade::test_stub::warn_log::install_warn_capture();
        let mut p = BTreeMap::new();
        p.insert("warn_used_id".into(), "1".into());
        p.insert("warn_typo_id".into(), "2".into());
        warn_unused_params("SELECT * FROM t WHERE id <= ${warn_used_id}", Some(&p));
        let typo = rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning(
            "--param 'warn_typo_id'",
        );
        assert_eq!(typo.len(), 1, "{typo:?}");
        assert!(typo[0].contains("was not referenced"), "{typo:?}");
        let used = rivet_core::facade::test_stub::warn_log::captured_warnings_mentioning(
            "--param 'warn_used_id'",
        );
        assert!(used.is_empty(), "{used:?}");
    }

    #[test]
    fn resolve_env_vars_reads_env() {
        crate::host_env::set("RIVET_TEST_ENV_WRAPPER", "wrapped");
        let result = resolve_env_vars("v=${RIVET_TEST_ENV_WRAPPER}").unwrap();
        crate::host_env::remove("RIVET_TEST_ENV_WRAPPER");
        assert_eq!(result, "v=wrapped");
    }

    #[test]
    fn parse_1gb() {
        assert_eq!(parse_file_size("1GB").unwrap(), 1024 * 1024 * 1024);
    }

    #[test]
    fn parse_512mb() {
        assert_eq!(parse_file_size("512MB").unwrap(), 512 * 1024 * 1024);
    }

    #[test]
    fn parse_100kb() {
        assert_eq!(parse_file_size("100KB").unwrap(), 100 * 1024);
    }

    #[test]
    fn parse_bytes_suffix() {
        assert_eq!(parse_file_size("2048B").unwrap(), 2048);
    }

    #[test]
    fn parse_no_suffix_treated_as_bytes() {
        assert_eq!(parse_file_size("4096").unwrap(), 4096);
    }

    #[test]
    fn parse_whitespace_trimmed() {
        assert_eq!(parse_file_size("  256MB  ").unwrap(), 256 * 1024 * 1024);
    }

    #[test]
    fn parse_lowercase_accepted() {
        assert_eq!(parse_file_size("1gb").unwrap(), 1024 * 1024 * 1024);
    }

    #[test]
    fn parse_invalid_returns_error() {
        assert!(parse_file_size("notanumber").is_err());
    }

    #[test]
    fn parse_invalid_error_names_accepted_units() {
        let err = parse_file_size("banana").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("B/KB/MB/GB"), "got: {msg}");
        assert!(msg.contains("fractional"), "got: {msg}");
        assert!(msg.contains("1024"), "got: {msg}");
    }

    #[test]
    fn parse_zero_and_negative_rejected_not_coerced_to_zero() {
        for bad in ["0", "0B", "0MB", "-5MB", "-1", "-0.5GB"] {
            let err = parse_file_size(bad).unwrap_err();
            assert!(
                err.to_string().contains("at least 1 byte"),
                "'{bad}' must be rejected as non-positive, got: {err}"
            );
        }
        assert_eq!(parse_file_size("1B").unwrap(), 1);
    }

    #[test]
    fn parse_sub_byte_fraction_rejected_not_truncated_to_zero() {
        for bad in ["0.5B", "0.9", "0.0005KB", "0.4"] {
            let err = parse_file_size(bad).unwrap_err();
            assert!(
                err.to_string().contains("at least 1 byte"),
                "'{bad}' truncates to 0 bytes and must be rejected, got: {err}"
            );
        }
        assert_eq!(parse_file_size("1.9B").unwrap(), 1);
        assert_eq!(parse_file_size("1.5KB").unwrap(), 1536);
    }
}

#[cfg(test)]
mod format_bytes_tests {
    use crate::config::resolve::format_bytes;

    #[test]
    fn test_format_bytes() {
        assert_eq!(format_bytes(500), "500 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(1536), "1.5 KB");
        assert_eq!(format_bytes(1_048_576), "1.0 MB");
        assert_eq!(format_bytes(1_073_741_824), "1.0 GB");
        assert_eq!(format_bytes(2_684_354_560), "2.5 GB");
    }

    #[test]
    fn format_bytes_boundary_values() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(1), "1 B");
        assert_eq!(format_bytes(1023), "1023 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(1025), "1.0 KB");
        assert_eq!(format_bytes(1_048_575), "1024.0 KB");
        assert_eq!(format_bytes(1_048_576), "1.0 MB");
        assert_eq!(format_bytes(1_073_741_823), "1024.0 MB");
        assert_eq!(format_bytes(1_073_741_824), "1.0 GB");
    }
}
