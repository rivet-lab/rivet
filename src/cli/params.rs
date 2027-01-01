//! Helpers that translate CLI strings into the shapes pipeline code wants.

use std::collections::BTreeMap;

use crate::error::Result;

/// Collect repeated `--param KEY=VALUE` strings into a map.
pub(super) fn parse_params(raw: &[String]) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for s in raw {
        let (k, v) = s.split_once('=').ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CLI_VALUE_INVALID,
                format!(
                    "invalid --param '{}' — expected KEY=VALUE (the '=' is missing). \
                 Example: --param table=orders",
                    s
                ),
            )
        })?;
        map.insert(k.to_string(), v.to_string());
    }
    Ok(map)
}

/// Resolve the DB URL for `rivet init` from exactly one of `--source`, `--source-env`, or `--source-file`, with its scheme as the drivers read it.
pub(super) fn resolve_init_source(
    source: Option<crate::secret::Secret>,
    source_env: Option<String>,
    source_file: Option<String>,
) -> Result<(crate::secret::Secret, crate::init::SourceProvenance)> {
    let (url, provenance) = written_source(source, source_env, source_file)?;
    Ok((url.with_lower_scheme(), provenance))
}

/// The DB URL as the one given option holds it, and which option that is.
fn written_source(
    source: Option<crate::secret::Secret>,
    source_env: Option<String>,
    source_file: Option<String>,
) -> Result<(crate::secret::Secret, crate::init::SourceProvenance)> {
    use crate::init::SourceProvenance;
    if let Some(url) = source {
        return Ok((url, SourceProvenance::Inline));
    }
    if let Some(var) = source_env {
        let url = crate::host_env::operator_var(&var).map_err(|e| {
            crate::error::coded(
                crate::error::codes::CONFIG_SECRET_UNSET,
                format!(
                    "--source-env '{var}' {} in the environment",
                    crate::host_env::why_unreadable(&e)
                ),
            )
        })?;
        return Ok((url.into(), SourceProvenance::Env(var)));
    }
    if let Some(path) = source_file {
        let raw = std::fs::read_to_string(&path).map_err(|e| {
            crate::error::coded(
                crate::error::codes::CLI_INPUT_UNREADABLE,
                format!("cannot read --source-file '{}': {}", path, e),
            )
        })?;
        return Ok((raw.trim().into(), SourceProvenance::File(path)));
    }
    crate::rivet_bail!(
        crate::error::codes::CLI_OPTION_UNSUPPORTED,
        "--source, --source-env, or --source-file is required"
    )
}

#[cfg(test)]
mod tests {
    use crate::cli::params::parse_params;
    use crate::cli::params::resolve_init_source;

    /// The scheme of `--source` is passed on as the drivers read it.
    #[test]
    fn a_source_in_upper_case_is_passed_on_in_lower_case() {
        let (url, _) =
            resolve_init_source(Some("MONGODB+SRV://U@H/Db".into()), None, None).unwrap();
        assert_eq!(url.expose(), "mongodb+srv://U@H/Db");
    }

    #[test]
    fn parse_params_basic() {
        let input = vec!["KEY=value".to_string()];
        let result = parse_params(&input).unwrap();
        assert_eq!(result.get("KEY").unwrap(), "value");
    }

    #[test]
    fn parse_params_equals_in_value() {
        let input = vec!["FILTER=x=1 AND y=2".to_string()];
        let result = parse_params(&input).unwrap();
        assert_eq!(result.get("FILTER").unwrap(), "x=1 AND y=2");
    }

    #[test]
    fn parse_params_multiple() {
        let input = vec!["A=1".to_string(), "B=2".to_string()];
        let result = parse_params(&input).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.get("A").unwrap(), "1");
        assert_eq!(result.get("B").unwrap(), "2");
    }

    #[test]
    fn parse_params_empty_input() {
        let result = parse_params(&[]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn parse_params_no_equals_is_a_loud_error() {
        let input = vec!["NO_EQUALS_HERE".to_string()];
        let err = parse_params(&input).unwrap_err();
        assert!(
            format!("{err:#}").contains("expected KEY=VALUE"),
            "malformed --param must name the KEY=VALUE form: {err:#}"
        );
    }

    #[test]
    fn parse_params_empty_value() {
        let input = vec!["KEY=".to_string()];
        let result = parse_params(&input).unwrap();
        assert_eq!(result.get("KEY").unwrap(), "");
    }

    #[test]
    fn parse_params_duplicate_last_wins() {
        let input = vec!["K=first".to_string(), "K=second".to_string()];
        let result = parse_params(&input).unwrap();
        assert_eq!(result.get("K").unwrap(), "second");
    }

    #[test]
    fn json_error_output_is_valid_json() {
        let err = test_anyhow!("connection refused");
        let output = serde_json::json!({"error": format!("{err:#}")}).to_string();
        let parsed: serde_json::Value = serde_json::from_str(&output).expect("must be valid JSON");
        assert_eq!(parsed["error"], "connection refused");
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::cli::params;

    #[test]
    fn a_param_without_an_equals_sign_is_refused_by_code() {
        let err = params::parse_params(&["table".to_string()]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_VALUE_INVALID", 1);
    }
}
