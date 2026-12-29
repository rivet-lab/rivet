//! Checks of a config on its YAML text, before it is read into [`Config`](crate::config::Config).

use anyhow::OrCode as _;

use crate::config::rule;
use crate::config::{CompressionProfile, CompressionType, ConfigRule, FormatType, format};
use crate::error::codes;

/// The hint for a line indented with a tab, or `None` when the error is unrelated.
pub(super) fn tab_indent_hint(yaml: &str, err_msg: &str) -> Option<String> {
    if !err_msg.contains("tab character") {
        return None;
    }
    let line_no: usize = err_msg
        .split_once("line ")
        .and_then(|(_, rest)| rest.split([' ', ',']).next())
        .and_then(|n| n.parse().ok())?;
    let line = yaml.lines().nth(line_no.checked_sub(1)?)?;
    let mut leading = line.chars().take_while(|c| c.is_whitespace());
    leading.any(|c| c == '\t').then(|| {
        format!(
            "line {line_no} is indented with a TAB — YAML requires spaces. Replace the tab(s) with spaces."
        )
    })
}

/// Detect the unquoted-`{partition}` (or `{date}`, …) template footgun and return an actionable quoting hint, or `None` when the error is unrelated.
pub(super) fn unquoted_template_brace_hint(yaml: &str, err_msg: &str) -> Option<String> {
    const FLOW_SYMPTOMS: &[&str] = &[
        "did not find expected ',' or '}'",
        "while parsing a flow mapping",
        "invalid type: map, expected a string",
        "did not find expected key",
    ];
    if !FLOW_SYMPTOMS.iter().any(|s| err_msg.contains(s)) {
        return None;
    }
    if !yaml.lines().any(line_has_unquoted_brace_value) {
        return None;
    }
    Some(
        "a YAML value containing { } (such as {partition} or {date}) must be quoted, \
         e.g. prefix: \"exports/{partition}/\""
            .to_string(),
    )
}

/// Reject `format: csv` paired with an explicitly-requested compression codec (Finding #10).
pub(super) fn check_csv_compression(yaml: &str) -> crate::error::Result<()> {
    let root: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(yaml).or_code(&codes::CONFIG_YAML_INVALID)?;
    let Some(exports) = root.get("exports").and_then(|e| e.as_sequence()) else {
        return Ok(());
    };
    for export in exports {
        if export.get("format").and_then(|f| f.as_str()) != Some("csv") {
            continue;
        }
        let name = export
            .get("name")
            .and_then(|n| n.as_str())
            .unwrap_or("<unnamed>");

        if let Some(codec) = export.get("compression").and_then(|c| c.as_str())
            && let Some(ct) = CompressionType::from_label(codec)
            && !format::compression_supported(FormatType::Csv, ct)
        {
            crate::config_bail!(
                crate::error::codes::CONFIG_CSV_COMPRESSION_UNSUPPORTED,
                "export '{}': CSV output does not support compression: {}. \
                 CSV has no compression encoder, so the codec would be silently dropped \
                 while the manifest records it.\n  \
                 Hint: use `format: parquet` for compression, or set `compression: none`.",
                name,
                codec,
            );
        }

        if let Some(profile) = export.get("compression_profile").and_then(|c| c.as_str())
            && profile != CompressionProfile::None.label()
        {
            crate::config_bail!(
                crate::error::codes::CONFIG_CSV_COMPRESSION_UNSUPPORTED,
                "export '{}': CSV output does not support compression_profile: {} \
                 (it resolves to a compression codec the CSV writer cannot apply).\n  \
                 Hint: use `format: parquet` for compression, or set `compression_profile: none`.",
                name,
                profile,
            );
        }
    }
    Ok(())
}

/// V13: reject a `source.tls` block that pairs an *explicitly chosen* enforced `mode:` with a verification-disabling danger knob (`accept_invalid_certs` / `accept_invalid_hostnames`).
pub(super) fn check_tls_mode_downgrade(yaml: &str) -> crate::error::Result<()> {
    let root: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(yaml).or_code(&codes::CONFIG_YAML_INVALID)?;
    let Some(tls) = root.get("source").and_then(|s| s.get("tls")) else {
        return Ok(());
    };

    let Some(mode) = tls.get("mode").and_then(|m| m.as_str()) else {
        return Ok(());
    };
    if mode == "disable" {
        return Ok(());
    }

    let knob = if tls
        .get("accept_invalid_certs")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        Some("accept_invalid_certs")
    } else if tls
        .get("accept_invalid_hostnames")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        Some("accept_invalid_hostnames")
    } else {
        None
    };

    if let Some(knob) = knob {
        crate::config_bail!(
            crate::error::codes::CONFIG_TLS_VERIFICATION_DOWNGRADE,
            "source.tls: {} disables certificate verification, silently downgrading the \
             chosen `mode: {}` to trust-anything (MITM exposure — credentials and rows \
             readable/forgeable on the wire).\n  \
             Hint: drop the danger knob and trust a private CA with `tls.ca_file: <pem>`; \
             only use a danger knob for a loopback self-signed dev container, and then omit \
             the explicit `mode:` so the contradiction is gone.",
            knob,
            mode,
        );
    }
    Ok(())
}

/// Refuse a Snowflake `load:` that still names a `snow` CLI `connection:`, with the fields that replace it.
pub(super) fn check_snowflake_connection(yaml: &str) -> crate::error::Result<()> {
    if seeded!(
        "snowflake-connection-line-ignored-at-config-load",
        !yaml.is_empty(),
        false
    ) {
        return Ok(());
    }
    let root: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(yaml).or_code(&codes::CONFIG_YAML_INVALID)?;
    let Some(load) = root.get("load") else {
        return Ok(());
    };
    if load.get("target").and_then(|t| t.as_str()) != Some("snowflake") {
        return Ok(());
    }
    let Some(connection) = load.get("connection") else {
        return Ok(());
    };
    let was = connection
        .as_str()
        .map(|c| format!(" (here `{}`)", c.escape_default()))
        .unwrap_or_default();
    rule::rule_bail!(
        ConfigRule::SnowflakeConnectionNamesACliLogin,
        "`load.connection`{was} named a `snow` CLI connection, and rivet no longer reads \
         it: it talks to Snowflake itself and signs in with a key pair. Replace the line \
         with these under `load:`:\n\n    \
         account: myorg-myaccount\n    \
         user: RIVET_USER\n    \
         private_key_path: /path/to/rsa_key.p8\n    \
         role: RIVET_ROLE\n\n  \
         `account` is your account identifier (or a locator such as `xy12345.us-east-1`), \
         `user` has the public half of the key registered (`ALTER USER ... SET \
         RSA_PUBLIC_KEY=...`), the key file is an unencrypted PKCS#8 PEM, and `role` is \
         optional. The env vars RIVET_SNOWFLAKE_ACCOUNT, RIVET_SNOWFLAKE_USER, \
         RIVET_SNOWFLAKE_KEY (the key file) and RIVET_SNOWFLAKE_ROLE override these four fields."
    );
}

/// Detect tuning-related fields placed directly under `source:` or an `exports[]` entry instead of inside the `tuning:` sub-key.
pub(super) fn check_misplaced_tuning_fields(yaml: &str) -> crate::error::Result<()> {
    const TUNING_FIELDS: &[&str] = crate::config::TUNING_FIELD_NAMES;

    let root: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(yaml).or_code(&codes::CONFIG_YAML_INVALID)?;

    if let Some(source) = root.get("source") {
        let misplaced: Vec<&str> = TUNING_FIELDS
            .iter()
            .copied()
            .filter(|&f| source.get(f).is_some())
            .collect();
        if let Some(first) = misplaced.first() {
            crate::config_bail!(
                crate::error::codes::CONFIG_YAML_INVALID,
                "source: field(s) [{}] belong under 'source.tuning:', not directly under 'source:'. \
                 Example:\n  source:\n    tuning:\n      {}: <value>",
                misplaced.join(", "),
                first,
            );
        }
    }

    if let Some(exports) = root.get("exports").and_then(|e| e.as_sequence()) {
        for (i, export) in exports.iter().enumerate() {
            let name = export
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or("<unnamed>");
            let misplaced: Vec<&str> = TUNING_FIELDS
                .iter()
                .copied()
                .filter(|&f| export.get(f).is_some())
                .collect();
            if let Some(first) = misplaced.first() {
                crate::config_bail!(
                    crate::error::codes::CONFIG_YAML_INVALID,
                    "export '{}' (index {}): field(s) [{}] belong under 'exports[].tuning:', \
                     not directly in the export. Example:\n  exports:\n    - name: {}\n      tuning:\n        {}: <value>",
                    name,
                    i,
                    misplaced.join(", "),
                    name,
                    first,
                );
            }
        }
    }

    Ok(())
}

/// True when a single YAML line carries a mapping value (text after `key:`) that contains a `{` outside of any quotes.
pub(super) fn line_has_unquoted_brace_value(line: &str) -> bool {
    if line.trim_start().starts_with('#') {
        return false;
    }
    let bytes = line.as_bytes();
    let ends_key = |i: usize| bytes.get(i + 1).is_none_or(u8::is_ascii_whitespace);
    let Some((_, value)) = line
        .match_indices(':')
        .find(|(i, _)| ends_key(*i))
        .and_then(|(i, _)| line.split_at_checked(i + 1))
    else {
        return false;
    };
    let value = value.trim_start();
    if value.is_empty() || value.starts_with('#') {
        return false;
    }

    let mut in_single = false;
    let mut in_double = false;
    let vbytes = value.as_bytes();
    for (j, &c) in vbytes.iter().enumerate() {
        match c {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'{' if !in_single && !in_double => {
                if vbytes.get(..j).is_some_and(|head| head.ends_with(b"$")) {
                    continue;
                }
                return true;
            }
            _ => {}
        }
    }
    false
}
