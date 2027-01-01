use std::path::Path;

use anyhow::Context as _;

use crate::config::destination;
use crate::secret::SecretBytes;

/// Anchor a relative `written` path to `config_dir`, so one config names one key file from every working directory.
pub(crate) fn anchor(config_dir: &Path, written: &str) -> String {
    if Path::new(written).is_absolute() {
        return written.to_string();
    }
    destination::normalized(&config_dir.join(written))
        .to_string_lossy()
        .into_owned()
}

/// Read the Google key file a config names: missing is `CONFIG_SECRET_UNSET`.
pub fn google_key(field: &str, path: &str) -> crate::error::Result<SecretBytes> {
    let invalid = |why: String| {
        crate::error::coded(
            crate::error::codes::DEST_CREDENTIALS_INVALID,
            format!(
                "{field} '{path}' {why}.\n  Fix: point {field} at a service-account key JSON, or remove it to use the ambient Google credentials (ADC); a named key is never replaced by another identity."
            ),
        )
    };
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(crate::error::coded(
                crate::error::codes::CONFIG_SECRET_UNSET,
                format!("{field} '{path}' does not exist"),
            ));
        }
        Err(e) => return Err(invalid(format!("cannot be read: {e}"))),
    };
    if !meta.is_file() {
        return Err(invalid("is a directory, not a key file".into()));
    }
    let bytes = SecretBytes::from(
        std::fs::read(path).map_err(|e| invalid(format!("cannot be read: {e}")))?,
    );
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Err(invalid("is empty".into()));
    }
    let mut key = match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(key @ serde_json::Value::Object(_)) => key,
        Ok(_) => return Err(invalid("is not a JSON object".into())),
        Err(e) => return Err(invalid(format!("is not valid JSON ({e})"))),
    };
    let Some(kind) = key_kind(&key) else {
        return Err(invalid(
            "is JSON but not a service_account, impersonated_service_account or external_account key (an authorized_user file from `gcloud auth application-default login` is not accepted here)"
                .into(),
        ));
    };
    crate::gcp_auth::require_private_endpoints(&bytes)
        .with_context(|| format!("{field} '{path}'"))?;
    if key.get("type").and_then(|t| t.as_str()) == Some(kind) {
        return Ok(bytes);
    }
    let serde_json::Value::Object(fields) = &mut key else {
        return Err(invalid("is not a JSON object".into()));
    };
    fields.insert("type".into(), kind.into());
    Ok(SecretBytes::from(key.to_string().into_bytes()))
}

/// The type of Google key whose signing fields `key` holds, whatever its own `type` says.
fn key_kind(key: &serde_json::Value) -> Option<&'static str> {
    let text = |pointer: &str| key.pointer(pointer).is_some_and(|v| v.is_string());
    let all = |pointers: &[&str]| pointers.iter().all(|p| text(p));
    if all(&["/private_key", "/client_email"]) {
        return Some("service_account");
    }
    if all(&[
        "/service_account_impersonation_url",
        "/source_credentials/client_id",
        "/source_credentials/client_secret",
        "/source_credentials/refresh_token",
    ]) {
        return Some("impersonated_service_account");
    }
    let sourced = text("/credential_source/file") || text("/credential_source/url");
    if sourced && all(&["/audience", "/subject_token_type", "/token_url"]) {
        return Some("external_account");
    }
    None
}
