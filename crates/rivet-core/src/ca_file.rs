//! The PEM file of a private CA that a config names.

use crate::error::Code;
use anyhow::{Context as _, OrCode as _};
use reqwest::Certificate;

/// The certificates of the PEM file `path` that the config names in `field`, or the `code` refusal of a file that holds none.
pub fn ca_certificates(
    subject: &str,
    field: &str,
    path: &str,
    code: &'static Code,
) -> crate::error::Result<Vec<Certificate>> {
    let pem = std::fs::read(path)
        .or_code(code)
        .with_context(|| format!("{subject}: cannot read `{field}` {path}"))?;
    let certificates = Certificate::from_pem_bundle(&pem)
        .or_code(code)
        .with_context(|| format!("{subject}: `{field}` {path} is not PEM"))?;
    if certificates.is_empty() {
        crate::rivet_bail!(
            *code,
            "{subject}: `{field}` {path} holds no PEM certificate"
        );
    }
    Ok(certificates)
}

#[cfg(test)]
mod tests {
    use crate::ca_file::ca_certificates;

    /// A CA file is read whole; one that is missing, is no PEM or holds no certificate is refused by the caller's code and names the field.
    #[test]
    fn a_ca_file_must_be_readable_and_hold_a_certificate() {
        let read = |path: &str| {
            let code = &crate::error::codes::CONFIG_TLS_CA_INVALID;
            ca_certificates("destination", "destination.ca_file", path, code)
        };
        let ca = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../dev/clickhouse/tls/ca.pem"
        );
        assert_eq!(read(ca).unwrap().len(), 1);
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, text: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            path.display().to_string()
        };
        let broken = "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n";
        for path in [
            dir.path().join("missing").display().to_string(),
            file("empty", ""),
            file("text", "not a certificate"),
            file("broken", broken),
        ] {
            let err = read(&path).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_TLS_CA_INVALID", 1);
            let said = format!("{err:#}");
            assert!(
                said.contains("`destination.ca_file`") && said.contains(&path),
                "{said}"
            );
        }
    }
}
