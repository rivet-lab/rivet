//! The one HTTP client setup: every client trusts the public roots compiled into the binary, never the machine's store.

use reqwest::Certificate;

/// The compiled-in public roots followed by `extra`; every client asks here first, so this also chooses the process's crypto provider.
fn roots(extra: Vec<Certificate>) -> reqwest::Result<Vec<Certificate>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut all = webpki_root_certs::TLS_SERVER_ROOT_CERTS
        .iter()
        .map(|der| Certificate::from_der(der))
        .collect::<reqwest::Result<Vec<_>>>()?;
    all.extend(extra);
    Ok(all)
}

/// A blocking client builder that trusts the compiled-in public roots and `extra`.
pub fn blocking_client(
    extra: Vec<Certificate>,
) -> reqwest::Result<reqwest::blocking::ClientBuilder> {
    Ok(reqwest::blocking::Client::builder().tls_certs_only(roots(extra)?))
}

/// The process's async client, trusting the compiled-in public roots.
pub fn shared_client() -> reqwest::Result<reqwest::Client> {
    static HTTP: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(http) = HTTP.get() {
        return Ok(http.clone());
    }
    let built = reqwest::Client::builder()
        .tls_certs_only(roots(Vec::new())?)
        .build()?;
    Ok(HTTP.get_or_init(|| built).clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every compiled-in root loads and a caller's certificates come on top of them.
    #[test]
    fn the_public_roots_load_and_extra_certificates_are_added_to_them() {
        let public = roots(Vec::new()).unwrap();
        assert_eq!(public.len(), webpki_root_certs::TLS_SERVER_ROOT_CERTS.len());
        assert!(public.len() > 100, "{}", public.len());
        let extra = public[0].clone();
        assert_eq!(roots(vec![extra]).unwrap().len(), public.len() + 1);
        shared_client().unwrap();
        blocking_client(Vec::new()).unwrap().build().unwrap();
    }
}
