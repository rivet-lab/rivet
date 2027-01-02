//! The one HTTP client setup: every client trusts the public roots compiled into the binary, never the machine's store.

use reqwest::Certificate;

/// Makes ring the crypto of this process; one installed earlier stays.
#[expect(
    deprecated,
    reason = "one crypto provider for every engine; ring stays"
)]
pub fn install_crypto_provider() {
    if rustls::crypto::ring::default_provider()
        .install_default()
        .is_err()
    {
        log::trace!("this process already has a crypto provider");
    }
}

/// The compiled-in public roots followed by `extra`; every client asks here first, so this also chooses the process's crypto provider.
fn roots(extra: Vec<Certificate>) -> reqwest::Result<Vec<Certificate>> {
    install_crypto_provider();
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

/// The longest wait for one connection of an async client, shared by the addresses of the host's name.
const CONNECT_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// An async client of its own that trusts the compiled-in public roots and `extra`, and gives up a silent address for the next one of the name.
pub fn client_trusting(extra: Vec<Certificate>) -> reqwest::Result<reqwest::Client> {
    client_connecting_within(extra, CONNECT_WAIT)
}

/// [`client_trusting`] whose connections are made within `wait`.
fn client_connecting_within(
    extra: Vec<Certificate>,
    wait: std::time::Duration,
) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .tls_certs_only(roots(extra)?)
        .connect_timeout(wait)
        .build()
}

/// The process's async client, trusting the compiled-in public roots.
pub fn shared_client() -> reqwest::Result<reqwest::Client> {
    static HTTP: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(http) = HTTP.get() {
        return Ok(http.clone());
    }
    let built = client_trusting(Vec::new())?;
    Ok(HTTP.get_or_init(|| built).clone())
}

/// A blocking client for a test, set up as the product's are.
#[cfg(any(test, feature = "testkit"))]
pub fn test_client() -> reqwest::blocking::Client {
    let built = blocking_client(Vec::new()).and_then(reqwest::blocking::ClientBuilder::build);
    crate::lenient::or_without("building a test client", built).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use crate::http::{
        CONNECT_WAIT, blocking_client, client_connecting_within, client_trusting,
        install_crypto_provider, roots, shared_client, test_client,
    };
    use reqwest::Certificate;

    /// Ring is the crypto of the process afterwards, also when it is asked twice.
    #[test]
    fn the_process_gets_its_crypto_provider() {
        install_crypto_provider();
        install_crypto_provider();
        let keys = rustls::crypto::CryptoProvider::get_default()
            .map(|installed| format!("{:?}", installed.key_provider));
        assert_eq!(keys.as_deref(), Some("Ring"));
    }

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

    const CA: &[u8] = include_bytes!("../../../dev/clickhouse/tls/ca.pem");
    const CERT: &[u8] = include_bytes!("../../../dev/clickhouse/tls/server.pem");
    const KEY: &[u8] = include_bytes!("../../../dev/clickhouse/tls/server.key");

    /// The URL of a loopback server that shows a certificate the test CA signed and answers `ok` to `requests` connections.
    #[expect(
        deprecated,
        reason = "one crypto provider for every engine; ring stays"
    )]
    fn tls_server(requests: usize) -> String {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
        use std::io::{Read, Write};
        let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            CertificateDer::pem_slice_iter(CERT)
                .collect::<Result<_, _>>()
                .unwrap(),
            PrivateKeyDer::from_pem_slice(KEY).unwrap(),
        )
        .unwrap();
        let config = std::sync::Arc::new(config);
        let listener = crate::test_stub::bind();
        let url = format!("https://{}/", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming().take(requests) {
                let tls = rustls::ServerConnection::new(config.clone()).unwrap();
                let mut stream = rustls::StreamOwned::new(tls, stream.unwrap());
                if stream.read(&mut [0; 4096]).is_ok() {
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    );
                }
            }
        });
        url
    }

    /// A client given a private CA reaches the server it signed; the process's shared client still does not.
    #[test]
    fn a_client_trusts_the_ca_it_was_given_and_no_other_client_does() {
        let url = tls_server(2);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let given = client_trusting(vec![Certificate::from_pem(CA).unwrap()]).unwrap();
        assert_eq!(rt.block_on(given.get(&url).send()).unwrap().status(), 200);
        let shared = rt.block_on(shared_client().unwrap().get(&url).send());
        assert!(shared.unwrap_err().is_connect());
    }

    /// A server that takes the connection and never answers the TLS hello is given up within the wait, as a connect that timed out.
    #[test]
    fn a_silent_server_is_given_up_within_the_connect_wait() {
        let listener = crate::test_stub::bind();
        let url = format!("https://{}/", listener.local_addr().unwrap());
        let wait = std::time::Duration::from_millis(200);
        let client = client_connecting_within(Vec::new(), wait).unwrap();
        let sent = async {
            tokio::time::timeout(std::time::Duration::from_secs(20), client.get(&url).send()).await
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let err = rt.block_on(sent).expect("given up").unwrap_err();
        assert!(err.is_connect() && err.is_timeout(), "{err:?}");
        assert_eq!(CONNECT_WAIT.as_secs(), 10);
    }

    /// Said to the child process whose machine store holds the test CA.
    const CHILD: &str = "machine-store-holds-the-test-ca";

    /// A certificate the machine's store trusts and rivet's roots do not is refused, unless its CA is given as an extra one.
    #[test]
    fn a_certificate_only_the_machine_store_trusts_is_refused() {
        if !std::env::args().any(|a| a == CHILD) {
            let ca = concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../dev/clickhouse/tls/ca.pem"
            );
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "http::tests::a_certificate_only_the_machine_store_trusts_is_refused",
                    "--skip",
                    CHILD,
                ])
                .env("SSL_CERT_FILE", ca)
                .env("NO_PROXY", "127.0.0.1")
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&child.stdout);
            assert!(
                child.status.success() && said.contains("1 passed"),
                "{said}"
            );
            return;
        }
        let url = tls_server(5);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let extra = blocking_client(vec![Certificate::from_pem(CA).unwrap()]).unwrap();
        assert_eq!(
            extra.build().unwrap().get(&url).send().unwrap().status(),
            200
        );
        if cfg!(target_os = "linux") {
            let machine = rt.block_on(reqwest::Client::new().get(&url).send());
            assert_eq!(machine.unwrap().status(), 200, "the control client");
        }
        let plain = blocking_client(Vec::new()).unwrap().build().unwrap();
        for client in [plain, test_client()] {
            assert!(client.get(&url).send().unwrap_err().is_connect());
        }
        let shared = rt.block_on(shared_client().unwrap().get(&url).send());
        assert!(shared.unwrap_err().is_connect());
    }
}
