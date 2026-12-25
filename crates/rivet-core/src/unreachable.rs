//! The host a failed connect never reached: the verdict seam every dial reads once, drivers and HTTP clients alike.

use crate::error::{Code, TlsHandshakeFailed, UnreachableKind, UnreachableTarget, codes};
use crate::url_text::host_port_span;

/// True when a rendered driver error names a failed TLS handshake or an untrusted certificate.
pub fn is_tls_handshake_failure(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    [
        "tls handshake",
        "tlserror",
        "does not support tls",
        "invalid peer certificate",
        "certificate verify failed",
    ]
    .iter()
    .any(|p| t.contains(p))
}

/// Who can correct the address a failed connect never reached.
#[derive(Clone, Copy)]
enum Address {
    /// The operator wrote it in a `url:` setting.
    UrlSetting,
    /// The product fixes it, so only the machine's network and DNS can be corrected.
    Fixed,
}

/// The client that dialled: it fixes who can correct the address, the code the failure carries and the TLS remedy.
#[derive(Clone, Copy)]
pub enum Surface {
    /// A source, or the state store, connected through its `url:` setting.
    Source,
    /// The ClickHouse loader, connected through `load.url`.
    ClickhouseLoad,
    /// The BigQuery REST endpoint the product fixes.
    BigQueryApi,
    /// The Secret Manager endpoint the product fixes.
    SecretManager,
}

impl Surface {
    /// Who can correct the address this surface dials.
    fn address(self) -> Address {
        match self {
            Surface::Source | Surface::ClickhouseLoad => Address::UrlSetting,
            Surface::BigQueryApi | Surface::SecretManager => Address::Fixed,
        }
    }

    /// The code of a connect that never reached the server.
    fn unreachable_code(self) -> &'static Code {
        match self {
            Surface::Source => &codes::SOURCE_CONNECT_FAILED,
            Surface::ClickhouseLoad | Surface::BigQueryApi => &codes::LOAD_WAREHOUSE_UNAVAILABLE,
            Surface::SecretManager => &codes::CONFIG_GCP_SECRET_UNREADABLE,
        }
    }

    /// The code of a failed TLS handshake, which no retry fixes, so a warehouse surface takes the code that follows the cause.
    fn tls_code(self) -> Code {
        match self {
            Surface::Source => codes::SOURCE_CONNECT_FAILED,
            Surface::ClickhouseLoad | Surface::BigQueryApi => codes::LOAD_WAREHOUSE_REJECTED,
            Surface::SecretManager => codes::CONFIG_GCP_SECRET_UNREADABLE,
        }
    }

    /// The setting this surface's operator changes to fix a failed handshake.
    fn tls_remedy(self) -> &'static str {
        match self {
            Surface::Source => {
                "set `tls.ca_file` for a private CA, or `tls.mode: disable` if the server has no TLS (trusted networks only); retrying will not help"
            }
            Surface::ClickhouseLoad => {
                "set `load.ca_file` for a private CA, or point `load.url` at an `http://` address (a remote host also needs `load.allow_plaintext: true`) if the server has no TLS (trusted networks only)"
            }
            Surface::BigQueryApi | Surface::SecretManager => {
                "the endpoint is fixed by rivet: check this machine's CA certificates and clock, and any proxy that intercepts TLS"
            }
        }
    }
}

/// The error under the TLS-handshake marker of `surface`, naming the endpoint `at` when known.
pub fn tls_handshake_failed(
    err: anyhow::Error,
    at: Option<&str>,
    surface: Surface,
) -> anyhow::Error {
    let with = at.map(|a| format!(" with {a}")).unwrap_or_default();
    let text = format!(
        "TLS handshake{with} failed — the server does not speak TLS or its certificate is not trusted: {}",
        surface.tls_remedy()
    );
    let code = seeded!(
        "surface-code-read-from-marker-type",
        codes::SOURCE_CONNECT_FAILED,
        surface.tls_code()
    );
    err.context(TlsHandshakeFailed::new(text, code))
}

/// True when a TLS alert, a bad certificate or a reply that is no TLS record is what stopped `err`.
fn stopped_by_tls(err: &(dyn std::error::Error + 'static)) -> bool {
    if err.is::<rustls::Error>() {
        return true;
    }
    let inner = err
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .map(|e| e as &(dyn std::error::Error + 'static));
    inner.or_else(|| err.source()).is_some_and(stopped_by_tls)
}

/// A failed HTTP send to `url`: a connect that never reached the server reads through the connect seam, any other failure passes through as the client gave it.
pub fn describe_http_error(url: &str, surface: Surface, err: reqwest::Error) -> anyhow::Error {
    if seeded!("http-connect-verdict-dropped", false, true) && err.is_connect() {
        let by_tls = stopped_by_tls(&err);
        let err = anyhow::Error::surfaced(surface.unreachable_code(), err.without_url());
        return match by_tls {
            true => tls_handshake_failed(err, Some(&endpoint(url)), surface),
            false => describe_unreachable(url, surface, err),
        };
    }
    anyhow::Error::surfaced(surface.unreachable_code(), err)
}

/// The error with its unreachable-host hint and the code of the surface that dialled, before any connect code of a caller is put on it.
pub fn describe_unreachable(url: &str, surface: Surface, err: anyhow::Error) -> anyhow::Error {
    let text = format!("{err:#}").to_ascii_lowercase();
    let (host, at) = (url_host_port(url).0, endpoint(url));
    if is_tls_handshake_failure(&text) {
        return tls_handshake_failed(err, Some(&at), surface);
    }
    if seeded!("connect-server-reply-marked-unreachable", false, true)
        && crate::error::retry::is_server_reply(&err)
    {
        return err;
    }
    let Some(kind) = crate::error::unreachable_kind(&text) else {
        return err;
    };
    let hint = match (kind, surface.address()) {
        (UnreachableKind::Unresolvable, Address::UrlSetting) => {
            format!("cannot resolve host `{host}` — check the host name in `url:`")
        }
        (UnreachableKind::Unresolvable, Address::Fixed) => {
            format!("cannot resolve host `{host}` — check this machine's DNS and network")
        }
        (UnreachableKind::Refused, Address::UrlSetting) => format!(
            "nothing is listening on {at} — check the port in `url:` and that the server is up"
        ),
        (UnreachableKind::Refused, Address::Fixed) => {
            format!("nothing is listening on {at} — check the network path and any proxy to it")
        }
        (UnreachableKind::NoAnswer, Address::UrlSetting) => {
            format!("no answer from {at} — check the host and port in `url:`, and the firewall")
        }
        (UnreachableKind::NoAnswer, Address::Fixed) => {
            format!("no answer from {at} — check the network path and the firewall")
        }
    };
    let code = seeded!(
        "surface-code-read-from-marker-type",
        codes::SOURCE_CONNECT_FAILED,
        *surface.unreachable_code()
    );
    let marker = UnreachableTarget::new(format!("{hint} (driver: {err:#})"), kind, code);
    anyhow::Error::new(marker)
}

/// The `host:port` a connection URL dials, or the host alone when it names no port.
fn endpoint(url: &str) -> String {
    match url_host_port(url) {
        (host, port) if port.is_empty() => host,
        (host, port) => format!("{host}:{port}"),
    }
}

/// The `(host, port)` of a connection URL; the port is empty when the URL has none.
pub fn url_host_port(url: &str) -> (String, String) {
    let hosts = host_port_span(url);
    let first = hosts.split(',').next().unwrap_or(hosts);
    match first.rsplit_once(':') {
        Some((h, p)) if !h.is_empty() && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
            (h.trim_matches(['[', ']']).to_string(), p.to_string())
        }
        _ => (first.trim_matches(['[', ']']).to_string(), String::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read as _, Write as _};

    /// A server that answers a TLS hello in plaintext is a failed handshake: the warehouse refuses, and no retry is offered.
    #[test]
    fn a_plaintext_server_behind_an_https_url_is_a_failed_handshake() {
        let listener = crate::test_stub::bind();
        let url = format!("https://{}/", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 4096]);
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n");
        });
        let err = crate::http::test_client().get(&url).send().unwrap_err();
        let said = describe_http_error(&url, Surface::ClickhouseLoad, err);
        crate::error::assert_coded(&said, codes::LOAD_WAREHOUSE_REJECTED.id, 1);
        assert!(
            format!("{said:#}").contains("does not speak TLS"),
            "{said:#}"
        );
    }
}
