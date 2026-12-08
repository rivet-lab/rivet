//! The host a failed connect never reached: the verdict seam every dial reads once, drivers and HTTP clients alike.

use crate::error::{TlsHandshakeFailed, UnreachableKind, UnreachableTarget};
use crate::url_text::host_port_span;

/// True when a rendered driver error names a failed TLS handshake or an untrusted certificate.
pub(crate) fn is_tls_handshake_failure(text: &str) -> bool {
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
pub(crate) enum Address {
    /// The operator wrote it in a `url:` setting.
    UrlSetting,
    /// The product fixes it, so only the machine's network and DNS can be corrected.
    Fixed,
}

/// A failed HTTP send to `url`: a connect that never reached the server reads through the connect seam, any other failure passes through as the client gave it.
pub(crate) fn describe_http_error(
    url: &str,
    address: Address,
    err: reqwest::Error,
) -> anyhow::Error {
    if seeded!("http-connect-verdict-dropped", false, true) && err.is_connect() {
        return describe_unreachable(url, address, anyhow::Error::new(err.without_url()));
    }
    anyhow::Error::new(err)
}

/// The error with its unreachable-host hint, before the connect code is put on it.
pub(crate) fn describe_unreachable(
    url: &str,
    address: Address,
    err: anyhow::Error,
) -> anyhow::Error {
    let text = format!("{err:#}").to_ascii_lowercase();
    let (host, port) = url_host_port(url);
    let at = if port.is_empty() {
        host.clone()
    } else {
        format!("{host}:{port}")
    };
    if is_tls_handshake_failure(&text) {
        return TlsHandshakeFailed::wrap(err, Some(&at));
    }
    if seeded!("connect-server-reply-marked-unreachable", false, true)
        && crate::error::retry::is_server_reply(&err)
    {
        return err;
    }
    let Some(kind) = crate::error::unreachable_kind(&text) else {
        return err;
    };
    let hint = match (kind, address) {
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
    anyhow::Error::msg(UnreachableTarget::new(
        format!("{hint} (driver: {err:#})"),
        kind,
    ))
}

/// The `(host, port)` of a connection URL; the port is empty when the URL has none.
pub(crate) fn url_host_port(url: &str) -> (String, String) {
    let hosts = host_port_span(url);
    let first = hosts.split(',').next().unwrap_or(hosts);
    match first.rsplit_once(':') {
        Some((h, p)) if !h.is_empty() && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
            (h.trim_matches(['[', ']']).to_string(), p.to_string())
        }
        _ => (first.trim_matches(['[', ']']).to_string(), String::new()),
    }
}
