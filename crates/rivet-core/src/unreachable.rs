//! The host a failed connect never reached: the verdict seam every dial reads once, drivers and HTTP clients alike.

use crate::error::{Code, TlsHandshakeFailed, UnreachableKind, UnreachableTarget, codes, retry};
use crate::url_text::host_port_span;

/// Whether `err` is a failed TLS handshake or an untrusted certificate.
pub fn is_tls_handshake_failure(err: &anyhow::Error) -> bool {
    Failure::of(err).is_tls()
}

/// A failed dial as its types tell it, with its words beside them.
struct Failure {
    /// The socket's own kind, where a driver kept one.
    socket: Option<std::io::ErrorKind>,
    /// Whether a driver's own DNS lookup failed.
    failed_lookup: bool,
    /// Whether the TLS library itself ended the handshake.
    refused_by_tls: bool,
    /// The retry class of the whole error.
    class: retry::RetryClass,
    /// The rendered error.
    text: String,
}

impl Failure {
    /// The failure an error of rivet's own type carries.
    fn of(err: &anyhow::Error) -> Self {
        Failure {
            socket: err.chain().find_map(retry::socket_kind),
            failed_lookup: err.chain().any(is_failed_lookup),
            refused_by_tls: err.chain().any(is_tls_error),
            class: retry::classify_error(err),
            text: format!("{err:#}"),
        }
    }

    /// The failure a driver's own error carries.
    fn of_driver(err: &(dyn std::error::Error + 'static)) -> Self {
        let links = || std::iter::successors(Some(err), |e| e.source());
        let said: Vec<String> = links().map(ToString::to_string).collect();
        Failure {
            socket: links().find_map(retry::socket_kind),
            failed_lookup: links().any(is_failed_lookup),
            refused_by_tls: links().any(is_tls_error),
            class: retry::classify_driver(err),
            text: said.join(": "),
        }
    }

    /// Whether no retry can mend it; the socket's own kind speaks before the driver around it.
    fn is_final(&self) -> bool {
        match self.socket {
            Some(kind) => retry::classify_io_kind(kind) == Some(retry::PERMANENT),
            None => !self.class.is_transient(),
        }
    }

    /// Whether it is a failed TLS handshake: by the TLS library's own error, or a failure its type calls final, told from the other final ones by its words.
    fn is_tls(&self) -> bool {
        let t = self.text.to_ascii_lowercase();
        self.refused_by_tls
            || self.is_final()
                && [
                    "tls handshake",
                    "tlserror",
                    "does not support tls",
                    "invalid peer certificate",
                    "certificate verify failed",
                ]
                .iter()
                .any(|p| t.contains(p))
    }

    /// Why the dial of `host` never reached the server; `None` when it was reached or the type does not say.
    fn unreachable(&self, host: &str) -> Option<UnreachableKind> {
        use std::io::ErrorKind;
        if self.failed_lookup {
            return Some(UnreachableKind::Unresolvable);
        }
        let kind = self.socket?;
        match retry::classify_io_kind(kind) {
            Some(_) if kind == ErrorKind::ConnectionRefused => Some(UnreachableKind::Refused),
            Some(_) if kind == ErrorKind::TimedOut => Some(UnreachableKind::NoAnswer),
            Some(_) => None,
            None => (!resolves(host)).then_some(UnreachableKind::Unresolvable),
        }
    }

    /// What it says of the dial of `url`.
    fn met(&self, url: &str) -> Option<DialFailure> {
        if self.is_tls() {
            return Some(DialFailure::Tls);
        }
        let (host, _) = url_host_port(url);
        self.unreachable(&host).map(DialFailure::Unreachable)
    }
}

/// Whether one link of an error chain is the TLS library's own error, bare or inside a socket error.
fn is_tls_error(e: &(dyn std::error::Error + 'static)) -> bool {
    e.is::<rustls::Error>()
        || e.downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
            .is_some_and(|inner| is_tls_error(inner))
}

/// Whether one link of an error chain is a socket the peer closed, bare or inside another socket error.
fn is_hang_up(e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<std::io::Error>().is_some_and(|io| {
        io.kind() == std::io::ErrorKind::UnexpectedEof
            || io.get_ref().is_some_and(|inner| is_hang_up(inner))
    })
}

/// Whether one link of an error chain is a driver's own failed DNS lookup.
fn is_failed_lookup(e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<mongodb::error::Error>()
        .is_some_and(|m| matches!(&*m.kind, mongodb::error::ErrorKind::DnsResolve { .. }))
}

/// Whether this machine resolves `host` now: std gives a failed lookup no kind of its own, so the seam asks again.
fn resolves(host: &str) -> bool {
    use std::net::ToSocketAddrs as _;
    (host, 0).to_socket_addrs().is_ok()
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

/// A failed HTTP send to `url`: a connect that never reached the server reads through the connect seam, where a server that hangs up can only have done it in the TLS handshake; any other failure passes through as the client gave it.
pub fn describe_http_error(url: &str, surface: Surface, err: reqwest::Error) -> anyhow::Error {
    if seeded!("http-connect-verdict-dropped", false, true) && err.is_connect() {
        let hung_up =
            std::iter::successors(std::error::Error::source(&err), |e| e.source()).any(is_hang_up);
        let err = anyhow::Error::surfaced(surface.unreachable_code(), err.without_url());
        let met = if hung_up {
            Some(DialFailure::Tls)
        } else {
            met_at_dial(url, &err)
        };
        return describe_met(url, surface, err, met);
    }
    anyhow::Error::surfaced(surface.unreachable_code(), err)
}

/// The error with its unreachable-host hint and the code of the surface that dialled, before any connect code of a caller is put on it.
pub fn describe_unreachable(url: &str, surface: Surface, err: anyhow::Error) -> anyhow::Error {
    let met = met_at_dial(url, &err);
    describe_met(url, surface, err, met)
}

/// What the type of a failed dial's error says of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DialFailure {
    /// The TLS handshake failed or the certificate is not trusted.
    Tls,
    /// The server was never reached.
    Unreachable(UnreachableKind),
}

/// What the type of `err`, the failed dial of `url`, says of it; `None` when the server was reached or the type does not say.
pub fn met_at_dial(url: &str, err: &anyhow::Error) -> Option<DialFailure> {
    Failure::of(err).met(url)
}

/// [`met_at_dial`] for a driver's own error, before it is wrapped.
pub fn met_by_driver(url: &str, err: &(dyn std::error::Error + 'static)) -> Option<DialFailure> {
    Failure::of_driver(err).met(url)
}

/// `err` under the hint and the marker `met` names, or as it is when `met` names none.
pub fn describe_met(
    url: &str,
    surface: Surface,
    err: anyhow::Error,
    met: Option<DialFailure>,
) -> anyhow::Error {
    let (host, port) = url_host_port(url);
    let at = if port.is_empty() {
        host.clone()
    } else {
        format!("{host}:{port}")
    };
    let kind = match met {
        Some(DialFailure::Tls) => return tls_handshake_failed(err, Some(&at), surface),
        Some(DialFailure::Unreachable(kind)) => kind,
        None if seeded!(
            "connect-server-reply-marked-unreachable",
            crate::seeded::names_unresolved_host(&format!("{err:#}").to_lowercase()),
            false
        ) =>
        {
            UnreachableKind::Unresolvable
        }
        None => return err,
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

<<<<<<< HEAD
    /// A failed dial is told by the kind of its socket error, or by the class of its type; words name the handshake only among the failures no retry mends.
    #[test]
    fn a_failed_dial_is_told_by_its_type() {
        use UnreachableKind::{NoAnswer, Refused, Unresolvable};
        use std::io::ErrorKind;
        const HERE: &str = "postgresql://u@127.0.0.1:1/db";
        const NOWHERE: &str = "postgresql://u@no-such-host.invalid:1/db";
        let reached = |kind| Some(DialFailure::Unreachable(kind));
        let tls = Some(DialFailure::Tls);
        for (url, kind, words, met) in [
            (HERE, ErrorKind::ConnectionRefused, "x", reached(Refused)),
            (HERE, ErrorKind::TimedOut, "x", reached(NoAnswer)),
            (HERE, ErrorKind::ConnectionReset, "TLS handshake", None),
            (HERE, ErrorKind::InvalidData, "TLS handshake", tls),
            (HERE, ErrorKind::InvalidData, "x", None),
            (HERE, ErrorKind::Other, "x", None),
            (NOWHERE, ErrorKind::Other, "x", reached(Unresolvable)),
        ] {
            let failed = crate::test_stub::socket_failed(kind, words);
            assert_eq!(met_at_dial(url, &failed), met, "{kind:?} {words}");
        }
        let answered = |code| {
            anyhow::Error::uncoded(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "HY000".into(),
                message: "TLS handshake".into(),
                code,
            }))
        };
        assert_eq!(met_at_dial(HERE, &answered(1213)), None, "a deadlock");
        assert_eq!(met_at_dial(HERE, &answered(1064)), tls, "a final error");
        assert_eq!(met_at_dial(HERE, &test_anyhow!("no such table")), None);
        let driver = std::io::Error::from(ErrorKind::ConnectionRefused);
        assert_eq!(met_by_driver(HERE, &driver), reached(Refused));
    }

    /// The driver's own failed DNS lookup is a host that does not resolve; no server answers for the reserved zone `invalid`.
    #[test]
    fn a_lookup_the_driver_failed_is_an_unresolvable_host() {
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let url = "mongodb+srv://no-such-host.example.invalid/db";
        let parsed = runtime.block_on(async { mongodb::options::ClientOptions::parse(url).await });
        let met = met_by_driver(
            "mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300",
            &parsed.expect_err("no such name"),
        );
        let unresolvable = DialFailure::Unreachable(UnreachableKind::Unresolvable);
        assert_eq!(met, Some(unresolvable));
    }

    /// A dial whose failure no type explains keeps its error as it is.
    #[test]
    fn an_unexplained_dial_failure_gets_no_marker() {
        let said = test_anyhow!("failed to lookup address information");
        let kept = describe_met("postgresql://u@db:1/x", Surface::Source, said, None);
        assert_eq!(format!("{kept:#}"), "failed to lookup address information");
    }

    /// A server that answers a TLS hello in plaintext is a failed handshake: the warehouse refuses, and no retry is offered.
=======
    /// A server that answers a TLS hello in plaintext, or only hangs up on it, is a failed handshake: the warehouse refuses, and no retry is offered.
>>>>>>> claude/retry-by-type
    #[test]
    fn a_plaintext_server_behind_an_https_url_is_a_failed_handshake() {
        for answer in ["HTTP/1.1 400 Bad Request\r\n\r\n", ""] {
            let listener = crate::test_stub::bind();
            let url = format!("https://{}/", listener.local_addr().unwrap());
            std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let _ = stream.read(&mut [0; 4096]);
                let _ = stream.write_all(answer.as_bytes());
            });
            let err = crate::http::test_client().get(&url).send().unwrap_err();
            let said = describe_http_error(&url, Surface::ClickhouseLoad, err);
            crate::error::assert_coded(&said, codes::LOAD_WAREHOUSE_REJECTED.id, 1);
            assert!(
                format!("{said:#}").contains("does not speak TLS"),
                "{answer:?}: {said:#}"
            );
        }
    }
}
