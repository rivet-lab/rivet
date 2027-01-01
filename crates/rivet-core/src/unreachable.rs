//! What a failed dial tells of its cause: the socket's kind and the TLS library's error, read once for drivers and HTTP clients alike.

use crate::error::{ConnectCause, ConnectFailed, Driver, NO_DRIVER, Said, Surface, retry};
use crate::url_text::host_port_span;

/// The error of a dial of `url` by `from` that failed for `cause`: its code, its retry and its advice follow from the cause alone.
pub fn connect_failed(from: Surface, url: &str, cause: ConnectCause, said: Said) -> anyhow::Error {
    let (host, port) = url_host_port(url);
    let at = match port.as_str() {
        "" => host.clone(),
        port => format!("{host}:{port}"),
    };
    let misread = seeded!(
        "connect-server-reply-marked-unreachable",
        crate::seeded::names_unresolved_host(&said.words.to_lowercase()),
        false
    );
    let cause = match misread {
        true => ConnectCause::HostUnknown,
        false => cause,
    };
    anyhow::Error::new(ConnectFailed::new(from, cause, (host, at), said))
}

/// The failed dial of `url` a test makes of a socket that ended with `kind`.
#[cfg(any(test, feature = "testkit"))]
pub fn dial_failed(url: &str, kind: std::io::ErrorKind) -> anyhow::Error {
    let met = std::io::Error::from(kind);
    connect_failed(
        Surface::State,
        url,
        cause_by_wire(&NO_DRIVER, url, &met),
        Said::by(&NO_DRIVER, &met),
    )
}

/// The cause an error of `driver` met in its dial of `url` proves by the socket or the TLS library under it; [`ConnectCause::Other`] when neither tells.
pub fn cause_by_wire(
    driver: &Driver,
    url: &str,
    err: &(dyn std::error::Error + 'static),
) -> ConnectCause {
    let links = || std::iter::successors(Some(err), |e| e.source());
    if links().any(is_tls_error) {
        return ConnectCause::TlsFailed;
    }
    links()
        .find_map(|e| retry::socket_kind(driver, e))
        .map_or(ConnectCause::Other, |kind| cause_of_socket(url, kind))
}

/// The cause a socket error of `kind` proves for a dial of `url`; std gives a failed lookup no kind of its own, so an unknown kind asks the resolver again.
pub fn cause_of_socket(url: &str, kind: std::io::ErrorKind) -> ConnectCause {
    match retry::classify_io_kind(kind) {
        Some(_) if kind == std::io::ErrorKind::ConnectionRefused => ConnectCause::PortClosed,
        Some(class) if class.is_transient() => ConnectCause::NoAnswer,
        Some(_) => ConnectCause::Other,
        None if resolves(&url_host_port(url).0) => ConnectCause::Other,
        None => ConnectCause::HostUnknown,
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

/// Whether this machine resolves `host` now.
fn resolves(host: &str) -> bool {
    use std::net::ToSocketAddrs as _;
    (host, 0).to_socket_addrs().is_ok()
}

/// A failed HTTP send to `url`: a connect that never reached the server is named by its cause, where a server that hangs up can only have done it in the TLS handshake; any other failure passes through as the client gave it.
pub fn describe_http_error(url: &str, surface: Surface, err: reqwest::Error) -> anyhow::Error {
    let unnamed = surface.code(ConnectCause::Other);
    if !err.is_connect() || seeded!("http-connect-verdict-dropped", true, false) {
        return anyhow::Error::surfaced(unnamed, err);
    }
    let err = err.without_url();
    let hung_up =
        std::iter::successors(std::error::Error::source(&err), |e| e.source()).any(is_hang_up);
    let cause = match hung_up {
        true => ConnectCause::TlsFailed,
        false => cause_by_wire(&NO_DRIVER, url, &err),
    };
    match cause {
        ConnectCause::Other => anyhow::Error::surfaced(unnamed, err),
        ConnectCause::LoginRefused
        | ConnectCause::DatabaseUnknown
        | ConnectCause::HostUnknown
        | ConnectCause::PortClosed
        | ConnectCause::NoAnswer
        | ConnectCause::TlsFailed
        | ConnectCause::ServerBusy => {
            connect_failed(surface, url, cause, Said::by(&NO_DRIVER, &err))
        }
    }
}

/// The failed connect of `from` to `url` when `sent` is an HTTP client's connect error and the host does not resolve; `None` for any other error.
pub fn unknown_host(
    from: Surface,
    url: &str,
    sent: &(dyn std::error::Error + 'static),
) -> Option<anyhow::Error> {
    let dial = sent
        .downcast_ref::<reqwest::Error>()
        .filter(|e| e.is_connect())?;
    let cause = cause_by_wire(&NO_DRIVER, url, dial);
    (cause == ConnectCause::HostUnknown)
        .then(|| connect_failed(from, url, cause, Said::by(&NO_DRIVER, dial)))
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
    use crate::error::retry::{PERMANENT, TRANSIENT_RECONNECT, classify_error};
    use crate::error::{ConnectCause, ConnectFailed, NO_DRIVER, Said, Surface, codes};
    use crate::unreachable::{cause_by_wire, connect_failed, describe_http_error, url_host_port};
    use std::io::{Read as _, Write as _};

    /// A failed dial is told by the kind of its socket error and never by its words.
    #[test]
    fn a_failed_dial_is_told_by_its_socket() {
        use ConnectCause::{HostUnknown, NoAnswer, Other, PortClosed};
        use std::io::ErrorKind;
        const HERE: &str = "postgresql://u@127.0.0.1:1/db";
        const NOWHERE: &str = "postgresql://u@no-such-host.invalid:1/db";
        for (url, kind, cause) in [
            (HERE, ErrorKind::ConnectionRefused, PortClosed),
            (HERE, ErrorKind::TimedOut, NoAnswer),
            (HERE, ErrorKind::ConnectionReset, NoAnswer),
            (HERE, ErrorKind::HostUnreachable, NoAnswer),
            (HERE, ErrorKind::InvalidData, Other),
            (HERE, ErrorKind::Other, Other),
            (NOWHERE, ErrorKind::Other, HostUnknown),
            (NOWHERE, ErrorKind::InvalidData, Other),
        ] {
            let failed = std::io::Error::new(kind, "TLS handshake: no such host");
            assert_eq!(
                cause_by_wire(&NO_DRIVER, url, &failed),
                cause,
                "{kind:?} {url}"
            );
        }
        let tls = std::io::Error::other(rustls::Error::DecryptError);
        assert_eq!(
            cause_by_wire(&NO_DRIVER, NOWHERE, &tls),
            ConnectCause::TlsFailed
        );
        assert_eq!(cause_by_wire(&NO_DRIVER, NOWHERE, &std::fmt::Error), Other);
    }

    /// A server that answers a TLS hello in plaintext, or only hangs up on it, is a failed handshake: the warehouse refuses, and no retry is offered.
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

    const UNREACHED: &str = "http://rivet-no-such-host.invalid:8123";

    /// The client's own error for a GET of `url` that fails within `within`.
    fn failed_get_within(url: &str, within: std::time::Duration) -> reqwest::Error {
        crate::http::blocking_client(Vec::new())
            .expect("the compiled-in roots")
            .timeout(within)
            .build()
            .expect("a client")
            .get(url)
            .send()
            .expect_err("the GET must fail")
    }

    /// The client's own error for a GET of `url` whose connect fails, allowed to outlast a name lookup whose DNS replies are lost.
    fn failed_get(url: &str) -> reqwest::Error {
        failed_get_within(url, std::time::Duration::from_secs(60))
    }

    /// A loopback port whose every connection is answered with plain HTTP bytes, so a TLS client fails its handshake.
    fn plain_http_port() -> u16 {
        let listener = crate::test_stub::bind();
        let port = listener.local_addr().expect("its address").port();
        std::thread::spawn(move || {
            use std::io::Write;
            for stream in listener.incoming() {
                let Ok(mut s) = stream else { continue };
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
        });
        port
    }

    /// An HTTP client whose host does not resolve exits retryable by the cause, never by a word of the client's text.
    #[test]
    fn an_http_host_that_cannot_resolve_is_a_reconnect_retry() {
        let raw = anyhow::Error::uncoded(failed_get(UNREACHED));
        assert_eq!(classify_error(&raw), PERMANENT, "no type names the lookup");
        for (surface, advice) in [
            (Surface::ClickhouseLoad, "check the host name in `url:`"),
            (Surface::BigQueryApi, "check this machine's DNS and network"),
        ] {
            let seen = describe_http_error(UNREACHED, surface, failed_get(UNREACHED));
            assert_eq!(classify_error(&seen), TRANSIENT_RECONNECT, "{seen:#}");
            assert_eq!(cause_in(&seen), Some(ConnectCause::HostUnknown));
            let said =
                format!("cannot resolve host `rivet-no-such-host.invalid` — {advice} (driver: ");
            assert!(seen.to_string().starts_with(&said), "{seen}");
        }
    }

    /// A refused port and a failed TLS handshake keep the retry the raw client error has.
    #[test]
    fn an_http_connect_that_is_not_a_resolver_failure_keeps_its_verdict() {
        let refused = format!("http://127.0.0.1:{}", crate::test_stub::CLOSED_PORT);
        let handshake = format!("https://127.0.0.1:{}", plain_http_port());
        for (url, class) in [(refused, TRANSIENT_RECONNECT), (handshake, PERMANENT)] {
            let raw = classify_error(&anyhow::Error::uncoded(failed_get(&url)));
            let seen = describe_http_error(&url, Surface::ClickhouseLoad, failed_get(&url));
            assert_eq!(raw, class, "{url}: the raw error");
            assert_eq!(classify_error(&seen), raw, "{url}: through the seam");
        }
    }

    /// The code of a failed connect follows the surface that dialled, and the exit its cause.
    #[test]
    fn an_http_connect_failure_carries_the_code_of_the_surface_that_dialled() {
        use ConnectCause::{HostUnknown, PortClosed, TlsFailed};
        use Surface::{BigQueryApi, ClickhouseLoad, SecretManager, State};
        let (unavailable, rejected) = (
            "RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
            "RIVET_LOAD_WAREHOUSE_REJECTED",
        );
        let secret = "RIVET_CONFIG_GCP_SECRET_UNREADABLE";
        let refused = format!("http://127.0.0.1:{}", crate::test_stub::CLOSED_PORT);
        for (surface, url, code) in [
            (ClickhouseLoad, UNREACHED, unavailable),
            (ClickhouseLoad, &refused, unavailable),
            (BigQueryApi, UNREACHED, unavailable),
            (SecretManager, UNREACHED, secret),
        ] {
            let seen = describe_http_error(url, surface, failed_get(url));
            crate::error::assert_coded(&seen, code, 2);
        }
        for (surface, cause, code, exit) in [
            (ClickhouseLoad, TlsFailed, rejected, 1),
            (BigQueryApi, TlsFailed, rejected, 1),
            (SecretManager, TlsFailed, secret, 1),
            (State, TlsFailed, "RIVET_SOURCE_CONNECT_FAILED", 1),
            (State, HostUnknown, "RIVET_SOURCE_CONNECT_FAILED", 2),
            (BigQueryApi, PortClosed, unavailable, 2),
        ] {
            let seen = connect_failed(surface, UNREACHED, cause, said("x"));
            crate::error::assert_coded(&seen, code, exit);
        }
    }

    /// A TLS refusal names the settings of the surface that dialled, and a surface the operator cannot configure names no `tls.` key.
    #[test]
    fn a_tls_refusal_names_the_settings_of_the_surface_that_dialled() {
        let told = |surface| {
            let at = "https://127.0.0.1:8443";
            connect_failed(surface, at, ConnectCause::TlsFailed, said("x")).to_string()
        };
        let clickhouse = told(Surface::ClickhouseLoad);
        assert!(clickhouse.contains("`load.ca_file`"), "{clickhouse}");
        assert!(
            clickhouse.contains("`load.allow_plaintext: true`"),
            "{clickhouse}"
        );
        assert!(told(Surface::State).contains("`sslmode=disable`"));
        for surface in [Surface::BigQueryApi, Surface::SecretManager] {
            let fixed = told(surface);
            assert!(fixed.contains("endpoint is fixed by rivet"), "{fixed}");
            assert!(!fixed.contains("`load."), "{fixed}");
        }
    }

    /// A failure that is not a connect passes through as the client gave it.
    #[test]
    fn an_http_failure_that_is_not_a_connect_passes_through() {
        let listener = crate::test_stub::bind();
        let url = format!("http://{}", listener.local_addr().expect("its address"));
        let within = std::time::Duration::from_millis(300);
        let raw = classify_error(&anyhow::Error::uncoded(failed_get_within(&url, within)));
        let slow = failed_get_within(&url, within);
        let seen = describe_http_error(&url, Surface::ClickhouseLoad, slow);
        assert_eq!(cause_in(&seen), None, "{seen:#}");
        assert_eq!(classify_error(&seen), raw, "{seen:#}");
        assert!(format!("{seen:#}").contains(&url), "{seen:#}");
    }

    /// A dial of any engine's URL whose host does not resolve names the host and keeps the driver's words.
    #[test]
    fn an_unresolvable_host_is_named_on_every_engine() {
        for url in [
            "postgresql://u:p@nosuch-host.invalid:5432/db",
            "mysql://u:p@nosuch-host.invalid:3306/db",
            "sqlserver://u:p@nosuch-host.invalid:1433/db",
            "mongodb://nosuch-host.invalid:27017/db",
            "oracle://u:p@nosuch-host.invalid:1521/db",
            "postgresql://u:p@nosuch-host.invalid/db",
        ] {
            let lookup = std::io::Error::other("the driver's own words");
            let cause = cause_by_wire(&NO_DRIVER, url, &lookup);
            let msg = connect_failed(Surface::State, url, cause, Said::by(&NO_DRIVER, &lookup))
                .to_string();
            assert!(
                msg.starts_with("cannot resolve host `nosuch-host.invalid` — "),
                "{url}: {msg}"
            );
            assert!(msg.ends_with("(driver: the driver's own words)"), "{msg}");
        }
    }

    /// A connect whose host does not resolve, refuses or stays silent is a reconnect retry by its cause; the same words without the type are not.
    #[test]
    fn a_connect_that_cannot_resolve_its_host_is_a_reconnect_retry() {
        use std::io::ErrorKind;
        let url = "postgres://u:p@db.invalid:5432/d";
        for (kind, words) in [
            (ErrorKind::Other, "failed to lookup address information"),
            (ErrorKind::ConnectionRefused, "connection refused"),
            (ErrorKind::TimedOut, "connection timed out"),
        ] {
            let failed = std::io::Error::new(kind, words);
            let cause = cause_by_wire(&NO_DRIVER, url, &failed);
            let typed = connect_failed(Surface::State, url, cause, Said::by(&NO_DRIVER, &failed));
            assert_eq!(classify_error(&typed), TRANSIENT_RECONNECT, "{words}");
            let untyped = connect_failed(Surface::State, url, ConnectCause::Other, said(words));
            assert_eq!(classify_error(&untyped), PERMANENT, "{words}");
        }
    }

    /// A server's refusal that quotes a resolver's phrase keeps its cause and its final verdict.
    #[test]
    fn a_server_reply_at_connect_quoting_a_resolver_phrase_is_not_an_unreachable_host() {
        let url = "mysql://u:p@db.invalid:3306/d";
        let quoted = said("Access denied for user 'no such host'@'10.0.0.1'");
        let seen = connect_failed(Surface::State, url, ConnectCause::LoginRefused, quoted);
        assert_eq!(cause_in(&seen), Some(ConnectCause::LoginRefused));
        assert_eq!(classify_error(&seen), PERMANENT);
    }

    #[test]
    fn host_and_port_come_out_of_any_url_shape() {
        let hp = |u: &str| {
            let (h, p) = url_host_port(u);
            format!("{h}|{p}")
        };
        assert_eq!(
            hp("postgresql://u:p%40ss@db.example:5432/db?sslmode=require"),
            "db.example|5432"
        );
        assert_eq!(hp("mysql://u:p@10.0.0.5/billing"), "10.0.0.5|");
        assert_eq!(
            hp("mongodb://a.example:27017,b.example:27017/db?replicaSet=rs0"),
            "a.example|27017"
        );
        assert_eq!(hp("sqlserver://sa:p@[::1]:1433/db"), "::1|1433");
        assert_eq!(hp("localhost:5432"), "localhost|5432");
    }

    fn legacy_url_host_port(url: &str) -> (String, String) {
        let rest = url.split_once("://").map_or(url, |(_, r)| r);
        let authority = rest.split(['/', '?']).next().unwrap_or(rest);
        let hosts = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        let first = hosts.split(',').next().unwrap_or(hosts);
        match first.rsplit_once(':') {
            Some((h, p))
                if !h.is_empty() && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) =>
            {
                (h.trim_matches(['[', ']']).to_string(), p.to_string())
            }
            _ => (first.trim_matches(['[', ']']).to_string(), String::new()),
        }
    }

    #[test]
    fn host_and_port_are_the_legacy_reading_except_where_a_fragment_ends_the_authority() {
        let (mut same, mut fragment) = (0, 0);
        for (_, scheme) in crate::url_text::corpus::SOURCES {
            for url in crate::url_text::corpus::urls(scheme) {
                let (old, new) = (legacy_url_host_port(&url), url_host_port(&url));
                if url.contains('#') && old != new {
                    fragment += 1;
                } else {
                    assert_eq!(old, new, "{url}");
                    same += 1;
                }
            }
        }
        assert!(same > 2500 && fragment > 0, "{same} {fragment}");
        assert_eq!(
            url_host_port("postgresql://h1:5432#f@corp:9"),
            ("h1".to_string(), "5432".to_string())
        );
    }

    #[test]
    fn a_bracketed_ipv6_host_without_a_port_is_not_split_at_its_colons() {
        assert_eq!(
            url_host_port("postgresql://u:p@[::1]/db"),
            ("::1".to_string(), String::new())
        );
    }

    /// What a driver that says `words` under a type nothing retries told.
    fn said(words: &str) -> Said {
        Said {
            words: words.to_string(),
            retry: PERMANENT,
        }
    }

    /// The cause `err` names, if it is a failed connect.
    fn cause_in(err: &anyhow::Error) -> Option<ConnectCause> {
        crate::error::connect_failure(err).map(ConnectFailed::cause)
    }
}
