//! The dial every connection shares: the TLS gate, the connector and the PostgreSQL client.

pub(crate) mod postgres;
pub(crate) mod tls;

use crate::config::TlsConfig;
use crate::config::url::host_is_loopback;
use crate::error::Result;
use crate::unreachable::{Surface, describe_unreachable};
use crate::url_text::host_port_span;

/// Name the `url:` host and port when a connection failed before the server answered —
/// an unresolvable name, a refused port, a timeout — since the driver's text alone
/// does not say which part of the URL is wrong. Other errors pass through unchanged.
pub(crate) fn describe_connect_error(url: &str, err: anyhow::Error) -> anyhow::Error {
    crate::error::coded_flat(
        crate::error::codes::SOURCE_CONNECT_FAILED,
        describe_unreachable(url, Surface::Source, err),
    )
}

pub(crate) use crate::error::UnreachableTarget;
pub(crate) use crate::unreachable::is_tls_handshake_failure;

/// Refuse a URL that carries no host authority (`mysql://`, `postgres:///db`)
/// with a clear parse error, BEFORE any engine-specific setup hint can blanket
/// it (dogfood LOW: `rivet cdc --source mysql://` reported a binlog-grants
/// problem for a host that doesn't exist). No URL echo — the userinfo may hold
/// credentials — and no `user:pass@` pattern in the message (the redactor
/// mangles it).
pub(crate) fn require_url_has_host(url: &str) -> Result<()> {
    if host_port_span(url).is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "source: invalid URL — no host found. Expected a URL of the form \
             scheme://host:port/database."
        );
    }
    Ok(())
}

/// Gate plaintext / trust-any-cert connections by host (CWE-319 / CWE-295).
///
/// When no `tls:` block is configured (`tls == None`) **and** the resolved host
/// is not loopback, refuse the connection *before any network I/O* with a
/// TLS-required policy error. This stops the per-engine connect helpers from
/// silently dialing a remote database in cleartext (Postgres/MySQL `NoTls`) or
/// trusting any server certificate (MSSQL `trust_cert`).
///
/// Loopback hosts (docker / local dev) keep today's behaviour — plaintext is
/// allowed there because the bytes never leave the box. An explicit
/// `tls: { mode: disable }` is `Some(..)`, so it is the operator's opt-in to
/// remote plaintext and is **not** refused here.
/// Marker error for the TLS-required policy refusal, so callers whose remedy
/// differs (init: a FLAG, not a config block) can recognize it by type.
#[derive(Debug)]
pub(crate) struct TlsRequiredError;
impl std::fmt::Display for TlsRequiredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TLS required for a remote host")
    }
}
impl std::error::Error for TlsRequiredError {}

pub(crate) fn require_tls_or_loopback(url: &str, tls: Option<&TlsConfig>) -> Result<()> {
    // An explicit `tls: {..}` (including `mode: disable`) is the operator's
    // opt-in and is never refused here — including for a host-LESS URL, which a
    // driver resolves as a LOCAL unix socket (`postgres:///db?host=/var/run/
    // postgresql`). The host-presence check must therefore live INSIDE the
    // no-tls branch: hoisting it above (da7abbf) rejected a valid socket URL that
    // worked on main whenever `tls: { mode: disable }` was set (#16 bughunt).
    if tls.is_none() {
        // A URL with NO host at all (`mysql://`, `postgres:///db`) is not a
        // "remote host" — it is malformed. Prescribing a TLS block there sends the
        // operator chasing a security setting for a host that doesn't exist.
        require_url_has_host(url)?;
    }
    if tls.is_none() && !host_is_loopback(url) {
        // The message must name TLS *and* that it is a policy refusal for a
        // remote host. Emit it at `error` level (→ stderr) as well as returning
        // it: callers like `doctor` print the `Err` to stdout in their own
        // `[FAIL]` style and only re-raise a generic summary, so the log line is
        // what guarantees the TLS-required reason reaches stderr. Deliberately
        // avoids socket-error vocabulary ("could not connect", "timeout", "os
        // error") so it is never mistaken for a connect-time failure.
        let msg = "source: TLS required — refusing to connect to a remote (non-loopback) \
             host without TLS; credentials and every exported row would cross the network \
             in cleartext. Add `source.tls: { mode: verify-full }` (with `ca_file:` for a \
             private CA; not yet supported for Oracle) to enable transport security, or explicitly opt into remote \
             plaintext with `source.tls: { mode: disable }` if this network path is \
             already trusted.";
        log::error!("{msg}");
        // Typed, not just a string: `rivet init` has no config file to add a
        // `tls:` block TO (it generates one), so its dispatch matches on this
        // marker and re-prescribes the `--tls` flag instead — detection by
        // downcast, never by string-matching the message (#146).
        return Err(anyhow::Error::new(TlsRequiredError).context(msg));
    }
    Ok(())
}

#[cfg(test)]
mod connect_error_tests {
    use super::describe_connect_error;
    use crate::error::retry::{PERMANENT, TRANSIENT_RECONNECT, classify_error};
    use crate::unreachable::{Surface, describe_http_error, describe_unreachable, url_host_port};

    fn said(e: &anyhow::Error) -> String {
        format!("{e:#}")
    }

    /// The client's own error for a GET of `url` that fails within `within`.
    fn failed_get_within(url: &str, within: std::time::Duration) -> reqwest::Error {
        reqwest::blocking::Client::builder()
            .timeout(within)
            .build()
            .expect("a client")
            .get(url)
            .send()
            .expect_err("the GET must fail")
    }

    /// The client's own error for a GET of `url` whose connect fails.
    fn failed_get(url: &str) -> reqwest::Error {
        failed_get_within(url, std::time::Duration::from_secs(5))
    }

    /// A loopback port nothing listens on.
    fn closed_port() -> u16 {
        let held = crate::test_stub::bind();
        held.local_addr().expect("its address").port()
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

    /// An HTTP client whose host does not resolve exits retryable through the connect seam, by the marker and never by a word of the client's text.
    #[test]
    fn an_http_host_that_cannot_resolve_is_a_reconnect_retry() {
        let url = "http://rivet-no-such-host.invalid:8123";
        let raw = anyhow::Error::new(failed_get(url));
        assert_eq!(
            classify_error(&raw),
            PERMANENT,
            "the shared text arm reads no resolver word"
        );
        for surface in [Surface::ClickhouseLoad, Surface::BigQueryApi] {
            let seen = describe_http_error(url, surface, failed_get(url));
            assert_eq!(classify_error(&seen), TRANSIENT_RECONNECT, "{seen:#}");
            assert!(
                seen.downcast_ref::<crate::error::UnreachableTarget>()
                    .is_some(),
                "{seen:#}"
            );
            assert!(
                said(&seen).contains("cannot resolve host `rivet-no-such-host.invalid`"),
                "{seen:#}"
            );
        }
        assert!(
            said(&describe_http_error(
                url,
                Surface::ClickhouseLoad,
                failed_get(url)
            ))
            .contains("check the host name in `url:`")
        );
        assert!(
            said(&describe_http_error(
                url,
                Surface::BigQueryApi,
                failed_get(url)
            ))
            .contains("check this machine's DNS and network")
        );
    }

    /// A refused port and a failed TLS handshake are classified by the seam as they were by the raw client error.
    #[test]
    fn an_http_connect_that_is_not_a_resolver_failure_keeps_its_verdict() {
        for (what, url, class) in [
            (
                "refused",
                format!("http://127.0.0.1:{}", closed_port()),
                TRANSIENT_RECONNECT,
            ),
            (
                "tls handshake",
                format!("https://127.0.0.1:{}", plain_http_port()),
                PERMANENT,
            ),
        ] {
            let raw = classify_error(&anyhow::Error::new(failed_get(&url)));
            let seen = classify_error(&describe_http_error(
                &url,
                Surface::ClickhouseLoad,
                failed_get(&url),
            ));
            assert_eq!(raw, class, "{what}: the raw error");
            assert_eq!(seen, raw, "{what}: through the seam");
        }
    }

    const UNTRUSTED_CERT: &str =
        "error sending request: client error (Connect): invalid peer certificate: UnknownIssuer";

    /// The code of a failed connect follows the surface that dialled, never the marker's type, and the exit stays the one the classifier gave.
    #[test]
    fn an_http_connect_failure_carries_the_code_of_the_surface_that_dialled() {
        let refused = format!("http://127.0.0.1:{}", closed_port());
        let unresolved = "http://rivet-no-such-host.invalid:8123".to_string();
        for (surface, url, code, exit) in [
            (
                Surface::ClickhouseLoad,
                &unresolved,
                "RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
                2,
            ),
            (
                Surface::ClickhouseLoad,
                &refused,
                "RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
                2,
            ),
            (
                Surface::BigQueryApi,
                &unresolved,
                "RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
                2,
            ),
            (
                Surface::SecretManager,
                &unresolved,
                "RIVET_CONFIG_GCP_SECRET_UNREADABLE",
                2,
            ),
        ] {
            let seen = describe_http_error(url, surface, failed_get(url));
            assert_eq!(crate::error::error_code(&seen), Some(code), "{seen:#}");
            assert_eq!(crate::error::classify_exit(&seen), exit, "{seen:#}");
        }
        for (surface, code) in [
            (Surface::Source, "RIVET_SOURCE_CONNECT_FAILED"),
            (Surface::ClickhouseLoad, "RIVET_LOAD_WAREHOUSE_REJECTED"),
            (Surface::BigQueryApi, "RIVET_LOAD_WAREHOUSE_REJECTED"),
            (Surface::SecretManager, "RIVET_CONFIG_GCP_SECRET_UNREADABLE"),
        ] {
            let seen = describe_unreachable(
                "https://127.0.0.1:8443",
                surface,
                anyhow::anyhow!(UNTRUSTED_CERT),
            );
            assert_eq!(crate::error::error_code(&seen), Some(code), "{seen:#}");
            assert_eq!(crate::error::classify_exit(&seen), 1, "{seen:#}");
        }
    }

    /// A TLS refusal names the settings of the surface that dialled, and a surface the operator cannot configure names no `tls.` key.
    #[test]
    fn a_tls_refusal_names_the_settings_of_the_surface_that_dialled() {
        let url = "https://127.0.0.1:8443";
        let said_by = |surface| {
            said(&describe_unreachable(
                url,
                surface,
                anyhow::anyhow!(UNTRUSTED_CERT),
            ))
        };
        let clickhouse = said_by(Surface::ClickhouseLoad);
        assert!(clickhouse.contains("`load.ca_file`"), "{clickhouse}");
        assert!(
            clickhouse.contains("`load.allow_plaintext: true`"),
            "{clickhouse}"
        );
        assert!(!clickhouse.contains("`tls."), "{clickhouse}");
        assert!(
            !clickhouse.contains("retrying will not help"),
            "{clickhouse}"
        );
        for surface in [Surface::BigQueryApi, Surface::SecretManager] {
            let fixed = said_by(surface);
            assert!(fixed.contains("endpoint is fixed by rivet"), "{fixed}");
            assert!(!fixed.contains("`tls."), "{fixed}");
            assert!(!fixed.contains("`load."), "{fixed}");
        }
        let source = said_by(Surface::Source);
        assert!(source.contains("`tls.ca_file`"), "{source}");
        assert!(source.contains("`tls.mode: disable`"), "{source}");
        assert!(source.contains("retrying will not help"), "{source}");
    }

    /// A failure that is not a connect passes through the seam as the client gave it.
    #[test]
    fn an_http_failure_that_is_not_a_connect_passes_through() {
        let listener = crate::test_stub::bind();
        let url = format!("http://{}", listener.local_addr().expect("its address"));
        let within = std::time::Duration::from_millis(300);
        let raw = classify_error(&anyhow::Error::new(failed_get_within(&url, within)));
        let slow = failed_get_within(&url, within);
        let seen = describe_http_error(&url, Surface::ClickhouseLoad, slow);
        assert!(
            seen.downcast_ref::<crate::error::UnreachableTarget>()
                .is_none(),
            "{seen:#}"
        );
        assert_eq!(classify_error(&seen), raw, "{seen:#}");
    }

    fn described(url: &str, driver: &str) -> String {
        said(&describe_connect_error(url, anyhow::anyhow!("{driver}")))
    }

    #[test]
    fn an_unresolvable_host_is_named_on_every_engine() {
        let cases = [
            (
                "postgresql://u:p@nosuch-host.invalid:5432/db",
                "error connecting to server: failed to lookup address information: nodename nor servname provided, or not known",
            ),
            (
                "mysql://u:p@nosuch-host.invalid:3306/db",
                "DriverError { Could not connect to address `nosuch-host.invalid:3306': failed to lookup address information: nodename nor servname provided, or not known }",
            ),
            (
                "sqlserver://u:p@nosuch-host.invalid:1433/db",
                "mssql: TCP connect failed: failed to lookup address information: nodename nor servname provided, or not known",
            ),
            (
                "mongodb://nosuch-host.invalid:27017/db",
                "Kind: Server selection timeout: No available servers. Topology: { Type: Unknown, Servers: [ { Address: nosuch-host.invalid:27017, Type: Unknown, Error: Kind: I/O error: failed to lookup address information: nodename nor servname provided, or not known, labels: {}, source: None } ] }",
            ),
            (
                "postgresql://u:p@nosuch-host.invalid/db",
                "error connecting to server: Name or service not known",
            ),
        ];
        for (url, driver) in cases {
            let msg = described(url, driver);
            assert!(
                msg.starts_with(
                    "cannot resolve host `nosuch-host.invalid` — check the host name in `url:`"
                ),
                "{url}: {msg}"
            );
            assert!(msg.contains("driver:"), "the driver's text stays: {msg}");
        }
    }

    const MONGO_TLS_EOF: &str = "Kind: Server selection timeout: No available servers. Topology: { Type: Unknown, Servers: [ { Address: 127.0.0.1:27017, Type: Unknown, Error: Kind: I/O error: tls handshake eof, labels: {\"SystemOverloadedError\", \"RetryableError\"}, source: None, server response: None } ] }, labels: {}, source: None, server response: None";
    const MONGO_UNREACHABLE: &str = "Kind: Server selection timeout: No available servers. Topology: { Type: Unknown, Servers: [ { Address: 10.0.0.9:27017, Type: Unknown, Error: Kind: I/O error: connection timed out, labels: {}, source: None } ] }";

    #[test]
    fn a_mongo_tls_handshake_failure_is_permanent_and_says_tls_first() {
        let e = describe_connect_error(
            "mongodb://127.0.0.1:27017/rivet",
            anyhow::anyhow!("{MONGO_TLS_EOF}"),
        );
        assert_eq!(
            crate::pipeline::retry::classify_error(&e),
            crate::pipeline::retry::RetryClass::Permanent
        );
        assert!(
            said(&e).starts_with("TLS handshake with 127.0.0.1:27017 failed"),
            "{e:#}"
        );
    }

    #[test]
    fn an_unreachable_mongo_host_stays_transient() {
        let e = describe_connect_error(
            "mongodb://10.0.0.9:27017/rivet",
            anyhow::anyhow!("{MONGO_UNREACHABLE}"),
        );
        assert!(crate::pipeline::retry::classify_error(&e).is_transient());
        assert!(said(&e).starts_with("no answer from 10.0.0.9:27017"));
    }

    #[test]
    fn a_refused_port_and_a_timeout_name_the_endpoint() {
        let refused = described(
            "postgresql://u:p@127.0.0.1:1/db",
            "error connecting to server: Connection refused (os error 61)",
        );
        assert!(
            refused.starts_with("nothing is listening on 127.0.0.1:1"),
            "{refused}"
        );
        let timeout = described(
            "mysql://u:p@10.0.0.9:3306/db",
            "DriverError { Could not connect to address `10.0.0.9:3306': connection timed out }",
        );
        assert!(
            timeout.starts_with("no answer from 10.0.0.9:3306"),
            "{timeout}"
        );
    }

    #[test]
    fn other_errors_keep_their_words_under_the_connect_code() {
        let auth = "MySqlError { ERROR 1045 (28000): Access denied for user 'u'@'%' }";
        assert_eq!(described("mysql://u:p@db.example:3306/db", auth), auth);
        let e = describe_connect_error("mysql://u:p@db.example:3306/db", anyhow::anyhow!("{auth}"));
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_SOURCE_CONNECT_FAILED")
        );
    }

    #[test]
    fn an_error_that_already_has_a_code_keeps_it() {
        let inner = crate::error::coded(crate::error::codes::SOURCE_QUERY_FAILED, "boom");
        let e = describe_connect_error("mysql://u:p@db.example:3306/db", inner);
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
    }

    #[test]
    fn the_connect_code_keeps_the_retry_class_and_the_typed_marker() {
        let refused = describe_connect_error(
            "postgresql://u:p@127.0.0.1:1/db",
            anyhow::anyhow!("error connecting to server: Connection refused (os error 61)"),
        );
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CONNECT_FAILED")
        );
        assert!(refused.downcast_ref::<super::UnreachableTarget>().is_some());
        let before = crate::pipeline::retry::classify_error(&anyhow::Error::msg(
            "error connecting to server: Connection refused (os error 61)",
        ));
        assert_eq!(crate::pipeline::retry::classify_error(&refused), before);
        assert_eq!(
            crate::error::classify_exit(&refused),
            if before.is_transient() { 2 } else { 1 }
        );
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

    /// A connect whose host does not resolve is a reconnect retry by its marker; a refused or silent port keeps the class its text gives.
    #[test]
    fn a_connect_that_cannot_resolve_its_host_is_a_reconnect_retry() {
        let url = "postgres://u:p@db.invalid:5432/d";
        for driver in [
            "error connecting to server: failed to lookup address information: Name or service not known",
            "failed to lookup address information: nodename nor servname provided, or not known",
            "Could not connect to address `db.invalid:3306': Temporary failure in name resolution",
            "Io { kind: Uncategorized, message: \"No such host is known.\" }",
            "dial tcp: lookup db.invalid: no such host",
            "Kind: An error occurred during DNS resolution: no record found",
            "could not translate host name \"db.invalid\" to address",
        ] {
            let connect = crate::connect::describe_connect_error(url, anyhow::anyhow!("{driver}"));
            assert_eq!(classify_error(&connect), TRANSIENT_RECONNECT, "{driver}");
        }
        for driver in ["connection refused (os error 111)", "connection timed out"] {
            let connect = crate::connect::describe_connect_error(url, anyhow::anyhow!("{driver}"));
            assert_eq!(
                classify_error(&connect),
                classify_error(&anyhow::anyhow!("{driver}")),
                "{driver}"
            );
        }
    }

    /// A server's refusal of the connect that quotes a resolver's phrase is not marked an unreachable host.
    #[test]
    fn a_server_reply_at_connect_quoting_a_resolver_phrase_is_not_an_unreachable_host() {
        let url = "mysql://u:p@db.invalid:3306/d";
        let reply = || {
            anyhow::Error::new(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "28000".to_string(),
                message: "Access denied for user 'no such host'@'10.0.0.1'".to_string(),
                code: 1045,
            }))
        };
        let connect = crate::connect::describe_connect_error(url, reply());
        assert!(
            connect
                .downcast_ref::<crate::error::UnreachableTarget>()
                .is_none()
        );
        assert_eq!(classify_error(&connect), classify_error(&reply()));
        assert_eq!(classify_error(&connect), PERMANENT);
    }
}

#[cfg(test)]
mod tls_gate_tests {
    use super::require_tls_or_loopback;
    use crate::config::{TlsConfig, TlsMode};

    /// The marker must be REACHABLE (downcast finds it on the chain) and must
    /// SAY something (a `Display` stubbed to nothing turns `{:#}` chains into
    /// a trailing colon and empty segment). Both halves lib-side, where the
    /// marker lives — init's flag-naming remedy is tested bin-side.
    #[test]
    fn tls_required_error_is_downcastable_and_self_describing() {
        let err = require_tls_or_loopback("mysql://u:p@203.0.113.9/db", None)
            .expect_err("remote + no tls refuses");
        assert!(
            err.chain()
                .any(|c| c.downcast_ref::<super::TlsRequiredError>().is_some()),
            "the refusal must carry the typed marker"
        );
        let display = format!("{}", super::TlsRequiredError);
        assert!(
            display.contains("TLS required"),
            "the marker's own text must name the policy: {display:?}"
        );
    }

    #[test]
    fn gate_refuses_remote_plaintext_only() {
        let remote = "postgresql://rivet:rivet@10.255.255.1:5432/rivet";
        let loopback = "postgresql://rivet:rivet@127.0.0.1:5432/rivet";
        let disable = TlsConfig {
            mode: TlsMode::Disable,
            ..Default::default()
        };
        let verify = TlsConfig {
            mode: TlsMode::VerifyFull,
            ..Default::default()
        };

        // Remote + no tls block → refused.
        assert!(require_tls_or_loopback(remote, None).is_err());
        // Loopback + no tls block → allowed (docker / dev path).
        assert!(require_tls_or_loopback(loopback, None).is_ok());
        // Explicit `mode: disable` is the remote-plaintext opt-in → allowed.
        assert!(require_tls_or_loopback(remote, Some(&disable)).is_ok());
        // Enforced TLS to a remote host → allowed (the connect path uses TLS).
        assert!(require_tls_or_loopback(remote, Some(&verify)).is_ok());
    }

    #[test]
    fn a_query_host_or_hostaddr_cannot_route_a_loopback_url_off_the_box() {
        for u in [
            "postgresql://u:p@localhost:5432/db?hostaddr=203.0.113.5",
            "postgresql://u:p@127.0.0.1/db?host=db.example.com",
            "postgresql://u:p@localhost/db?sslmode=disable&host=localhost,db.example.com",
        ] {
            assert!(require_tls_or_loopback(u, None).is_err(), "{u}");
        }
        for u in [
            "postgresql://u:p@localhost/db?hostaddr=127.0.0.1",
            "postgresql://u:p@localhost/db?hostaddr=::1",
            "postgresql://u:p@localhost/db?host=/var/run/postgresql",
            "postgresql://u:p@localhost/db?host=%2Fvar%2Frun%2Fpostgresql",
        ] {
            assert!(require_tls_or_loopback(u, None).is_ok(), "{u}");
        }
    }

    #[test]
    fn hostless_url_is_a_parse_error_not_a_tls_refusal() {
        // #dogfood LOW: `mysql://` has NO host, yet the gate reported "remote
        // (non-loopback) host, TLS required" and prescribed a TLS block for a
        // host that doesn't exist. It must be a clear parse error instead.
        for u in ["mysql://", "postgres:///db", "sqlserver://"] {
            let err = require_tls_or_loopback(u, None)
                .expect_err("a host-less URL must error, not connect");
            let msg = err.to_string();
            assert!(
                msg.contains("no host found"),
                "host-less URL must be a parse error: {msg}"
            );
            assert!(
                !msg.contains("TLS required"),
                "host-less URL must NOT prescribe a TLS block: {msg}"
            );
        }
    }

    #[test]
    fn hostless_socket_url_with_explicit_tls_disable_is_allowed() {
        // #16 bughunt: a unix-socket URL has no authority host (the socket path
        // lives in `?host=`), so the host-presence check rejected it. But an
        // explicit `tls: { mode: disable }` is the operator's opt-in for a LOCAL
        // connection — it must connect, as it did on main (where the gate was
        // skipped whenever tls was Some). The check now lives inside the no-tls
        // branch, so tls=Some(disable) is never refused.
        let disable = TlsConfig {
            mode: TlsMode::Disable,
            ..Default::default()
        };
        for u in [
            "postgres:///rivet?host=/var/run/postgresql",
            "mysql://",
            "postgres:///db",
        ] {
            require_tls_or_loopback(u, Some(&disable))
                .expect("an explicit tls: { mode: disable } must not be refused for a socket URL");
        }
    }
}

/// The async runtime a driver runs on, or an environment stop naming `engine` when the process cannot start one.
pub(crate) fn driver_runtime(
    engine: &str,
    built: std::io::Result<tokio::runtime::Runtime>,
) -> crate::error::Result<tokio::runtime::Runtime> {
    built.map_err(|e| {
        crate::error::coded(
            crate::error::codes::SOURCE_RUNTIME_UNAVAILABLE,
            format!("{engine}: tokio runtime build failed: {e}"),
        )
    })
}
