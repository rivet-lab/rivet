//! The dial every connection shares, the source's and the state store's: the TLS gate, the connector, the PostgreSQL client and the driver runtime.

pub(crate) mod postgres;
pub(crate) mod tls;

use crate::config::TlsConfig;
use crate::config::url::host_is_loopback;
use crate::error::Result;
use crate::unreachable::{Surface, describe_unreachable};
use crate::url_text::host_port_span;

/// [`describe_connect_error`] for a driver that tells what its dial met apart from the error it returns.
pub fn describe_connect_met(
    url: &str,
    err: anyhow::Error,
    met: Option<crate::unreachable::DialFailure>,
) -> anyhow::Error {
    crate::error::coded_flat(
        crate::error::codes::SOURCE_CONNECT_FAILED,
        crate::unreachable::describe_met(url, Surface::Source, err, met),
    )
}

/// Name the `url:` host and port when a connection failed before the server answered; other errors pass through unchanged.
pub fn describe_connect_error(url: &str, err: anyhow::Error) -> anyhow::Error {
    crate::error::coded_flat(
        crate::error::codes::SOURCE_CONNECT_FAILED,
        describe_unreachable(url, Surface::Source, err),
    )
}

/// Refuse a URL that carries no host authority (`mysql://`, `postgres:///db`) with a parse error that echoes no URL, before any engine setup hint can blanket it.
pub fn require_url_has_host(url: &str) -> Result<()> {
    if host_port_span(url).is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "source: invalid URL — no host found. Expected a URL of the form \
             scheme://host:port/database."
        );
    }
    Ok(())
}

/// Marker error for the TLS-required policy refusal, so a caller whose remedy differs (init: a flag, not a config block) recognizes it by type.
#[derive(Debug)]
pub struct TlsRequiredError;
impl std::fmt::Display for TlsRequiredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TLS required for a remote host")
    }
}
impl std::error::Error for TlsRequiredError {}
impl crate::error::Coded for TlsRequiredError {
    fn code(&self) -> crate::error::Code {
        crate::error::codes::CONFIG_SOURCE_TLS_REQUIRED
    }
}

/// Refuse a plaintext or trust-any-cert dial of a non-loopback host that has no `tls:` block, before any network I/O (CWE-319 / CWE-295); an explicit `tls:` block, `mode: disable` included, is never refused.
pub fn require_tls_or_loopback(url: &str, tls: Option<&TlsConfig>) -> Result<()> {
    if tls.is_none() {
        require_url_has_host(url)?;
    }
    if tls.is_none() && !host_is_loopback(url) {
        let msg = "source: TLS required — refusing to connect to a remote (non-loopback) \
             host without TLS; credentials and every exported row would cross the network \
             in cleartext. Add `source.tls: { mode: verify-full }` (with `ca_file:` for a \
             private CA; not yet supported for Oracle) to enable transport security, or explicitly opt into remote \
             plaintext with `source.tls: { mode: disable }` if this network path is \
             already trusted.";
        log::error!(target: "rivet::connect", "{msg}");
        return Err(anyhow::Error::new(TlsRequiredError).context(msg));
    }
    Ok(())
}

/// The async runtime a driver runs on, or an environment stop naming `engine` when the process cannot start one.
pub fn driver_runtime(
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

#[cfg(test)]
mod tls_gate_tests {
    use crate::config::dial;
    use crate::config::dial::require_tls_or_loopback;
    use crate::config::{TlsConfig, TlsMode};

    /// The marker is found on the chain by downcast and its own text names the policy.
    #[test]
    fn tls_required_error_is_downcastable_and_self_describing() {
        let err = require_tls_or_loopback("mysql://u:p@203.0.113.9/db", None)
            .expect_err("remote + no tls refuses");
        assert!(
            err.chain()
                .any(|c| c.downcast_ref::<dial::TlsRequiredError>().is_some()),
            "the refusal must carry the typed marker"
        );
        let display = format!("{}", dial::TlsRequiredError);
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

        assert!(require_tls_or_loopback(remote, None).is_err());
        assert!(require_tls_or_loopback(loopback, None).is_ok());
        assert!(require_tls_or_loopback(remote, Some(&disable)).is_ok());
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
