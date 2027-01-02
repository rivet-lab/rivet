//! The dial every connection shares, the source's and the state store's: the TLS gate, the connector, the PostgreSQL client and the driver runtime.

pub(crate) mod pg_errors;
pub(crate) mod postgres;
pub(crate) mod silence;
pub(crate) mod tls;

use crate::config::capability::EngineCapabilities as _;
use crate::config::{SourceType, TlsConfig};
use crate::egress::host_is_loopback;
use crate::error::{ConnectCause, NO_DRIVER, Result, Said, Surface};
use crate::unreachable::connect_failed;
use crate::url_text::host_port_span;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// The longest a driver waits for one address to take a TCP connection.
pub const TCP_WAIT: Duration = Duration::from_secs(15);

/// The longest a dial waits for a server that accepted the connection to finish the login; a serverless database wakes up within it.
pub const LOGIN_WAIT: Duration = Duration::from_secs(60);

/// The first byte of a DER certificate.
const DER_SEQUENCE: u8 = 0x30;

/// What `dial` answers within `longest`, else the failure of a dial of `url` by `from` that got no answer; the driver's own wait has no end, so an unanswered dial keeps its thread until its socket closes.
pub(crate) fn answered<T: Send + 'static>(
    from: Surface,
    url: &str,
    longest: Duration,
    dial: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    let (tell, told) = mpsc::sync_channel(1);
    let dialling = std::thread::Builder::new()
        .name("rivet-dial".into())
        .spawn(move || tell.send(dial()).ok())
        .map_err(|e| {
            crate::error::coded(
                crate::error::codes::SOURCE_RUNTIME_UNAVAILABLE,
                format!("cannot start the thread that dials: {e}"),
            )
        })?;
    let longest = seeded!(
        "silent-server-waited-for-minutes",
        longest.max(Duration::from_secs(100)),
        longest
    );
    let unanswered = match told.recv_timeout(longest) {
        Ok(answer) => return Ok(answer),
        Err(unanswered) => unanswered,
    };
    if unanswered == RecvTimeoutError::Disconnected
        && let Err(panicked) = dialling.join()
    {
        std::panic::resume_unwind(panicked);
    }
    let met = std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("no login answer within {} s", longest.as_secs()),
    );
    Err(connect_failed(
        from,
        url,
        ConnectCause::NoAnswer,
        Said::by(&NO_DRIVER, &met),
    ))
}

/// [`answered`] for a source of `engine`.
pub fn source_answered<T: Send + 'static>(
    engine: SourceType,
    url: &str,
    longest: Duration,
    dial: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    answered(Surface::Source(engine.connect_hints()), url, longest, dial)
}

/// The error of a source dial of `url` that failed for `cause`.
pub fn source_dial_failed(
    engine: SourceType,
    url: &str,
    cause: ConnectCause,
    said: Said,
) -> anyhow::Error {
    connect_failed(Surface::Source(engine.connect_hints()), url, cause, said)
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

/// Whether the user or the password of `url` holds a raw `/`, `?` or `#`, which ends the part the server is read from.
fn credentials_cut_by_a_separator(url: &str) -> bool {
    use crate::url_text::{CredentialsEnd, authority, credentials_end};
    authority(url).is_some_and(|a| a.userinfo.is_none())
        && matches!(
            credentials_end(url, crate::redact::has_keyword_password),
            CredentialsEnd::Server(_)
        )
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

/// The `source.tls` a remote host asks for, as the refusal of a dial without one and the config `rivet init` writes both name it.
pub const REMOTE_TLS: &str = "`source.tls: { mode: verify-full }` (with `ca_file:` for a \
             private CA; not yet supported for Oracle)";

/// How a dial of a source is secured, decided before any network I/O.
#[derive(Debug, Clone, Copy)]
pub enum DialPosture<'a> {
    /// A `tls:` block says how, `mode: disable` included.
    Declared(&'a TlsConfig),
    /// No `tls:` block, and every host is loopback: the same config is refused on any other host.
    LoopbackOnly,
    /// No `tls:` block and a remote host: refused.
    Undeclared,
}

impl<'a> DialPosture<'a> {
    /// The posture of a dial of `url` with the `tls:` block of its config.
    pub fn of(url: &str, tls: Option<&'a TlsConfig>) -> Self {
        match tls {
            Some(tls) => Self::Declared(tls),
            None if host_is_loopback(url) => Self::LoopbackOnly,
            None => Self::Undeclared,
        }
    }
}

/// Refuse a `tls.ca_file` a driver would only report as a failed connection: one that cannot be read, or holds neither a PEM nor a DER certificate.
pub fn require_readable_ca(tls: Option<&TlsConfig>) -> Result<()> {
    let refused = |why: String| {
        let said = format!("source: `tls.ca_file` {why}");
        Err(crate::error::coded(
            crate::error::codes::CONFIG_TLS_CA_INVALID,
            said,
        ))
    };
    let path = tls
        .filter(|t| {
            seeded!(
                "source-ca-file-unread-before-the-dial",
                false,
                t.mode.is_enforced()
            )
        })
        .and_then(|t| t.ca_file.as_deref());
    let Some(path) = path else {
        return Ok(());
    };
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) => return refused(format!("{path} cannot be read: {e}")),
    };
    let pem = String::from_utf8_lossy(&bytes).contains("CERTIFICATE-----");
    if !pem && bytes.first() != Some(&DER_SEQUENCE) {
        return refused(format!("{path} holds no PEM certificate"));
    }
    Ok(())
}

/// Refuse a plaintext or trust-any-cert dial of a non-loopback host that has no `tls:` block, before any network I/O (CWE-319 / CWE-295); an explicit `tls:` block, `mode: disable` included, is never refused.
pub fn require_tls_or_loopback(url: &str, tls: Option<&TlsConfig>) -> Result<()> {
    if tls.is_none() {
        require_url_has_host(url)?;
    }
    if matches!(DialPosture::of(url, tls), DialPosture::Undeclared) {
        if credentials_cut_by_a_separator(url) {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_SOURCE_URL_INVALID,
                "source: the user or the password in the URL holds a raw `/`, `?` or `#`, so the \
                 server cannot be told from it. Percent-encode them (`/` as %2F, `?` as %3F, `#` \
                 as %23), or use the structured fields (host, user, password_env, database), \
                 which need no encoding."
            );
        }
        let msg = format!(
            "source: TLS required — refusing to connect to a remote (non-loopback) \
             host without TLS; credentials and every exported row would cross the network \
             in cleartext. Add {REMOTE_TLS} to enable transport security, or explicitly opt into remote \
             plaintext with `source.tls: {{ mode: disable }}` if this network path is \
             already trusted."
        );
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
    use crate::config::dial::{require_readable_ca, require_tls_or_loopback};
    use crate::config::{TlsConfig, TlsMode};

    /// PEM and DER pass; a missing file and one that holds neither are refused, and a mode without TLS reads nothing.
    #[test]
    fn a_ca_file_is_readable_and_holds_a_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str, bytes: Option<&[u8]>, mode: TlsMode| {
            let path = dir.path().join(name);
            if let Some(bytes) = bytes {
                std::fs::write(&path, bytes).unwrap();
            }
            let ca_file = Some(path.display().to_string());
            let tls = TlsConfig {
                mode,
                ca_file,
                ..Default::default()
            };
            require_readable_ca(Some(&tls))
        };
        let pem = b"# the CA\n-----BEGIN CERTIFICATE-----\n";
        assert!(at("pem", Some(pem), TlsMode::VerifyFull).is_ok());
        assert!(at("der", Some(&[0x30, 0x82]), TlsMode::VerifyCa).is_ok());
        assert!(at("gone", None, TlsMode::Disable).is_ok());
        assert!(require_readable_ca(None).is_ok());
        for (name, bytes) in [("gone", None), ("text", Some(&b"x"[..]))] {
            let refused = at(name, bytes, TlsMode::Require).unwrap_err();
            crate::error::assert_coded(&refused, "RIVET_CONFIG_TLS_CA_INVALID", 1);
            assert!(refused.to_string().contains(name), "{refused}");
        }
    }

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

    /// A raw separator in the credentials is named as the cause without printing them; a URL without credentials or with encoded ones is not blamed for it.
    #[test]
    fn a_raw_separator_in_the_password_is_named_before_the_tls_policy() {
        let said = |url: &str| {
            let err = require_tls_or_loopback(url, None).unwrap_err();
            (crate::error::error_code(&err).unwrap(), format!("{err:#}"))
        };
        for scheme in ["postgresql", "mysql", "sqlserver", "mongodb"] {
            for raw in ["S3cret/x", "S3cret?x", "S3cret#x", "S3cret/x?y#z"] {
                let (code, text) = said(&format!("{scheme}://u:{raw}@127.0.0.1:1/db"));
                assert_eq!(code, "RIVET_CONFIG_SOURCE_URL_INVALID", "{raw}");
                assert!(
                    text.contains("`/` as %2F") && !text.contains("S3cret"),
                    "{text}"
                );
            }
        }
        for url in [
            "mysql://u:S3cret%2Fx@db.example.com/db",
            "mongodb://db.example.com/db?appName=a@b",
            "postgresql://db.example.com/db",
        ] {
            assert_eq!(said(url).0, "RIVET_CONFIG_SOURCE_TLS_REQUIRED", "{url}");
        }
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

#[cfg(test)]
mod answered_tests {
    use crate::config::SourceType;
    use crate::config::dial::{LOGIN_WAIT, answered, source_answered};
    use crate::error::Surface;
    use std::sync::mpsc;
    use std::time::Duration;

    const URL: &str = "postgresql://u:p@127.0.0.1:1/db";

    /// A dial that ends in time gives what it made; one that does not is the transient "no answer" of its server.
    #[test]
    fn a_dial_answers_or_its_server_gave_no_answer() {
        let made = answered(Surface::State, URL, LOGIN_WAIT, || 7).expect("in time");
        assert_eq!(made, 7);
        let (_open, never) = mpsc::channel::<()>();
        let asked = std::time::Instant::now();
        let late = source_answered(
            SourceType::Mysql,
            URL,
            Duration::from_millis(20),
            move || never.recv().is_ok(),
        )
        .expect_err("nobody answers");
        assert!(asked.elapsed() < LOGIN_WAIT, "{:?}", asked.elapsed());
        assert_eq!(
            crate::error::error_code(&late),
            Some("RIVET_SOURCE_CONNECT_FAILED")
        );
        let shown = format!("{late:#}");
        assert!(shown.contains("no answer from 127.0.0.1:1"), "{shown}");
        assert!(shown.contains("no login answer within 0 s"), "{shown}");
        assert!(crate::error::retry::classify_error(&late).is_transient());
    }

    /// A dial that panics panics its caller with the same words.
    #[test]
    #[should_panic(expected = "the driver broke")]
    fn a_dial_that_panics_is_not_a_silent_server() {
        let boom = || panic!("the driver broke");
        answered::<()>(Surface::State, URL, LOGIN_WAIT, boom).ok();
    }
}
