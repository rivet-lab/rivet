//! Why a connect failed and all that follows from it: a dial names one cause, and this file alone turns it into the code, the retry and the advice.

use crate::error::retry::{PERMANENT, RetryClass, TRANSIENT_RECONNECT, transient};
use crate::error::{Code, Coded, Driver, FailureGroup, codes};

crate::enum_with_all! {
/// Why a connect failed: the closed list every dial answers from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectCause {
    /// The server refused the login.
    LoginRefused,
    /// The server does not have the database or service the URL names, or does not open it to this login.
    DatabaseUnknown,
    /// The host name does not resolve.
    HostUnknown,
    /// Nothing listens on the port.
    PortClosed,
    /// The server did not answer, or ended the connection before it did.
    NoAnswer,
    /// The TLS handshake failed or the certificate is not trusted.
    TlsFailed,
    /// The server takes no new connection now: it is full, starting or stopping.
    ServerBusy,
    /// None of the above, by what the driver tells.
    Other,
}
}

/// What an engine's operator is told when a connect fails; the capability seam answers it per engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectHints {
    /// The TLS handshake failed; every `tls.mode` it names must parse as a `TlsMode`.
    pub tls: &'static str,
    /// The server refused the login.
    pub auth: &'static str,
    /// What the engine calls the last part of its URL.
    pub database_word: &'static str,
    /// The server does not have that database or service.
    pub database: &'static str,
}

/// The client that dialled: it fixes the code of the failure and the setting its operator can correct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    /// A source, connected through its `url:` setting.
    Source(ConnectHints),
    /// The PostgreSQL state store.
    State,
    /// The ClickHouse loader, connected through `load.url`.
    ClickhouseLoad,
    /// The BigQuery REST endpoint the product fixes.
    BigQueryApi,
    /// The Secret Manager endpoint the product fixes.
    SecretManager,
    /// An object store at the `endpoint:` of its destination.
    OwnStore,
    /// An object store at the provider's host, made of the destination's settings.
    ProviderStore,
}

/// What a surface tells its operator for each cause that has a remedy there.
struct Remedies {
    auth: &'static str,
    database: &'static str,
    host: &'static str,
    port: &'static str,
    silence: &'static str,
    tls: &'static str,
}

/// The advice where only the driver knows the reason.
const READ_THE_DRIVER: &str = "the driver's words tell why";

impl Surface {
    /// The code of a connect that failed for `cause`; no retry fixes a TLS handshake, so a warehouse refuses it.
    pub(crate) fn code(self, cause: ConnectCause) -> &'static Code {
        let refused = matches!(cause, ConnectCause::TlsFailed);
        match self {
            Surface::Source(_) | Surface::State => &codes::SOURCE_CONNECT_FAILED,
            Surface::ClickhouseLoad | Surface::BigQueryApi if refused => {
                &codes::LOAD_WAREHOUSE_REJECTED
            }
            Surface::ClickhouseLoad | Surface::BigQueryApi => &codes::LOAD_WAREHOUSE_UNAVAILABLE,
            Surface::SecretManager => &codes::CONFIG_GCP_SECRET_UNREADABLE,
            Surface::OwnStore | Surface::ProviderStore => &codes::DEST_REQUEST_FAILED,
        }
    }

    /// What this surface's operator does about a failed connect.
    fn remedies(self) -> Remedies {
        let url = Remedies {
            auth: READ_THE_DRIVER,
            database: READ_THE_DRIVER,
            host: "check the host name in `url:`",
            port: "check the port in `url:` and that the server is up",
            silence: "check the host and port in `url:`, and the firewall, VPN or bastion on the way",
            tls: "set `load.ca_file` for a private CA, or point `load.url` at an `http://` address (a remote host also needs `load.allow_plaintext: true`) if the server has no TLS (trusted networks only)",
        };
        match self {
            Surface::ClickhouseLoad => url,
            Surface::Source(hints) => Remedies {
                auth: hints.auth,
                database: hints.database,
                tls: hints.tls,
                ..url
            },
            Surface::State => Remedies {
                auth: "check the user and the password in the state URL, and that pg_hba.conf lets this machine in",
                database: "create the database the state URL names, or correct its name there",
                host: "check the host name in the state URL",
                port: "check the port in the state URL and that the server is up",
                silence: "check the host and port in the state URL, and the firewall, VPN or bastion on the way",
                tls: "set `sslmode=require` in the state URL to encrypt without verifying the certificate, or `sslmode=disable` if the server has no TLS (trusted networks only)",
            },
            Surface::BigQueryApi | Surface::SecretManager => Remedies {
                host: "check this machine's DNS and network",
                port: "check the network path and any proxy to it",
                silence: "check the network path and the firewall",
                tls: "the endpoint is fixed by rivet: check this machine's CA certificates and clock, and any proxy that intercepts TLS",
                ..url
            },
            Surface::OwnStore => Remedies {
                host: "check the host name in `endpoint:`, and that this machine's DNS knows it",
                port: "check the port in `endpoint:` and that the store is up",
                silence: "check the host and port in `endpoint:`, and the firewall or VPN on the way",
                tls: "name the private CA that signed the store's certificate in `ca_file:`",
                ..url
            },
            Surface::ProviderStore => Remedies {
                host: "check the `region:` or `account_name:` the host is made of, and this machine's DNS and network",
                port: "check the network path and any proxy to it",
                silence: "check the network path and the firewall",
                tls: "check this machine's clock, and any proxy that intercepts TLS",
                ..url
            },
        }
    }

    /// What this surface calls the database its URL names.
    fn database_word(self) -> &'static str {
        match self {
            Surface::Source(hints) => hints.database_word,
            Surface::State
            | Surface::ClickhouseLoad
            | Surface::BigQueryApi
            | Surface::SecretManager
            | Surface::OwnStore
            | Surface::ProviderStore => "database",
        }
    }
}

/// What the driver said of its failed dial: its words, and the retry its types allow.
#[derive(Debug)]
pub struct Said {
    /// The driver's error with its sources, joined as the console prints a chain.
    pub words: String,
    /// The retry class of the driver's error, the verdict of a cause that names none.
    pub retry: RetryClass,
}

impl Said {
    /// What an error of `driver` says.
    pub fn by(driver: &Driver, err: &(dyn std::error::Error + 'static)) -> Self {
        let links = std::iter::successors(Some(err), |e| e.source());
        let words: Vec<String> = links.map(ToString::to_string).collect();
        Said {
            words: words.join(": "),
            retry: crate::error::retry::classify_driver(driver, err),
        }
    }

    /// What an error of rivet's own type says.
    pub fn of(err: &anyhow::Error) -> Self {
        Said {
            words: format!("{err:#}"),
            retry: crate::error::retry::classify_error(err),
        }
    }
}

/// A failed connect: its cause, the surface that dialled and the endpoint it dialled.
#[derive(Debug)]
pub struct ConnectFailed {
    from: Surface,
    cause: ConnectCause,
    host: String,
    at: String,
    said: Said,
}

impl ConnectFailed {
    /// The code of a failed connect to a source, which this marker alone raises.
    pub const fn source_code() -> Code {
        codes::SOURCE_CONNECT_FAILED
    }

    /// The failure of a dial of `host`, shown as `at`, for `cause`.
    pub(crate) fn new(
        from: Surface,
        cause: ConnectCause,
        (host, at): (String, String),
        said: Said,
    ) -> Self {
        Self {
            from,
            cause,
            host,
            at,
            said,
        }
    }

    /// Why the connect failed.
    pub fn cause(&self) -> ConnectCause {
        self.cause
    }

    /// Whether and how the connect may be tried again.
    pub(crate) fn retry(&self) -> RetryClass {
        match self.cause {
            ConnectCause::LoginRefused
            | ConnectCause::DatabaseUnknown
            | ConnectCause::TlsFailed => PERMANENT,
            ConnectCause::HostUnknown => seeded!(
                "unresolvable-host-verdict-dropped",
                PERMANENT,
                TRANSIENT_RECONNECT
            ),
            ConnectCause::PortClosed | ConnectCause::NoAnswer => TRANSIENT_RECONNECT,
            ConnectCause::ServerBusy => transient(true, 15_000),
            ConnectCause::Other => self.said.retry,
        }
    }

    /// Whether nothing answers at the address, so an immediate retry buys the same error.
    pub fn is_dead_address(&self) -> bool {
        matches!(
            self.cause,
            ConnectCause::HostUnknown | ConnectCause::PortClosed
        )
    }

    /// The category `rivet doctor` names the failure by.
    pub fn category(&self) -> String {
        match self.cause {
            ConnectCause::LoginRefused => "auth error".into(),
            ConnectCause::DatabaseUnknown => format!("unknown {}", self.from.database_word()),
            ConnectCause::HostUnknown | ConnectCause::PortClosed | ConnectCause::NoAnswer => {
                "connectivity error".into()
            }
            ConnectCause::TlsFailed => "TLS error".into(),
            ConnectCause::ServerBusy => "transient".into(),
            ConnectCause::Other if self.said.retry.is_transient() => "connectivity error".into(),
            ConnectCause::Other => "error".into(),
        }
    }

    /// The cause the run history files the failure under; `None` when the driver names none.
    pub fn group(&self) -> Option<FailureGroup> {
        match self.cause {
            ConnectCause::LoginRefused => Some(FailureGroup::SourceAuth),
            ConnectCause::DatabaseUnknown => Some(FailureGroup::DatabaseNotFound),
            ConnectCause::HostUnknown
            | ConnectCause::PortClosed
            | ConnectCause::NoAnswer
            | ConnectCause::ServerBusy => Some(FailureGroup::Connection),
            ConnectCause::TlsFailed => Some(FailureGroup::Tls),
            ConnectCause::Other => {
                (self.said.retry.is_transient()).then_some(FailureGroup::Connection)
            }
        }
    }

    /// What happened, with the endpoint.
    pub fn verdict(&self) -> String {
        let at = &self.at;
        match self.cause {
            ConnectCause::LoginRefused => format!("{at} refused the login"),
            ConnectCause::DatabaseUnknown => format!(
                "{at} does not open the {} named in the URL",
                self.from.database_word()
            ),
            ConnectCause::HostUnknown => format!("cannot resolve host `{}`", self.host),
            ConnectCause::PortClosed => format!("nothing is listening on {at}"),
            ConnectCause::NoAnswer => format!("no answer from {at}"),
            ConnectCause::TlsFailed => format!(
                "TLS handshake with {at} failed: the server does not speak TLS or its certificate is not trusted"
            ),
            ConnectCause::ServerBusy => format!("{at} takes no new connection now"),
            ConnectCause::Other => format!("the connection to {at} failed"),
        }
    }

    /// What the operator does about it.
    pub fn advice(&self) -> &'static str {
        let remedies = self.from.remedies();
        match self.cause {
            ConnectCause::LoginRefused => remedies.auth,
            ConnectCause::DatabaseUnknown => remedies.database,
            ConnectCause::HostUnknown => remedies.host,
            ConnectCause::PortClosed => remedies.port,
            ConnectCause::NoAnswer => remedies.silence,
            ConnectCause::TlsFailed => remedies.tls,
            ConnectCause::ServerBusy => {
                "it is at its connection limit, starting or stopping: retry shortly; if it persists, check max_connections and the pooler, not the credentials"
            }
            ConnectCause::Other => READ_THE_DRIVER,
        }
    }

    /// What happened and what to do about it, without the driver's words.
    pub fn told(&self) -> String {
        format!("{} — {}", self.verdict(), self.advice())
    }

    /// The failure without its advice, for a report that shows the advice on its own.
    pub fn without_advice(&self) -> String {
        format!("{} (driver: {})", self.verdict(), self.said.words)
    }
}

impl std::fmt::Display for ConnectFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if seeded!("column-grants-connect-hint-lost", true, false) {
            return f.write_str(&self.without_advice());
        }
        write!(f, "{} (driver: {})", self.told(), self.said.words)
    }
}

impl std::error::Error for ConnectFailed {}

impl Coded for ConnectFailed {
    fn code(&self) -> Code {
        seeded!(
            "surface-code-read-from-marker-type",
            codes::SOURCE_CONNECT_FAILED,
            *self.from.code(self.cause)
        )
    }
}

/// The failed connect `err` is, under whatever context a caller put over it.
pub fn connect_failure(err: &anyhow::Error) -> Option<&ConnectFailed> {
    err.downcast_ref::<ConnectFailed>()
}

/// The failed connect to an object store that opendal's error in the chain of `err` carries.
pub fn store_connect_failure(err: &anyhow::Error) -> Option<&ConnectFailed> {
    err.chain()
        .find_map(crate::error::retry::opendal_error)
        .and_then(failed_connect_of)
}

/// The failed connect one opendal error carries.
pub fn failed_connect_of(err: &opendal::Error) -> Option<&ConnectFailed> {
    std::error::Error::source(err)?.downcast_ref::<ConnectFailed>()
}

#[cfg(test)]
mod tests {
    use crate::error::connect::{
        ConnectCause, ConnectFailed, ConnectHints, Said, Surface, connect_failure,
    };
    use crate::error::retry::{PERMANENT, RetryClass, TRANSIENT_RECONNECT, transient};
    use crate::error::{FailureGroup, classify_exit, code_of, codes, error_code, stop_class};

    const HINTS: ConnectHints = ConnectHints {
        tls: "the engine's TLS hint",
        auth: "the engine's login hint",
        database_word: "service",
        database: "the engine's service hint",
    };

    /// A failure of a source for `cause`, over a driver error that may be retried as `retry` says.
    fn failed(from: Surface, cause: ConnectCause, retry: RetryClass) -> anyhow::Error {
        let said = Said {
            words: "db error: x".into(),
            retry,
        };
        let at = ("h".to_string(), "h:1".to_string());
        anyhow::Error::new(ConnectFailed::new(from, cause, at, said))
    }

    /// Each cause fixes the retry, the exit, the doctor's category and the history group; only an unknown cause leaves the retry to the driver.
    #[test]
    fn every_cause_has_one_verdict() {
        use ConnectCause::*;
        let busy = transient(true, 15_000);
        for (cause, class, category, history) in [
            (LoginRefused, PERMANENT, "auth error", Some("source_auth")),
            (
                DatabaseUnknown,
                PERMANENT,
                "unknown service",
                Some("database_not_found"),
            ),
            (
                HostUnknown,
                TRANSIENT_RECONNECT,
                "connectivity error",
                Some("connection"),
            ),
            (
                PortClosed,
                TRANSIENT_RECONNECT,
                "connectivity error",
                Some("connection"),
            ),
            (
                NoAnswer,
                TRANSIENT_RECONNECT,
                "connectivity error",
                Some("connection"),
            ),
            (TlsFailed, PERMANENT, "TLS error", Some("tls")),
            (ServerBusy, busy, "transient", Some("connection")),
        ] {
            for driver in [PERMANENT, TRANSIENT_RECONNECT] {
                let err = failed(Surface::Source(HINTS), cause, driver).context("export 'x'");
                assert_eq!(
                    crate::error::retry::classify_error(&err),
                    class,
                    "{cause:?}"
                );
                assert_eq!(stop_class(&err), None, "{cause:?}");
                let exit = if class.is_transient() { 2 } else { 1 };
                assert_eq!(classify_exit(&err), exit, "{cause:?}");
                assert_eq!(error_code(&err), Some("RIVET_SOURCE_CONNECT_FAILED"));
                assert_eq!(code_of(&err), Some(codes::SOURCE_CONNECT_FAILED));
                let seen = connect_failure(&err).expect("a failed connect");
                assert_eq!((seen.cause(), seen.category().as_str()), (cause, category));
                assert_eq!(seen.group().map(FailureGroup::label), history, "{cause:?}");
                let dead = matches!(cause, HostUnknown | PortClosed);
                assert_eq!(seen.is_dead_address(), dead, "{cause:?}");
            }
        }
        for (driver, category) in [
            (PERMANENT, "error"),
            (TRANSIENT_RECONNECT, "connectivity error"),
        ] {
            let err = failed(Surface::Source(HINTS), Other, driver);
            assert_eq!(crate::error::retry::classify_error(&err), driver);
            let seen = connect_failure(&err).expect("a failed connect");
            assert_eq!(seen.category(), category);
            let lost = driver.is_transient().then_some(FailureGroup::Connection);
            assert_eq!(seen.group(), lost);
        }
    }

    /// Every cause says what happened, what to do and the driver's words, on every surface; the engine's own hints reach the text.
    #[test]
    fn every_cause_advises_on_every_surface() {
        use Surface::*;
        for from in [
            Source(HINTS),
            State,
            ClickhouseLoad,
            BigQueryApi,
            SecretManager,
            OwnStore,
            ProviderStore,
        ] {
            for cause in ConnectCause::ALL {
                let err = failed(from, cause, PERMANENT);
                let seen = connect_failure(&err).expect("a failed connect");
                let told = seen.advice();
                assert!(told.len() > 15, "{from:?} {cause:?}: {told}");
                let whole = err.to_string();
                assert_eq!(
                    whole.replace(&format!(" — {told}"), ""),
                    seen.without_advice()
                );
                assert!(whole.ends_with("(driver: db error: x)"), "{whole}");
                let no_url = !matches!(from, Source(_) | State | ClickhouseLoad);
                let names_a_url = told.contains("`url:`") || told.contains("`load.");
                assert!(!(no_url && names_a_url), "{from:?} {cause:?}: {told}");
            }
        }
        for (cause, whole) in [
            (
                ConnectCause::LoginRefused,
                "h:1 refused the login — the engine's login hint (driver: db error: x)",
            ),
            (
                ConnectCause::DatabaseUnknown,
                "h:1 does not open the service named in the URL — the engine's service hint (driver: db error: x)",
            ),
            (
                ConnectCause::TlsFailed,
                "TLS handshake with h:1 failed: the server does not speak TLS or its certificate is not trusted — the engine's TLS hint (driver: db error: x)",
            ),
        ] {
            let err = failed(Source(HINTS), cause, PERMANENT);
            assert_eq!(err.to_string(), whole);
        }
    }

    #[test]
    fn a_code_is_stated_only_as_a_number_of_its_own() {
        use crate::error::states_code;
        for said in [
            "status: 403, x",
            "403 Forbidden",
            "ERROR 403 (HY000)",
            "(#403)",
            "is 403.",
        ] {
            assert!(states_code(said, "403"), "{said}");
        }
        for named in [
            "day403",
            "403_day",
            "events-403",
            "ré403",
            "1403",
            "4030",
            "",
        ] {
            assert!(!states_code(named, "403"), "{named}");
        }
    }
}
