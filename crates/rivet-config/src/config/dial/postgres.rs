//! The PostgreSQL client dial, shared by the source engines and the state store.

mod watched;

use crate::config::dial;
use crate::config::dial::pg_errors::{POSTGRES, Pg as _};
use crate::config::dial::silence::Server;
use postgres::Client;
use std::sync::Arc;
use std::time::Duration;

use crate::config::capability::EngineCapabilities as _;
use crate::config::dial::tls::native_tls_builder;
use crate::config::{SourceType, TlsConfig};
use crate::error::{ConnectCause, NO_DRIVER, Result, Said, Surface};
use crate::unreachable::{cause_by_wire, connect_failed};

/// `url` as a `postgres::Config` with `ssl_mode(Require)` forced over the URL's own `sslmode`, so an enforced `tls:` block always reaches its connector.
fn pg_config_ssl_forced(url: &str) -> Result<postgres::Config> {
    use std::str::FromStr;
    let cleaned = crate::config::url::strip_url_query_key(url, "sslmode");
    let mut config = postgres::Config::from_str(&cleaned).map_err(|e| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            format!("postgres: cannot parse source URL for TLS enforcement: {e}"),
        )
    })?;
    config.ssl_mode(postgres::config::SslMode::Require);
    Ok(config)
}

/// Dial the source at `url` honoring the TLS policy; no statement is sent, so a pooled server connection is left as it was found.
pub fn connect_client(url: &str, tls: Option<&TlsConfig>) -> Result<Client> {
    connect_with(url, tls, source_surface(url), true, |_| {})
}

/// [`connect_client`] for the state store at `url`.
pub fn connect_state(url: &str, tls: Option<&TlsConfig>) -> Result<Client> {
    connect_with(url, tls, Surface::State, false, notice_a_lost_peer)
}

/// How long a silent peer of an idle state session is left before the kernel asks it, and how long sent bytes may stay unacknowledged.
const PEER_IDLE: Duration = Duration::from_secs(30);

/// Let the kernel end a session whose peer is gone, unless the URL sets its own keepalive or timeout.
fn notice_a_lost_peer(config: &mut postgres::Config) {
    let driver = postgres::Config::new();
    let asked = config.get_tcp_user_timeout().is_some()
        || !config.get_keepalives()
        || config.get_keepalives_idle() != driver.get_keepalives_idle();
    if !asked {
        config.tcp_user_timeout(PEER_IDLE);
        config.keepalives_idle(PEER_IDLE);
        config.keepalives_interval(PEER_IDLE / 3);
        config.keepalives_retries(3);
    }
}

/// The failure of a state session with the server at `url` that `met` ended without an answer.
pub fn state_unanswered(url: &str, met: &std::io::Error) -> anyhow::Error {
    let said = Said::by(&NO_DRIVER, met);
    connect_failed(Surface::State, url, ConnectCause::NoAnswer, said)
}

/// [`connect_client`] with `on_notice` called for every notice the server sends.
pub fn connect_client_noticing(
    url: &str,
    tls: Option<&TlsConfig>,
    on_notice: impl Fn(postgres::error::DbError) + Send + Sync + 'static,
) -> Result<Client> {
    connect_with(url, tls, source_surface(url), true, |config| {
        config.notice_callback(on_notice);
    })
}

/// The surface of the source `url` names by its scheme.
fn source_surface(url: &str) -> Surface {
    SourceType::from_url_scheme(url).map_or(Surface::State, |engine| {
        Surface::Source(engine.connect_hints())
    })
}

/// The driver's own words for a failure its error type names by a private kind only: the TLS handshake, and a login it cannot begin.
const TLS_WORDS: &str = "error performing TLS handshake";
const LOGIN_WORDS: [&str; 2] = [
    "invalid configuration: password missing",
    "authentication error",
];

/// Why the driver's dial of `url` failed: the server's SQLSTATE, else the state of the connection and what lies under it.
fn cause_of(url: &str, e: &postgres::Error) -> ConnectCause {
    if let Some(db) = e.as_db_error() {
        return cause_by_sqlstate(db.code().code());
    }
    if e.is_closed() {
        return ConnectCause::NoAnswer;
    }
    let proven = cause_by_wire(&POSTGRES, url, e);
    if proven != ConnectCause::Other {
        return proven;
    }
    let words = Said::by(&POSTGRES, e).words;
    if words.starts_with(TLS_WORDS) {
        return ConnectCause::TlsFailed;
    }
    match LOGIN_WORDS.iter().any(|w| words.starts_with(w)) {
        true => ConnectCause::LoginRefused,
        false => ConnectCause::Other,
    }
}

/// The cause a SQLSTATE names at connect: class 28 and 42501 refuse the login, 3D000 the database, class 53 and 57P01 to 57P03 any new connection.
fn cause_by_sqlstate(code: &str) -> ConnectCause {
    match code {
        "42501" => ConnectCause::LoginRefused,
        "3D000" => ConnectCause::DatabaseUnknown,
        "57P01" | "57P02" | "57P03" => ConnectCause::ServerBusy,
        _ if code.starts_with("28") => ConnectCause::LoginRefused,
        _ if code.starts_with("53") => ConnectCause::ServerBusy,
        _ => ConnectCause::Other,
    }
}

/// The longest wait for a dial by `config`, [`dial::LOGIN_WAIT`] for each host it names; a longer `connect_timeout` in the URL is kept, and an address that takes no connection is given up for the next.
fn bounded(config: &mut postgres::Config) -> std::time::Duration {
    let asked = config.get_connect_timeout().copied();
    config.connect_timeout(asked.unwrap_or(dial::TCP_WAIT));
    let hosts = config.get_hosts().len().max(config.get_hostaddrs().len());
    let hosts = u32::try_from(hosts.max(1)).unwrap_or(u32::MAX);
    asked
        .unwrap_or_default()
        .max(dial::LOGIN_WAIT)
        .checked_mul(hosts)
        .unwrap_or(std::time::Duration::MAX)
}

/// How a configured connection is opened, watched when a server is given.
trait Dial:
    Fn(postgres::Config, Option<Arc<Server>>) -> std::result::Result<Client, postgres::Error>
    + Clone
    + Send
    + Sync
    + 'static
{
}

impl<D> Dial for D where
    D: Fn(postgres::Config, Option<Arc<Server>>) -> std::result::Result<Client, postgres::Error>
        + Clone
        + Send
        + Sync
        + 'static
{
}

/// Log in to `url` by `dial`, within the wait `config` allows.
fn login(
    url: &str,
    from: Surface,
    mut config: postgres::Config,
    server: Option<Arc<Server>>,
    dial: impl Dial,
) -> Result<Client> {
    let longest = bounded(&mut config);
    dial::answered(from, url, longest, move || dial(config, server))?
        .map_err(|e| connect_failed(from, url, cause_of(url, &e), Said::by(&POSTGRES, &e)))
}

/// The source server at `url`, asked by a login with `config`.
fn server_at(url: &str, from: Surface, config: postgres::Config, dial: impl Dial) -> Arc<Server> {
    Server::at(url, move |at| {
        login(at, from, config.clone(), None, dial.clone()).map(drop)
    })
}

/// Dial `url` under the TLS policy as `from`, with `set` applied to the driver's configuration; a `watched` connection ends when the server stops answering.
fn connect_with(
    url: &str,
    tls: Option<&TlsConfig>,
    from: Surface,
    watched: bool,
    set: impl FnOnce(&mut postgres::Config),
) -> Result<Client> {
    let failed =
        |e: postgres::Error| connect_failed(from, url, cause_of(url, &e), Said::by(&POSTGRES, &e));
    dial::require_tls_or_loopback(url, tls)?;
    dial::require_readable_ca(tls)?;
    if seeded!("postgres-dial-runtime-unwrapped", false, true) {
        require_a_runtime(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build(),
        )?;
    }
    let client = match tls {
        Some(cfg) if cfg.mode.is_enforced() => {
            let connector = native_tls_builder(cfg)?.build().map_err(|e| {
                connect_failed(from, url, ConnectCause::TlsFailed, Said::by(&NO_DRIVER, &e))
            })?;
            let make_tls = postgres_native_tls::MakeTlsConnector::new(connector);
            let mut config = pg_config_ssl_forced(url)?;
            let dial = move |config, server| watched::connect(config, make_tls.clone(), server);
            let server = watched.then(|| server_at(url, from, config.clone(), dial.clone()));
            set(&mut config);
            login(url, from, config, server, dial)
        }
        _ => {
            let mut config = url.parse::<postgres::Config>().map_err(failed)?;
            let dial = watched::connect_plain;
            let server = watched.then(|| server_at(url, from, config.clone(), dial));
            set(&mut config);
            login(url, from, config, server, dial)
        }
    }?;
    if seeded!("session-set-on-a-pooled-connection", true, false) {
        let mut client = client;
        client
            .batch_execute(
                "SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; \
             SET IntervalStyle = 'postgres'; SET bytea_output = 'hex'",
            )
            .pg()?;
        return Ok(client);
    }
    Ok(client)
}

/// The environment stop for a process that cannot start a runtime, read off a probe build: `postgres::Config::connect` unwraps its own runtime build (postgres 0.19 `src/config.rs`), so an `EMFILE` there would abort the process instead of failing with a code.
fn require_a_runtime(built: std::io::Result<tokio::runtime::Runtime>) -> Result<()> {
    dial::driver_runtime("postgres", built).map(drop)
}

#[cfg(test)]
mod runtime_tests {
    use crate::config::dial::postgres;

    /// A process out of descriptors is refused by the source-runtime code before the driver can unwrap its own runtime build; a runtime that builds lets the dial go on.
    #[test]
    fn a_dial_refuses_by_code_when_the_process_cannot_start_a_runtime() {
        let emfile = std::io::Error::from_raw_os_error(24);
        let err = postgres::require_a_runtime(Err(emfile)).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_RUNTIME_UNAVAILABLE")
        );
        assert!(
            err.to_string()
                .contains("postgres: tokio runtime build failed"),
            "{err:#}"
        );
        assert!(
            matches!(crate::error::classify_exit(&err), 1 | 2),
            "exit {}: the environment, not a bug",
            crate::error::classify_exit(&err)
        );
        let rt = tokio::runtime::Builder::new_current_thread().build();
        assert!(postgres::require_a_runtime(rt).is_ok());
    }
}

#[cfg(test)]
mod tests {
    use crate::config::dial::postgres::pg_config_ssl_forced;

    /// Each host of a URL has a minute to log in; a longer `connect_timeout` is kept, a shorter one still bounds the TCP connect alone.
    #[test]
    fn a_dial_waits_a_minute_per_host_or_what_the_url_asks() {
        for (url, tcp, whole) in [
            ("postgresql://u@h/db", 15, 60),
            ("postgresql://u@h/db?connect_timeout=5", 5, 60),
            ("postgresql://u@h/db?connect_timeout=300", 300, 300),
            ("postgresql://u@a,b/db", 15, 120),
            ("user=u hostaddr=127.0.0.1,127.0.0.2", 15, 120),
        ] {
            let mut config: postgres::Config = url.parse().expect(url);
            let longest = crate::config::dial::postgres::bounded(&mut config);
            assert_eq!(longest.as_secs(), whole, "{url}");
            let each = config.get_connect_timeout().expect("a bound").as_secs();
            assert_eq!(each, tcp, "{url}");
        }
    }

    /// The SQLSTATE of a refused connect fixes its cause; a state rivet does not know leaves the cause open.
    #[test]
    fn a_sqlstate_at_connect_names_its_cause() {
        use crate::config::dial::postgres::cause_by_sqlstate;
        use crate::error::ConnectCause::{DatabaseUnknown, LoginRefused, Other, ServerBusy};
        for (cause, codes) in [
            (LoginRefused, &["28000", "28P01", "42501"][..]),
            (DatabaseUnknown, &["3D000"]),
            (ServerBusy, &["53300", "53200", "57P01", "57P02", "57P03"]),
            (Other, &["42P01", "57014", "XX000", "08P01", ""]),
        ] {
            for code in codes {
                assert_eq!(cause_by_sqlstate(code), cause, "{code}");
            }
        }
    }

    /// Under an enforced `tls:` block every `sslmode` the URL names comes out as Require, and a malformed URL is a parse error.
    #[test]
    fn enforced_tls_forces_ssl_mode_require_over_the_urls_sslmode() {
        use postgres::config::SslMode;
        for url in [
            "postgresql://u:p@h/db?sslmode=disable",
            "postgresql://u:p@h/db?sslmode=prefer",
            "postgresql://u:p@h/db",
            "postgresql://u:p@h/db?sslmode=require",
            "postgresql://u:p@h/db?sslmode=verify-ca",
            "postgresql://u:p@h/db?sslmode=verify-full",
            "postgresql://u:p@h/db?application_name=x&sslmode=verify-full&connect_timeout=5",
        ] {
            let cfg = pg_config_ssl_forced(url).unwrap_or_else(|e| panic!("parse {url}: {e}"));
            assert_eq!(
                cfg.get_ssl_mode(),
                SslMode::Require,
                "enforced TLS must force Require, but {url} yielded {:?}",
                cfg.get_ssl_mode()
            );
        }
        assert!(pg_config_ssl_forced("not a url").is_err());
    }

    /// A `mode: disable` block dials without a connector: the failure is the closed port.
    #[test]
    fn a_disabled_tls_block_dials_in_plaintext() {
        let off = crate::config::TlsConfig {
            mode: crate::config::TlsMode::Disable,
            ca_file: None,
            accept_invalid_certs: false,
            accept_invalid_hostnames: false,
        };
        let err = crate::config::dial::postgres::connect_client(
            "postgresql://u:p@127.0.0.1:1/db",
            Some(&off),
        )
        .err()
        .expect("nothing listens on port 1");
        let shown = format!("{err:#}");
        assert_eq!(
            shown.split(" \u{2014} ").next(),
            Some("nothing is listening on 127.0.0.1:1")
        );
    }

    /// An enforced `tls:` block opens with the TLS request, not with a plaintext startup.
    #[test]
    fn an_enforced_tls_block_asks_the_server_for_tls_first() {
        use std::io::{Read, Write};
        let listener = crate::test_stub::bind();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let server = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut peer = loop {
                match listener.accept() {
                    Ok((peer, _)) => break peer,
                    Err(_) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10))
                    }
                    Err(_) => return None,
                }
            };
            peer.set_nonblocking(false).unwrap();
            peer.set_read_timeout(Some(std::time::Duration::from_secs(10)))
                .unwrap();
            let mut first = [0u8; 8];
            peer.read_exact(&mut first).ok()?;
            let _ = peer.write_all(b"N");
            Some(first)
        });
        let on = crate::config::TlsConfig {
            mode: crate::config::TlsMode::Require,
            ca_file: None,
            accept_invalid_certs: false,
            accept_invalid_hostnames: false,
        };
        let url = format!("postgresql://u:p@127.0.0.1:{port}/db");
        assert!(
            crate::config::dial::postgres::connect_client(&url, Some(&on)).is_err(),
            "the server declined TLS"
        );
        assert_eq!(
            server.join().unwrap(),
            Some([0, 0, 0, 8, 4, 210, 22, 47]),
            "the first message is the SSLRequest"
        );
    }

    /// The state session gets its keepalive and its limit on unacknowledged bytes, and a URL that sets one of them keeps its own.
    #[test]
    fn a_state_session_notices_a_lost_peer_unless_its_url_says_otherwise() {
        let after = |params: &str| {
            let url = format!("postgresql://u:p@h/db{params}");
            let mut config: postgres::Config = url.parse().unwrap();
            crate::config::dial::postgres::notice_a_lost_peer(&mut config);
            (
                config.get_tcp_user_timeout().copied(),
                config.get_keepalives_idle(),
            )
        };
        let driver = postgres::Config::new().get_keepalives_idle();
        let secs = std::time::Duration::from_secs;
        assert_eq!(after(""), (Some(secs(30)), secs(30)));
        let mut config: postgres::Config = "postgresql://u:p@h/db".parse().unwrap();
        crate::config::dial::postgres::notice_a_lost_peer(&mut config);
        assert_eq!(config.get_keepalives_interval(), Some(secs(10)));
        assert_eq!(after("?keepalives=0"), (None, driver));
        assert_eq!(after("?keepalives_idle=7"), (None, secs(7)));
        assert_eq!(after("?tcp_user_timeout=9"), (Some(secs(9)), driver));
    }
}
