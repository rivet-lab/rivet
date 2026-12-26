//! The PostgreSQL client dial, shared by the source engines and the state store.

use crate::config::dial;
use crate::error::codes;
use anyhow::OrCode as _;
use postgres::{Client, NoTls};

use crate::config::TlsConfig;
use crate::config::dial::tls::build_native_tls;
use crate::error::Result;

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

/// Dial `url` honoring the TLS policy; no statement is sent, so a pooled server connection is left as it was found.
pub fn connect_client(url: &str, tls: Option<&TlsConfig>) -> Result<Client> {
    connect_with(url, tls, |_| {})
}

/// [`connect_client`] with `on_notice` called for every notice the server sends.
pub fn connect_client_noticing(
    url: &str,
    tls: Option<&TlsConfig>,
    on_notice: impl Fn(postgres::error::DbError) + Send + Sync + 'static,
) -> Result<Client> {
    connect_with(url, tls, |config| {
        config.notice_callback(on_notice);
    })
}

/// Dial `url` under the TLS policy with `set` applied to the driver's configuration.
fn connect_with(
    url: &str,
    tls: Option<&TlsConfig>,
    set: impl FnOnce(&mut postgres::Config),
) -> Result<Client> {
    dial::require_tls_or_loopback(url, tls)?;
    if seeded!("postgres-dial-runtime-unwrapped", false, true) {
        require_a_runtime(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build(),
        )?;
    }
    let client = match tls {
        Some(cfg) if cfg.mode.is_enforced() => {
            let connector = build_native_tls(cfg)?;
            let make_tls = postgres_native_tls::MakeTlsConnector::new(connector);
            let mut config = pg_config_ssl_forced(url)?;
            set(&mut config);
            config.connect(make_tls).map_err(|e| {
                crate::config::dial::describe_connect_error(
                    url,
                    anyhow::Error::surfaced(&codes::SOURCE_CONNECT_FAILED, e),
                )
            })
        }
        _ => url
            .parse::<postgres::Config>()
            .and_then(|mut config| {
                set(&mut config);
                config.connect(NoTls)
            })
            .map_err(|e| {
                crate::config::dial::describe_connect_error(
                    url,
                    anyhow::Error::surfaced(&codes::SOURCE_CONNECT_FAILED, e),
                )
            }),
    }?;
    if seeded!("session-set-on-a-pooled-connection", true, false) {
        let mut client = client;
        client
            .batch_execute(
                "SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; \
             SET IntervalStyle = 'postgres'; SET bytea_output = 'hex'",
            )
            .or_code(&codes::SOURCE_CONNECT_FAILED)?;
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
}
