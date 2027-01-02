//! The MySQL dial: it opens a connection or names why it could not.

use crate::config::{SourceType, TlsConfig};
use crate::error::{ConnectCause, Result, Said, codes};
use crate::mysql::errors::MYSQL;
use crate::mysql::{lean_pool_opts, session_opts, with_tls};
use crate::source::silence::{self, Server};
use crate::source::{LOGIN_WAIT, TCP_WAIT, source_answered};
use crate::unreachable::cause_by_wire;
use anyhow::OrCode as _;
use mysql::error::DriverError;
use mysql::{Conn, Opts, OptsBuilder, Pool, PooledConn};

/// Build a MySQL connection pool honoring the configured TLS policy.
pub fn connect_pool(url: &str, tls: Option<&TlsConfig>) -> Result<Pool> {
    crate::source::require_tls_or_loopback(url, tls)?;
    crate::source::require_readable_ca(tls.filter(|t| t.checks_certificate()))?;
    let opts = with_tls(
        session_opts(OptsBuilder::from_opts(
            Opts::from_url(url).or_code(&codes::CONFIG_SOURCE_URL_INVALID)?,
        ))
        .pool_opts(lean_pool_opts()),
        tls,
    );
    ask_by_login(url, &opts);
    let pool = bounded(url, opts, Pool::new)?;
    pooled(&pool, url)?;
    Ok(pool)
}

/// Dial one MySQL `Conn` under the same TLS gate and host:port-naming error as [`connect_pool`].
pub(crate) fn dial_conn(url: &str, tls: Option<&TlsConfig>) -> Result<Conn> {
    crate::source::require_tls_or_loopback(url, tls)?;
    crate::source::require_readable_ca(tls.filter(|t| t.checks_certificate()))?;
    let opts = with_tls(
        session_opts(OptsBuilder::from_opts(
            Opts::from_url(url).or_code(&codes::CONFIG_SOURCE_URL_INVALID)?,
        )),
        tls,
    );
    ask_by_login(url, &opts);
    let conn = bounded(url, opts, Conn::new)?;
    watch(&conn, url);
    Ok(conn)
}

/// Make a login with `opts` the question whether the server at `url` still answers.
fn ask_by_login(url: &str, opts: &Opts) {
    let opts = opts.clone();
    Server::at(url, move |at| {
        bounded(at, opts.clone(), Conn::new).map(drop)
    });
}

/// End `conn` once the server at `url` stops answering.
fn watch(conn: &Conn, url: &str) {
    if let Some(server) = Server::known(url) {
        silence::watch(std::os::fd::AsRawFd::as_raw_fd(conn), server);
    }
}

/// One session on a pool of its own, under the TLS gate and the errors of [`connect_pool`].
pub fn connect_session(url: &str, tls: Option<&TlsConfig>) -> Result<PooledConn> {
    pooled(&connect_pool(url, tls)?, url)
}

/// A connection of `pool`, whose server is at `url`.
pub(super) fn pooled(pool: &Pool, url: &str) -> Result<PooledConn> {
    let pool = pool.clone();
    let dialled = source_answered(SourceType::Mysql, url, LOGIN_WAIT, move || pool.get_conn())?;
    let conn = dialled.map_err(|e| failed(url, &e))?;
    watch(conn.as_ref(), url);
    Ok(conn)
}

/// What `dial` makes of `opts` within [`LOGIN_WAIT`], or within the longer connect timeout the URL asks for; an address that takes no connection is given up for the next.
fn bounded<T: Send + 'static>(
    url: &str,
    opts: Opts,
    dial: impl FnOnce(OptsBuilder) -> mysql::Result<T> + Send + 'static,
) -> Result<T> {
    let asked = opts.get_tcp_connect_timeout();
    let opts = OptsBuilder::from_opts(opts).tcp_connect_timeout(Some(asked.unwrap_or(TCP_WAIT)));
    let longest = asked.unwrap_or_default().max(LOGIN_WAIT);
    let dialled = source_answered(SourceType::Mysql, url, longest, move || dial(opts))?;
    dialled.map_err(|e| failed(url, &e))
}

/// The error of a dial of `url` that the driver ended with `e`.
fn failed(url: &str, e: &mysql::Error) -> anyhow::Error {
    crate::source::source_dial_failed(
        SourceType::Mysql,
        url,
        cause_of(url, e),
        Said::by(&MYSQL, e),
    )
}

/// Why the driver's dial of `url` failed: the server's error number, else what the driver met on the way.
fn cause_of(url: &str, e: &mysql::Error) -> ConnectCause {
    use DriverError::{
        CleartextPluginDisabled, OldMysqlPasswordDisabled, TlsNotSupported, UnknownAuthPlugin,
    };
    if let mysql::Error::MySqlError(server) = e {
        return cause_by_number(server.code);
    }
    if matches!(
        e,
        mysql::Error::TlsError(_) | mysql::Error::DriverError(TlsNotSupported)
    ) {
        return ConnectCause::TlsFailed;
    }
    if matches!(
        e,
        mysql::Error::DriverError(
            UnknownAuthPlugin(_) | OldMysqlPasswordDisabled | CleartextPluginDisabled
        )
    ) {
        return ConnectCause::LoginRefused;
    }
    if let mysql::Error::CodecError(codec) = e {
        return cause_by_wire(&MYSQL, url, codec);
    }
    cause_by_wire(&MYSQL, url, e)
}

/// The cause a server error number names at connect: a denied user, host, login method, expired password or locked account; a database it lacks or denies (1049, 1044); the connection cap and a shutdown (1040, 1053).
fn cause_by_number(code: u16) -> ConnectCause {
    match code {
        1045 | 1130 | 1251 | 1698 | 1820 | 1862 | 3118 => ConnectCause::LoginRefused,
        1044 | 1049 => ConnectCause::DatabaseUnknown,
        1040 | 1053 => ConnectCause::ServerBusy,
        _ => ConnectCause::Other,
    }
}

#[cfg(test)]
mod tests {
    use crate::error::ConnectCause;
    use crate::mysql::dial::{bounded, cause_of};
    use crate::source::TCP_WAIT;
    use ConnectCause::{
        DatabaseUnknown, LoginRefused, NoAnswer, Other, PortClosed, ServerBusy, TlsFailed,
    };
    use mysql::Opts;
    use mysql::error::DriverError;
    use mysql_common::proto::codec::error::PacketCodecError;

    const URL: &str = "mysql://u:p@127.0.0.1:1/d";

    /// The driver, which parses the URL itself, reads a portless bracketed host and a percent-encoded database.
    #[test]
    fn the_driver_reads_a_portless_bracketed_host_and_an_encoded_database() {
        let read = Opts::from_url("mysql://u:p@[::1]/Sales%20DB").unwrap();
        assert_eq!(read.get_db_name(), Some("Sales DB"));
        assert_eq!(
            (read.get_ip_or_hostname().as_ref(), read.get_tcp_port()),
            ("[::1]", 3306)
        );
    }

    /// The MySQL driver refuses any URL parameter it does not know, so `sslmode` must be gone before it parses.
    #[test]
    fn mysql_url_with_sslmode_parses_after_url_tls() {
        let raw = "mysql://u:p@db.prod:3306/d?sslmode=verify-full&stmt_cache_size=5";
        assert!(
            Opts::from_url(raw).is_err(),
            "the driver must reject the raw URL"
        );
        let (clean, tls) = crate::source::url_tls(raw);
        assert!(
            Opts::from_url(&clean).is_ok(),
            "cleaned URL must parse: {clean}"
        );
        assert_eq!(
            tls.map(|t| t.mode),
            Some(crate::config::TlsMode::VerifyFull)
        );
    }

    /// The number of a refused connect fixes its cause; a number rivet does not know leaves the cause open.
    #[test]
    fn a_number_at_connect_names_its_cause() {
        for (cause, numbers) in [
            (
                LoginRefused,
                &[1045, 1130, 1251, 1698, 1820, 1862, 3118][..],
            ),
            (DatabaseUnknown, &[1044, 1049]),
            (ServerBusy, &[1040, 1053]),
            (Other, &[1129, 1146, 1203, 2002]),
        ] {
            for code in numbers {
                let refused = mysql::Error::MySqlError(mysql::MySqlError {
                    state: String::new(),
                    code: *code,
                    message: "Access denied, unknown database, too many connections".into(),
                });
                assert_eq!(cause_of(URL, &refused), cause, "{code}");
            }
        }
    }

    /// An address has 15 s to take the connection unless the URL says otherwise.
    #[test]
    fn a_dial_bounds_the_connect_the_url_leaves_open() {
        for (query, wait) in [
            ("", TCP_WAIT.as_secs()),
            ("?tcp_connect_timeout_ms=3000", 3),
        ] {
            let url = format!("{URL}{query}");
            let opts = Opts::from_url(&url).expect("a URL");
            let set = bounded(&url, opts, |opts| Ok(Opts::from(opts))).expect("no dial");
            assert_eq!(
                set.get_tcp_connect_timeout().map(|w| w.as_secs()),
                Some(wait)
            );
        }
    }

    /// A failure the driver raises itself is told by its type: no TLS on the server, a login method it does not speak, the socket under it.
    #[test]
    fn a_driver_failure_at_connect_names_its_cause() {
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        for (cause, met) in [
            (TlsFailed, DriverError::TlsNotSupported.into()),
            (
                LoginRefused,
                DriverError::UnknownAuthPlugin("x".into()).into(),
            ),
            (LoginRefused, DriverError::OldMysqlPasswordDisabled.into()),
            (LoginRefused, DriverError::CleartextPluginDisabled.into()),
            (Other, DriverError::SetupError.into()),
            (PortClosed, mysql::Error::from(refused)),
            (
                NoAnswer,
                mysql::Error::CodecError(PacketCodecError::Io(reset)),
            ),
        ] {
            let met: mysql::Error = met;
            assert_eq!(cause_of(URL, &met), cause, "{met}");
        }
    }
}
