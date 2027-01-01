//! The SQL Server dial: it opens a connection or names why it could not.

use crate::config::SourceType;
use crate::error::{ConnectCause, NO_DRIVER, Result, Said, retry};
use crate::mssql::errors::MSSQL;
use crate::mssql::{MssqlClient, wire};
use crate::source::silence::{Server, Watched};
use crate::unreachable::{cause_by_wire, cause_of_socket};
use std::sync::Arc;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

/// Open TCP to `config`'s address and log in; a failure names the server by `url`, and the connection ends when the server stops answering.
pub(crate) async fn dial(config: Config, url: &str) -> Result<MssqlClient> {
    let again = config.clone();
    let server = Server::at(url, move |at| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let asked = login(again.clone(), at, None);
        crate::source::driver_runtime("mssql", runtime)?
            .block_on(asked)
            .map(drop)
    });
    login(config, url, Some(server)).await
}

/// [`dial`], watched when `server` is given.
async fn login(config: Config, url: &str, server: Option<Arc<Server>>) -> Result<MssqlClient> {
    let failed = |cause, words: String, retry| {
        let said = Said {
            words: format!("mssql: {words}"),
            retry,
        };
        crate::source::source_dial_failed(SourceType::Mssql, url, cause, said)
    };
    let tcp = reached(config.get_addr()).await.map_err(|e| {
        let words = format!("TCP connect failed: {e}");
        failed(
            cause_by_wire(&NO_DRIVER, url, &e),
            words,
            retry::classify_driver(&NO_DRIVER, &e),
        )
    })?;
    crate::error::best_effort("mssql: setting TCP_NODELAY", tcp.set_nodelay(true));
    let (wire, lost) = wire::Wire::watch(Watched::tcp(tcp, server));
    Client::connect(config, wire.compat_write())
        .await
        .map_err(|e| {
            let cause = cause_of(url, &e, lost.seen());
            failed(cause, e.to_string(), retry::classify_driver(&MSSQL, &e))
        })
}

/// A TCP connection to the first address of `at` that takes one within [`crate::source::TCP_WAIT`].
async fn reached(at: String) -> std::io::Result<TcpStream> {
    let mut last = std::io::Error::other("the host name has no address");
    for address in tokio::net::lookup_host(at).await? {
        match tokio::time::timeout(crate::source::TCP_WAIT, TcpStream::connect(address)).await {
            Ok(Ok(tcp)) => return Ok(tcp),
            Ok(Err(e)) => last = e,
            Err(late) => last = late.into(),
        }
    }
    Err(last)
}

/// Why the login over an open socket to `url` failed; a socket `lost` on the way gave no answer, whatever the driver made of it.
fn cause_of(url: &str, e: &tiberius::error::Error, lost: bool) -> ConnectCause {
    use tiberius::error::Error;
    if let Error::Server(token) = e {
        return cause_by_number(token.code());
    }
    if lost {
        return ConnectCause::NoAnswer;
    }
    if let Error::Io { kind, .. } = e {
        return cause_of_socket(url, *kind);
    }
    if matches!(e, Error::Tls(_)) {
        return ConnectCause::TlsFailed;
    }
    cause_by_wire(&MSSQL, url, e)
}

/// The cause a server error number names at login: 18xxx refuse the login, 911, 4060 and 4064 the database.
fn cause_by_number(code: u32) -> ConnectCause {
    match code {
        18452 | 18456 | 18470 | 18486 | 18487 | 18488 => ConnectCause::LoginRefused,
        911 | 4060 | 4064 => ConnectCause::DatabaseUnknown,
        _ => ConnectCause::Other,
    }
}

#[cfg(test)]
mod tests {
    use crate::error::ConnectCause;
    use crate::mssql::dial::{cause_by_number, cause_of};
    use ConnectCause::{DatabaseUnknown, LoginRefused, NoAnswer, Other, PortClosed, TlsFailed};

    /// The number of a refused login fixes its cause; a number rivet does not know leaves the cause open.
    #[test]
    fn a_number_at_login_names_its_cause() {
        for (cause, numbers) in [
            (
                LoginRefused,
                &[18452, 18456, 18470, 18486, 18487, 18488][..],
            ),
            (DatabaseUnknown, &[911, 4060, 4064]),
            (Other, &[208, 1205, 17830, 40613]),
        ] {
            for code in numbers {
                assert_eq!(cause_by_number(*code), cause, "{code}");
            }
        }
    }

    /// A failure the driver raises itself is told by its type, and a lost socket gave no answer whatever the driver made of it.
    #[test]
    fn a_driver_failure_at_login_names_its_cause() {
        use tiberius::error::Error;
        let url = "sqlserver://u:p@127.0.0.1:1/d";
        let io = |kind| Error::Io {
            kind,
            message: String::new(),
        };
        let refused = io(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(cause_of(url, &refused, false), PortClosed);
        let tls = Error::Tls("x".into());
        assert_eq!(cause_of(url, &tls, false), TlsFailed);
        assert_eq!(cause_of(url, &tls, true), NoAnswer);
        assert_eq!(cause_of(url, &Error::Protocol("x".into()), false), Other);
    }
}
