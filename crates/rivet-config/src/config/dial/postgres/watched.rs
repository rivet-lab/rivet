//! A PostgreSQL connection over a watched stream: the driver gives its stream to the TLS connector alone, so the connector is where rivet takes it.

use crate::config::dial::silence::Server;
use crate::config::dial::silence::stream::Watched;
use postgres::config::{Host, SslMode, SslNegotiation};
use postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use postgres::{Client, Config, Error, NoTls, Socket};
use std::io::Result as IoResult;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The driver's own keepalive time, which a URL without `keepalives_idle` leaves.
const DRIVER_KEEPALIVE: Duration = Duration::from_hours(2);

/// Keepalive probes for a watched connection, unless the URL sets its own.
fn kept_alive(config: &mut Config) {
    if config.get_keepalives_idle() == DRIVER_KEEPALIVE {
        config.keepalives_idle(Duration::from_secs(30));
    }
    if config.get_keepalives_interval().is_none() {
        config.keepalives_interval(Duration::from_secs(30));
    }
    if config.get_keepalives_retries().is_none() {
        config.keepalives_retries(4);
    }
}

/// Connect over TLS, watched when `server` is given.
pub(super) fn connect<T>(
    mut config: Config,
    tls: T,
    server: Option<Arc<Server>>,
) -> Result<Client, Error>
where
    T: MakeTlsConnect<Socket> + MakeTlsConnect<Watched<Socket>> + Send + 'static,
    <T as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <T as MakeTlsConnect<Socket>>::Stream: Send,
    <<T as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
    <T as MakeTlsConnect<Watched<Socket>>>::TlsConnect: Send,
    <T as MakeTlsConnect<Watched<Socket>>>::Stream: Send,
    <<T as MakeTlsConnect<Watched<Socket>>>::TlsConnect as TlsConnect<Watched<Socket>>>::Future:
        Send,
{
    let Some(server) = server else {
        return config.connect(tls);
    };
    kept_alive(&mut config);
    config.connect(Watch { over: tls, server })
}

/// Whether every host is a name or an address, and there is one.
fn names_its_hosts(config: &Config) -> bool {
    let hosts = config.get_hosts();
    !hosts.is_empty() && hosts.iter().all(|host| matches!(host, Host::Tcp(_)))
}

/// Connect in plaintext, watched when `server` is given and every host is a name or an address.
pub(super) fn connect_plain(
    mut config: Config,
    server: Option<Arc<Server>>,
) -> Result<Client, Error> {
    let named = names_its_hosts(&config);
    match server {
        Some(server) if named && config.get_ssl_mode() != SslMode::Require => {
            kept_alive(&mut config);
            config
                .ssl_mode(SslMode::Require)
                .ssl_negotiation(SslNegotiation::Direct)
                .connect(Watch {
                    over: Plain,
                    server,
                })
        }
        _ => config.connect(NoTls),
    }
}

/// A connector that puts the watch under `over`.
#[derive(Clone)]
struct Watch<T> {
    over: T,
    server: Arc<Server>,
}

impl<T: MakeTlsConnect<Watched<Socket>>> MakeTlsConnect<Socket> for Watch<T> {
    type Stream = T::Stream;
    type TlsConnect = Watch<T::TlsConnect>;
    type Error = T::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        Ok(Watch {
            over: self.over.make_tls_connect(domain)?,
            server: Arc::clone(&self.server),
        })
    }
}

impl<T: TlsConnect<Watched<Socket>>> TlsConnect<Socket> for Watch<T> {
    type Stream = T::Stream;
    type Error = T::Error;
    type Future = T::Future;

    fn connect(self, socket: Socket) -> Self::Future {
        self.over.connect(Watched::new(socket, Some(self.server)))
    }
}

/// The connector that encrypts nothing: with direct negotiation the driver sends no TLS request and speaks its protocol at once.
#[derive(Clone, Copy)]
struct Plain;

impl MakeTlsConnect<Watched<Socket>> for Plain {
    type Stream = PlainStream;
    type TlsConnect = Self;
    type Error = std::io::Error;

    fn make_tls_connect(&mut self, _domain: &str) -> IoResult<Self> {
        Ok(Self)
    }
}

impl TlsConnect<Watched<Socket>> for Plain {
    type Stream = PlainStream;
    type Error = std::io::Error;
    type Future = std::future::Ready<IoResult<PlainStream>>;

    fn connect(self, stream: Watched<Socket>) -> Self::Future {
        std::future::ready(Ok(PlainStream(stream)))
    }
}

/// A watched stream in plaintext.
struct PlainStream(Watched<Socket>);

impl TlsStream for PlainStream {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

impl AsyncRead for PlainStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for PlainStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<IoResult<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::dial::postgres::watched::{connect_plain, kept_alive, names_its_hosts};
    use crate::config::dial::silence::Server;
    use postgres::Config;
    use std::io::{Read as _, Write as _};
    use std::sync::mpsc;
    use std::time::Duration;

    /// The first message of a driver that asks for TLS, and of one that does not.
    const TLS_REQUEST: u32 = 80_877_103;
    const STARTUP: u32 = 196_608;

    /// Every keepalive the URL leaves open is set, and none it names is changed.
    #[test]
    fn keepalive_is_set_where_the_url_leaves_it_open() {
        for (url, idle, interval, retries) in [
            ("postgresql://u@h/d", 30, 30, 4),
            ("postgresql://u@h/d?keepalives_idle=7", 7, 30, 4),
            ("postgresql://u@h/d?keepalives_interval=8", 30, 8, 4),
            ("postgresql://u@h/d?keepalives_retries=9", 30, 30, 9),
        ] {
            let mut config: Config = url.parse().expect(url);
            kept_alive(&mut config);
            let seconds = Duration::from_secs;
            assert_eq!(config.get_keepalives_idle(), seconds(idle), "{url}");
            let each = config.get_keepalives_interval();
            assert_eq!(each, Some(seconds(interval)), "{url}");
            assert_eq!(config.get_keepalives_retries(), Some(retries), "{url}");
        }
    }

    /// The code of the first message on `peer`, which refuses TLS and then says nothing for a while.
    fn first_message(mut peer: std::net::TcpStream) -> u32 {
        let mut head = [0; 8];
        peer.read_exact(&mut head).expect("a first message");
        let [_, _, _, _, a, b, c, d] = head;
        let code = u32::from_be_bytes([a, b, c, d]);
        if code == TLS_REQUEST {
            peer.write_all(b"N").expect("refused");
        }
        std::thread::sleep(Duration::from_secs(3));
        code
    }

    /// The first message `hears` gets of a plaintext dial of `url`, and how often the server was asked.
    fn dialled(url: &str, hears: impl FnOnce() -> u32 + Send + 'static) -> (u32, usize) {
        let heard = std::thread::spawn(hears);
        let (tell, asked) = mpsc::channel();
        let server = Server::impatient(move || {
            tell.send(()).ok();
            Some("gone".to_string())
        });
        let config = url.parse().expect("a config");
        assert!(connect_plain(config, Some(server)).is_err());
        (heard.join().expect("a peer"), asked.try_iter().count())
    }

    /// A plaintext login is watched where a host is named, and `sslmode=require` never turns into one.
    #[test]
    fn a_plain_dial_is_watched_unless_the_url_requires_tls() {
        for (host, sslmode, seen) in [
            ("host", "prefer", (STARTUP, 2)),
            ("host", "disable", (STARTUP, 2)),
            ("host", "require", (TLS_REQUEST, 0)),
            ("hostaddr", "prefer", (STARTUP, 0)),
        ] {
            let listener = crate::test_stub::bind();
            let port = listener.local_addr().expect("its address").port();
            let url = format!("{host}=127.0.0.1 port={port} user=u sslmode={sslmode}");
            let hears = move || first_message(listener.accept().expect("a client").0);
            assert_eq!(dialled(&url, hears), seen, "{url}");
        }
    }

    /// A Unix socket among the hosts, or no host at all, leaves the login unwatched.
    #[test]
    fn only_named_hosts_are_watched() {
        for (hosts, named) in [
            ("host=a", true),
            ("host=a,127.0.0.1", true),
            ("host=/run/pg", false),
            ("host=a,/run/pg", false),
            ("hostaddr=127.0.0.1", false),
        ] {
            let config = format!("{hosts} user=u").parse().expect(hosts);
            assert_eq!(names_its_hosts(&config), named, "{hosts}");
        }
    }
}
