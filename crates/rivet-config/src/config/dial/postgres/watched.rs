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

/// Connect in plaintext, watched when `server` is given and every host is a name or an address.
pub(super) fn connect_plain(
    mut config: Config,
    server: Option<Arc<Server>>,
) -> Result<Client, Error> {
    let hosts = config.get_hosts();
    let named = !hosts.is_empty() && hosts.iter().all(|host| matches!(host, Host::Tcp(_)));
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
