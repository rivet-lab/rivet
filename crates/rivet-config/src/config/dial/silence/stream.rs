//! The watch of a connection whose stream rivet hands to the driver.

use crate::config::dial::silence::{KEEPALIVE, Server};
use std::io::Result;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::oneshot;
use tokio::time::{Instant, Sleep};

/// A wait for `server`, if there is one, that ends once it stopped answering.
pub struct Wait {
    server: Option<Arc<Server>>,
    silence: Option<Silence>,
    given_up: bool,
}

/// A silence that has not ended yet.
struct Silence {
    since: Instant,
    /// How long it lasts before the server is asked.
    patience: Duration,
    over: Pin<Box<Sleep>>,
    asked: Option<oneshot::Receiver<bool>>,
}

impl Silence {
    /// A silence that begins and lasts `patience` before the server is asked.
    fn of(patience: Duration) -> Self {
        Self {
            since: Instant::now(),
            patience,
            over: Box::pin(tokio::time::sleep(patience)),
            asked: None,
        }
    }

    /// Begin again and last `patience`.
    fn go_on(&mut self, patience: Duration) {
        self.since = Instant::now();
        self.patience = patience;
        self.over.as_mut().reset(self.since + patience);
    }
}

impl Wait {
    /// A wait that has not begun.
    pub fn new(server: Option<Arc<Server>>) -> Self {
        Self {
            server,
            silence: None,
            given_up: false,
        }
    }

    /// Wait on: ready with an error once the silence is the server's and not a slow statement's.
    fn silent(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Error> {
        let Some(server) = &self.server else {
            return Poll::Pending;
        };
        if self.given_up {
            return Poll::Ready(server.silent());
        }
        let silence = self
            .silence
            .get_or_insert_with(|| Silence::of(server.first_wait()));
        loop {
            if let Some(asked) = &mut silence.asked {
                if ready!(Pin::new(asked).poll(cx)) == Ok(false) {
                    self.given_up = true;
                    return Poll::Ready(server.silent());
                }
                silence.asked = None;
                silence.go_on(server.next_wait(silence.patience));
            }
            ready!(silence.over.as_mut().poll(cx));
            let (tell, told) = oneshot::channel();
            let asking = server.ask_aside(silence.since.into_std(), move |answered| {
                crate::error::best_effort("telling the answer", tell.send(answered));
            });
            crate::error::best_effort("asking a silent server", asking);
            silence.asked = Some(told);
        }
    }

    /// Count the silence from now, for a new statement; the task that waits stays its timer's.
    fn restart(&mut self) {
        if let (Some(server), Some(silence)) = (&self.server, &mut self.silence)
            && silence.asked.is_none()
        {
            silence.go_on(server.patience.first);
        }
    }

    /// `polled`, or the error of a server that stopped answering while it is pending.
    pub fn or_silent<T>(&mut self, cx: &mut Context<'_>, polled: Poll<T>) -> Poll<Result<T>> {
        if polled.is_ready() {
            self.silence = None;
            return polled.map(Ok);
        }
        self.silent(cx).map(Err)
    }
}

/// A stream whose wait ends with an error once `server`, if it has one, stopped answering.
pub struct Watched<S> {
    io: S,
    /// Apart from the writes: a driver flushes while it waits for an answer.
    reading: Wait,
    writing: Wait,
}

impl Watched<tokio::net::TcpStream> {
    /// `tcp`, kept alive, and watched when `server` is given.
    pub fn tcp(tcp: tokio::net::TcpStream, server: Option<Arc<Server>>) -> Self {
        let kept = socket2::SockRef::from(&tcp).set_tcp_keepalive(&KEEPALIVE);
        crate::error::best_effort("setting keepalive", kept);
        Self::new(tcp, server)
    }
}

impl<S> Watched<S> {
    /// `io`, a connection to `server`.
    pub(crate) fn new(io: S, server: Option<Arc<Server>>) -> Self {
        Self {
            io,
            reading: Wait::new(server.clone()),
            writing: Wait::new(server),
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        self.reading.or_silent(cx, read).map(Result::flatten)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        if written.is_ready() {
            self.reading.restart();
        }
        self.writing.or_silent(cx, written).map(Result::flatten)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
