//! The TCP stream under the SQL Server client, which remembers that the server closed it: the driver reports a login cut inside the TLS handshake as text alone.

use crate::source::silence::Watched;
use std::io::Result;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// A connection whose lost socket is seen by whoever holds its [`Lost`].
pub(crate) struct Wire {
    tcp: Watched<TcpStream>,
    lost: Lost,
}

/// Whether a read of the connection met its end or an error.
#[derive(Clone, Default)]
pub(crate) struct Lost(Arc<AtomicBool>);

impl Lost {
    /// Whether the socket is gone.
    pub(crate) fn seen(&self) -> bool {
        self.0.load(Relaxed)
    }
}

impl Wire {
    /// `tcp` and the witness of its loss.
    pub(crate) fn watch(tcp: Watched<TcpStream>) -> (Self, Lost) {
        let lost = Lost::default();
        let seen = lost.clone();
        (Self { tcp, lost }, seen)
    }
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        let (room, held) = (buf.remaining(), buf.filled().len());
        let read = ready!(Pin::new(&mut self.tcp).poll_read(cx, buf));
        if read.is_err() || (room > 0 && buf.filled().len() == held) {
            self.lost.0.store(true, Relaxed);
        }
        Poll::Ready(read)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use crate::error::classify_exit;
    use crate::source::silence::Watched;

    /// The exit of a login to a server that answers each message of a connection with the next of `answers`, then keeps it open or closes it.
    fn login_exit(answers: &'static [&[u8]], closes: bool) -> i32 {
        let listener = rivet_core::facade::test_stub::bind();
        let at = listener.local_addr().expect("its address");
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for mut client in listener.incoming().flatten() {
                let mut asked = [0u8; 4096];
                for answer in answers {
                    let _ = std::io::Read::read(&mut client, &mut asked);
                    let _ = std::io::Write::write_all(&mut client, answer);
                }
                if !closes {
                    held.push(client);
                }
            }
        });
        let mut config = tiberius::Config::new();
        config.host("127.0.0.1");
        config.port(at.port());
        config.authentication(tiberius::AuthMethod::sql_server("u", "p"));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let failed = runtime.block_on(crate::mssql::dial(config, "sqlserver://127.0.0.1"));
        classify_exit(&failed.err().expect("the login must fail"))
    }

    /// A PRELOGIN answer that turns encryption on, so the client starts its TLS handshake: the packet header, VERSION, ENCRYPTION, the terminator and their values.
    const PRELOGIN: &[u8] = b"\x04\x01\x00\x1a\x00\x00\x01\x00\
        \x00\x00\x0b\x00\x06\
        \x01\x00\x11\x00\x01\
        \xff\x10\x00\x00\x00\x00\x00\x01";

    /// A read into a full buffer is not the end of the stream, a shutdown reaches the peer, and the peer's end is seen.
    #[test]
    fn only_the_end_of_the_stream_counts_as_lost() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = rivet_core::facade::test_stub::bind();
        let at = listener.local_addr().expect("its address");
        let peer = std::thread::spawn(move || {
            let (mut client, _) = listener.accept().expect("a client");
            let limit = Some(std::time::Duration::from_secs(5));
            client.set_read_timeout(limit).expect("a time limit");
            std::io::Write::write_all(&mut client, b"x").expect("one byte");
            std::io::Read::read(&mut client, &mut [0u8; 8]).ok()
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let tcp = tokio::net::TcpStream::connect(at).await.expect("connected");
            let (mut wire, lost) = crate::mssql::wire::Wire::watch(Watched::tcp(tcp, None));
            assert_eq!(wire.read(&mut []).await.expect("an empty read"), 0);
            assert!(!lost.seen(), "a full buffer");
            wire.shutdown().await.expect("a shutdown");
            let closed = tokio::task::spawn_blocking(move || peer.join().expect("the peer"));
            assert_eq!(closed.await.expect("joined"), Some(0), "the peer's read");
            assert_eq!(wire.read(&mut [0u8; 8]).await.expect("the byte"), 1);
            assert!(!lost.seen(), "a byte read");
            assert_eq!(wire.read(&mut [0u8; 8]).await.expect("the end"), 0);
            assert!(lost.seen(), "the end of the stream");
        });
    }

    /// A server that closes the login, before or inside the TLS handshake, is worth another try.
    #[test]
    fn a_login_the_server_closed_is_retryable() {
        assert_eq!(login_exit(&[b""], true), 2, "closed before an answer");
        assert_eq!(
            login_exit(&[PRELOGIN, b""], true),
            2,
            "closed in the handshake"
        );
    }

    /// A server that answers the handshake with something else and stays connected is not.
    #[test]
    fn a_handshake_that_fails_on_a_live_connection_is_final() {
        const NOT_TLS: &[u8] = b"\x12\x01\x00\x10\x00\x00\x01\x00not tls!";
        assert_eq!(login_exit(&[PRELOGIN, NOT_TLS], false), 1);
    }
}
