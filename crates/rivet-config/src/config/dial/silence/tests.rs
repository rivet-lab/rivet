use super::*;
use crate::error::{NO_DRIVER, Said, Surface};
use crate::unreachable::connect_failed;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU32, Ordering};

const PATIENCE: Patience = Patience {
    first: Duration::from_millis(200),
    longest: Duration::from_millis(600),
};

/// Long enough for a loaded machine, short enough to end a hang.
const NEVER: Duration = Duration::from_secs(20);

/// The error of a dial that failed for `cause`.
fn dial_failed(cause: ConnectCause) -> anyhow::Error {
    let said = Said::by(&NO_DRIVER, &std::io::Error::other("said"));
    connect_failed(Surface::State, "postgresql://u@h:1/d", cause, said)
}

/// A server whose every question ends as `answer` says, and how often it was asked.
fn server(answer: fn(u32) -> Result<()>) -> (Arc<Server>, Arc<AtomicU32>) {
    let asked = Arc::new(AtomicU32::new(0));
    let count = Arc::clone(&asked);
    let ask = move || silence_of(answer(count.fetch_add(1, Ordering::SeqCst)));
    (Server::impatient(ask), asked)
}

fn is_gone(_: u32) -> Result<()> {
    Err(dial_failed(ConnectCause::NoAnswer))
}

/// A connection to a peer that `serves` it on a thread of its own.
fn connected(serves: impl FnOnce(TcpStream) + Send + 'static) -> TcpStream {
    let listener = crate::test_stub::bind();
    let at = listener.local_addr().expect("its address");
    std::thread::spawn(move || serves(listener.accept().expect("a client").0));
    TcpStream::connect(at).expect("connected")
}

/// A peer that keeps the connection and says nothing.
fn mute(peer: TcpStream) {
    std::thread::sleep(NEVER * 2);
    drop(peer);
}

/// A peer that answers after several patiences.
fn slow(mut peer: TcpStream) {
    std::thread::sleep(PATIENCE.first * 6);
    peer.write_all(b"x").expect("sent");
    std::thread::sleep(NEVER);
}

/// A server is given up after two unanswered questions; any answer, a refused login too, and a closed port that opens again keep it.
#[test]
fn only_a_server_that_leaves_two_questions_unanswered_is_given_up() {
    type Answer = fn(u32) -> Result<()>;
    let cases: [(Answer, bool, u32); 7] = [
        (is_gone, false, 2),
        (|_| Err(dial_failed(ConnectCause::PortClosed)), false, 2),
        (|_| Ok(()), true, 1),
        (|_| Err(dial_failed(ConnectCause::LoginRefused)), true, 1),
        (|_| Err(dial_failed(ConnectCause::ServerBusy)), true, 1),
        (|_| Err(dial_failed(ConnectCause::HostUnknown)), true, 1),
        (|n| if n == 0 { is_gone(n) } else { Ok(()) }, true, 2),
    ];
    for (answer, answers, questions) in cases {
        let (server, asked) = server(answer);
        let (before, first) = (Instant::now(), PATIENCE.first);
        assert_eq!(server.first_wait(), first);
        assert_eq!(server.answers(before), answers);
        assert_eq!(asked.load(Ordering::SeqCst), questions);
        assert_eq!(server.answers(before), answers, "the answer is shared");
        assert_eq!(asked.load(Ordering::SeqCst), questions, "not asked again");
        let later = if answers { first } else { Duration::ZERO };
        assert_eq!(server.first_wait(), later);
        std::thread::sleep(later);
        server.answers(Instant::now());
        let once_more = asked.load(Ordering::SeqCst) - questions;
        assert_eq!(once_more, 1, "a new silence is asked about again");
    }
}

/// A server that answers is asked less and less often, up to a limit.
#[test]
fn the_wait_between_questions_doubles_to_its_limit() {
    let (server, _) = server(|_| Ok(()));
    let waits = [200, 400, 600].map(Duration::from_millis);
    assert_eq!(server.next_wait(waits[0]), waits[1]);
    assert_eq!(server.next_wait(waits[1]), waits[2]);
    assert_eq!(server.next_wait(waits[2]), waits[2]);
    assert_eq!(server.next_wait(Duration::ZERO), waits[0]);
}

/// The connections of one address share one server, under whatever login they were dialled.
#[test]
fn an_address_is_one_server() {
    let first = Server::at("mysql://u:p@one-server.invalid:7/d", |_| Ok(()));
    let again = Server::at("mysql://v@one-server.invalid:7/e", |_| Ok(()));
    assert!(Arc::ptr_eq(&first, &again));
    let known = Server::known("mysql://one-server.invalid:7").expect("registered");
    assert!(Arc::ptr_eq(&first, &known));
    assert_eq!(first.at, "one-server.invalid:7");
    assert!(Server::known("mysql://one-server.invalid:8").is_none());
}

/// The address keeps the host and the port and never the login.
#[test]
fn the_address_names_the_server_without_the_login() {
    for (url, at) in [
        ("mysql://u:p@127.0.0.1:1/d", "mysql://127.0.0.1:1"),
        ("oracle://u:p@db/S", "oracle://db"),
        ("host=db user=u", "tcp://host=db user=u"),
    ] {
        assert_eq!(address(url), at);
    }
}

mod stream {
    use super::*;
    use crate::config::dial::silence::stream::Watched;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// What `ask` makes of a watched connection to a peer that `serves` it.
    fn on_watched<F: Future>(
        serves: fn(TcpStream),
        server: Option<Arc<Server>>,
        ask: impl FnOnce(Watched<tokio::net::TcpStream>) -> F,
    ) -> F::Output {
        let tcp = connected(serves);
        tcp.set_nonblocking(true).expect("nonblocking");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let tcp = tokio::net::TcpStream::from_std(tcp).expect("a stream");
            tokio::time::timeout(NEVER, ask(Watched::tcp(tcp, server)))
                .await
                .expect("the wait ends")
        })
    }

    /// A read of a server that stopped answering ends with a timeout that names it.
    #[test]
    fn a_read_of_a_dead_server_ends() {
        let (server, asked) = server(is_gone);
        let read = on_watched(mute, Some(server), async |mut io| io.read_u8().await);
        let e = read.expect_err("nobody answers");
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
        assert!(e.to_string().starts_with("h:1 stopped answering"), "{e}");
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    /// A driver that flushes while it waits for the answer, and reads once more after the end, is told each time.
    #[test]
    fn a_wait_among_flushes_ends_and_stays_ended() {
        let (server, _) = server(is_gone);
        on_watched(mute, Some(server), async |io| {
            let (mut reads, mut writes) = tokio::io::split(io);
            for _ in 0..2 {
                let busy = async {
                    tokio::time::sleep(PATIENCE.first / 4).await;
                    writes.write_all(b"x").await.expect("written");
                    loop {
                        writes.flush().await.expect("flushed");
                        tokio::time::sleep(PATIENCE.first / 4).await;
                    }
                };
                let read = tokio::select! {
                    read = reads.read_u8() => read,
                    () = busy => Ok(0),
                };
                let e = read.expect_err("nobody answers");
                assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
            }
        });
    }

    /// A write a dead server does not take ends too.
    #[test]
    fn a_write_to_a_dead_server_ends() {
        let (server, _) = server(is_gone);
        let much = vec![0; 64 * 1024 * 1024];
        let written = on_watched(mute, Some(server), async |mut io| io.write_all(&much).await);
        let e = written.expect_err("nobody reads");
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
    }

    /// A statement longer than several patiences is waited for while the server answers others.
    #[test]
    fn a_slow_answer_of_a_live_server_is_waited_for() {
        let (server, asked) = server(|_| Ok(()));
        let read = on_watched(slow, Some(server), async |mut io| io.read_u8().await);
        assert_eq!(read.expect("the answer"), b'x');
        let asked = asked.load(Ordering::SeqCst);
        assert!((1..=3).contains(&asked), "asked {asked} times");
    }

    /// A connection that was idle for long is not taken for silent when it is used again.
    #[test]
    fn an_idle_connection_starts_a_new_wait() {
        fn echo(mut peer: TcpStream) {
            let mut byte = [0; 1];
            while peer.read_exact(&mut byte).is_ok() {
                std::thread::sleep(PATIENCE.first / 4);
                peer.write_all(&byte).expect("sent");
            }
        }
        let (server, asked) = server(|_| Ok(()));
        on_watched(echo, Some(server), async |mut io| {
            for _ in 0..2 {
                io.write_u8(1).await.expect("written");
                assert_eq!(io.read_u8().await.expect("echoed"), 1);
                let idle = tokio::time::timeout(Duration::from_millis(1), io.read_u8());
                assert!(idle.await.is_err());
                tokio::time::sleep(PATIENCE.first * 2).await;
            }
            io.flush().await.expect("flushed");
            io.shutdown().await.expect("shut down");
        });
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }

    /// Without a server nothing is watched.
    #[test]
    fn a_stream_without_a_server_only_waits() {
        let read = on_watched(slow, None, async |mut io| io.read_u8().await);
        assert_eq!(read.expect("the answer"), b'x');
    }
}

mod socket {
    use super::*;
    use crate::config::dial::silence::socket::{watch, watch_connections_to};
    use std::os::fd::AsRawFd as _;

    /// What a blocking read of `tcp` ends with, within [`NEVER`].
    fn read(mut tcp: TcpStream) -> std::io::Result<usize> {
        tcp.set_read_timeout(Some(NEVER)).expect("a limit");
        tcp.read(&mut [0; 8])
    }

    /// A driver's blocked read ends once the server stopped answering, also when the socket is found by its port.
    #[test]
    fn a_blocked_read_of_a_dead_server_ends() {
        for by_port in [false, true] {
            let (server, asked) = server(is_gone);
            let tcp = connected(mute);
            if by_port {
                watch_connections_to(tcp.peer_addr().expect("a peer").port(), &server);
            } else {
                watch(tcp.as_raw_fd(), server);
            }
            assert_eq!(read(tcp).expect("ended"), 0, "by port: {by_port}");
            assert_eq!(asked.load(Ordering::SeqCst), 2);
        }
    }

    /// A slow answer of a live server reaches the driver, and watching a connection twice asks no more often.
    #[test]
    fn a_blocked_read_of_a_live_server_goes_on() {
        let (server, asked) = server(|_| Ok(()));
        let tcp = connected(slow);
        watch(tcp.as_raw_fd(), Arc::clone(&server));
        watch(tcp.as_raw_fd(), server);
        assert_eq!(read(tcp).expect("the answer"), 1);
        let asked = asked.load(Ordering::SeqCst);
        assert!((1..=3).contains(&asked), "asked {asked} times");
    }

    /// Data that waits for a busy driver is not silence, and the watch takes none of it.
    #[test]
    fn unread_data_is_not_silence() {
        let (server, asked) = server(is_gone);
        let tcp = connected(|mut peer| {
            peer.write_all(b"xyz").expect("sent");
            mute(peer);
        });
        watch(tcp.as_raw_fd(), server);
        std::thread::sleep(PATIENCE.first * 4);
        assert_eq!(read(tcp).expect("the data"), 3);
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }

    /// The watch leaves the end of a connection to its driver: the peer sees it at once, and a new socket under the old number is not touched.
    #[test]
    fn a_connection_the_driver_closed_is_forgotten() {
        let (server, asked) = server(is_gone);
        let (tell, told) = std::sync::mpsc::channel();
        let tcp = connected(move |mut peer| {
            tell.send(peer.read(&mut [0; 8]).is_ok()).ok();
        });
        watch(tcp.as_raw_fd(), server);
        std::thread::sleep(PATIENCE.first / 2);
        drop(tcp);
        assert_eq!(told.recv_timeout(NEVER), Ok(true), "the peer saw the end");
        std::thread::sleep(PATIENCE.first * 4);
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }

    /// A number that names no TCP connection is not watched.
    #[test]
    fn a_number_without_a_connection_is_refused() {
        let (server, asked) = server(is_gone);
        let file = std::fs::File::open("/dev/null").expect("a file");
        for fd in [-1, i32::MAX, file.as_raw_fd()] {
            watch(fd, Arc::clone(&server));
        }
        std::thread::sleep(PATIENCE.first * 3);
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }
}
