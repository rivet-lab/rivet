//! The watch of a connection a blocking driver keeps to itself: one thread looks at the sockets and ends the one whose server stopped answering.

use crate::config::dial::silence::{KEEPALIVE, Server};
use socket2::SockRef;
use std::mem::MaybeUninit;
use std::net::{Shutdown, SocketAddr};
use std::os::fd::{BorrowedFd, RawFd};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

/// How often the sockets are looked at.
const LOOK: Duration = Duration::from_millis(100);

/// What the system tells of a TCP connection.
#[cfg(target_os = "linux")]
type Told = libc::tcp_info;
#[cfg(target_os = "macos")]
type Told = libc::tcp_connection_info;

/// The bytes `socket` has received since it was opened; a system that does not count them tells 0.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[expect(
    unsafe_code,
    reason = "no safe call asks the system for its counters of a connection"
)]
fn received(socket: &SockRef<'_>) -> u64 {
    use std::os::fd::AsRawFd as _;
    #[cfg(target_os = "linux")]
    let asked = libc::TCP_INFO;
    #[cfg(target_os = "macos")]
    let asked = libc::TCP_CONNECTION_INFO;
    let mut told = MaybeUninit::<Told>::zeroed();
    let mut size = libc::socklen_t::try_from(size_of::<Told>()).unwrap_or(0);
    // SAFETY: the call writes at most `size` bytes into `told`, whose size that is.
    let failed = unsafe {
        let to = told.as_mut_ptr().cast();
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            asked,
            to,
            &raw mut size,
        )
    };
    if failed != 0 {
        return 0;
    }
    // SAFETY: zeroed above, and every field is a plain number, for which zeros and what the system wrote are values.
    let told = unsafe { told.assume_init() };
    #[cfg(target_os = "linux")]
    return told.tcpi_bytes_received;
    #[cfg(target_os = "macos")]
    return told.tcpi_rxbytes;
}

/// Nothing is asked of a system whose counters rivet does not know.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn received(_socket: &SockRef<'_>) -> u64 {
    0
}

/// A driver's TCP connection, known by its descriptor and both its ends; the driver may close it at any time.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Connection {
    fd: RawFd,
    ends: (SocketAddr, SocketAddr),
}

/// What `look` finds on the socket `fd` names now; `None` when it names no open socket.
#[expect(
    unsafe_code,
    reason = "the driver keeps its socket and gives out its number alone"
)]
fn on_socket<T>(fd: RawFd, look: impl FnOnce(&SockRef<'_>) -> T) -> Option<T> {
    if fd < 0 {
        return None;
    }
    // SAFETY: the number is not -1 and is only handed to socket calls, which refuse one that names no open socket.
    let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
    let socket = SockRef::from(&borrowed);
    socket.peer_addr().is_ok().then(|| look(&socket))
}

impl Connection {
    /// The TCP connection behind `fd`.
    fn of(fd: RawFd) -> Option<Self> {
        let ends = on_socket(fd, |socket| {
            let ours = socket.local_addr().ok()?.as_socket()?;
            Some((ours, socket.peer_addr().ok()?.as_socket()?))
        })??;
        Some(Self { fd, ends })
    }

    /// What `look` finds, unless the descriptor was closed or names another connection by now.
    fn look<T>(self, look: impl FnOnce(&SockRef<'_>) -> T) -> Option<T> {
        (Self::of(self.fd) == Some(self)).then(|| on_socket(self.fd, look))?
    }

    /// Whether the driver waits on an open connection with nothing to read; `None` once the connection is over.
    fn is_quiet(self) -> Option<bool> {
        let waits = libc::MSG_PEEK | libc::MSG_DONTWAIT;
        let mut byte = [MaybeUninit::uninit()];
        match self.look(|socket| socket.recv_with_flags(&mut byte, waits))? {
            Ok(0) => None,
            Ok(_) => Some(false),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Some(true),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => Some(false),
            Err(_) => None,
        }
    }
}

/// One watched connection.
struct Entry {
    connection: Connection,
    server: Arc<Server>,
    quiet_since: Instant,
    patience: Duration,
    asked: Option<Receiver<bool>>,
    /// The bytes the connection had received at the last look.
    received: u64,
}

impl Entry {
    /// Start over: the server was heard, or the wait begins.
    fn heard(&mut self) {
        self.quiet_since = Instant::now();
        self.patience = self.server.patience.first;
        self.asked = None;
    }

    /// Whether data came in since the last look, also when the driver has read it by now.
    fn was_sent_data(&mut self) -> bool {
        let received = self.connection.look(received).unwrap_or(self.received);
        received != std::mem::replace(&mut self.received, received)
    }

    /// Look at the connection once; `false` once there is nothing left to watch.
    fn is_watched(&mut self) -> bool {
        let Some(quiet) = self.connection.is_quiet() else {
            return false;
        };
        if self.was_sent_data() || !quiet {
            self.heard();
            return true;
        }
        let Some(asked) = &self.asked else {
            if self.quiet_since.elapsed() >= self.patience {
                let (tell, told) = mpsc::channel();
                let asking = self.server.ask_aside(self.quiet_since, move |answered| {
                    crate::error::best_effort("telling the answer", tell.send(answered));
                });
                crate::error::best_effort("asking a silent server", asking);
                self.asked = Some(told);
            }
            return true;
        };
        match asked.try_recv() {
            Err(TryRecvError::Empty) => true,
            Ok(false) => {
                log::warn!(target: "rivet::connect", "{}", self.server.silent());
                let ended = self
                    .connection
                    .look(|socket| socket.shutdown(Shutdown::Both));
                crate::error::best_effort("ending a silent connection", ended.unwrap_or(Ok(())));
                false
            }
            Ok(true) | Err(TryRecvError::Disconnected) => {
                self.asked = None;
                self.quiet_since = Instant::now();
                self.patience = self.server.next_wait(self.patience);
                true
            }
        }
    }
}

/// Look at every connection until the process ends; without one, wait for the next.
fn look_after(told: &Receiver<Entry>) {
    let mut watched: Vec<Entry> = Vec::new();
    loop {
        let new = match watched.is_empty() {
            true => told.recv().map_err(|_ended| RecvTimeoutError::Disconnected),
            false => told.recv_timeout(LOOK),
        };
        match new {
            Ok(new)
                if watched
                    .iter()
                    .any(|entry| entry.connection == new.connection) => {}
            Ok(new) => watched.push(new),
            Err(RecvTimeoutError::Timeout) => watched.retain_mut(Entry::is_watched),
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// Where a connection to watch is told.
static WATCH: LazyLock<Sender<Entry>> = LazyLock::new(|| {
    let (tell, told) = mpsc::channel();
    let looking = std::thread::Builder::new()
        .name("rivet-watch".into())
        .spawn(move || look_after(&told));
    crate::error::best_effort("starting the watch of the connections", looking.map(drop));
    tell
});

/// Keep the connection behind `fd` alive and end it once `server` stops answering.
pub fn watch(fd: RawFd, server: Arc<Server>) {
    let Some(connection) = Connection::of(fd) else {
        return;
    };
    let kept = connection.look(|socket| socket.set_tcp_keepalive(&KEEPALIVE));
    crate::error::best_effort("setting keepalive", kept.unwrap_or(Ok(())));
    let entry = Entry {
        connection,
        quiet_since: Instant::now(),
        patience: server.patience.first,
        server,
        asked: None,
        received: 0,
    };
    crate::error::best_effort("watching a connection", WATCH.send(entry));
}

/// [`watch`] every connection of this process to `port`, for a driver that does not give out its socket.
pub fn watch_connections_to(port: u16, server: &Arc<Server>) {
    let open = std::fs::read_dir("/dev/fd").into_iter().flatten().flatten();
    let numbers = open.filter_map(|entry| entry.file_name().to_str()?.parse().ok());
    for connection in numbers
        .collect::<Vec<RawFd>>()
        .into_iter()
        .filter_map(Connection::of)
    {
        if connection.ends.1.port() == port {
            watch(connection.fd, Arc::clone(server));
        }
    }
}
