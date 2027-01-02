//! A loopback TCP forwarder in front of a stand service: the same server at another address.

use crate::common::runner;
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// (own address, upstream) of every forwarder this process started.
static STARTED: Mutex<Vec<(SocketAddr, SocketAddr)>> = Mutex::new(Vec::new());

/// (host name, plain-HTTP base URL) of every store this process fronts under a DNS name.
static NAMED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// Record that `host` is the plain-HTTP store at `base` for [`behind`].
pub(crate) fn name_a_store(host: &str, base: &str) {
    let mut named = NAMED.lock().expect("the named stores");
    named.push((host.to_string(), base.to_string()));
}

/// `url` with a named store of this process respelled as its plain-HTTP base URL.
fn unnamed(url: &str) -> Option<String> {
    let (_, rest) = url.split_once("://")?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let host = authority.split(':').next()?;
    let named = NAMED.lock().expect("the named stores");
    let (_, base) = named.iter().rev().find(|(name, _)| name == host)?;
    Some(format!("{base}{path}"))
}

/// `url` with a forwarder of this process replaced by its upstream: a reader that is not under test goes to the server itself.
pub fn behind(url: &str) -> String {
    if let Some(plain) = unnamed(url) {
        return plain;
    }
    let started = STARTED.lock().expect("the started forwarders");
    let front = |spelled: &str, addr: &SocketAddr| {
        spelled.split_once("://").is_some_and(|(_, rest)| {
            let authority = rest.split(['/', '?']).next().unwrap_or(rest);
            authority.rsplit('@').next() == Some(addr.to_string().as_str())
        })
    };
    match started.iter().rev().find(|(addr, _)| front(url, addr)) {
        Some((addr, upstream)) => url.replacen(&addr.to_string(), &upstream.to_string(), 1),
        None => url.to_string(),
    }
}

/// Relays every connection accepted on `addr()` to the upstream until dropped.
pub struct TcpForward {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accepted: Arc<AtomicUsize>,
    alive: Arc<Alive>,
    sent: Arc<Mutex<Vec<u8>>>,
    requests: Arc<AtomicUsize>,
    most: Arc<AtomicUsize>,
    answers: Arc<Answers>,
    reworded: Arc<Mutex<Vec<Reworded>>>,
    awaited: Arc<Mutex<Awaited>>,
}

/// The connections open now, and the most that ever were at once.
#[derive(Default)]
struct Alive {
    now: AtomicUsize,
    most: AtomicUsize,
}

/// One open connection, counted until its client closes it.
struct OneAlive(Arc<Alive>);

impl OneAlive {
    /// Count one more connection.
    fn of(alive: &Arc<Alive>) -> Arc<Self> {
        let now = alive.now.fetch_add(1, SeqCst) + 1;
        alive.most.fetch_max(now, SeqCst);
        Arc::new(Self(alive.clone()))
    }
}

impl Drop for OneAlive {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, SeqCst);
    }
}

/// The request a forwarder keeps back before the server sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Awaited {
    /// None is kept back.
    No,
    /// The one after so many more.
    After(usize),
    /// It is here and waits.
    Here,
}

/// The bytes of a client's statement and those of the same length the server gets in their place.
type Reworded = (Vec<u8>, Vec<u8>);

/// How much of the upstream's answers a connection gets before the forwarder keeps the rest back.
struct Answers {
    pass: AtomicUsize,
    held: AtomicBool,
    /// The bytes after which the connection is closed.
    budget: AtomicUsize,
    /// The bytes still let through over all connections.
    left: AtomicUsize,
    /// Every answer is kept back while this holds.
    hold: Mutex<Option<Hold>>,
}

/// Whether the answers are kept back now.
type Hold = Arc<dyn Fn() -> bool + Send + Sync>;

/// What a relay of requests records of them, how many bytes it carries in all, and the statements it changes.
#[derive(Clone)]
struct Tap {
    sent: Arc<Mutex<Vec<u8>>>,
    requests: Arc<AtomicUsize>,
    most: Arc<AtomicUsize>,
    reworded: Arc<Mutex<Vec<Reworded>>>,
    awaited: Arc<Mutex<Awaited>>,
    /// The connection this tap listens to, counted while it is open.
    _open: Option<Arc<OneAlive>>,
}

impl Tap {
    /// Count a request down, and return once it may go to the server.
    fn wait_its_turn(&self) {
        let here = {
            let mut awaited = self.awaited.lock().expect("the awaited request");
            *awaited = match *awaited {
                Awaited::After(0) => Awaited::Here,
                Awaited::After(more) => Awaited::After(more - 1),
                Awaited::No | Awaited::Here => return,
            };
            *awaited == Awaited::Here
        };
        while here && *self.awaited.lock().expect("the awaited request") == Awaited::Here {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    /// Put the changed statements into `bytes`, record them, and answer how many of them go upstream.
    fn take(&self, bytes: &mut [u8]) -> usize {
        self.requests.fetch_add(1, SeqCst);
        for (said, instead) in self
            .reworded
            .lock()
            .expect("the reworded statements")
            .iter()
        {
            if let Some(at) = bytes.windows(said.len()).position(|w| w == said) {
                bytes[at..at + said.len()].copy_from_slice(instead);
            }
        }
        let mut sent = self.sent.lock().expect("sent bytes");
        let most = self.most.load(SeqCst);
        let pass = bytes.len().min(most - sent.len().min(most));
        sent.extend_from_slice(&bytes[..pass]);
        pass
    }
}

impl Answers {
    /// How many of `n` more bytes a connection that has `carried` bytes is given; they are taken off what is left.
    fn grant(&self, carried: usize, n: usize) -> usize {
        let budget = self.budget.load(SeqCst);
        let pass = n.min(budget - carried.min(budget));
        let spend = |left: usize| (left != usize::MAX).then(|| left - pass.min(left));
        let left = self.left.try_update(SeqCst, SeqCst, spend);
        pass.min(left.unwrap_or(usize::MAX))
    }

    /// Return once a connection that has `carried` bytes may be given them.
    fn wait_for(&self, carried: usize) {
        while carried > self.pass.load(SeqCst) {
            self.held.store(true, SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        while self.keeps_back() {
            self.held.store(true, SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    /// Whether the condition of [`TcpForward::hold_reads_once`] holds now.
    fn keeps_back(&self) -> bool {
        let hold = self.hold.lock().expect("the hold").clone();
        hold.is_some_and(|holds| holds())
    }
}

/// What a connection carries before [`TcpForward::hold_mid_read`] keeps the rest back: more than any catalog answer, less than the rows of a megabyte.
pub const MID_READ: usize = 256 * 1024;

/// What a held connection gets when the action beside it waits for a lock of the read.
const MORE_BYTES: usize = 64 * 1024;

/// The source reads of a run, kept back from the moment it has delivered a part: the run cannot read on until the cell lets it.
pub struct HeldReads<'a> {
    front: &'a TcpForward,
    allowed: Arc<AtomicUsize>,
}

impl HeldReads<'_> {
    /// Whether the run waits for a read that is kept back.
    pub fn reached(&self) -> bool {
        self.front.holds_an_answer()
    }

    /// Do `act` while the reads are kept back, then let them through. An `act` that waits for a lock of the held read itself gets one more part of the run every three seconds.
    pub fn during<T>(&self, act: impl FnOnce() -> T) -> T {
        let (acting, answered) = std::sync::mpsc::channel::<()>();
        let step = std::time::Duration::from_secs(3);
        std::thread::scope(|threads| {
            threads.spawn(move || {
                while answered.recv_timeout(step) == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                {
                    self.allowed.fetch_add(1, SeqCst);
                    let more = |bytes: usize| bytes.checked_add(MORE_BYTES);
                    let _ = self.front.answers.pass.try_update(SeqCst, SeqCst, more);
                }
            });
            let acted = act();
            drop(acting);
            self.front.let_answers_through();
            acted
        })
    }
}

impl TcpForward {
    /// Keep back every answer once `parts` has counted a part (it is not asked again before one more is allowed), so a run behind this forwarder stands still at its next read.
    pub fn hold_reads_once(
        &self,
        parts: impl Fn() -> usize + Send + Sync + 'static,
    ) -> HeldReads<'_> {
        let allowed = Arc::new(AtomicUsize::new(1));
        let most = allowed.clone();
        self.answers.held.store(false, SeqCst);
        let (one_at_a_time, seen) = (Mutex::new(()), AtomicUsize::new(0));
        *self.answers.hold.lock().expect("the hold") = Some(Arc::new(move || {
            let _counts = one_at_a_time.lock().expect("the count of parts");
            let wanted = most.load(SeqCst);
            if seen.load(SeqCst) < wanted {
                seen.fetch_max(parts(), SeqCst);
            }
            seen.load(SeqCst) >= wanted
        }));
        HeldReads {
            front: self,
            allowed,
        }
    }

    /// [`TcpForward::hold_reads_once`], and in the middle of the first part as well once a connection has carried [`MID_READ`] bytes: a run that writes one part at its end has read rows and has more to read.
    pub fn hold_mid_read(
        &self,
        parts: impl Fn() -> usize + Send + Sync + 'static,
    ) -> HeldReads<'_> {
        let held = self.hold_reads_once(parts);
        self.hold_answers_after(MID_READ);
        held
    }

    /// Close each connection once the server has sent `bytes` on it.
    pub fn cut_after(&self, bytes: u64) {
        self.answers
            .budget
            .store(usize::try_from(bytes).expect("a byte budget"), SeqCst);
    }

    /// Relay without a budget again.
    pub fn lift(&self) {
        self.answers.budget.store(usize::MAX, SeqCst);
    }

    /// `url` with its `host:port` replaced by this forwarder's address.
    pub fn respell(&self, url: &str) -> String {
        let (scheme, rest) = url.split_once("://").expect("a URL with a scheme");
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        let at = authority
            .rsplit_once('@')
            .map_or(String::new(), |(u, _)| format!("{u}@"));
        format!("{scheme}://{at}{}{tail}", self.addr)
    }

    /// Listen on 127.0.0.1 at a free port and relay to `upstream`.
    pub fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind the forwarder");
        Self::on(listener, upstream)
    }

    /// Relay what `listener` takes to `upstream`.
    pub fn on(listener: TcpListener, upstream: SocketAddr) -> Self {
        let addr = listener.local_addr().expect("forwarder address");
        STARTED
            .lock()
            .expect("the started forwarders")
            .push((addr, upstream));
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = accepted.clone();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(usize::MAX));
        let reworded = Arc::new(Mutex::new(Vec::new()));
        let awaited = Arc::new(Mutex::new(Awaited::No));
        let tap = Tap {
            awaited: awaited.clone(),
            sent: sent.clone(),
            requests: requests.clone(),
            most: most.clone(),
            reworded: reworded.clone(),
            _open: None,
        };
        let alive = Arc::<Alive>::default();
        let opened = alive.clone();
        let answers = Arc::new(Answers {
            pass: AtomicUsize::new(usize::MAX),
            held: AtomicBool::new(false),
            budget: AtomicUsize::new(usize::MAX),
            left: AtomicUsize::new(usize::MAX),
            hold: Mutex::new(None),
        });
        let gate = answers.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                if stopped.load(SeqCst) {
                    break;
                }
                counted.fetch_add(1, SeqCst);
                let Ok(server) = TcpStream::connect(upstream) else {
                    continue;
                };
                relay(
                    client.try_clone().expect("clone"),
                    server.try_clone().expect("clone"),
                    Some(Tap {
                        _open: Some(OneAlive::of(&opened)),
                        ..tap.clone()
                    }),
                    None,
                );
                relay(server, client, None, Some(gate.clone()));
            }
        });
        TcpForward {
            addr,
            stop,
            accepted,
            alive,
            sent,
            requests,
            most,
            answers,
            reworded,
            awaited,
        }
    }

    /// Keep back the request that follows `passed` more, until [`TcpForward::let_the_request_through`].
    pub fn hold_the_request_after(&self, passed: usize) {
        *self.awaited.lock().expect("the awaited request") = Awaited::After(passed);
    }

    /// Whether the request of [`TcpForward::hold_the_request_after`] has come and waits.
    pub fn holds_the_request(&self) -> bool {
        *self.awaited.lock().expect("the awaited request") == Awaited::Here
    }

    /// Give the server the request that waits, and every later one at once.
    pub fn let_the_request_through(&self) {
        *self.awaited.lock().expect("the awaited request") = Awaited::No;
    }

    /// Bring `most` more bytes back from the upstream over all connections, until [`TcpForward::heal`]: the reply that carries the last of them is cut there.
    pub fn cut_replies_after(&self, most: usize) {
        self.answers.left.store(most, SeqCst);
    }

    /// Take `most` bytes upstream over all connections, until [`TcpForward::heal`]: the request that carries the last of them is cut there.
    pub fn cut_requests_after(&self, most: usize) {
        self.most.store(most, SeqCst);
    }

    /// The bytes of replies still let through under [`TcpForward::cut_replies_after`].
    pub fn replies_left(&self) -> usize {
        self.answers.left.load(SeqCst)
    }

    /// The bytes sent upstream so far.
    pub fn sent_bytes(&self) -> usize {
        self.sent.lock().expect("sent bytes").len()
    }

    /// The pieces clients sent upstream so far, one for each short request.
    pub fn requests(&self) -> usize {
        self.requests.load(SeqCst)
    }

    /// Relay without a limit over all connections again.
    pub fn heal(&self) {
        self.cut_requests_after(usize::MAX);
        self.cut_replies_after(usize::MAX);
    }

    /// Keep back what the upstream answers on a connection past its first `bytes`, until [`TcpForward::let_answers_through`].
    pub fn hold_answers_after(&self, bytes: usize) {
        self.answers.pass.store(bytes, SeqCst);
    }

    /// Give the server `other`, padded with spaces, where a client sends the longer `statement` in clear text.
    pub fn reword(&self, statement: &str, other: &str) {
        assert!(other.len() <= statement.len(), "{other} is the longer text");
        let other = format!("{other:<width$}", width = statement.len());
        self.reworded
            .lock()
            .expect("the reworded statements")
            .push((statement.into(), other.into()));
    }

    /// Give the server each later statement as its client sends it.
    pub fn stop_rewording(&self) {
        self.reworded
            .lock()
            .expect("the reworded statements")
            .clear();
    }

    /// Whether an answer has been kept back.
    pub fn holds_an_answer(&self) -> bool {
        self.answers.held.load(SeqCst)
    }

    /// Pass on what was kept back and every later answer.
    pub fn let_answers_through(&self) {
        self.answers.pass.store(usize::MAX, SeqCst);
        *self.answers.hold.lock().expect("the hold") = None;
    }

    /// Refuse every later connection; those taken so far stay as they are.
    pub fn refuse_new_connections(&self) {
        self.stop.store(true, SeqCst);
        drop(TcpStream::connect(self.addr));
        while TcpStream::connect(self.addr).is_ok() {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// The times `needle` was sent upstream in clear text, as ASCII or UTF-16LE.
    pub fn sent_count(&self, needle: &str) -> usize {
        let sent = self.sent.lock().expect("sent bytes");
        let wide: Vec<u8> = needle.encode_utf16().flat_map(u16::to_le_bytes).collect();
        [needle.as_bytes(), wide.as_slice()]
            .iter()
            .map(|n| sent.windows(n.len()).filter(|w| w == n).count())
            .sum()
    }

    /// The connections this forwarder has accepted so far.
    pub fn accepted(&self) -> usize {
        self.accepted.load(SeqCst)
    }

    /// The most connections that were open at once so far.
    pub fn most_at_once(&self) -> usize {
        self.alive.most.load(SeqCst)
    }
}

impl Drop for TcpForward {
    /// Stop accepting: flag the loop and wake it with one connection.
    fn drop(&mut self) {
        self.let_the_request_through();
        self.let_answers_through();
        self.stop.store(true, SeqCst);
        let _ = TcpStream::connect(self.addr);
    }
}

/// Copy `from` into `to` on its own thread as `gate` lets it, recording what it carries into `tap`, then close both directions; past the gate's budget the rest is dropped and the connection closed.
fn relay(mut from: TcpStream, mut to: TcpStream, tap: Option<Tap>, gate: Option<Arc<Answers>>) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 16384];
        let mut carried = 0;
        while let Ok(n) = std::io::Read::read(&mut from, &mut buf) {
            let mut pass = n;
            if let Some(gate) = &gate {
                pass = gate.grant(carried, n);
                carried += pass;
                gate.wait_for(carried);
            }
            if let Some(tap) = &tap {
                if n > 0 {
                    tap.wait_its_turn();
                }
                pass = tap.take(&mut buf[..n]);
            }
            if n == 0 || std::io::Write::write_all(&mut to, &buf[..pass]).is_err() || pass < n {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Both);
        let _ = from.shutdown(Shutdown::Both);
    });
}

/// Source connections one `rivet run --config cfg` opens through `forward`; its exit is asserted, and nothing but the run is counted.
pub fn connections_opened_by_run(forward: &TcpForward, cfg: &std::path::Path) -> usize {
    let before = forward.accepted();
    let (_, out) = runner::output_of(&mut runner::rivet_command(
        &["run", "--config", cfg.to_str().unwrap()],
        &[],
    ));
    let opened = forward.accepted() - before;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    opened
}

/// `url` with its `host:port` replaced by a forwarder to it on another loopback port: the same server under another source key.
pub fn respelled_source(url: &str) -> (TcpForward, String) {
    let (_, rest) = url.split_once("://").expect("a URL with a scheme");
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..end];
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let upstream = host_port
        .to_socket_addrs()
        .expect("the URL names host:port")
        .next()
        .expect("the host resolves");
    let forward = TcpForward::start(upstream);
    let respelled = forward.respell(url);
    (forward, respelled)
}

/// A forwarder's URL reads back as its server's, path kept; any other URL stays.
#[test]
fn a_url_through_a_forwarder_leads_back_to_its_server() {
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let url = format!("scheme://{}/db?a=b", server.local_addr().unwrap());
    let (_forward, through) = respelled_source(&url);
    assert_ne!(through, url);
    assert_eq!(behind(&through), url);
    assert_eq!(behind(&url), url);
}

/// A front of an object store that takes every write and, once an object named by `object` is written, answers a read of it with 403 until [`StoreFront::allow_reads`].
pub struct StoreFront {
    addr: SocketAddr,
    denies: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
}

impl StoreFront {
    /// Listen on a free loopback port in front of the store at `endpoint`, withholding the objects whose name holds `object`.
    pub fn start(endpoint: &str, object: &'static str) -> Self {
        let (_, rest) = endpoint.split_once("://").expect("an endpoint URL");
        let upstream: SocketAddr = rest
            .split('/')
            .next()
            .and_then(|at| at.parse().ok())
            .expect("a loopback ip:port");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind the front");
        let front = StoreFront {
            addr: listener.local_addr().expect("the front's address"),
            denies: Arc::new(AtomicBool::new(true)),
            refused: Arc::default(),
        };
        STARTED
            .lock()
            .expect("the started forwarders")
            .push((front.addr, upstream));
        let (denies, refused) = (front.denies.clone(), front.refused.clone());
        let written = Arc::new(AtomicBool::new(false));
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let Ok(server) = TcpStream::connect(upstream) else {
                    continue;
                };
                relay(
                    server.try_clone().expect("clone"),
                    client.try_clone().expect("clone"),
                    None,
                    None,
                );
                let (denies, refused, written) = (denies.clone(), refused.clone(), written.clone());
                std::thread::spawn(move || {
                    pass_requests(client, server, (object, &written), || {
                        let deny = denies.load(SeqCst);
                        refused.fetch_add(usize::from(deny), SeqCst);
                        deny
                    });
                });
            }
        });
        front
    }

    /// `endpoint` with its `host:port` replaced by this front's address.
    pub fn respell(&self, endpoint: &str) -> String {
        let (scheme, rest) = endpoint.split_once("://").expect("an endpoint URL");
        let path = rest.find('/').map_or("", |at| &rest[at..]);
        format!("{scheme}://{}{path}", self.addr)
    }

    /// The store refuses the reads again.
    pub fn withhold_reads(&self) {
        self.denies.store(true, SeqCst);
    }

    /// The store answers every read from now on.
    pub fn allow_reads(&self) {
        self.denies.store(false, SeqCst);
    }

    /// How many reads of a withheld object were refused.
    pub fn refused(&self) -> usize {
        self.refused.load(SeqCst)
    }
}

/// Copy the requests of `client` to `server`; a read of a written `object` that `deny` refuses is answered 403 instead.
fn pass_requests(
    mut client: TcpStream,
    mut server: TcpStream,
    (object, written): (&str, &AtomicBool),
    deny: impl Fn() -> bool,
) {
    let mut buf = vec![0u8; 65536];
    while let Ok(n) = std::io::Read::read(&mut client, &mut buf) {
        let line = buf[..n].split(|b| *b == b'\r').next().unwrap_or_default();
        let line = String::from_utf8_lossy(line);
        if line.contains(object) {
            if line.starts_with("PUT ") || line.starts_with("POST ") {
                written.store(true, SeqCst);
            } else if (line.starts_with("GET ") || line.starts_with("HEAD "))
                && written.load(SeqCst)
                && deny()
            {
                let no =
                    b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                let _ = std::io::Write::write_all(&mut client, no);
                break;
            }
        }
        if n == 0 || std::io::Write::write_all(&mut server, &buf[..n]).is_err() {
            break;
        }
    }
    let _ = client.shutdown(Shutdown::Both);
    let _ = server.shutdown(Shutdown::Both);
}
