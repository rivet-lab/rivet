//! A loopback TCP forwarder in front of a stand service: the same server at another address.

use crate::common::runner;
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// (own address, upstream) of every forwarder this process started.
static STARTED: Mutex<Vec<(SocketAddr, SocketAddr)>> = Mutex::new(Vec::new());

/// `url` with a forwarder of this process replaced by its upstream: a reader that is not under test goes to the server itself.
pub fn behind(url: &str) -> String {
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
    sent: Arc<Mutex<Vec<u8>>>,
    answers: Arc<Answers>,
    reworded: Arc<Mutex<Vec<Reworded>>>,
}

/// The bytes of a client's statement and those of the same length the server gets in their place.
type Reworded = (Vec<u8>, Vec<u8>);

/// The bytes of the client seen so far, and the statements changed on their way.
type Tap = (Arc<Mutex<Vec<u8>>>, Arc<Mutex<Vec<Reworded>>>);

/// How much of the upstream's answers a connection gets before the forwarder keeps the rest back.
struct Answers {
    pass: AtomicUsize,
    held: AtomicBool,
    /// The bytes after which the connection is closed.
    budget: AtomicUsize,
}

impl Answers {
    /// Return once a connection that has `carried` bytes may be given them.
    fn wait_for(&self, carried: usize) {
        while carried > self.pass.load(SeqCst) {
            self.held.store(true, SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
}

impl TcpForward {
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
        let sink = sent.clone();
        let answers = Arc::new(Answers {
            pass: AtomicUsize::new(usize::MAX),
            held: AtomicBool::new(false),
            budget: AtomicUsize::new(usize::MAX),
        });
        let gate = answers.clone();
        let reworded = Arc::new(Mutex::new(Vec::new()));
        let words = reworded.clone();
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
                    Some((sink.clone(), words.clone())),
                    None,
                );
                relay(server, client, None, Some(gate.clone()));
            }
        });
        TcpForward {
            addr,
            stop,
            accepted,
            sent,
            answers,
            reworded,
        }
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
}

impl Drop for TcpForward {
    /// Stop accepting: flag the loop and wake it with one connection.
    fn drop(&mut self) {
        self.let_answers_through();
        self.stop.store(true, SeqCst);
        let _ = TcpStream::connect(self.addr);
    }
}

/// Copy `from` into `to` on its own thread as `gate` lets it, recording what it carries into `tap` as the statements beside it are reworded, then close both directions; past the gate's budget the rest is dropped and the connection closed.
fn relay(mut from: TcpStream, mut to: TcpStream, tap: Option<Tap>, gate: Option<Arc<Answers>>) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 16384];
        let mut carried = 0;
        while let Ok(n) = std::io::Read::read(&mut from, &mut buf) {
            let left = gate.as_ref().map_or(usize::MAX, |g| g.budget.load(SeqCst));
            let room = left - carried.min(left);
            if n > room {
                let _ = std::io::Write::write_all(&mut to, &buf[..room]);
                break;
            }
            carried += n;
            if let Some((_, words)) = &tap {
                for (said, instead) in words.lock().expect("the reworded statements").iter() {
                    if let Some(at) = buf[..n].windows(said.len()).position(|w| w == said) {
                        buf[at..at + said.len()].copy_from_slice(instead);
                    }
                }
            }
            if let Some(gate) = &gate {
                gate.wait_for(carried);
            }
            if n == 0 || std::io::Write::write_all(&mut to, &buf[..n]).is_err() {
                break;
            }
            if let Some((tap, _)) = &tap {
                tap.lock().expect("sent bytes").extend_from_slice(&buf[..n]);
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
