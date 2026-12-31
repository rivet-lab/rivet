//! A wait for a source or a store that hears nothing: the server is asked over a second connection, and only a server that does not answer that either is given up.

use crate::error::{ConnectCause, Result, connect_failure};
use crate::unreachable::url_host_port;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long a silence is trusted.
#[derive(Clone, Copy)]
struct Patience {
    /// The silence after which the server is asked, and the pause between two questions.
    first: Duration,
    /// The longest silence between two questions to a server that answers them.
    longest: Duration,
}

const PATIENCE: Patience = Patience {
    first: Duration::from_secs(30),
    longest: Duration::from_secs(300),
};

/// How often in a row a server leaves a second connection unanswered before it is given up.
const QUESTIONS: u32 = 2;

/// Keepalive probes, so a firewall keeps the connection of a long query and a lost path is noticed.
const KEEPALIVE: socket2::TcpKeepalive = socket2::TcpKeepalive::new()
    .with_time(Duration::from_secs(30))
    .with_interval(Duration::from_secs(30))
    .with_retries(4);

/// Asks a server over a second connection: `None` when it answered, else how it did not.
type Ask = Box<dyn Fn() -> Option<String> + Send + Sync>;

/// A server this process reads from, and how to ask whether it still answers.
pub struct Server {
    at: String,
    ask: Ask,
    patience: Patience,
    /// When the server was last asked, and whether it answered.
    asked: Mutex<Option<(Instant, bool)>>,
}

/// The servers of this process by address, so its connections share one question.
static SERVERS: Mutex<Option<HashMap<String, Arc<Server>>>> = Mutex::new(None);

impl Server {
    /// The server at `url`, which `dial` opens a connection to and closes it again, naming it by the address it is given.
    pub fn at(url: &str, dial: impl Fn(&str) -> Result<()> + Send + Sync + 'static) -> Arc<Self> {
        let named = address(url);
        Self::asked_by(url, move || silence_of(dial(&named)))
    }

    /// The server at `url`, whose silence `ask` words after a second connection to it.
    pub fn asked_by(
        url: &str,
        ask: impl Fn() -> Option<String> + Send + Sync + 'static,
    ) -> Arc<Self> {
        let mut servers = SERVERS.lock().unwrap_or_else(PoisonError::into_inner);
        let at = host_port(url);
        let fresh = || Arc::new(Self::with(at.clone(), Box::new(ask), PATIENCE));
        let known = servers.get_or_insert_default();
        Arc::clone(known.entry(at.clone()).or_insert_with(fresh))
    }

    /// A server of a test: `ask` is called after silences of milliseconds.
    #[cfg(any(test, feature = "testkit"))]
    pub fn impatient(ask: impl Fn() -> Option<String> + Send + Sync + 'static) -> Arc<Self> {
        let patience = Patience {
            first: Duration::from_millis(200),
            longest: Duration::from_millis(600),
        };
        Arc::new(Self::with("h:1".to_string(), Box::new(ask), patience))
    }

    /// The server at `url`, when a connection to it was watched before.
    pub fn known(url: &str) -> Option<Arc<Self>> {
        let servers = SERVERS.lock().unwrap_or_else(PoisonError::into_inner);
        servers.as_ref()?.get(&host_port(url)).cloned()
    }

    /// A server nobody has asked yet.
    fn with(at: String, ask: Ask, patience: Patience) -> Self {
        Self {
            at,
            ask,
            patience,
            asked: Mutex::new(None),
        }
    }

    /// Whether the server answers a second connection, for a silence that began at `since`; the connections silent when it was asked share the answer, and so do all for one patience once it did answer.
    fn answers(&self, since: Instant) -> bool {
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((at, answered)) = *asked
            && (at >= since || answered && at.elapsed() < self.patience.first)
        {
            return answered;
        }
        let questions = match *asked {
            Some((_, false)) => 1,
            _ => QUESTIONS,
        };
        let at = Instant::now();
        let answered = seeded!(
            "silent-source-waited-for",
            true,
            self.answers_one_of(questions)
        );
        *asked = Some((at, answered));
        answered
    }

    /// Ask until the server answers or has left `questions` unanswered; a refused login is an answer.
    fn answers_one_of(&self, questions: u32) -> bool {
        for question in 1..=questions {
            let Some(silence) = (self.ask)() else {
                return true;
            };
            log::warn!(target: "rivet::connect",
                "{} sends nothing and does not answer a second connection ({question} of {questions}): {silence}", self.at);
            if question < questions {
                std::thread::sleep(self.patience.first);
            }
        }
        false
    }

    /// The silence that lasts before the server is asked: none when it left the last question unanswered.
    fn first_wait(&self) -> Duration {
        let asked = self.asked.try_lock();
        match asked.as_deref() {
            Ok(Some((_, false))) => Duration::ZERO,
            _ => self.patience.first,
        }
    }

    /// The silence to wait for after one of `waited` proved harmless.
    fn next_wait(&self, waited: Duration) -> Duration {
        (waited * 2).clamp(self.patience.first, self.patience.longest)
    }

    /// Ask on a thread of its own and hand the answer to `tell`.
    fn ask_aside(
        self: &Arc<Self>,
        since: Instant,
        tell: impl FnOnce(bool) + Send + 'static,
    ) -> std::io::Result<()> {
        let server = Arc::clone(self);
        std::thread::Builder::new()
            .name("rivet-ask".into())
            .spawn(move || tell(server.answers(since)))
            .map(drop)
    }

    /// The error of a read this server left without an answer.
    fn silent(&self) -> std::io::Error {
        let said = format!("{} stopped answering, also a second connection", self.at);
        std::io::Error::new(std::io::ErrorKind::TimedOut, said)
    }
}

/// The host and the port `url` names.
fn host_port(url: &str) -> String {
    let (host, port) = url_host_port(url);
    format!("{host}:{port}")
}

/// The server's address in `url`, without the login.
pub fn address(url: &str) -> String {
    let (host, port) = url_host_port(url);
    let scheme = url.split_once("://").map_or("tcp", |(scheme, _)| scheme);
    match port.as_str() {
        "" => format!("{scheme}://{host}"),
        port => format!("{scheme}://{host}:{port}"),
    }
}

/// How nobody answered a dial; `None` when it was answered, by a refusal too.
fn silence_of(dialled: Result<()>) -> Option<String> {
    let e = dialled.err()?;
    let cause = connect_failure(&e)?.cause();
    let silent = cause == ConnectCause::NoAnswer || cause == ConnectCause::PortClosed;
    silent.then(|| format!("{e:#}"))
}

pub(crate) mod socket;
pub(crate) mod stream;

#[cfg(test)]
mod tests;
