//! The session with a PostgreSQL state server: every statement has a bounded wait for a server that stopped answering, and a session the server closed is opened again between units of work.

use crate::config::dial::postgres::Pg as _;
use crate::error::{Result, best_effort, codes};
use crate::secret::Secret;
use anyhow::OrCode as _;
use postgres::Client;
use std::cell::{Cell, RefCell};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

/// How long the session trusts what it cannot see.
#[derive(Clone, Copy)]
struct Patience {
    /// How long a statement runs before the server is asked whether it still answers.
    answer: Duration,
    /// How long an unused session is taken to be open without asking.
    idle: Duration,
}

const PATIENCE: Patience = Patience {
    answer: Duration::from_secs(30),
    idle: Duration::from_secs(1),
};

/// How long an idle connection may take to close.
const CLOSE_WAIT: Duration = Duration::from_secs(1);

type Statement = Box<dyn FnOnce(&mut Client) + Send>;

/// One connection, owned by the thread that waits on it, so a caller can stop waiting.
struct Wire {
    statements: Option<mpsc::Sender<Statement>>,
    ended: mpsc::Receiver<std::convert::Infallible>,
}

/// Why a statement has no answer: its connection's thread ended, or it is still waiting.
enum Silence {
    Gone,
    Waiting,
}

impl Wire {
    /// Dial `url` and start the thread that owns the connection.
    fn dial(url: &Secret) -> Result<Self> {
        let mut client = crate::state::connect_pg_again(url)?;
        let (statements, asked) = mpsc::channel::<Statement>();
        let (ending, ended) = mpsc::channel();
        std::thread::Builder::new()
            .name("rivet-state".into())
            .spawn(move || {
                for statement in asked {
                    statement(&mut client);
                }
                drop(client);
                drop(ending);
            })
            .or_code(&codes::STATE_BACKEND_FAILED)?;
        Ok(Self {
            statements: Some(statements),
            ended,
        })
    }

    /// Send `statement` and hand back where its answer arrives.
    fn send<T: Send + 'static>(
        &self,
        statement: impl FnOnce(&mut Client) -> T + Send + 'static,
    ) -> mpsc::Receiver<T> {
        let (tell, told) = mpsc::sync_channel(1);
        let statement: Statement = Box::new(move |client| {
            best_effort("telling a state answer", tell.send(statement(client)));
        });
        if let Some(statements) = &self.statements {
            best_effort("asking the state", statements.send(statement));
        }
        told
    }
}

impl Drop for Wire {
    /// Close the connection before the caller goes on, unless a statement still holds it.
    fn drop(&mut self) {
        drop(self.statements.take());
        if let Err(RecvTimeoutError::Timeout) = self.ended.recv_timeout(CLOSE_WAIT) {
            log::debug!(target: "rivet::state", "state(pg): a session is left to the statement that holds it");
        }
    }
}

/// The answer that arrives within `longest`.
fn within<T>(told: &mpsc::Receiver<T>, longest: Duration) -> std::result::Result<T, Silence> {
    told.recv_timeout(longest).map_err(|e| match e {
        RecvTimeoutError::Disconnected => Silence::Gone,
        RecvTimeoutError::Timeout => Silence::Waiting,
    })
}

/// A dial that failed, kept so a server that does not answer costs one wait and not one for each statement.
struct Refused {
    cause: anyhow::Error,
    until: Instant,
}

/// The state's session with the PostgreSQL server at `url`.
pub(crate) struct PgSession {
    url: Secret,
    /// The URL without its secrets, for messages.
    named: String,
    patience: Patience,
    wire: RefCell<Option<Wire>>,
    /// When the last statement succeeded, if the last one did.
    answered: Cell<Option<Instant>>,
    refused: RefCell<Option<Refused>>,
}

impl PgSession {
    /// Dial `url`.
    pub(super) fn open(url: &str) -> Result<Self> {
        Self::open_with(url, PATIENCE)
    }

    /// [`Self::open`] with the waits of `patience`.
    fn open_with(url: &str, patience: Patience) -> Result<Self> {
        let named = crate::redact::redact_secrets(url);
        let url = Secret::from(url);
        Ok(Self {
            wire: RefCell::new(Some(Wire::dial(&url)?)),
            url,
            named,
            patience,
            answered: Cell::new(Some(Instant::now())),
            refused: RefCell::default(),
        })
    }

    /// What `statement` answers; `alone` says no unit of work is open, so a session the server closed is opened again first.
    pub(super) fn ask<T: Send + 'static, E: Send + 'static>(
        &self,
        alone: bool,
        statement: impl FnOnce(&mut Client) -> std::result::Result<T, E> + Send + 'static,
    ) -> Result<std::result::Result<T, E>> {
        if alone && seeded!("closed-state-session-stays-closed", false, !self.is_open()?) {
            self.dial_again()?;
        }
        let answer = self.answer_of(statement)?;
        self.answered.set(answer.is_ok().then(Instant::now));
        Ok(answer)
    }

    /// Whether the session is there; one whose last statement failed or is longer ago than its patience is asked.
    pub(super) fn is_open(&self) -> Result<bool> {
        if self.wire.borrow().is_none() {
            return Ok(false);
        }
        let trusted = self
            .answered
            .get()
            .and_then(|at| self.patience.idle.checked_sub(at.elapsed()))
            .is_some();
        Ok(trusted || self.answer_of(|client| client.simple_query("").is_ok())?)
    }

    /// Replace the closed session, or repeat the last refusal while as much time has not passed as it took.
    fn dial_again(&self) -> Result<()> {
        self.wire.replace(None);
        if let Some(refused) = self.refused.borrow().as_ref()
            && refused
                .until
                .checked_duration_since(Instant::now())
                .is_some()
        {
            return Err(crate::error::coded_over(
                codes::STATE_BACKEND_FAILED,
                format!("{:#}", refused.cause),
                &refused.cause,
            ));
        }
        let asked = Instant::now();
        let dialled = Wire::dial(&self.url);
        let took = asked.elapsed();
        match dialled {
            Ok(wire) => {
                log::warn!(target: "rivet::state", "state(pg): the server had closed the session; connected again");
                self.wire.replace(Some(wire));
                self.refused.replace(None);
                Ok(())
            }
            Err(cause) => Err(self.refuse(cause, took)),
        }
    }

    /// Give the session up for `cause`, found after waiting for `took`.
    fn refuse(&self, cause: anyhow::Error, took: Duration) -> anyhow::Error {
        self.wire.replace(None);
        let said =
            crate::error::coded_over(codes::STATE_BACKEND_FAILED, format!("{cause:#}"), &cause);
        self.refused.replace(Some(Refused {
            cause,
            until: Instant::now() + took,
        }));
        said
    }

    /// Send `statement` and wait for its answer as long as the server answers a second connection.
    fn answer_of<T: Send + 'static>(
        &self,
        statement: impl FnOnce(&mut Client) -> T + Send + 'static,
    ) -> Result<T> {
        let told = match self.wire.borrow().as_ref() {
            Some(wire) => wire.send(statement),
            None => return Err(self.lost()),
        };
        let asked = Instant::now();
        loop {
            match within(&told, self.patience.answer) {
                Ok(answer) => return Ok(answer),
                Err(Silence::Gone) => return Err(self.lost()),
                Err(Silence::Waiting) => {
                    let answers = seeded!(
                        "silent-state-server-waited-for",
                        Ok(()),
                        self.server_answers()
                    );
                    if let Err(cause) = answers {
                        return Err(self.refuse(cause, asked.elapsed()));
                    }
                }
            }
        }
    }

    /// Whether the server answers a second connection; a statement that waits on a server that does is slow, not lost.
    fn server_answers(&self) -> Result<()> {
        let probe = Wire::dial(&self.url)?;
        let told = probe.send(|client| client.simple_query("SELECT 1").map(drop));
        match within(&told, self.patience.answer) {
            Ok(answer) => answer.pg_as(&codes::STATE_BACKEND_FAILED),
            Err(_) => Err(self.no_answer()),
        }
    }

    /// The refusal of a server that takes connections and answers no statement.
    fn no_answer(&self) -> anyhow::Error {
        self.unanswered(
            std::io::ErrorKind::TimedOut,
            format!(
                "no answer to a statement within {} s",
                self.patience.answer.as_secs()
            ),
        )
    }

    /// The refusal of a statement whose session ended under its unit of work.
    fn lost(&self) -> anyhow::Error {
        self.unanswered(
            std::io::ErrorKind::ConnectionAborted,
            "the session ended before the unit of work did".to_string(),
        )
    }

    /// The state backend's refusal of a server that gave no answer.
    fn unanswered(&self, kind: std::io::ErrorKind, met: String) -> anyhow::Error {
        let met = std::io::Error::new(kind, met);
        crate::state::state_connect_failed(
            &self.named,
            &crate::config::dial::postgres::state_unanswered(&self.named, &met),
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::config::dial::postgres::Pg as _;
    use crate::error::{Result, codes};
    use crate::secret::Secret;
    use crate::state::pg_session::{Patience, PgSession, Wire};
    use std::cell::Cell;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    /// What the stub server does with a statement that holds the word.
    const CLOSES: &str = "close";
    const LEAVES_AFTER: &str = "bye";
    const FALLS_SILENT: &str = "silent";
    const IS_SLOW: &str = "slow";

    const PATIENCE: Patience = Patience {
        answer: Duration::from_millis(300),
        idle: Duration::ZERO,
    };

    /// One backend message.
    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let len = u32::try_from(body.len() + 4).unwrap();
        [&[tag][..], &len.to_be_bytes(), body].concat()
    }

    /// One frontend message after the startup: its tag and body.
    fn heard(peer: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut head = [0u8; 5];
        peer.read_exact(&mut head).ok()?;
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
        let mut body = vec![0u8; usize::try_from(len).unwrap() - 4];
        peer.read_exact(&mut body).ok()?;
        Some((head[0], body))
    }

    /// Log the client in and answer its simple queries; `silenced` keeps every connection from an answer once one statement asked for it.
    fn serve(mut peer: TcpStream, silenced: &AtomicUsize) {
        let mut head = [0u8; 4];
        if peer.read_exact(&mut head).is_err() {
            return;
        }
        let mut startup = vec![0u8; usize::try_from(u32::from_be_bytes(head)).unwrap() - 4];
        peer.read_exact(&mut startup).unwrap();
        let ready = message(b'Z', b"I");
        let login = [message(b'R', &0u32.to_be_bytes()), ready.clone()].concat();
        peer.write_all(&login).unwrap();
        while let Some((tag, body)) = heard(&mut peer) {
            let said = String::from_utf8_lossy(&body).into_owned();
            if tag != b'Q' || said.contains(CLOSES) {
                return;
            }
            if said.contains(FALLS_SILENT) {
                silenced.fetch_add(1, Ordering::SeqCst);
            }
            if silenced.load(Ordering::SeqCst) > 0 {
                while heard(&mut peer).is_some() {}
                return;
            }
            if said.contains(IS_SLOW) {
                std::thread::sleep(PATIENCE.answer * 3);
            }
            let done = match said.trim_end_matches('\0') {
                "" => message(b'I', b""),
                _ => message(b'C', b"SELECT 0\0"),
            };
            peer.write_all(&[done, ready.clone()].concat()).unwrap();
            if said.contains(LEAVES_AFTER) {
                std::thread::sleep(PATIENCE.answer / 3);
                return;
            }
        }
    }

    /// A stub server: its URL, how often it was dialled, and its silence (0 answers).
    fn stub() -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let listener = crate::test_stub::bind();
        let port = listener.local_addr().unwrap().port();
        let (dialled, silenced) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (counted, shared) = (dialled.clone(), silenced.clone());
        std::thread::spawn(move || {
            for peer in listener.incoming().flatten() {
                counted.fetch_add(1, Ordering::SeqCst);
                let silenced = shared.clone();
                std::thread::spawn(move || serve(peer, &silenced));
            }
        });
        let url = format!("postgresql://u:hidden@127.0.0.1:{port}/db");
        (url, dialled, silenced)
    }

    /// Run `sql` as one statement of the session.
    fn say(session: &PgSession, alone: bool, sql: &'static str) -> Result<()> {
        session
            .ask(alone, move |c| c.batch_execute(sql))?
            .pg_as(&codes::STATE_BACKEND_FAILED)
    }

    /// The code and exit of a refused statement.
    fn refusal(e: &anyhow::Error) -> (Option<&str>, i32) {
        (crate::error::error_code(e), crate::error::classify_exit(e))
    }

    const RETRYABLE: (Option<&str>, i32) = (Some("RIVET_STATE_BACKEND_FAILED"), 2);

    /// A session the server closed is opened again for the next unit of work, and never inside one.
    #[test]
    fn a_closed_session_is_opened_again_between_units_of_work_only() {
        let (url, dialled, _) = stub();
        let session = PgSession::open_with(&url, PATIENCE).unwrap();
        say(&session, true, "SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 1, "an open session is kept");

        assert_eq!(
            refusal(&say(&session, true, "close").unwrap_err()),
            RETRYABLE
        );
        say(&session, true, "SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 2, "dialled again once");

        assert_eq!(
            refusal(&say(&session, false, "close").unwrap_err()),
            RETRYABLE
        );
        assert_eq!(
            refusal(&say(&session, false, "SELECT 1").unwrap_err()),
            RETRYABLE
        );
        assert_eq!(
            dialled.load(Ordering::SeqCst),
            2,
            "a unit of work is not split"
        );
        say(&session, true, "SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 3);
    }

    /// A server that falls silent is given up as retryable, the refusal is repeated without a new wait, and the session heals once the server answers.
    #[test]
    fn a_silent_server_is_given_up_once_and_taken_back_when_it_answers() {
        let (url, dialled, silenced) = stub();
        let session = PgSession::open_with(&url, PATIENCE).unwrap();
        let (tell, told) = mpsc::channel();
        std::thread::spawn(move || {
            let said = say(&session, true, "silent");
            tell.send((session, said)).ok();
        });
        let (session, said) = told
            .recv_timeout(Duration::from_secs(20))
            .expect("a silent server is given up");
        let given_up = said.unwrap_err();
        assert_eq!(refusal(&given_up), RETRYABLE, "{given_up:#}");
        let text = format!("{given_up:#}");
        assert!(
            text.contains("no answer to a statement") && !text.contains("hidden"),
            "{text}"
        );
        let waited = dialled.load(Ordering::SeqCst);
        assert_eq!(waited, 2, "the session and one question to the server");

        let again = say(&session, true, "SELECT 1").unwrap_err();
        assert_eq!(refusal(&again), RETRYABLE);
        assert_eq!(dialled.load(Ordering::SeqCst), waited, "no second wait");

        silenced.store(0, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(20);
        while let Err(e) = say(&session, true, "SELECT 1") {
            assert!(Instant::now() < deadline, "never taken back: {e:#}");
            std::thread::sleep(PATIENCE.answer);
        }
    }

    /// A statement slower than the wait is waited for while the server answers others.
    #[test]
    fn a_slow_statement_of_a_live_server_is_waited_for() {
        let (url, dialled, _) = stub();
        let session = PgSession::open_with(&url, PATIENCE).unwrap();
        say(&session, true, "slow").unwrap();
        assert!(dialled.load(Ordering::SeqCst) > 1, "the server was asked");
    }

    /// A session the server left while it was idle is opened again before a statement is lost on it; one in use is trusted.
    #[test]
    fn an_idle_session_the_server_left_is_noticed_before_its_next_statement() {
        for (idle, noticed) in [(Duration::ZERO, true), (Duration::from_secs(600), false)] {
            let (url, dialled, _) = stub();
            let patience = Patience { idle, ..PATIENCE };
            let session = PgSession::open_with(&url, patience).unwrap();
            say(&session, true, "bye").unwrap();
            std::thread::sleep(PATIENCE.answer);
            assert_eq!(say(&session, true, "SELECT 1").is_ok(), noticed);
            say(&session, true, "SELECT 1").unwrap();
            assert_eq!(dialled.load(Ordering::SeqCst), 2);
        }
    }
    /// A session given up is closed before its owner goes on, so no lock of it outlives the refusal.
    #[test]
    fn a_dropped_session_is_closed_before_its_owner_goes_on() {
        let (url, _, _) = stub();
        let wire = Wire::dial(&Secret::from(url.as_str())).unwrap();
        let (tell, told) = mpsc::channel();
        let answer = wire.send(move |_| {
            std::thread::sleep(PATIENCE.answer);
            tell.send(()).ok();
        });
        drop(wire);
        assert_eq!(told.try_recv(), Ok(()), "the last statement had ended");
        drop(answer);
    }

    /// A state on the stub server at `url`.
    fn state_at(url: &str) -> crate::state::Db {
        crate::state::Db {
            conn: crate::state::StateConn::Postgres(Arc::new(Mutex::new(
                PgSession::open_with(url, PATIENCE).unwrap(),
            ))),
            state_ref: crate::state::StateRef::Postgres(url.into()),
            in_tx: Default::default(),
        }
    }

    /// A repeatable unit of work is begun again once, only when its own session ended, and never inside another unit.
    #[test]
    fn a_repeatable_unit_of_work_outlives_one_lost_session() {
        for (case, within, cuts, fails, runs, done) in [
            ("nothing lost", false, 0, false, 1, true),
            ("one session lost", false, 1, false, 2, true),
            ("two sessions lost", false, 2, false, 2, false),
            ("its own failure", false, 0, true, 1, false),
            ("inside another unit", true, 1, false, 1, false),
        ] {
            let (url, _, _) = stub();
            let (db, ran) = (state_at(&url), Cell::new(0));
            let work = || {
                ran.set(ran.get() + 1);
                db.batch(if ran.get() <= cuts {
                    "close"
                } else {
                    "SELECT 1"
                })?;
                match fails {
                    true => Err(crate::error::coded(codes::STATE_BACKEND_FAILED, "refused")),
                    false => Ok(()),
                }
            };
            let out = match within {
                true => db.transaction(|| db.repeatable(work)),
                false => db.repeatable(work),
            };
            assert_eq!((ran.get(), out.is_ok()), (runs, done), "{case}");
        }
    }

    /// The state opens a closed session again between units of work, and never inside one.
    #[test]
    fn a_unit_of_work_keeps_the_session_it_began_on() {
        let (url, dialled, _) = stub();
        let db = state_at(&url);
        db.batch("close").unwrap_err();
        db.batch("SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 2);
        let cut = db.transaction(|| {
            db.batch("close").unwrap_err();
            db.batch("SELECT 1")
        });
        assert_eq!(refusal(&cut.unwrap_err()), RETRYABLE);
        assert_eq!(dialled.load(Ordering::SeqCst), 2);
        db.batch("SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 3);
    }

    /// A second handle of a store asks over the first one's session, and is inside the unit of work the first began.
    #[test]
    fn a_second_handle_opens_no_connection() {
        let (url, dialled, _) = stub();
        let store = crate::state::StateStore { db: state_at(&url) };
        let other = store.another_handle().unwrap();
        other.db.batch("SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 1);
        let cut = store.db.transaction(|| {
            store.db.batch("close").unwrap_err();
            other.db.batch("SELECT 1")
        });
        assert_eq!(refusal(&cut.unwrap_err()), RETRYABLE);
        drop(store);
        other.db.batch("SELECT 1").unwrap();
        assert_eq!(dialled.load(Ordering::SeqCst), 2);
    }
}
