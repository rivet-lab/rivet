//! The source connections a run hands from one export to the next, and the server settings it asked for once.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::config::{SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::{
    ColumnDenials, Dial, EngineInterface, Engines, KeptConnections,
};

/// How long a kept connection may lie unused before it has to answer again.
const TRUSTED_FOR: Duration = Duration::from_secs(1);

/// A connection an export has finished with, and since when it lies unused.
struct Kept {
    src: Box<dyn Source>,
    since: Instant,
}

/// Why a run opens another connection while it may keep one that answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Another {
    /// The one before was lost, or its read failed.
    Retry,
    /// A reader that works beside other readers of the same export.
    Worker,
    /// The load sampler, which asks while the readers read.
    Sampler,
}

/// The one owner of a command's connections to its source (ADR-0044): an export takes one, and hands it back when it delivered.
pub struct RunSessions {
    engines: Engines,
    dialers: fn(SourceType) -> &'static dyn Dial,
    /// The exports that have yet to begin: with none, a connection handed back is closed.
    waiting: AtomicUsize,
    kept: Mutex<Vec<Kept>>,
    context: Mutex<Option<String>>,
}

impl std::fmt::Debug for RunSessions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunSessions").finish_non_exhaustive()
    }
}

/// The guarded value, also after another thread panicked over it.
fn locked<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether a connection unused for `idle` has to answer before it is used again.
fn has_to_answer(idle: Duration) -> bool {
    idle > TRUSTED_FOR
}

impl RunSessions {
    /// The sessions of a command, no connection yet. Only the engine assembly has the `dialers`.
    pub fn of_command(engines: Engines, dialers: fn(SourceType) -> &'static dyn Dial) -> Self {
        Self {
            engines,
            dialers,
            waiting: AtomicUsize::new(0),
            kept: Mutex::new(Vec::new()),
            context: Mutex::new(None),
        }
    }

    /// These sessions for a command that asks its source question after question: a connection handed back stays open until they are dropped.
    #[must_use]
    pub fn for_questions(self) -> Self {
        self.expect(seeded!("check-connects-for-each-kind-of-question", 0, 1));
        self
    }

    /// The engine that answers for a source of `source_type`.
    pub fn engine(&self, source_type: SourceType) -> &'static dyn EngineInterface {
        (self.engines.of)(source_type)
    }

    /// Every engine, in `SourceType::ALL` order.
    pub fn every_engine(&self) -> ColumnDenials {
        (self.engines.all)()
    }

    /// The engines that judge a column denial for `config`, when its `columns_from: grants` policy is on.
    pub fn grants_of(&self, config: &SourceConfig) -> Option<ColumnDenials> {
        self.engines.grants_of(config)
    }

    /// `exports` of a run wait for a connection until the answer is dropped.
    pub fn expecting(&self, exports: usize) -> Expected<'_> {
        let before = self.waiting.fetch_add(exports, Ordering::SeqCst);
        Expected { run: self, before }
    }

    /// `more` baselines of a change stream wait to be read like exports.
    pub fn expect(&self, more: usize) {
        self.waiting.fetch_add(more, Ordering::SeqCst);
    }

    /// `exports` of the run wait no more: they begin, or are not run.
    pub fn wait_no_more(&self, exports: usize) {
        let less = |waiting: usize| waiting.checked_sub(exports);
        let left = self
            .waiting
            .try_update(Ordering::SeqCst, Ordering::SeqCst, less);
        if left.is_err() {
            self.waiting.store(0, Ordering::SeqCst);
        }
    }

    /// Whether an export of the run has yet to begin.
    fn some_wait(&self) -> bool {
        self.waiting.load(Ordering::SeqCst) > 0
    }

    /// The connection an export reads its rows over, the last one it opens.
    pub fn open_to_read(&self, cfg: &SourceConfig) -> Result<Box<dyn Source>> {
        let opened = self.open(cfg);
        self.close_unwanted();
        opened
    }

    /// Close the kept connections that no waiting export can take.
    pub fn close_unwanted(&self) {
        if !self.some_wait() {
            self.close_kept();
        }
    }

    /// A kept connection that still answers, or a new one.
    pub fn open(&self, cfg: &SourceConfig) -> Result<Box<dyn Source>> {
        match self.answering() {
            Some(src) => Ok(src),
            None => self.dial(cfg),
        }
    }

    /// A kept connection, or a new one to the `source_type` source at `url`, for a command that has no config yet.
    pub fn open_at(
        &self,
        source_type: SourceType,
        url: &str,
        tls: Option<&TlsConfig>,
    ) -> Result<Box<dyn Source>> {
        match self.answering() {
            Some(src) => Ok(src),
            None => (self.dialers)(source_type).dial(url, tls, None),
        }
    }

    /// What `ask` reads over a kept connection, or a new one, which is kept for the next question once it answered.
    pub fn ask<T>(
        &self,
        cfg: &SourceConfig,
        ask: impl FnOnce(&mut dyn Source) -> Result<T>,
    ) -> Result<T> {
        let mut src = self.open(cfg)?;
        let told = ask(src.as_mut())?;
        self.keep(src);
        Ok(told)
    }

    /// A new connection beside the kept ones, for the reason the caller names.
    pub fn another(&self, cfg: &SourceConfig, _why: Another) -> Result<Box<dyn Source>> {
        self.dial(cfg)
    }

    /// A new connection to the source `cfg` names, its URL resolved.
    fn dial(&self, cfg: &SourceConfig) -> Result<Box<dyn Source>> {
        let url = cfg.resolve_url()?;
        crate::source::warn_if_tls_disabled(cfg);
        (self.dialers)(cfg.source_type).dial(url.expose(), cfg.tls.as_ref(), cfg.mongo.as_ref())
    }

    /// The connections as a change stream asks over them: kept for it until it has asked everything.
    pub fn asked_by_a_stream(&self) -> StreamSessions<'_> {
        self.expect(1);
        StreamSessions {
            run: self,
            asking: AtomicBool::new(true),
        }
    }

    /// A kept connection that still answers.
    fn answering(&self) -> Option<Box<dyn Source>> {
        while let Some(mut kept) = self.last_kept() {
            if !has_to_answer(kept.since.elapsed()) || kept.src.renew(true) {
                return Some(kept.src);
            }
        }
        None
    }

    /// Wait for `baselines` of one stream, which take over its connection `src`; with none to take it stays the stream's.
    pub fn lend_to_baselines(
        &self,
        baselines: usize,
        src: Option<Box<dyn Source>>,
    ) -> Option<Box<dyn Source>> {
        self.expect(baselines);
        if baselines == 0 {
            return src;
        }
        if let Some(src) = src {
            self.keep(src);
        }
        None
    }

    /// Close every kept connection but the last one after `baselines` of one stream, several of which are read at once.
    pub fn close_surplus_of(&self, baselines: usize) {
        if baselines > 1 {
            let last = self.last_kept();
            self.close_kept();
            locked(&self.kept).extend(last);
        }
    }

    /// The connection handed back last, no longer kept.
    fn last_kept(&self) -> Option<Kept> {
        locked(&self.kept).pop()
    }

    /// Keep `src` for the next export, or close it when none waits or `src` cannot be used again.
    pub fn keep(&self, mut src: Box<dyn Source>) {
        let wanted = seeded!(
            "connections-of-its-own-for-every-export",
            false,
            self.some_wait()
        );
        if wanted && src.renew(false) {
            let since = Instant::now();
            locked(&self.kept).push(Kept { src, since });
            self.close_unwanted();
        }
    }

    /// Close every kept connection, before a step that may run for hours without one.
    pub fn close_kept(&self) {
        let closed = std::mem::take(&mut *locked(&self.kept));
        drop(closed);
    }

    /// The source server's settings, asked over `src` until it told them once in the run.
    pub fn server_context(&self, src: &mut dyn Source) -> Option<String> {
        let mut told = locked(&self.context);
        if told.is_none() {
            *told = src.server_context();
        }
        told.clone()
    }
}

/// Sessions whose every engine answers its identity, and refuses every read and every connection.
#[cfg(any(test, feature = "testkit"))]
pub fn no_sessions() -> RunSessions {
    RunSessions::of_command(crate::testkit::TEST_ENGINES, crate::testkit::dialer)
}

/// The exports of a run that wait for a connection: dropped, none of them waits, and what nobody else waits for is closed.
pub struct Expected<'a> {
    run: &'a RunSessions,
    before: usize,
}

impl Drop for Expected<'_> {
    fn drop(&mut self) {
        self.run.waiting.store(self.before, Ordering::SeqCst);
        self.run.close_unwanted();
    }
}

/// The connections of the run while one of its change streams asks over them.
pub struct StreamSessions<'a> {
    run: &'a RunSessions,
    /// Whether the stream may still ask its source something.
    asking: AtomicBool,
}

impl KeptConnections for RunSessions {
    fn take(&self) -> Option<Box<dyn Source>> {
        self.answering()
    }

    fn give(&self, src: Box<dyn Source>) {
        self.keep(src);
    }

    fn asked_all(&self) {
        self.wait_no_more(1);
        self.close_unwanted();
    }
}

impl KeptConnections for StreamSessions<'_> {
    fn take(&self) -> Option<Box<dyn Source>> {
        self.run.answering()
    }

    fn give(&self, src: Box<dyn Source>) {
        self.run.keep(src);
    }

    fn asked_all(&self) {
        if self.asking.swap(false, Ordering::SeqCst) {
            self.run.wait_no_more(1);
            self.run.close_unwanted();
        }
    }
}

impl Drop for StreamSessions<'_> {
    fn drop(&mut self) {
        self.asked_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::config::SourceConfig;
    use crate::sessions::{Kept, RunSessions, TRUSTED_FOR, has_to_answer, no_sessions};
    use crate::source::catalog::scripted::ScriptedSource;
    use crate::source::engine_interface::KeptConnections;

    /// A source nothing listens at, so only a kept connection opens.
    fn unreachable_source() -> SourceConfig {
        serde_yaml_ng::from_str("{ type: postgres, url: 'postgresql://u:p@127.0.0.1:1/d' }")
            .unwrap()
    }

    /// The sessions `exports` exports of a run wait for.
    fn waited_by(exports: usize) -> RunSessions {
        let sessions = no_sessions();
        sessions.expect(exports);
        sessions
    }

    /// A source that answers a renewal with `answers` and counts in `asked` the ones that ask the server.
    fn renewing(answers: bool, asked: &Arc<AtomicUsize>) -> ScriptedSource {
        let asked = asked.clone();
        let mut src = ScriptedSource::default();
        src.renew = Box::new(move |ask| {
            asked.fetch_add(usize::from(ask), Ordering::SeqCst);
            answers
        });
        src
    }

    /// The sessions of a run and a kept connection that was handed back `ago`.
    fn kept_since(ago: Duration, answers: bool, asked: &Arc<AtomicUsize>) -> RunSessions {
        let sessions = waited_by(2);
        sessions.kept.lock().unwrap().push(Kept {
            src: Box::new(renewing(answers, asked)),
            since: Instant::now().checked_sub(ago).unwrap(),
        });
        sessions
    }

    /// A connection handed back is the next one opened, once, and one that gives no fresh session is closed.
    #[test]
    fn a_connection_handed_back_opens_the_next_export_once() {
        let cfg = unreachable_source();
        for (answers, opens) in [(true, true), (false, false)] {
            let asked = Arc::default();
            let sessions = waited_by(2);
            sessions.keep(Box::new(renewing(answers, &asked)));
            assert_eq!(sessions.open(&cfg).is_ok(), opens);
            assert!(sessions.open(&cfg).is_err(), "nothing is kept any more");
            assert_eq!(asked.load(Ordering::SeqCst), 0);
        }
    }

    /// A command that asks question after question gets its connection back each time, until it has asked them all.
    #[test]
    fn questions_are_asked_over_the_connection_handed_back() {
        let asked = Arc::default();
        let sessions = no_sessions().for_questions();
        let kept: &dyn KeptConnections = &sessions;
        assert!(kept.take().is_none());
        kept.give(Box::new(renewing(true, &asked)));
        for _ in 0..2 {
            let src = kept.take().expect("the connection handed back");
            assert!(kept.take().is_none(), "one connection is kept");
            kept.give(src);
        }
        kept.asked_all();
        assert!(kept.take().is_none(), "all is asked");
        kept.give(Box::new(renewing(true, &asked)));
        assert!(kept.take().is_none(), "nothing more is asked");
    }

    /// A connection that lay unused has to answer first, and one its server dropped is not handed out.
    #[test]
    fn a_connection_that_lay_unused_has_to_answer_first() {
        let cfg = unreachable_source();
        for (ago, answers, opens, questions) in [
            (Duration::ZERO, false, true, 0),
            (Duration::from_secs(60), true, true, 1),
            (Duration::from_secs(60), false, false, 1),
        ] {
            let asked = Arc::default();
            let sessions = kept_since(ago, answers, &asked);
            assert_eq!(sessions.open(&cfg).is_ok(), opens, "{ago:?} {answers}");
            assert_eq!(asked.load(Ordering::SeqCst), questions, "{ago:?} {answers}");
        }
        assert!(!has_to_answer(TRUSTED_FOR));
    }

    /// Nothing stays connected once the kept connections are closed.
    #[test]
    fn no_connection_is_left_after_the_close() {
        let sessions = kept_since(Duration::ZERO, true, &Arc::default());
        sessions.close_kept();
        assert!(sessions.open(&unreachable_source()).is_err());
        assert!(format!("{sessions:?}").starts_with("RunSessions"));
    }

    /// The server's settings are asked until they are told, and then not again.
    #[test]
    fn the_server_settings_are_told_once_a_run() {
        let sessions = waited_by(2);
        let mut silent = ScriptedSource::default();
        assert_eq!(sessions.server_context(&mut silent), None);
        for later in ["first", "second"] {
            let mut src = ScriptedSource::default().context(later);
            assert_eq!(sessions.server_context(&mut src).as_deref(), Some("first"));
        }
    }

    /// How many connections of `sessions` lie unused.
    fn unused(sessions: &RunSessions) -> usize {
        sessions.kept.lock().unwrap().len()
    }

    /// Once the last export has its two connections, no other lies unused and none is kept any more.
    #[test]
    fn no_connection_lies_unused_once_every_export_has_begun() {
        let cfg = unreachable_source();
        let sessions = waited_by(2);
        for _ in 0..4 {
            sessions.keep(Box::new(ScriptedSource::default()));
        }
        sessions.wait_no_more(1);
        assert!(sessions.open_to_read(&cfg).is_ok());
        assert_eq!(unused(&sessions), 3, "one export has yet to begin");
        sessions.wait_no_more(1);
        assert!(sessions.open(&cfg).is_ok());
        assert_eq!(unused(&sessions), 2, "its rows are yet to be read");
        assert!(sessions.open_to_read(&cfg).is_ok());
        assert_eq!(unused(&sessions), 0);
        sessions.keep(Box::new(ScriptedSource::default()));
        assert_eq!(unused(&sessions), 0, "no export can take it");
    }

    /// A stream asks over the connections of its run, which stay kept until it has asked everything, and are closed then unless an export waits.
    #[test]
    fn a_stream_keeps_the_connections_until_it_has_asked_everything() {
        for (exports, left) in [(1, 0), (2, 1)] {
            let sessions = waited_by(exports);
            sessions.wait_no_more(1);
            let stream = sessions.asked_by_a_stream();
            assert!(stream.take().is_none());
            stream.give(Box::new(ScriptedSource::default()));
            assert_eq!(unused(&sessions), 1, "the stream may ask again");
            assert!(stream.take().is_some());
            stream.give(Box::new(ScriptedSource::default()));
            stream.asked_all();
            assert_eq!(unused(&sessions), left, "{exports} exports");
            drop(stream);
            sessions.keep(Box::new(ScriptedSource::default()));
            assert_eq!(unused(&sessions), 2 * left, "{exports} exports");
        }
    }

    /// A stream refused before it opened leaves no connection behind.
    #[test]
    fn a_stream_that_never_opened_stops_asking_too() {
        let sessions = waited_by(0);
        let stream = sessions.asked_by_a_stream();
        stream.give(Box::new(ScriptedSource::default()));
        assert_eq!(unused(&sessions), 1);
        drop(stream);
        assert_eq!(unused(&sessions), 0);
    }

    /// Several baselines read at once leave one connection for the stream after them; a single one leaves all as they are.
    #[test]
    fn baselines_read_at_once_leave_one_connection() {
        for (baselines, left) in [(0, 3), (1, 3), (2, 1)] {
            let sessions = waited_by(1);
            for _ in 0..3 {
                sessions.keep(Box::new(ScriptedSource::default()));
            }
            sessions.close_surplus_of(baselines);
            assert_eq!(unused(&sessions), left, "{baselines} baselines");
        }
    }

    /// The connection of a stream goes to its baselines, and stays with a stream that has none.
    #[test]
    fn a_stream_lends_its_connection_to_the_baselines_it_has() {
        for (baselines, stays, kept) in [(0, true, 0), (2, false, 1)] {
            let sessions = waited_by(1);
            let src: Box<dyn crate::source::Source> = Box::new(ScriptedSource::default());
            let left = sessions.lend_to_baselines(baselines, Some(src));
            assert_eq!(left.is_some(), stays, "{baselines} baselines");
            assert_eq!(unused(&sessions), kept, "{baselines} baselines");
            assert!(sessions.lend_to_baselines(baselines, None).is_none());
        }
    }

    /// The baselines of a change stream wait like exports, and one too many that begins changes nothing.
    #[test]
    fn a_baseline_that_waits_keeps_the_connection() {
        let sessions = waited_by(1);
        sessions.wait_no_more(3);
        sessions.keep(Box::new(ScriptedSource::default()));
        assert_eq!(unused(&sessions), 0);
        sessions.expect(2);
        sessions.wait_no_more(1);
        sessions.keep(Box::new(ScriptedSource::default()));
        assert_eq!(unused(&sessions), 1);
    }

    /// What a run waited for is closed when it ends, and the questions of the command around it keep theirs.
    #[test]
    fn a_run_that_ends_waits_for_nothing() {
        for (around, left) in [(0, 0), (1, 1)] {
            let sessions = waited_by(around);
            let run = sessions.expecting(3);
            sessions.keep(Box::new(ScriptedSource::default()));
            sessions.wait_no_more(1);
            assert_eq!(unused(&sessions), 1);
            drop(run);
            assert_eq!(unused(&sessions), left, "{around} around");
        }
    }

    /// A question is asked over the kept connection, which waits for the next one after an answer and not after a refusal.
    #[test]
    fn a_question_hands_its_connection_to_the_next() {
        let (cfg, sessions) = (unreachable_source(), waited_by(1));
        sessions.keep(Box::new(ScriptedSource::default()));
        for _ in 0..2 {
            assert_eq!(sessions.ask(&cfg, |_| Ok(7)).unwrap(), 7);
        }
        let refused = sessions.ask(&cfg, |_| {
            Err::<(), _>(crate::error::coded(
                crate::error::codes::SOURCE_QUERY_FAILED,
                "refused",
            ))
        });
        assert!(refused.is_err());
        assert_eq!(unused(&sessions), 0);
    }

    /// Another connection is a new one, whatever is kept.
    #[test]
    fn another_connection_leaves_the_kept_one() {
        let sessions = waited_by(1);
        sessions.keep(Box::new(ScriptedSource::default()));
        assert!(
            sessions
                .another(&unreachable_source(), crate::sessions::Another::Worker)
                .is_err()
        );
        assert_eq!(unused(&sessions), 1);
    }
}
