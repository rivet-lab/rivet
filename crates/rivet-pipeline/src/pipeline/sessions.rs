//! The source connections a run hands from one export to the next, and the server settings it asked for once.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::config::{ExportConfig, SourceConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::Engines;

/// How long a kept connection may lie unused before it has to answer again.
const TRUSTED_FOR: Duration = Duration::from_secs(1);

/// A connection an export has finished with, and since when it lies unused.
struct Kept {
    src: Box<dyn Source>,
    since: Instant,
}

/// The connections of one run to its one source: an export takes one, and hands it back when it delivered.
pub(crate) struct RunSessions {
    engines: Engines,
    /// Whether another export may take what one hands back.
    shared: bool,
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

/// How many tables `exports` read: the baselines of a change stream are read one by one like exports.
pub(crate) fn tables_of<'e>(exports: impl IntoIterator<Item = &'e ExportConfig>) -> usize {
    let tables = |export: &ExportConfig| export.tables.as_ref().map_or(1, Vec::len);
    exports.into_iter().map(tables).sum()
}

impl RunSessions {
    /// The sessions of a run that reads `tables` tables, no connection yet.
    pub(crate) fn of_run(engines: Engines, tables: usize) -> Self {
        Self {
            shared: tables > 1,
            engines,
            kept: Mutex::new(Vec::new()),
            context: Mutex::new(None),
        }
    }

    /// The engine assembly the connections are opened through.
    pub(crate) fn engines(&self) -> Engines {
        self.engines
    }

    /// A kept connection that still answers, or a new one.
    pub(crate) fn open(&self, cfg: &SourceConfig) -> Result<Box<dyn Source>> {
        while let Some(mut kept) = self.last_kept() {
            if !has_to_answer(kept.since.elapsed()) || kept.src.renew(true) {
                return Ok(kept.src);
            }
        }
        self.engines.create_source(cfg)
    }

    /// The connection handed back last, no longer kept.
    fn last_kept(&self) -> Option<Kept> {
        locked(&self.kept).pop()
    }

    /// Keep `src` for the next export, or close it when there is none or `src` cannot be used again.
    pub(crate) fn keep(&self, mut src: Box<dyn Source>) {
        if self.shared && src.renew(false) {
            let since = Instant::now();
            locked(&self.kept).push(Kept { src, since });
        }
    }

    /// Close every kept connection, before a step that may run for hours without one.
    pub(crate) fn close_kept(&self) {
        let closed = std::mem::take(&mut *locked(&self.kept));
        drop(closed);
    }

    /// The source server's settings, asked over `src` until it told them once in the run.
    pub(crate) fn server_context(&self, src: &mut dyn Source) -> Option<String> {
        let mut told = locked(&self.context);
        if told.is_none() {
            *told = src.server_context();
        }
        told.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::source::catalog::scripted::ScriptedSource;

    /// A source nothing listens at, so only a kept connection opens.
    fn unreachable_source() -> SourceConfig {
        crate::plan::test_support::test_plan().source
    }

    /// The sessions of a run and a kept connection that was handed back `ago`.
    fn kept_since(ago: Duration, answers: bool, asked: &Arc<AtomicUsize>) -> RunSessions {
        let sessions = RunSessions::of_run(crate::pipeline::TEST_ENGINES, 2);
        sessions.kept.lock().unwrap().push(Kept {
            src: Box::new(ScriptedSource::default().renewing(answers, asked)),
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
            let sessions = RunSessions::of_run(crate::pipeline::TEST_ENGINES, 2);
            sessions.keep(Box::new(
                ScriptedSource::default().renewing(answers, &asked),
            ));
            assert_eq!(sessions.open(&cfg).is_ok(), opens);
            assert!(sessions.open(&cfg).is_err(), "nothing is kept any more");
            assert_eq!(asked.load(Ordering::SeqCst), 0);
        }
        let alone = RunSessions::of_run(crate::pipeline::TEST_ENGINES, 1);
        alone.keep(Box::new(ScriptedSource::default()));
        assert!(alone.open(&cfg).is_err(), "no other export can take it");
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
        let sessions = RunSessions::of_run(crate::pipeline::TEST_ENGINES, 2);
        let mut silent = ScriptedSource::default();
        assert_eq!(sessions.server_context(&mut silent), None);
        for later in ["first", "second"] {
            let mut src = ScriptedSource::default().context(later);
            assert_eq!(sessions.server_context(&mut src).as_deref(), Some("first"));
        }
    }

    /// An export counts once, a change stream once a table.
    #[test]
    fn a_change_stream_counts_every_table() {
        let config = crate::config::Config::from_yaml(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\n\
             exports:\n  - name: one\n    table: orders\n    mode: full\n\
             \x20   format: parquet\n    destination: {type: local, path: ./a}\n\
             \x20 - name: cdc\n    mode: cdc\n    tables: [orders, items]\n\
             \x20   format: parquet\n    cdc: {checkpoint: /tmp/ck}\n\
             \x20   destination: {type: local, path: ./b}\n",
        )
        .unwrap();
        assert_eq!(tables_of(&config.exports), 3);
    }
}
