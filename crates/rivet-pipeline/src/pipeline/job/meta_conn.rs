//! The one source connection a run asks its own questions over.

use crate::error::Result;
use crate::pipeline::sessions::RunSessions;

/// A batch run's one metadata connection: opened at the start, reopened once if it died idle.
pub(crate) struct MetaConn<'a> {
    pub(super) sessions: &'a RunSessions,
    pub(super) cfg: &'a crate::config::SourceConfig,
    pub(super) src: Option<Box<dyn crate::source::Source>>,
    pub(super) failed: Option<anyhow::Error>,
}

impl<'a> MetaConn<'a> {
    /// Connect once for the run; a failed connect leaves it empty rather than failing the run.
    pub(crate) fn open(sessions: &'a RunSessions, cfg: &'a crate::config::SourceConfig) -> Self {
        let (src, failed) = match sessions.open(cfg) {
            Ok(src) => (Some(src), None),
            Err(e) => (None, Some(e)),
        };
        Self {
            sessions,
            cfg,
            src,
            failed,
        }
    }

    /// Why the run's open could not connect, once.
    pub(crate) fn open_failure(&mut self) -> Option<anyhow::Error> {
        self.failed.take()
    }

    /// No connection yet; the first `require` opens one.
    #[cfg(test)]
    pub(crate) fn empty(cfg: &'a crate::config::SourceConfig) -> Self {
        Self {
            sessions: test_sessions(),
            cfg,
            src: None,
            failed: None,
        }
    }

    /// A connection already opened as `src`.
    #[cfg(test)]
    pub(crate) fn holding(
        cfg: &'a crate::config::SourceConfig,
        src: crate::source::catalog::scripted::ScriptedSource,
    ) -> Self {
        Self {
            src: Some(Box::new(src)),
            ..Self::empty(cfg)
        }
    }

    /// The held connection, or a fresh one when the run's open failed.
    pub(crate) fn require(
        &mut self,
    ) -> crate::error::Result<&mut (dyn crate::source::Source + 'static)> {
        let src = match self.src.take() {
            Some(src) => src,
            None => self.sessions.open(self.cfg)?,
        };
        Ok(self.src.insert(src).as_mut())
    }

    /// The engine assembly this connection reopens through.
    pub(crate) fn engines(&self) -> crate::source::engine_interface::Engines {
        self.sessions.engines()
    }

    /// The assembly the run received from the bin.
    pub(crate) fn assembly(&self) -> crate::pipeline::Assembly {
        self.sessions.assembly()
    }

    /// The warehouses of the run's assembly.
    pub(crate) fn warehouses(&self) -> crate::load::target::Warehouses {
        self.assembly().warehouses
    }

    /// The `result` of an export; one that delivered leaves the connection to the next export of the run.
    pub(crate) fn handed_back(self, result: Result<()>) -> Result<()> {
        if let (Ok(()), Some(src)) = (&result, self.src) {
            self.sessions.keep(src);
        }
        result
    }

    /// The connection the rows are read over, the last one the export opens: the held one, or one of the run's.
    pub(crate) fn lend_to_read(&mut self) -> Result<Box<dyn crate::source::Source>> {
        let held = self.src.take();
        let (lent, kept) = seeded!(
            "a-second-connection-for-the-rows",
            (None, held),
            (held, None)
        );
        self.src = kept;
        match lent {
            Some(src) => {
                self.sessions.close_unwanted();
                Ok(src)
            }
            None => self.sessions.open_to_read(self.cfg),
        }
    }

    /// Take back the connection a read has delivered over, unless it cannot be used again.
    pub(crate) fn take_back(&mut self, mut src: Box<dyn crate::source::Source>) {
        if self.src.is_none() && src.renew(false) {
            self.src = Some(src);
        }
    }

    /// The held connection, if the run has one.
    pub(crate) fn get(&mut self) -> Option<&mut (dyn crate::source::Source + 'static)> {
        self.src.as_deref_mut()
    }

    /// Replace the connection with a fresh one (a server or a network may drop an idle one).
    pub(crate) fn reopen(
        &mut self,
    ) -> crate::error::Result<&mut (dyn crate::source::Source + 'static)> {
        self.src = None;
        let fresh = self.engines().create_source(self.cfg)?;
        Ok(self.src.insert(fresh).as_mut())
    }
}

/// The sessions of a test that shares none with another.
#[cfg(test)]
pub(super) fn test_sessions() -> &'static RunSessions {
    Box::leak(Box::new(RunSessions::of_run(
        crate::pipeline::TEST_ASSEMBLY,
        2,
    )))
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::meta_conn::{MetaConn, test_sessions};
    use crate::pipeline::job::test_support::{meta_holding, unreachable_source};

    /// A run whose open could not connect hands the cause on once.
    #[test]
    fn an_open_that_could_not_connect_says_why_once() {
        let source = crate::plan::test_support::test_plan().source;
        let mut meta = MetaConn::open(test_sessions(), &source);
        let said = [meta.open_failure(), meta.open_failure()].map(|cause| cause.is_some());
        assert_eq!(said, [true, false], "the test engine opens no connection");
    }

    /// The rows are read over the held connection, which comes back unless it cannot be used again.
    #[test]
    fn the_rows_are_read_over_the_held_connection() {
        let cfg = unreachable_source();
        for renews in [true, false] {
            let mut src = crate::source::catalog::scripted::ScriptedSource::default();
            src.renew = Box::new(move |_| renews);
            let mut meta = meta_holding(&cfg, src);
            let reader = meta.lend_to_read().unwrap();
            assert!(meta.get().is_none(), "one connection, lent");
            assert!(meta.lend_to_read().is_err(), "nothing listens for another");
            meta.take_back(reader);
            assert_eq!(meta.get().is_some(), renews);
        }
    }

    /// A connection opened while the rows were read is kept over the one that comes back.
    #[test]
    fn a_connection_opened_meanwhile_is_kept() {
        let cfg = unreachable_source();
        let named =
            |n: &str| crate::source::catalog::scripted::ScriptedSource::default().context(n);
        let mut meta = meta_holding(&cfg, named("opened"));
        meta.take_back(Box::new(named("lent")));
        let context = meta.get().and_then(|s| s.server_context());
        assert_eq!(context.as_deref(), Some("opened"));
    }
}
