//! One run's sources reused between its units: a unit takes an idle source or opens one, and hands it back only when it finished cleanly.

use crate::config::SourceConfig;
use crate::error::Result;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;

/// The sources of one run's units: idle ones handed back by clean units, and how to open another under the run's pin.
pub(crate) struct IdleSources<'p> {
    open: Box<dyn Fn() -> Result<Box<dyn Source>> + Send + Sync + 'p>,
    pin: Option<(&'p str, String)>,
    idle: std::sync::Mutex<Vec<Box<dyn Source>>>,
}

impl<'p> IdleSources<'p> {
    /// Unpinned sources of `cfg`.
    pub(crate) fn of(cfg: &'p SourceConfig) -> Self {
        Self::opened_by(move || crate::source::create_source(cfg), None)
    }

    /// Sources `open` opens, each read under `pin` when one is given.
    pub(crate) fn opened_by(
        open: impl Fn() -> Result<Box<dyn Source>> + Send + Sync + 'p,
        pin: Option<(&'p str, String)>,
    ) -> Self {
        Self {
            open: Box::new(open),
            pin,
            idle: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// A source a clean unit handed back, else a fresh one.
    pub(crate) fn take(&self) -> Result<Box<dyn Source>> {
        let idle = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop();
        match idle {
            Some(src) => Ok(src),
            None => self.open(),
        }
    }

    /// A fresh source, pinned to the incarnation the run planned on.
    pub(crate) fn open(&self) -> Result<Box<dyn Source>> {
        let mut src = (self.open)()?;
        if let Some((collection, incarnation)) = &self.pin {
            seeded!(
                "mongo-parallel-worker-pins-its-own-uuid",
                (),
                src.pin_incarnation(collection, incarnation)
            );
        }
        Ok(src)
    }

    /// Hand back the source of a unit that finished cleanly; a failed unit's source is dropped instead.
    pub(crate) fn give(&self, src: Box<dyn Source>) {
        self.idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(src);
    }
}

/// The collection and incarnation every worker of a run reads under: the run's bound one, else the one its sampler read.
pub(crate) fn worker_pin<'p>(
    src: &mut dyn Source,
    plan: &'p ResolvedRunPlan,
) -> Option<(&'p str, String)> {
    let collection = crate::sql::strip_select_star_from(&plan.base_query)?;
    let incarnation = plan.collection_incarnation.clone().or_else(|| {
        src.key_sampler()
            .and_then(|sampler| sampler.sampled_incarnation(&plan.base_query))
    })?;
    Some((collection, incarnation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::catalog::scripted::ScriptedSource;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Sources that answer `SELECT 1` with the number of the open that made them, counting opens in `opens`.
    fn numbered(opens: &Arc<AtomicUsize>) -> IdleSources<'static> {
        let opens = Arc::clone(opens);
        IdleSources::opened_by(
            move || {
                let n = opens.fetch_add(1, Ordering::SeqCst);
                let src: Box<dyn Source> = Box::new(
                    ScriptedSource::default().scalar_with(move |_| Ok(Some(n.to_string()))),
                );
                Ok(src)
            },
            None,
        )
    }

    /// The number of the open that made `src`.
    fn number(src: &mut Box<dyn Source>) -> Option<String> {
        src.query_scalar("SELECT 1").unwrap()
    }

    /// A source handed back is the one the next unit takes; a source not handed back is never taken again.
    #[test]
    fn a_source_handed_back_is_taken_again_and_one_kept_is_not() {
        let opens = Arc::new(AtomicUsize::new(0));
        let pool = numbered(&opens);
        let mut first = pool.take().unwrap();
        assert_eq!(number(&mut first).as_deref(), Some("0"));
        pool.give(first);
        let mut again = pool.take().unwrap();
        assert_eq!(number(&mut again).as_deref(), Some("0"), "the idle one");
        assert_eq!(opens.load(Ordering::SeqCst), 1, "no second open");
        drop(again);
        let mut next = pool.take().unwrap();
        assert_eq!(number(&mut next).as_deref(), Some("1"), "a fresh one");
        pool.give(next);
        let mut fresh = pool.open().unwrap();
        assert_eq!(
            number(&mut fresh).as_deref(),
            Some("2"),
            "open never reuses"
        );
    }

    /// The pin is the plan's bound incarnation, else the one the source's sampler read; a query export has none.
    #[test]
    fn the_worker_pin_is_the_runs_incarnation_of_a_bare_collection() {
        let mut plan = crate::plan::test_support::test_plan();
        let mut sql = ScriptedSource::default();
        plan.base_query = "SELECT * FROM t".into();
        assert_eq!(worker_pin(&mut sql, &plan), None, "no incarnation anywhere");
        plan.collection_incarnation = Some("0a0b".into());
        assert_eq!(worker_pin(&mut sql, &plan), Some(("t", "0a0b".to_string())));
        plan.base_query = "SELECT a FROM t WHERE a > 1".into();
        assert_eq!(worker_pin(&mut sql, &plan), None, "a query pins nothing");
    }
}
