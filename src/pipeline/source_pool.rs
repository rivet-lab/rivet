//! The sources one run reuses between its units: a unit takes one, a unit that finished cleanly gives it back, a failed unit's source is dropped.

use anyhow::Result;

use crate::config::SourceConfig;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;

/// The collection and incarnation a pinned pool's new sources read under.
type Pin<'p> = (&'p str, String);

/// How a pool opens a source when none is idle.
enum Opening<'p> {
    /// A bare `create_source`.
    Plain,
    /// A `create_source` whose failure names its connect hint, then pinned to the run's incarnation when it has one.
    Connecting(Option<Pin<'p>>),
}

/// The idle sources of one run, handed from a unit that finished cleanly to the next unit.
pub(crate) struct SourcePool<'p> {
    cfg: &'p SourceConfig,
    opening: Opening<'p>,
    idle: std::sync::Mutex<Vec<Box<dyn Source>>>,
}

impl<'p> SourcePool<'p> {
    /// An empty pool that opens bare sources of `cfg`.
    pub(crate) fn new(cfg: &'p SourceConfig) -> Self {
        Self::opening(cfg, Opening::Plain)
    }

    /// An empty pool whose new sources of `cfg` name their connect hint on failure and read under `pin`.
    pub(crate) fn connecting(cfg: &'p SourceConfig, pin: Option<Pin<'p>>) -> Self {
        Self::opening(cfg, Opening::Connecting(pin))
    }

    /// An empty pool of `cfg` that opens sources as `opening` says.
    fn opening(cfg: &'p SourceConfig, opening: Opening<'p>) -> Self {
        Self {
            cfg,
            opening,
            idle: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// A new source, never an idle one.
    pub(crate) fn open(&self) -> Result<Box<dyn Source>> {
        match &self.opening {
            Opening::Plain => crate::engines::create_source(self.cfg),
            Opening::Connecting(pin) => {
                let mut src = crate::engines::create_source(self.cfg)
                    .map_err(|e| super::single::attach_connect_hint(e, self.cfg))?;
                if let Some((collection, incarnation)) = pin {
                    seeded!(
                        "mongo-parallel-worker-pins-its-own-uuid",
                        (),
                        src.pin_incarnation(collection, incarnation)
                    );
                }
                Ok(src)
            }
        }
    }

    /// A source a clean unit gave back, else a new one.
    pub(crate) fn take(&self) -> Result<Box<dyn Source>> {
        let idle = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop();
        match idle {
            Some(src) => Ok(src),
            None => self.open(),
        }
    }

    /// Give back the source of a unit that finished cleanly, for the next unit.
    pub(crate) fn give_back(&self, src: Box<dyn Source>) {
        self.idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(src);
    }

    /// Run `unit` on a taken source; its source is given back when it finishes cleanly and dropped when it fails.
    pub(crate) fn run_unit<T>(&self, unit: impl FnOnce(&mut dyn Source) -> Result<T>) -> Result<T> {
        let mut src = self.take()?;
        let done = unit(&mut *src)?;
        self.give_back(src);
        Ok(done)
    }
}

/// The collection and incarnation every range worker reads under: the run's bound one, else the one its sampler read.
pub(crate) fn worker_pin<'p>(src: &mut dyn Source, plan: &'p ResolvedRunPlan) -> Option<Pin<'p>> {
    let collection = crate::sql::strip_select_star_from(&plan.base_query)?;
    let incarnation = plan.collection_incarnation.clone().or_else(|| {
        src.key_sampler()
            .and_then(|sampler| sampler.sampled_incarnation(&plan.base_query))
    })?;
    Some((collection, incarnation))
}

#[cfg(test)]
mod tests {
    use super::{SourcePool, worker_pin};
    use crate::source::catalog::scripted::ScriptedSource;

    /// A plan whose source cannot be opened, so every take that is not handed an idle source fails.
    fn unopenable() -> crate::plan::ResolvedRunPlan {
        let mut plan = crate::plan::test_support::test_plan();
        plan.source.url = Some(crate::secret::Secret::new("not a url".to_string()));
        plan
    }

    /// A source that answers 230 to every scalar query, so a take shows it got this one.
    fn answers_230() -> Box<ScriptedSource> {
        Box::new(ScriptedSource::default().scalar_with(|_| Ok(Some("230".to_string()))))
    }

    /// A source given back is the one the next unit takes, once, so no new source is opened.
    #[test]
    fn a_source_given_back_is_taken_again_without_a_new_open() {
        let plan = unopenable();
        for pool in [
            SourcePool::new(&plan.source),
            SourcePool::connecting(&plan.source, None),
        ] {
            assert!(pool.take().is_err(), "nothing idle: the take must open");
            pool.give_back(answers_230());
            let mut reused = pool.take().expect("the idle source, not a new one");
            assert_eq!(
                reused.query_scalar("SELECT 1").unwrap(),
                Some("230".to_string())
            );
            assert!(pool.take().is_err(), "a taken source is no longer idle");
        }
    }

    /// A unit that finished cleanly gives its source back; a failed unit's source is dropped, so the next take opens a new one.
    #[test]
    fn a_clean_unit_gives_its_source_back_and_a_failed_unit_drops_it() {
        let plan = unopenable();
        let pool = SourcePool::new(&plan.source);
        pool.give_back(answers_230());
        let read = pool.run_unit(|src| src.query_scalar("SELECT 1")).unwrap();
        assert_eq!(read, Some("230".to_string()));
        let failed: anyhow::Result<()> = pool.run_unit(|_| anyhow::bail!("the unit failed"));
        assert_eq!(failed.unwrap_err().to_string(), "the unit failed");
        assert!(
            pool.take().is_err(),
            "the failed unit's source is not given back"
        );
    }

    /// A unit run on an empty pool of a source that cannot open fails before the unit runs.
    #[test]
    fn a_unit_whose_source_cannot_open_does_not_run() {
        let plan = unopenable();
        let pool = SourcePool::connecting(&plan.source, None);
        let mut ran = false;
        let unit = pool.run_unit(|_| {
            ran = true;
            Ok(())
        });
        assert!(unit.is_err());
        assert!(!ran);
    }

    /// Range workers pin the incarnation the run is bound to; a run with none and no sampler of its own pins nothing.
    #[test]
    fn a_worker_pins_the_runs_bound_incarnation() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.base_query = "SELECT * FROM t".into();
        let mut src = ScriptedSource::default();
        assert_eq!(worker_pin(&mut src, &plan), None);
        plan.collection_incarnation = Some("ab01".into());
        assert_eq!(worker_pin(&mut src, &plan), Some(("t", "ab01".to_string())));
    }
}
