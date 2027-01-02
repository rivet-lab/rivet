//! The refusals stored progress gives a batch export, asked in one order by `run`, `check`, `doctor` and `plan`.

use crate::config::Config;
use crate::error::Result;
use crate::pipeline::incarnation;
use crate::pipeline::lost_state;
use crate::pipeline::refilled;
use crate::pipeline::renamed;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::source::Source;
use crate::state::{ProgressClaim, ProgressKey, StateStore};

/// The claimed progress of an export whose stored progress its run may continue; only [`AdmittedProgress::of`] makes one, and a batch runner takes nothing else.
pub(super) struct AdmittedProgress<'s> {
    claim: ProgressClaim<'s>,
}

impl<'s> AdmittedProgress<'s> {
    /// Admit the claimed export of `plan`, or refuse one whose rows another name or a lost state already delivered; `config` is `None` for a sealed plan.
    pub(super) fn of(
        state: &StateStore,
        config: Option<&Config>,
        plan: &ResolvedRunPlan,
        claim: ProgressClaim<'s>,
    ) -> Result<Self> {
        admit(state, config, plan, claim.key())?;
        Ok(Self { claim })
    }
}

impl<'s> std::ops::Deref for AdmittedProgress<'s> {
    type Target = ProgressClaim<'s>;

    fn deref(&self) -> &Self::Target {
        &self.claim
    }
}

/// The one order of the refusals stored progress gives the claimed export of `plan`.
fn admit(
    state: &StateStore,
    config: Option<&Config>,
    plan: &ResolvedRunPlan,
    key: &ProgressKey,
) -> Result<()> {
    if let Some(config) = config {
        renamed::refuse_renamed_export(config, state, key)?;
    }
    let loaded = config.is_some_and(|c| c.load.is_some());
    lost_state::refuse_lost_state(Some(state), plan, loaded)
}

/// A planned export that met every refusal of its run over stored progress; only [`Rehearsed::of`] makes one.
pub(super) struct Rehearsed(Option<ResolvedRunPlan>);

impl Rehearsed {
    /// Ask of `plan` what [`refuse_what_run_refuses`] asks.
    pub(super) fn of(
        state: Option<&StateStore>,
        config: &Config,
        plan: &ResolvedRunPlan,
        src: Option<&mut dyn Source>,
        config_path: &str,
    ) -> Result<Self> {
        refuse_what_run_refuses(state, config, plan, src, config_path).map(Self)
    }

    /// One for a test that reads no progress.
    #[cfg(any(test, feature = "testkit"))]
    pub(super) fn for_tests() -> Self {
        Self(None)
    }

    /// `plan` as it was bound to the tables its source finds, when it was.
    pub(super) fn bound<'p>(&'p self, plan: &'p ResolvedRunPlan) -> &'p ResolvedRunPlan {
        self.0.as_ref().unwrap_or(plan)
    }
}

/// The refusal `run` meets over the progress stored for `plan`'s export, read from the state beside the config and written nowhere; else the plan bound to its tables, when it was.
fn refuse_what_run_refuses(
    state: Option<&StateStore>,
    config: &Config,
    plan: &ResolvedRunPlan,
    src: Option<&mut dyn Source>,
    config_path: &str,
) -> Result<Option<ResolvedRunPlan>> {
    if !seeded!("check-skips-stored-progress", false, true) {
        return Ok(None);
    }
    let Some(state) = state else {
        return lost_state::refuse_lost_state(None, plan, config.load.is_some()).map(|()| None);
    };
    let Some(src) = src else {
        return rehearse(state, config, plan, config_path).map(|()| None);
    };
    let bound = incarnation::bound_to_schemas(plan, src)?;
    {
        let plan = bound.as_ref().unwrap_or(plan);
        rehearse(state, config, plan, config_path)?;
        refilled::refuse_progress_past_the_source(state, plan, src)?;
    }
    Ok(bound)
}

/// The first write, the claim, the admission, the cursor read and the interrupted run of a run of `plan`, in that order, with nothing kept.
fn rehearse(
    state: &StateStore,
    config: &Config,
    plan: &ResolvedRunPlan,
    config_path: &str,
) -> Result<()> {
    if seeded!("check-skips-the-state-write", false, true) {
        crate::pipeline::job::ledger::refuse_an_unwritable_state(state, &plan.export_name)?;
    }
    let key = plan.progress_key();
    state.progress().rehearse_a_claim(key.clone(), |_| Ok(()))?;
    admit(state, Some(config), plan, &key)?;
    let stored = state.progress().rehearse_a_claim(key.clone(), |progress| {
        if plan.strategy.needs_cursor_state() {
            progress.cursor()?;
        }
        crate::pipeline::single::continued_cursor(progress)
    })?;
    if seeded!("check-skips-the-manifest-cursor", false, true) {
        crate::pipeline::single::refuse_past_the_manifest(plan, stored)?;
    }
    if seeded!("check-skips-the-interrupted-run", true, false) {
        return Ok(());
    }
    state.progress().rehearse_a_claim(key, |progress| {
        refuse_unresumable(state, plan, progress, config_path)
    })
}

/// The refusal a run of `plan` meets when it resumes the interrupted run its progress names.
fn refuse_unresumable(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    progress: &ProgressClaim<'_>,
    config_path: &str,
) -> Result<()> {
    match &plan.strategy {
        ExtractionStrategy::Chunked(cp) => match progress.chunk_run()? {
            Some((rid, hash)) => crate::pipeline::chunked::refuse_unresumable_run(
                state,
                plan,
                cp,
                (&rid, &hash),
                config_path,
            ),
            None => Ok(()),
        },
        ExtractionStrategy::Keyset(_) => {
            crate::pipeline::keyset::anchor::refuse_unresumable_anchor(state, plan, progress)
        }
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::stored_progress::refuse_unresumable;
    use crate::plan::test_support::test_plan;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};
    use crate::state::StateStore;

    /// A chunked run is refused over the interrupted run of another plan and admitted where none is stored.
    #[test]
    fn a_chunked_run_meets_the_interrupted_run_of_another_plan() {
        let verdict = |interrupted: bool| {
            let plan = ResolvedRunPlan {
                strategy: ExtractionStrategy::Chunked(ChunkedPlan {
                    column: "id".into(),
                    chunk_size: 100,
                    chunk_count: None,
                    parallel: 1,
                    by_days: None,
                    checkpoint: true,
                    max_attempts: 3,
                }),
                ..test_plan()
            };
            let state = StateStore::open_in_memory().unwrap();
            if interrupted {
                state
                    .chunk_runs()
                    .create_chunk_run("run_1", &plan.export_name, "another plan", 3)
                    .unwrap();
            }
            state
                .progress()
                .rehearse_a_claim(plan.progress_key(), |progress| {
                    refuse_unresumable(&state, &plan, progress, "rivet.yaml")
                })
        };
        let err = verdict(true).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_PLAN_CHANGED", 5);
        verdict(false).expect("no interrupted run is stored");
    }
}
