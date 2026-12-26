//! The refusals stored progress gives a batch export, asked in one order by `run`, `check`, `doctor` and `plan`.

use crate::config::Config;
use crate::error::Result;
use crate::pipeline::incarnation;
use crate::pipeline::lost_state;
use crate::pipeline::refilled;
use crate::pipeline::renamed;
use crate::plan::ResolvedRunPlan;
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
pub(super) struct Rehearsed(());

impl Rehearsed {
    /// Ask of `plan` what [`refuse_what_run_refuses`] asks.
    pub(super) fn of(
        state: Option<&StateStore>,
        config: &Config,
        plan: &ResolvedRunPlan,
        src: Option<&mut dyn Source>,
    ) -> Result<Self> {
        refuse_what_run_refuses(state, config, plan, src).map(|()| Self(()))
    }

    /// One for a test that reads no progress.
    #[cfg(any(test, feature = "testkit"))]
    pub(super) fn for_tests() -> Self {
        Self(())
    }
}

/// The refusal `run` meets over the progress stored for `plan`'s export, read from the state beside the config and written nowhere.
fn refuse_what_run_refuses(
    state: Option<&StateStore>,
    config: &Config,
    plan: &ResolvedRunPlan,
    src: Option<&mut dyn Source>,
) -> Result<()> {
    if !seeded!("check-skips-stored-progress", false, true) {
        return Ok(());
    }
    let Some(state) = state else {
        return lost_state::refuse_lost_state(None, plan, config.load.is_some());
    };
    let Some(src) = src else {
        return rehearse(state, config, plan);
    };
    let bound = incarnation::bound_to_schemas(plan, src)?;
    let plan = bound.as_ref().unwrap_or(plan);
    rehearse(state, config, plan)?;
    refilled::refuse_progress_past_the_source(state, plan, src)
}

/// The claim, the admission and the cursor read of a run of `plan`, in that order, with nothing kept.
fn rehearse(state: &StateStore, config: &Config, plan: &ResolvedRunPlan) -> Result<()> {
    let key = plan.progress_key();
    state.refuse_what_a_run_refuses(key.clone(), false)?;
    admit(state, Some(config), plan, &key)?;
    match plan.strategy.needs_cursor_state() {
        true => state.refuse_what_a_run_refuses(key, true),
        false => Ok(()),
    }
}
