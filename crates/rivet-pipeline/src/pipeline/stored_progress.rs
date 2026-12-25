//! The refusals stored progress gives a batch export, asked in one order by `run`, `check`, `doctor` and `plan`.

use crate::config::Config;
use crate::error::Result;
use crate::plan::ResolvedRunPlan;
use crate::source::Source;
use crate::state::{ProgressKey, StateStore};

/// Refuse the claimed export of `plan` whose rows another name or a lost state already delivered; `config` is `None` for a sealed plan.
pub(super) fn admit(
    state: &StateStore,
    config: Option<&Config>,
    plan: &ResolvedRunPlan,
    key: &ProgressKey,
) -> Result<()> {
    if let Some(config) = config {
        super::renamed::refuse_renamed_export(config, state, key)?;
    }
    let loaded = config.is_some_and(|c| c.load.is_some());
    super::lost_state::refuse_lost_state(Some(state), plan, loaded)
}

/// The refusal `run` meets over the progress stored for `plan`'s export, read from the state beside the config and written nowhere.
pub(super) fn refuse_what_run_refuses(
    state: Option<&StateStore>,
    config: &Config,
    plan: &ResolvedRunPlan,
    src: Option<&mut dyn Source>,
) -> Result<()> {
    if !seeded!("check-skips-stored-progress", false, true) {
        return Ok(());
    }
    let Some(state) = state else {
        return super::lost_state::refuse_lost_state(None, plan, config.load.is_some());
    };
    let Some(src) = src else {
        return rehearse(state, config, plan);
    };
    let bound = super::incarnation::bound_to_schemas(plan, src)?;
    let plan = bound.as_ref().unwrap_or(plan);
    rehearse(state, config, plan)?;
    super::refilled::refuse_progress_past_the_source(state, plan, src)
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
