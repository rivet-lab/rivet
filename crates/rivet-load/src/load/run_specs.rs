//! What the runs of one load recorded of their columns and keys, read from the state once.

use std::cell::OnceCell;
use std::collections::HashMap;

use crate::error::Result;
use crate::load::before_write;
use crate::load::plan::LoadPlan;
use crate::manifest::RunManifest;
use crate::state::{LoadSpec, LoadSpecs, StateStore};

/// The specs of the runs a load takes, asked for together by the first check that needs one.
pub(crate) struct RunSpecs<'a> {
    state: &'a StateStore,
    plan: &'a LoadPlan,
    runs: &'a [(String, RunManifest)],
    first_load: bool,
    read: OnceCell<HashMap<String, LoadSpec>>,
}

impl<'a> RunSpecs<'a> {
    /// The specs of `runs` and of the run `plan` is pinned to, not read yet.
    pub(crate) fn new(
        plan: &'a LoadPlan,
        state: &'a StateStore,
        (runs, first_load): (&'a [(String, RunManifest)], bool),
    ) -> Self {
        Self {
            state,
            plan,
            runs,
            first_load,
            read: OnceCell::new(),
        }
    }

    /// What `ask` finds of the runs loaded before this load; nothing, unasked, on the first load.
    pub(crate) fn of_loaded<T: Default>(
        &self,
        ask: impl FnOnce(&LoadSpecs<'_>) -> Result<T>,
    ) -> Result<T> {
        match self.first_load {
            true => Ok(T::default()),
            false => before_write(ask(&self.state.load_specs())),
        }
    }

    /// What `run` recorded, or `None` for a run that recorded nothing.
    pub(crate) fn of_run(&self, run: &str) -> Result<Option<LoadSpec>> {
        if self.read.get().is_none() || seeded!("load-asks-the-state-twice", true, false) {
            let pinned = self.plan.pinned_run.iter().map(|(id, _)| id.as_str());
            let mut ids: Vec<&str> = self.runs.iter().map(|(_, m)| m.run_id.as_str()).collect();
            ids.extend(pinned);
            ids.sort_unstable();
            ids.dedup();
            let specs = self.state.load_specs();
            let unit = self.plan.unit.as_deref();
            let found = before_write(specs.load_specs_of_runs(&self.plan.export_name, unit, &ids))?;
            self.read.get_or_init(|| found);
        }
        Ok(self.read.get().and_then(|specs| specs.get(run)).cloned())
    }
}
