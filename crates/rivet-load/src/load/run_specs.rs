//! What the runs of one load recorded of their columns and keys, read from the state once.

use std::cell::OnceCell;
use std::collections::HashMap;

use crate::error::Result;
use crate::load::before_write;
use crate::load::plan::LoadPlan;
use crate::manifest::RunManifest;
use crate::state::{LoadSpec, LoadSpecColumn, LoadSpecs, LoadedBy, StateStore, TargetTable};

/// The export, the unit and the table a load is of.
type Place<'a> = (&'a str, Option<&'a str>, &'a TargetTable);

/// What the runs a load takes recorded, and the runs loaded before it: each question asked by the first check that needs it.
pub struct RunSpecs<'a> {
    state: &'a StateStore,
    plan: &'a LoadPlan,
    target: &'a TargetTable,
    runs: &'a [(String, RunManifest)],
    first_load: bool,
    read: OnceCell<HashMap<String, LoadSpec>>,
    loaded_by: OnceCell<LoadedBy>,
}

impl<'a> RunSpecs<'a> {
    /// The specs of `runs`, of the run `plan` is pinned to and of those loaded into `target`, not read yet.
    pub fn new(
        plan: &'a LoadPlan,
        state: &'a StateStore,
        target: &'a TargetTable,
        (runs, first_load): (&'a [(String, RunManifest)], bool),
    ) -> Self {
        Self {
            state,
            plan,
            target,
            runs,
            first_load,
            read: OnceCell::new(),
            loaded_by: OnceCell::new(),
        }
    }

    /// What `ask` finds of the runs loaded before this load; nothing, unasked, on the first load.
    fn of_loaded<T: Default>(
        &self,
        ask: impl FnOnce(&LoadSpecs<'_>, Place<'_>) -> Result<T>,
    ) -> Result<T> {
        let place = (
            self.plan.export_name.as_str(),
            self.plan.unit.as_deref(),
            self.target,
        );
        match self.first_load {
            true => Ok(T::default()),
            false => before_write(ask(&self.state.load_specs(), place)),
        }
    }

    /// [`LoadSpecs::loaded_by`] of this load.
    pub(crate) fn loaded_by(&self) -> Result<LoadedBy> {
        match self.loaded_by.get() {
            Some(known) if seeded!("load-asks-the-state-twice", false, true) => Ok(known.clone()),
            _ => {
                let ask = |s: &LoadSpecs<'_>, (export, unit, target): Place<'_>| {
                    s.loaded_by(export, unit, target)
                };
                let found = self.of_loaded(ask)?;
                Ok(self.loaded_by.get_or_init(|| found).clone())
            }
        }
    }

    /// [`LoadSpecs::ever_loaded_by`] of this load.
    pub(crate) fn ever_loaded_by(&self) -> Result<LoadedBy> {
        self.of_loaded(|s, (export, unit, target)| s.ever_loaded_by(export, unit, target))
    }

    /// [`LoadSpecs::columns_since_the_base`] of this load.
    pub(crate) fn columns_since_the_base(&self) -> Result<Vec<Option<Vec<LoadSpecColumn>>>> {
        self.of_loaded(|s, (export, unit, to)| s.columns_since_the_base(export, unit, to))
    }

    /// [`LoadSpecs::record_folded_by`] of a run this load takes.
    pub(crate) fn record_folded_by(
        &self,
        spec: &LoadSpec,
        run: &str,
        key: &[String],
    ) -> Result<()> {
        before_write(self.state.load_specs().record_folded_by(spec, run, key))
    }

    /// What `run` recorded, or `None` for a run that recorded nothing.
    pub fn of_run(&self, run: &str) -> Result<Option<LoadSpec>> {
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
