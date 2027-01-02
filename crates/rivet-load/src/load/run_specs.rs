//! What the runs of one load recorded of their columns and keys, read from the state once.

use std::cell::OnceCell;
use std::collections::HashMap;

use crate::error::Result;
use crate::load::before_write;
use crate::load::plan::LoadPlan;
use crate::manifest::RunManifest;
use crate::state::{LoadSpec, LoadSpecColumn, LoadSpecs, StateStore, TargetTable};

/// What `cell` holds, which `ask` fills at the first question.
fn once<T: Clone>(cell: &OnceCell<T>, ask: impl FnOnce() -> Result<T>) -> Result<T> {
    match cell.get() {
        Some(known) if seeded!("load-asks-the-state-twice", false, true) => Ok(known.clone()),
        _ => {
            let found = ask()?;
            Ok(cell.get_or_init(|| found).clone())
        }
    }
}

/// What the runs a load takes recorded, and the runs loaded before it: each question asked by the first check that needs it.
pub struct RunSpecs<'a> {
    state: &'a StateStore,
    plan: &'a LoadPlan,
    target: &'a TargetTable,
    runs: &'a [(String, RunManifest)],
    first_load: bool,
    read: OnceCell<HashMap<String, LoadSpec>>,
    loaded_columns: OnceCell<Vec<Vec<LoadSpecColumn>>>,
    loaded_read_key: OnceCell<Option<Vec<String>>>,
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
            loaded_columns: OnceCell::new(),
            loaded_read_key: OnceCell::new(),
        }
    }

    /// What `ask` finds of the runs loaded before this load; nothing, unasked, on the first load.
    fn of_loaded<T: Default>(
        &self,
        ask: impl FnOnce(&LoadSpecs<'_>, (&str, Option<&str>, &TargetTable)) -> Result<T>,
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

    /// [`LoadSpecs::last_loaded`] of this load.
    pub(crate) fn last_loaded(&self) -> Result<Option<LoadSpec>> {
        self.of_loaded(|s, (export, unit, target)| s.last_loaded(export, unit, target))
    }

    /// [`LoadSpecs::loaded_columns`] of this load.
    pub(crate) fn loaded_columns(&self) -> Result<Vec<Vec<LoadSpecColumn>>> {
        let ask = || self.of_loaded(|s, (export, unit, to)| s.loaded_columns(export, unit, to));
        once(&self.loaded_columns, ask)
    }

    /// [`LoadSpecs::last_loaded_read_key`] of this load.
    pub(crate) fn loaded_read_key(&self) -> Result<Option<Vec<String>>> {
        let ask =
            || self.of_loaded(|s, (export, unit, to)| s.last_loaded_read_key(export, unit, to));
        once(&self.loaded_read_key, ask)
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
