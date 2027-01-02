//! What the runs of one export recorded for their load, each read from the state once per load.

use std::cell::RefCell;
use std::collections::BTreeMap;

use crate::error::Result;
use crate::load::before_write;
use crate::load::plan::LoadPlan;
use crate::state::{LoadSpec, LoadSpecs, StateStore};

/// The specs the runs of a plan's export recorded.
pub struct RunSpecs<'a> {
    pub(crate) all: LoadSpecs<'a>,
    plan: &'a LoadPlan,
    seen: RefCell<BTreeMap<String, Option<LoadSpec>>>,
}

impl<'a> RunSpecs<'a> {
    /// Nothing read yet of what the runs of `plan` recorded in `state`.
    pub fn of(plan: &'a LoadPlan, state: &'a StateStore) -> Self {
        Self {
            all: state.load_specs(),
            plan,
            seen: RefCell::default(),
        }
    }

    /// What `run` recorded, read at the first question about it.
    pub fn of_run(&self, run: &str) -> Result<Option<LoadSpec>> {
        if let Some(seen) = self.seen.borrow().get(run) {
            return Ok(seen.clone());
        }
        let (export, unit) = (&self.plan.export_name, self.plan.unit.as_deref());
        let spec = before_write(self.all.load_spec_of_run(export, unit, run))?;
        self.seen.borrow_mut().insert(run.into(), spec.clone());
        Ok(spec)
    }
}
