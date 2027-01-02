//! The stop for a source table with two columns the warehouse takes for one.

use crate::error::Result;
use crate::load::missing_tables::whole_table_again;
use crate::load::plan::LoadPlan;
use crate::load::{TargetLoader, before_write};
use crate::manifest::RunManifest;
use crate::state::StateStore;

/// The first two of `names` that are one column by `same`.
fn one_name(names: &[String], same: &dyn Fn(&str, &str) -> bool) -> Option<(String, String)> {
    names.iter().enumerate().find_map(|(i, a)| {
        let mut later = names.iter().skip(i + 1);
        let b = later.find(|b| same(a, b))?;
        Some((a.clone(), b.clone()))
    })
}

/// The names of the columns `plan` loads.
fn planned(plan: &LoadPlan) -> Vec<String> {
    plan.specs.iter().map(|s| s.column_name.clone()).collect()
}

/// Refuses the columns `a` and `b` of `plan`, one column in the table `fqtn`; `again` leads to how an export that ran is delivered again.
fn refuse(plan: &LoadPlan, fqtn: &str, (a, b): (String, String), again: &str) -> Result<()> {
    crate::rivet_bail!(
        crate::error::codes::LOAD_TARGET_COLLISION,
        "export `{}` has the columns `{a}` and `{b}`, which are one column in `{fqtn}`: this \
         target does not tell column names apart by letter case. Nothing was written. Rename one \
         of them in the source, or give one of them another name in a `query:`{again} {}",
        plan.export_name,
        whole_table_again(fqtn, plan)
    )
}

/// Refuse in `check` the two columns of `plan` that stop its load.
pub(crate) fn admit_columns_told_apart(plan: &LoadPlan) -> Result<()> {
    let warehouse = plan.warehouse();
    let pair = one_name(&planned(plan), &|a, b| warehouse.same_column(a, b));
    match pair.filter(|_| seeded!("check-takes-two-columns-of-one-name", false, true)) {
        Some(pair) => refuse(
            plan,
            &plan.table,
            pair,
            ". If this export has run before, also",
        ),
        None => Ok(()),
    }
}

/// Refuse to load `plan` when it, or one of its `runs`, has two columns the warehouse does not tell apart: one of them would be lost, or read as NULL.
pub(crate) fn refuse_columns_of_one_name(
    plan: &LoadPlan,
    state: &StateStore,
    loader: &dyn TargetLoader,
    runs: &[(String, RunManifest)],
) -> Result<()> {
    if seeded!("load-takes-two-columns-of-one-name", true, false) {
        return Ok(());
    }
    let same = |a: &str, b: &str| loader.warehouse().same_column(a, b);
    let mut pair = one_name(&planned(plan), &same);
    for (_, run) in runs {
        if pair.is_some() {
            break;
        }
        let specs = state.load_specs();
        let unit = plan.unit.as_deref();
        let spec = before_write(specs.load_spec_of_run(&plan.export_name, unit, &run.run_id))?;
        let columns = spec.map(|s| s.columns).unwrap_or_default();
        let names: Vec<String> = columns.into_iter().map(|c| c.name).collect();
        pair = one_name(&names, &same);
    }
    match pair {
        Some(pair) => refuse(plan, &loader.fqtn(&plan.table), pair, ", then"),
        None => Ok(()),
    }
}
