//! The stop for a source table with two columns the warehouse takes for one.

use crate::error::Result;
use crate::load::TargetLoader;
use crate::load::missing_tables::whole_table_again;
use crate::load::plan::LoadPlan;
use crate::load::run_specs::RunSpecs;
use crate::manifest::RunManifest;

/// The first two of `names` that `loader` takes for one column.
fn one_name(loader: &dyn TargetLoader, names: &[String]) -> Option<(String, String)> {
    names.iter().enumerate().find_map(|(i, a)| {
        let mut later = names.iter().skip(i + 1);
        let b = later.find(|b| loader.same_column(a, b))?;
        Some((a.clone(), b.clone()))
    })
}

/// Refuse to load `plan` when it, or one of its `runs`, has two columns the warehouse does not tell apart: one of them would be lost, or read as NULL.
pub(crate) fn refuse_columns_of_one_name(
    plan: &LoadPlan,
    specs: &RunSpecs<'_>,
    loader: &dyn TargetLoader,
    runs: &[(String, RunManifest)],
) -> Result<()> {
    if seeded!("load-takes-two-columns-of-one-name", true, false) {
        return Ok(());
    }
    let planned = plan.specs.iter().map(|s| s.column_name.clone());
    let mut pair = one_name(loader, &planned.collect::<Vec<_>>());
    for (_, run) in runs {
        if pair.is_some() {
            break;
        }
        let spec = specs.of_run(&run.run_id)?;
        let columns = spec.map(|s| s.columns).unwrap_or_default();
        let names: Vec<String> = columns.into_iter().map(|c| c.name).collect();
        pair = one_name(loader, &names);
    }
    let Some((a, b)) = pair else {
        return Ok(());
    };
    let fqtn = loader.fqtn(&plan.table);
    crate::rivet_bail!(
        crate::error::codes::LOAD_TARGET_COLLISION,
        "export `{}` has the columns `{a}` and `{b}`, which are one column in `{fqtn}`: this \
         target does not tell column names apart by letter case. Nothing was written. Rename one \
         of them in the source, or give one of them another name in a `query:`, then {}",
        plan.export_name,
        whole_table_again(&fqtn, plan)
    );
}
