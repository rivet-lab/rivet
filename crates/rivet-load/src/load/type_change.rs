//! The stop for a load that would put one column's values of two types into one table as if they were of one.

use crate::error::Result;
use crate::load::key_change::keeps_older_rows;
use crate::load::missing_tables::remedy;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::renamed::{Renames, oldest_first};
use crate::load::{TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpecColumn, StateStore, TargetTable};
use crate::types::target::{ExportTarget, TargetType};

/// A column the run `run` wrote as `was`, and this load takes for `now`.
struct Retyped {
    run: Option<String>,
    column: String,
    was: String,
    now: String,
}

impl Retyped {
    /// The change in the words of the refusal.
    fn told(&self) -> String {
        let Self {
            column, was, now, ..
        } = self;
        match &self.run {
            Some(run) => format!("run {run} wrote column `{column}` as {was}, now it is {now}"),
            None => format!("the table holds column `{column}` loaded as {was}, now it is {now}"),
        }
    }
}

/// A column's type with the source type behind it.
fn spelled(column: &LoadSpecColumn) -> String {
    format!("{} ({})", column.rivet_type.label(), column.source_type)
}

/// The columns `older` and `now` both name whose types `same` tells apart.
fn retyped(
    run: Option<&str>,
    older: &[LoadSpecColumn],
    now: &[LoadSpecColumn],
    same: impl Fn(&LoadSpecColumn, &LoadSpecColumn) -> bool,
) -> Vec<Retyped> {
    let changed = |was: &LoadSpecColumn| {
        let now = now.iter().find(|n| n.name == was.name)?;
        (!same(was, now)).then(|| Retyped {
            run: run.map(Into::into),
            column: was.name.clone(),
            was: spelled(was),
            now: spelled(now),
        })
    };
    older.iter().filter_map(changed).collect()
}

/// `columns` with each name put through `name`.
fn renamed(mut columns: Vec<LoadSpecColumn>, name: impl Fn(&str) -> String) -> Vec<LoadSpecColumn> {
    for column in &mut columns {
        column.name = name(&column.name);
    }
    columns
}

/// The type `target` declares `column` with.
fn landed(target: ExportTarget, column: &LoadSpecColumn) -> Option<TargetType> {
    let specs = target.resolve_table(&[column.to_mapping()]);
    specs.into_iter().next().map(|s| s.target_type)
}

/// The refusal text: each column with both types, what would go wrong, and the way on.
fn refusal(fqtn: &str, plan: &LoadPlan, changes: &[Retyped]) -> String {
    let told: Vec<String> = changes.iter().map(Retyped::told).collect();
    let again = match plan.mode {
        LoadMode::Full | LoadMode::Incremental => format!(
            "set a new `destination.prefix` for this export, not one inside the old prefix, then {}",
            remedy(plan.mode, &plan.export_name)
        ),
        LoadMode::Cdc => format!(
            "give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, \
             then {}",
            remedy(plan.mode, &plan.export_name)
        ),
    };
    format!(
        "`{fqtn}`: {}. Values written under the older type are not the same values under the new \
         one, so the table would hold wrong or differently written values beside right ones. \
         Nothing was written. To go on, drop `{fqtn}__changes` and `{fqtn}` where they exist and \
         deliver the whole table again: {again}",
        told.join("; ")
    )
}

/// Refuse to build one table from values of two types: of the `runs` to load, and of the last loaded one where the warehouse declares both types alike and holds its rows.
pub(crate) fn refuse_retyped_columns(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    let (Some(state), Some((pinned, _))) = (state, &plan.pinned_run) else {
        return Ok(());
    };
    if plan.mode == LoadMode::Full || seeded!("load-over-a-changed-type", true, false) {
        return Ok(());
    }
    let (specs, unit) = (state.load_specs(), plan.unit.as_deref());
    let columns_of = |run: &str| -> Result<Option<Vec<LoadSpecColumn>>> {
        let spec = before_write(specs.load_spec_of_run(&plan.export_name, unit, run))?;
        let manifest = runs.iter().find(|(_, m)| m.run_id == run);
        Ok(spec.map(|s| match manifest {
            Some((key, _)) => renamed(s.columns, |name| renames.name_now(key, name)),
            None => s.columns,
        }))
    };
    let Some(mut now) = columns_of(pinned)? else {
        return Ok(());
    };
    let mut changes = Vec::new();
    let newest_first = before_write(oldest_first(runs))?.into_iter().rev();
    for (_, run) in newest_first.filter(|(_, m)| m.run_id != *pinned) {
        let older = columns_of(&run.run_id)?.unwrap_or_default();
        changes.extend(retyped(
            Some(&run.run_id),
            &older,
            &now,
            LoadSpecColumn::reads_equal_as,
        ));
        let gone = |was: &LoadSpecColumn| !now.iter().any(|n| n.name == was.name);
        let gone: Vec<_> = older.into_iter().filter(gone).collect();
        now.extend(gone);
    }
    let warehouse = ExportTarget::parse(plan.load.target.name());
    let loaded = before_write(specs.last_loaded_columns(&plan.export_name, unit, target))?;
    if let (Some(warehouse), Some(loaded)) = (warehouse, loaded) {
        let loaded = renamed(loaded, |name| renames.name_of_loaded(name));
        let held = retyped(None, &loaded, &now, |was, now| {
            was.is_kind_of(now) || landed(warehouse, was) != landed(warehouse, now)
        });
        if !held.is_empty() && before_write(keeps_older_rows(plan, loader, runs))? {
            changes.extend(held);
        }
    }
    match changes.is_empty() {
        true => Ok(()),
        false => Err(refused(
            crate::error::codes::LOAD_COLUMN_TYPE_CHANGED,
            refusal(&loader.fqtn(&plan.table), plan, &changes),
        )),
    }
}
