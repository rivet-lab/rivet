//! The stop for a load that would put one column's values of two types into one table as if they were of one.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::load::key_change::keeps_older_rows;
use crate::load::missing_tables::remedy;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::renamed::{Renames, oldest_first};
use crate::load::{TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpecColumn, StateStore, TargetTable};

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

/// The refusal text: each column with both types, what would go wrong, and the way on.
fn refusal(fqtn: &str, plan: &LoadPlan, changes: &[Retyped]) -> String {
    let told: Vec<String> = changes.iter().map(Retyped::told).collect();
    let drop = format!(
        "drop `{fqtn}__changes` and `{fqtn}` where they exist and deliver the whole table again:"
    );
    let again = match plan.mode {
        LoadMode::Full => "let the change at the source finish, then run the split again without \
             `--resume`, so that every part of it is read again, then `rivet load`"
            .to_string(),
        LoadMode::Incremental => format!(
            "{drop} set a new `destination.prefix` for this export, not one inside the old prefix, then {}",
            remedy(plan.mode, &plan.export_name)
        ),
        LoadMode::Cdc => format!(
            "{drop} give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, \
             then {}",
            remedy(plan.mode, &plan.export_name)
        ),
    };
    format!(
        "`{fqtn}`: {}. Values written under the older type are not the same values under the new \
         one, so the table would hold wrong or differently written values beside right ones. \
         Nothing was written. To go on, {again}",
        told.join("; ")
    )
}

/// Whether a table of `plan` still has `column`, which the last load did not name; so it is taken where the warehouse does not list its columns.
fn still_held(plan: &LoadPlan, loader: &dyn TargetLoader, column: &str) -> Result<bool> {
    let Some(control) = loader.renames() else {
        return Ok(true);
    };
    for table in control.tables_with_rows(&plan.table) {
        let held = control.held_columns(&table)?;
        if held.iter().any(|h| control.same_column(&h.name, column)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Refuse to build one table from values of two types, a split a full load joins included: of the `runs` to load that wrote a row (a run that recorded no columns, such as a baseline, is of the next one that did), and of the newest loaded one that has the column where the warehouse holds its rows, whether or not its own types would take both.
pub(crate) fn refuse_retyped_columns(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    let (Some(state), Some((pinned, _))) = (state, &plan.pinned_run) else {
        return Ok(());
    };
    if seeded!("load-over-a-changed-type", true, false) {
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
    let observed = |was: &LoadSpecColumn, now: &LoadSpecColumn| {
        !plan.declares_types && was.rivet_type == now.rivet_type
    };
    let reads_equal =
        |was: &LoadSpecColumn, now: &LoadSpecColumn| observed(was, now) || was.reads_equal_as(now);
    let mut changes = Vec::new();
    let mut wrote = false;
    let mut waiting = Vec::new();
    for (_, run) in before_write(oldest_first(runs))? {
        wrote |= run.row_count > 0;
        let Some(older) = columns_of(&run.run_id)? else {
            continue;
        };
        if std::mem::take(&mut wrote) && run.run_id != *pinned {
            waiting.push((run.run_id.clone(), older));
        }
    }
    for (run, older) in waiting.into_iter().rev() {
        changes.extend(retyped(Some(&run), &older, &now, reads_equal));
        let gone = |was: &LoadSpecColumn| !now.iter().any(|n| n.name == was.name);
        let gone: Vec<_> = older.into_iter().filter(gone).collect();
        now.extend(gone);
    }
    let mut held = Vec::new();
    let mut compared = BTreeSet::new();
    let loaded = match plan.mode {
        LoadMode::Full => Vec::new(),
        LoadMode::Incremental | LoadMode::Cdc => {
            before_write(specs.loaded_columns(&plan.export_name, unit, target))?
        }
    };
    for (older_loads, columns) in loaded.into_iter().enumerate() {
        let mut columns = renamed(columns, |name| renames.name_of_loaded(name));
        columns.retain(|c| compared.insert(c.name.clone()));
        for change in retyped(None, &columns, &now, |was, now| {
            was.is_kind_of(now) || reads_equal(was, now)
        }) {
            if older_loads == 0 || before_write(still_held(plan, loader, &change.column))? {
                held.push(change);
            }
        }
    }
    if !held.is_empty() && before_write(keeps_older_rows(plan, loader, runs))? {
        changes.extend(held);
    }
    match changes.is_empty() {
        true => Ok(()),
        false => Err(refused(
            crate::error::codes::LOAD_COLUMN_TYPE_CHANGED,
            refusal(&loader.fqtn(&plan.table), plan, &changes),
        )),
    }
}
