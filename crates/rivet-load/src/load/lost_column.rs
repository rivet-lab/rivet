//! The stop for a warehouse table that lost a column earlier loads filled: adding it again would leave their rows without its values.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::load::missing_tables::{delivers_the_whole_table, whole_table_again};
use crate::load::plan::{LoadMode, LoadPlan, file_name, folded};
use crate::load::renamed::Renames;
use crate::load::{TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpecColumn, StateStore, TargetTable};

/// A column `plan` loads under `now`, which an earlier load may have filled under one of `names`.
struct Expected {
    now: String,
    names: BTreeSet<String>,
}

/// The columns of `plan` that `loaded` holds too.
fn expected(plan: &LoadPlan, renames: &Renames, loaded: &[LoadSpecColumn]) -> Vec<Expected> {
    let of = |column: &str| {
        let now = file_name(&plan.renames, column);
        let was = loaded
            .iter()
            .find(|l| renames.name_of_loaded(&l.name) == now)?;
        Some(Expected {
            now: column.to_string(),
            names: [column.to_string(), was.name.clone(), folded(&was.name)].into(),
        })
    };
    let specs = plan.specs.iter();
    specs.filter_map(|s| of(&s.column_name)).collect()
}

/// The columns every one of `loads` filled, by the names of the newest; none when one of them recorded no columns.
fn filled_by_all(loads: Vec<Option<Vec<LoadSpecColumn>>>) -> Vec<LoadSpecColumn> {
    let all: Option<Vec<_>> = loads.into_iter().collect();
    let mut loads = all.unwrap_or_default().into_iter();
    let mut filled = loads.next().unwrap_or_default();
    for load in loads {
        filled.retain(|c| load.iter().any(|l| l.name == c.name));
    }
    filled
}

/// The columns of `expected` that `table` has none of, while it holds rows.
fn lost_from(
    loader: &dyn TargetLoader,
    table: &str,
    expected: Vec<Expected>,
) -> Result<Vec<String>> {
    if expected.is_empty() {
        return Ok(Vec::new());
    }
    let held = loader.column_names(table)?;
    if held.is_empty() {
        return Ok(Vec::new());
    }
    let is_held = |e: &Expected| {
        let any = |h: &String| e.names.iter().any(|n| loader.same_column(h, n));
        held.iter().any(any)
    };
    let lost = expected.into_iter().filter(|e| !is_held(e)).map(|e| e.now);
    let lost: Vec<String> = lost.collect();
    match lost.is_empty() || loader.row_count(table)? == 0 {
        true => Ok(Vec::new()),
        false => Ok(lost),
    }
}

/// The refusal text: the table, the columns it lost, and the ways on.
fn refusal(fqtn: &str, plan: &LoadPlan, lost: &[String]) -> String {
    let columns: Vec<String> = lost.iter().map(|c| format!("`{c}`")).collect();
    format!(
        "`{fqtn}` has no column {} any more, although earlier loads filled it and the export still \
         delivers it. Adding it again would leave every row loaded before without its value. \
         Nothing was written. If the column was renamed in the warehouse, give it its name back. \
         To go on with NULL in the rows loaded before, add it yourself (`ALTER TABLE … ADD \
         COLUMN`). If it was removed on purpose, take it out of the export too. \
         To have the values again, {}",
        columns.join(", "),
        whole_table_again(fqtn.trim_end_matches("__changes"), plan)
    )
}

/// Refuse to write `plan` into a table that lost a column earlier loads filled: the table each load appends to has every column of the newest load, and a base `rivet compact` merges into has those of every load since it last did.
pub(crate) fn refuse_lost_columns(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    let Some(state) = state else {
        return Ok(());
    };
    if plan.mode == LoadMode::Full
        || delivers_the_whole_table(plan.mode, runs)
        || seeded!("load-adds-a-lost-column-again", true, false)
    {
        return Ok(());
    }
    let (specs, unit) = (state.load_specs(), plan.unit.as_deref());
    let loads = before_write(specs.columns_since_the_base(&plan.export_name, unit, target))?;
    let Some(Some(newest)) = loads.first() else {
        return Ok(());
    };
    let appended = expected(plan, renames, newest);
    let changes = format!("{}__changes", plan.table);
    let mut tables = Vec::new();
    match loader.merges() {
        Some(_) => tables.push((plan.table.clone(), appended)),
        None => {
            tables.push((changes, appended));
            if plan.layout.log_is_disposable() {
                let filled = filled_by_all(loads);
                tables.push((plan.table.clone(), expected(plan, renames, &filled)));
            }
        }
    }
    for (table, expected) in tables {
        let lost = before_write(lost_from(loader, &table, expected))?;
        if !lost.is_empty() {
            return Err(refused(
                crate::error::codes::LOAD_ADOPTION_COLUMN_MISMATCH,
                refusal(&loader.fqtn(&table), plan, &lost),
            ));
        }
    }
    Ok(())
}
