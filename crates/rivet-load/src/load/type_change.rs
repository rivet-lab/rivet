//! The stop for a load that would put one column's values of two types into one table as if they were of one.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::load::key_change::keeps_older_rows;
use crate::load::missing_tables::whole_table_again;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::renamed::{Renames, oldest_first};
use crate::load::run_specs::RunSpecs;
use crate::load::{TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpec, LoadSpecColumn, LoadedBy};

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

/// The columns `older` and `now` both name, as `loader` matches names, whose types `same` tells apart.
fn retyped(
    loader: &dyn TargetLoader,
    run: Option<&str>,
    older: &[LoadSpecColumn],
    now: &[LoadSpecColumn],
    same: impl Fn(&LoadSpecColumn, &LoadSpecColumn) -> bool,
) -> Vec<Retyped> {
    let changed = |was: &LoadSpecColumn| {
        let now = now
            .iter()
            .find(|n| loader.same_column(&n.name, &was.name))?;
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
    format!(
        "`{fqtn}`: {}. Values written under the older type are not the same values under the new \
         one, so the table would hold wrong or differently written values beside right ones. \
         Nothing was written. To go on, {}",
        told.join("; "),
        whole_table_again(fqtn, plan)
    )
}

/// Whether a table of `plan` still has `column`, which the last load did not name; so it is taken where the warehouse does not list its columns.
fn still_held(plan: &LoadPlan, loader: &dyn TargetLoader, column: &str) -> Result<bool> {
    let Some(control) = loader.renames() else {
        return Ok(true);
    };
    for table in control.tables_with_rows(&plan.table) {
        let held = control.held_columns(&table)?;
        if held.iter().any(|h| loader.same_column(&h.name, column)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the age of the `older` sets of `loaded` says which of them a column of `now` was last loaded by.
fn order_matters(loaded: &LoadedBy, now: &[LoadSpecColumn], renames: &Renames) -> bool {
    let holds = |spec: &LoadSpec, name: &str| {
        let mut names = spec.columns.iter().map(|c| renames.name_of_loaded(&c.name));
        names.any(|held| held == name)
    };
    let only_older = |name: &str| !loaded.recent.iter().any(|spec| holds(spec, name));
    let several = |name: &str| loaded.older.iter().filter(|s| holds(s, name)).count() > 1;
    (loaded.recent.is_empty() && loaded.older.len() > 1)
        || now.iter().any(|c| only_older(&c.name) && several(&c.name))
}

/// Refuse to build one table from values of two types: of the `runs` to load that wrote a row (a run that recorded no columns, such as a baseline, is of the next one that did), and of the newest loaded one that has the column where the warehouse holds its rows, whether or not its own types would take both.
pub(crate) fn refuse_retyped_columns(
    plan: &LoadPlan,
    specs: &RunSpecs<'_>,
    loader: &dyn TargetLoader,
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    let Some((pinned, _)) = &plan.pinned_run else {
        return Ok(());
    };
    if plan.mode == LoadMode::Full || seeded!("load-over-a-changed-type", true, false) {
        return Ok(());
    }
    let columns_of = |run: &str| -> Result<Option<Vec<LoadSpecColumn>>> {
        let spec = specs.of_run(run)?;
        let manifest = runs.iter().find(|(_, m)| m.run_id == run);
        Ok(spec.map(|s| match manifest {
            Some((key, _)) => renamed(s.columns, |name| renames.name_now(key, name)),
            None => s.columns,
        }))
    };
    let Some(now) = columns_of(pinned)? else {
        return Ok(());
    };
    let observed = |was: &LoadSpecColumn, now: &LoadSpecColumn| {
        !plan.declares_types && was.rivet_type == now.rivet_type
    };
    let reads_equal =
        |was: &LoadSpecColumn, now: &LoadSpecColumn| observed(was, now) || was.reads_equal_as(now);
    let mut changes = Vec::new();
    let mut wrote = false;
    for (_, run) in before_write(oldest_first(runs))? {
        wrote |= run.row_count > 0;
        let Some(older) = columns_of(&run.run_id)? else {
            continue;
        };
        if std::mem::take(&mut wrote) && run.run_id != *pinned {
            changes.extend(retyped(
                loader,
                Some(&run.run_id),
                &older,
                &now,
                reads_equal,
            ));
        }
    }
    let mut held = Vec::new();
    let mut compared = BTreeSet::new();
    let mut loaded = specs.loaded_by()?;
    if order_matters(&loaded, &now, renames) {
        loaded = specs.ever_loaded_by()?;
    }
    for (older_loads, spec) in loaded.sets().enumerate() {
        let mut columns = renamed(spec.columns.clone(), |name| renames.name_of_loaded(name));
        columns.retain(|c| compared.insert(c.name.clone()));
        for change in retyped(loader, None, &columns, &now, |was, now| {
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

#[cfg(test)]
mod tests {
    use crate::load::renamed::Renames;
    use crate::load::type_change::order_matters;
    use crate::state::{LoadSpec, LoadSpecColumn, LoadedBy};
    use crate::types::{RivetType, TypeFidelity};

    /// A set of text columns of these `names`.
    fn set(names: &[&str]) -> Vec<LoadSpecColumn> {
        let column = |name: &&str| LoadSpecColumn {
            name: name.to_string(),
            source_type: "text".into(),
            rivet_type: RivetType::Text,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
            finer_than_microsecond: false,
            in_read_key: false,
        };
        names.iter().map(column).collect()
    }

    /// The age of older sets is asked for only where two of them hold a column the newest loads lack, or where no newest load recorded any.
    #[test]
    fn the_age_of_older_sets_matters_only_where_two_hold_a_column_the_newest_lack() {
        for (recent, older, want) in [
            (vec!["a b"], vec!["a v", "v b"], true),
            (vec!["a b", "v"], vec!["a v", "v b"], false),
            (vec!["a b"], vec!["a v", "a b"], false),
            (vec!["a b"], vec![], false),
            (vec![], vec!["a"], false),
            (vec![], vec!["a", "b"], true),
        ] {
            let sets = |of: &[&str]| -> Vec<LoadSpec> {
                let spec = |names: &&str| LoadSpec {
                    export_name: "e".into(),
                    unit: None,
                    columns: set(&names.split(' ').collect::<Vec<_>>()),
                    primary_key: None,
                    run_id: None,
                    origin: "run".into(),
                    captured_at: String::new(),
                };
                of.iter().map(spec).collect()
            };
            let loaded = LoadedBy {
                recent: sets(&recent),
                older: sets(&older),
                ..LoadedBy::default()
            };
            let got = order_matters(&loaded, &set(&["a", "v"]), &Renames::default());
            assert_eq!(got, want, "{recent:?} {older:?}");
        }
    }
}
