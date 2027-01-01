//! The stop for a change stream whose source PRIMARY KEY changed between the runs one table is built from.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::load::missing_tables::remedy;
use crate::load::orchestrate::is_baseline_leg;
use crate::load::plan::{
    KeyColumns, LoadMode, LoadPlan, base_carries_delete_flag, folded, key_with_types,
};
use crate::load::renamed::{Renames, oldest_first};
use crate::load::{ObjectKind, TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpec, StateStore, TargetTable};

/// Whether what the runs of a change stream recorded decides the key `plan` keeps one row per.
fn follows_the_source_key(plan: &LoadPlan) -> bool {
    plan.mode == LoadMode::Cdc
        && plan.load.pk != KeyColumns::None
        && !seeded!("load-over-a-changed-key", true, false)
}

/// The key `plan` merges the rows of the run that recorded `spec` by: the recorded one under the names `name_now` gives, or the written one with the column that types it.
fn key_of(
    plan: &LoadPlan,
    spec: LoadSpec,
    name_now: impl Fn(&str) -> String,
) -> Option<Vec<String>> {
    let columns = (spec.columns.iter()).map(|c| (c.name.as_str(), c.source_type.as_str()));
    match key_with_types(&plan.load.pk, columns) {
        KeyColumns::Columns(written) => Some(written),
        KeyColumns::Auto => {
            let recorded = spec.primary_key?;
            Some(recorded.iter().map(|c| name_now(c)).collect())
        }
        KeyColumns::None => None,
    }
}

/// Whether both name the same columns, in any order.
fn same_key(a: &[String], b: &[String]) -> bool {
    a.iter().collect::<BTreeSet<_>>() == b.iter().collect::<BTreeSet<_>>()
}

/// The first two of `keys`, oldest first, that differ.
fn first_change(keys: &[Vec<String>]) -> Option<(&[String], &[String])> {
    keys.windows(2).find_map(|pair| match pair {
        [was, now] if !same_key(was, now) => Some((was.as_slice(), now.as_slice())),
        _ => None,
    })
}

/// Whether `runs` hold a new baseline whose load flags every base row it does not hold as deleted.
fn replaces_the_base(plan: &LoadPlan, runs: &[(String, RunManifest)]) -> bool {
    base_carries_delete_flag(plan.layout.compacts(), plan.deleted_flag)
        && runs.iter().any(|(_, m)| is_baseline_leg(m))
}

/// Whether the warehouse holds rows of `plan`, those of a `replaced` base left out.
fn holds_rows(plan: &LoadPlan, loader: &dyn TargetLoader, replaced: bool) -> Result<bool> {
    let changes = format!("{}__changes", plan.table);
    let base = (!replaced).then(|| plan.table.clone());
    for name in base.into_iter().chain([changes]) {
        if loader.object_kind(&name)? == ObjectKind::Table && loader.row_count(&name)? > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the warehouse holds rows of `plan` that loading `runs` leaves in place under their old key.
pub(crate) fn keeps_older_rows(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    runs: &[(String, RunManifest)],
) -> Result<bool> {
    holds_rows(plan, loader, replaces_the_base(plan, runs))
}

/// What the warehouse was last loaded from: the key its rows are told apart by, its columns by their names now, and its key column of many types.
struct Loaded {
    key: Vec<String>,
    columns: Vec<String>,
    untold: Option<String>,
}

impl Loaded {
    /// The last loaded run of `plan` as its recorded `spec` tells it.
    fn of(plan: &LoadPlan, spec: LoadSpec, renames: &Renames) -> Option<Self> {
        let now = |c: &str| renames.name_of_loaded(c);
        let columns = spec.columns.iter().map(|c| now(&c.name)).collect();
        let untold = untold_key(plan, &spec);
        let key = key_of(plan, spec, now)?;
        Some(Self {
            key,
            columns,
            untold,
        })
    }

    /// Whether a new baseline can flag these rows by the key `now`: each of its columns is one the base holds.
    fn can_be_flagged_by(&self, now: &[String]) -> bool {
        seeded!(
            "load-flags-a-base-without-the-new-key-column",
            true,
            now.iter().all(|c| self.columns.contains(c))
        )
    }
}

/// The written or recorded key column of the run that recorded `spec` whose values of several types its rows do not tell apart.
fn untold_key(plan: &LoadPlan, spec: &LoadSpec) -> Option<String> {
    let key = match &plan.load.pk {
        KeyColumns::Columns(written) => written.iter().map(|c| folded(c)).collect(),
        KeyColumns::Auto => spec.primary_key.clone()?,
        KeyColumns::None => return None,
    };
    let columns: Vec<_> = (spec.columns.iter())
        .map(|c| (c.name.as_str(), c.source_type.as_str()))
        .collect();
    seeded!(
        "load-merges-by-a-key-of-many-types",
        None,
        crate::types::untold_key_column(&key, &columns).map(str::to_string)
    )
}

/// The refusal text of a load keyed on `column`, whose rows do not say of which type each of its values was.
fn untold_key_refusal(fqtn: &str, export: &str, column: &str) -> String {
    format!(
        "`{fqtn}` keeps one row per `{column}`, and the rows to merge were delivered while no load \
         was keyed on it: they hold `{column}` values of several source types and no column that \
         tells them apart (number 1 and text \"1\" are both `1`), so different rows would become \
         one. Nothing was written. Drop `{fqtn}__changes` and `{fqtn}` where they exist, give the export \
         `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, and deliver the whole \
         table again, which adds that column: {}",
        remedy(LoadMode::Cdc, export)
    )
}

/// The refusal text of a load: both keys, what would go wrong, and the way on.
fn changed_key_refusal(fqtn: &str, export: &str, (was, now): (&[String], &[String])) -> String {
    format!(
        "the PRIMARY KEY of the source table of `{fqtn}` changed from ({}) to ({}). An UPDATE read \
         under the old key does not say which row of the new key it replaces, so old versions of \
         rows could stay beside the new ones. Nothing was written. Drop `{fqtn}__changes` and \
         `{fqtn}` where they exist, give the export `cdc.initial: snapshot` if it has neither that \
         nor `cdc.backfill:`, and deliver the whole table again: {}",
        was.join(", "),
        now.join(", "),
        remedy(LoadMode::Cdc, export)
    )
}

/// Refuse to build one table from runs that recorded different keys or a key whose values they do not tell apart: the `runs` to load, and the last loaded one while the warehouse holds its rows.
pub(crate) fn refuse_changed_key(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    let Some(state) = state.filter(|_| follows_the_source_key(plan)) else {
        return Ok(());
    };
    let specs = state.load_specs();
    let mut keys = Vec::new();
    let mut untold = None;
    for (manifest, run) in before_write(oldest_first(runs))? {
        let spec = before_write(specs.load_spec_of_run(
            &plan.export_name,
            plan.unit.as_deref(),
            &run.run_id,
        ))?;
        let name_now = |c: &str| renames.name_now(manifest, c);
        untold = untold.or_else(|| spec.as_ref().and_then(|spec| untold_key(plan, spec)));
        keys.extend(spec.and_then(|spec| key_of(plan, spec, name_now)));
    }
    let mut change = first_change(&keys);
    let loaded = before_write(specs.last_loaded(&plan.export_name, plan.unit.as_deref(), target))?
        .and_then(|spec| Loaded::of(plan, spec, renames));
    if let Some(was) = loaded.as_ref().filter(|_| untold.is_none())
        && was.untold.is_some()
        && before_write(holds_rows(plan, loader, false))?
    {
        untold.clone_from(&was.untold);
    }
    let fqtn = loader.fqtn(&plan.table);
    if let Some(column) = untold {
        return Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            untold_key_refusal(&fqtn, &plan.export_name, &column),
        ));
    }
    if change.is_none()
        && let (Some(was), Some(now)) = (&loaded, keys.first())
        && !same_key(&was.key, now)
        && before_write(holds_rows(
            plan,
            loader,
            replaces_the_base(plan, runs) && was.can_be_flagged_by(now),
        ))?
    {
        change = Some((&was.key, now));
    }
    match change {
        None => Ok(()),
        Some(change) => Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            changed_key_refusal(&fqtn, &plan.export_name, change),
        )),
    }
}

/// Refuse to merge a buffer by the key of a run whose load is still owed, when the loaded runs recorded another.
pub fn refuse_merge_by_another_key(
    plan: &LoadPlan,
    state: Option<&StateStore>,
    target: &TargetTable,
) -> Result<()> {
    let Some(state) = state.filter(|_| follows_the_source_key(plan)) else {
        return Ok(());
    };
    let loaded = before_write(state.load_specs().last_loaded(
        &plan.export_name,
        plan.unit.as_deref(),
        target,
    ))?
    .and_then(|spec| key_of(plan, spec, str::to_string));
    match loaded {
        Some(was) if !same_key(&was, &plan.pk) => Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            format!(
                "refusing to compact `{table}`: its rows were loaded under the key ({}), and the \
                 newest run recorded ({}). Nothing was merged and the buffer is untouched. Run \
                 `rivet load` first: it carries a renamed key column, and says how to go on after \
                 a changed PRIMARY KEY",
                was.join(", "),
                plan.pk.join(", "),
                table = target.table,
            ),
        )),
        Some(_) | None => Ok(()),
    }
}
