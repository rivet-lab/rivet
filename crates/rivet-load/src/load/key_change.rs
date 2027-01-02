//! The stop for a change stream whose source PRIMARY KEY changed between the runs one table is built from.

use std::collections::BTreeSet;

use crate::error::Result;
use crate::load::missing_tables::{remedy, whole_table_again};
use crate::load::orchestrate::is_baseline_leg;
use crate::load::plan::{
    KeyColumns, LoadMode, LoadPlan, base_carries_delete_flag, file_name, folded,
};
use crate::load::renamed::{Renames, oldest_first};
use crate::load::{ObjectKind, TargetLoader, before_write, refused};
use crate::manifest::RunManifest;
use crate::state::{LoadSpecColumn, StateStore, TargetTable};

/// Whether `plan` keeps one row per key the runs of a change stream recorded from the source.
fn follows_the_source_key(plan: &LoadPlan) -> bool {
    plan.mode == LoadMode::Cdc
        && plan.load.pk == KeyColumns::Auto
        && !seeded!("load-over-a-changed-key", true, false)
}

/// Whether both name the same columns, in any order.
fn same_key(a: &[String], b: &[String]) -> bool {
    a.iter().collect::<BTreeSet<_>>() == b.iter().collect::<BTreeSet<_>>()
}

/// Whether rows read by the key `read` are told apart by `merged` too: an UPDATE that moves a column of `merged` then carried the delete of the row it replaced.
fn covers(read: &[String], merged: &[String]) -> bool {
    let same = |a: &String, b: &String| folded(a).eq_ignore_ascii_case(&folded(b));
    merged.iter().all(|m| read.iter().any(|r| same(r, m)))
}

/// The columns every one of `keys` holds, in the order of the first.
fn shared_by(keys: &[Vec<String>]) -> Vec<String> {
    let first = keys.first().cloned().unwrap_or_default();
    first
        .into_iter()
        .filter(|c| keys.iter().all(|key| covers(key, std::slice::from_ref(c))))
        .collect()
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

/// Whether the warehouse holds rows of `plan` that loading `runs` leaves in place under their old key.
pub(crate) fn keeps_older_rows(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    runs: &[(String, RunManifest)],
) -> Result<bool> {
    Ok(!tables_kept(plan, loader, runs)?.is_empty())
}

/// The tables of `plan` whose rows loading `runs` leaves in place.
fn tables_kept(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    runs: &[(String, RunManifest)],
) -> Result<Vec<String>> {
    let changes = format!("{}__changes", plan.table);
    let base = (!replaces_the_base(plan, runs)).then(|| plan.table.clone());
    let mut kept = Vec::new();
    for name in base.into_iter().chain([changes]) {
        if loader.object_kind(&name)? == ObjectKind::Table && loader.row_count(&name)? > 0 {
            kept.push(name);
        }
    }
    Ok(kept)
}

/// The key columns of `plan` that `held` has none of, by any name `same` takes for one.
fn keys_absent(plan: &LoadPlan, held: &[String], same: impl Fn(&str, &str) -> bool) -> Vec<String> {
    let is_held = |key: &String| {
        let names = [
            key.clone(),
            folded(key),
            file_name(&plan.renames, key).into(),
        ];
        held.iter().any(|h| names.iter().any(|n| same(h, n)))
    };
    plan.pk.iter().filter(|k| !is_held(k)).cloned().collect()
}

/// The refusal text: who holds the rows without a key, the columns they lack, and the way on.
fn keyless_rows_refusal(fqtn: &str, plan: &LoadPlan, holder: &str, absent: &[String]) -> String {
    let columns: Vec<String> = absent.iter().map(|c| format!("`{c}`")).collect();
    format!(
        "the key of `{fqtn}` names the column {}, and {holder} holds rows without it: the column \
         was renamed or added in the source, or `load.pk` was changed. Those rows would have NULL \
         for a key, so they would be served as one row, or beside the same rows read again. \
         Nothing was written. To go on, {}",
        columns.join(", "),
        whole_table_again(fqtn, plan)
    )
}

/// Refuse a load that folds rows by a key some of them have no column of: the tables it writes to that keep their rows, and the `runs` it reads.
pub(crate) fn refuse_rows_without_the_key(
    plan: &LoadPlan,
    state: &StateStore,
    loader: &dyn TargetLoader,
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    if plan.mode == LoadMode::Full
        || runs.is_empty()
        || seeded!("load-over-rows-without-the-key", true, false)
    {
        return Ok(());
    }
    let same = |a: &str, b: &str| loader.same_column(a, b);
    let refuse = |holder: String, absent: Vec<String>| {
        let fqtn = loader.fqtn(&plan.table);
        Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            keyless_rows_refusal(&fqtn, plan, &holder, &absent),
        ))
    };
    for table in before_write(tables_kept(plan, loader, runs))? {
        let held = before_write(loader.column_names(&table))?;
        let held: Vec<String> = held.iter().map(|c| renames.name_of_loaded(c)).collect();
        let absent = keys_absent(plan, &held, same);
        if !held.is_empty() && !absent.is_empty() {
            return refuse(format!("`{}`", loader.fqtn(&table)), absent);
        }
    }
    let (specs, unit) = (state.load_specs(), plan.unit.as_deref());
    for (manifest, run) in runs.iter().filter(|(_, run)| run.row_count > 0) {
        let spec = before_write(specs.load_spec_of_run(&plan.export_name, unit, &run.run_id))?;
        let columns = spec.map(|s| s.columns).unwrap_or_default();
        let name = |c: &LoadSpecColumn| renames.name_now(manifest, &c.name);
        let held: Vec<String> = columns.iter().map(name).collect();
        let absent = keys_absent(plan, &held, same);
        if !held.is_empty() && !absent.is_empty() {
            return refuse(format!("run `{}`", run.run_id), absent);
        }
    }
    Ok(())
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

/// Refuse to build one table from runs that recorded different keys: the `runs` to load, and the last loaded one while the warehouse holds its rows.
pub(crate) fn refuse_changed_key(
    plan: &LoadPlan,
    state: &StateStore,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    if !follows_the_source_key(plan) {
        return Ok(());
    }
    let specs = state.load_specs();
    let mut keys = Vec::new();
    for (manifest, run) in before_write(oldest_first(runs))? {
        let spec = before_write(specs.load_spec_of_run(
            &plan.export_name,
            plan.unit.as_deref(),
            &run.run_id,
        ))?;
        if let Some(key) = spec.and_then(|s| s.primary_key) {
            keys.push(key.iter().map(|c| renames.name_now(manifest, c)).collect());
        }
    }
    let mut change = first_change(&keys);
    let loaded =
        before_write(specs.last_loaded_key(&plan.export_name, plan.unit.as_deref(), target))?.map(
            |key| {
                key.iter()
                    .map(|c| renames.name_of_loaded(c))
                    .collect::<Vec<_>>()
            },
        );
    if change.is_none()
        && let (Some(was), Some(now)) = (&loaded, keys.first())
        && !same_key(was, now)
        && before_write(keeps_older_rows(plan, loader, runs))?
    {
        change = Some((was, now));
    }
    match change {
        None => Ok(()),
        Some(change) => Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            changed_key_refusal(&loader.fqtn(&plan.table), &plan.export_name, change),
        )),
    }
}

/// The refusal text of a load keyed by columns its rows were not read by: both keys, what would go wrong, and the ways on; the old key is one of them unless the table holds rows `loaded` by another.
fn wider_key_refusal(
    fqtn: &str,
    plan: &LoadPlan,
    read: &[Vec<String>],
    loaded: Option<&Vec<String>>,
) -> String {
    let was = shared_by(read);
    let fits = loaded.is_none_or(|key| covers(key, &was) && covers(&was, key));
    let back = match was.is_empty() || !fits {
        true => String::new(),
        false => format!(
            "To keep the table, set `pk: [{}]` in the export's `load:` block and load again. ",
            was.join(", ")
        ),
    };
    format!(
        "the key of `{fqtn}` is now ({}), and rows of it were read by the key ({}). An UPDATE read by \
         that key does not say which row of the new key it replaces, so old versions of rows would \
         stay beside the new ones. Nothing was written. {back}To load by the new key, drop \
         `{fqtn}__changes` and `{fqtn}` where they exist, give the export `cdc.initial: snapshot` if \
         it has neither that nor `cdc.backfill:`, and deliver the whole table again: {}",
        plan.pk.join(", "),
        read.iter()
            .map(|key| key.join(", "))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join("), ("),
        remedy(LoadMode::Cdc, &plan.export_name)
    )
}

/// Refuse to load a stream keyed by a column that its `runs`, or the last loaded one while the warehouse holds its rows, were not read by.
pub(crate) fn refuse_wider_key(
    plan: &LoadPlan,
    state: &StateStore,
    (loader, target): (&dyn TargetLoader, &TargetTable),
    (runs, renames): (&[(String, RunManifest)], &Renames),
) -> Result<()> {
    if plan.mode != LoadMode::Cdc || seeded!("load-by-a-key-the-runs-did-not-read", true, false) {
        return Ok(());
    }
    let specs = state.load_specs();
    let unit = plan.unit.as_deref();
    let mut read: Vec<Vec<String>> = Vec::new();
    for (manifest, run) in runs {
        let spec = before_write(specs.load_spec_of_run(&plan.export_name, unit, &run.run_id))?;
        if let Some(key) = spec.and_then(|s| s.read_key()) {
            read.push(key.iter().map(|c| renames.name_now(manifest, c)).collect());
        }
    }
    let loaded: Option<Vec<String>> =
        before_write(specs.last_loaded_read_key(&plan.export_name, unit, target))?
            .map(|key| key.iter().map(|c| renames.name_of_loaded(c)).collect());
    if let Some(key) = loaded.as_ref().filter(|key| !covers(key, &plan.pk))
        && before_write(keeps_older_rows(plan, loader, runs))?
    {
        read.push(key.clone());
    }
    read.retain(|key| !covers(key, &plan.pk));
    match read.is_empty() {
        true => Ok(()),
        false => Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            wider_key_refusal(&loader.fqtn(&plan.table), plan, &read, loaded.as_ref()),
        )),
    }
}

/// Refuse to merge a buffer by the key of a run whose load is still owed, when the loaded runs recorded another.
pub fn refuse_merge_by_another_key(
    plan: &LoadPlan,
    state: &StateStore,
    target: &TargetTable,
) -> Result<()> {
    let (specs, unit) = (state.load_specs(), plan.unit.as_deref());
    let source_key = match follows_the_source_key(plan) {
        true => before_write(specs.last_loaded_key(&plan.export_name, unit, target))?
            .filter(|was| !same_key(was, &plan.pk)),
        false => None,
    };
    let read = before_write(specs.last_loaded_read_key(&plan.export_name, unit, target))?;
    let other = source_key.or_else(|| {
        read.filter(|was| {
            seeded!(
                "load-by-a-key-the-runs-did-not-read",
                false,
                !covers(was, &plan.pk)
            )
        })
    });
    match other {
        Some(was) => Err(refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            format!(
                "refusing to compact `{table}`: its rows were loaded under the key ({}), and the \
                 merge would be keyed by ({}). Nothing was merged and the buffer is untouched. Run \
                 `rivet load` first: it carries a renamed key column, and says how to go on after \
                 a changed key",
                was.join(", "),
                plan.pk.join(", "),
                table = target.table,
            ),
        )),
        None => Ok(()),
    }
}
