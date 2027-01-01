//! The stop for runs the state knows as delivered and never loaded, whose manifests are gone from the prefix.

use crate::error::Result;
use crate::load::before_write;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::reconcile::lost_part_remedy;
use crate::manifest::RunManifest;
use crate::state::{Due, PromisedRun, RunScope, StateStore};
use anyhow::Context as _;

/// A run manifest under its bucket path.
type Keyed = (String, RunManifest);

/// How many lost runs a refusal names before it counts the rest.
const LOST_SHOWN: usize = 5;

/// Whether `run` delivered a file under the prefix `load` reads: at it, below it, or in the table's folder of a run over several tables.
fn delivers_to(run: &PromisedRun, load: &str) -> bool {
    let load = load.trim_end_matches('/');
    let below = load.strip_prefix(run.prefix.trim_end_matches('/'));
    match below.and_then(|rest| rest.strip_prefix('/')) {
        Some(folder) => {
            let folder = format!("{folder}/");
            run.files.iter().any(|f| f.file_name.starts_with(&folder))
        }
        None => run.is_within(load),
    }
}

/// The runs a load of `plan` has to find under its prefix, by the state: asked before the prefix is listed, so a run that ends in between is not missed there.
pub(crate) fn due_at(plan: &LoadPlan, state: &StateStore) -> Result<Due> {
    let scope = RunScope::new(&plan.export_name, &plan.source_key);
    let mut exports = match plan.mode {
        LoadMode::Cdc => before_write(state.history(scope).baseline_exports())?,
        LoadMode::Full | LoadMode::Incremental => Vec::new(),
    };
    exports.push(plan.export_name.clone());
    let mut due = Due {
        stands: Vec::new(),
        not_told: Vec::new(),
    };
    for export in &exports {
        let scope = RunScope::new(export, &plan.source_key);
        let runs = state.history(scope).promise().with_context(|| {
            format!(
                "cannot read which finished runs of `{export}` are not loaded yet; refusing a load \
                 that could pass over one"
            )
        });
        let of_export = before_write(runs)?.due();
        due.stands.extend(of_export.stands);
        due.not_told.extend(of_export.not_told);
    }
    due.stands.retain(|run| delivers_to(run, &plan.gcs_prefix));
    due.not_told
        .retain(|(run, _)| delivers_to(run, &plan.gcs_prefix));
    Ok(due)
}

/// How an export loaded in `mode` delivers the rows of a run that is gone.
fn lost_run_remedy(mode: LoadMode, export: &str) -> String {
    let again = lost_part_remedy(mode);
    match mode {
        LoadMode::Full | LoadMode::Cdc => again.to_string(),
        LoadMode::Incremental => format!(
            "run `rivet run -c <config> --export {export} --resume`, which reads the lost rows \
             again, then load. Where that run refuses, {again}"
        ),
    }
}

/// The refusal text: the lost runs, that no row was written, and the remedy for the mode of `plan`.
fn lost_runs_refusal(plan: &LoadPlan, lost: &[&PromisedRun]) -> String {
    let named: Vec<&str> = lost
        .iter()
        .take(LOST_SHOWN)
        .map(|r| r.run_id.as_str())
        .collect();
    let more = match lost.len().checked_sub(LOST_SHOWN) {
        None | Some(0) => String::new(),
        Some(n) => format!(" and {n} more"),
    };
    format!(
        "`{}`: by the state, {} finished run(s) were never loaded, and no manifest of theirs is \
         under {} any more: {}{more}. The files were removed before their load, or the state was \
         put back from a copy older than that load; no row was written to the target, and going on \
         could leave theirs out. Restore the files with their manifests from a backup and load again. \
         Without one: {}",
        plan.table,
        lost.len(),
        plan.gcs_prefix,
        named.join(", "),
        lost_run_remedy(plan.mode, &plan.export_name)
    )
}

/// Refuse a load whose prefix `listed` lacks the manifest of a run that has to be there by `due`; of one nobody can tell it of, warn.
pub(crate) fn refuse_lost_runs(plan: &LoadPlan, due: &Due, listed: &[Keyed]) -> Result<()> {
    let staged: std::collections::HashSet<&str> =
        listed.iter().map(|(_, m)| m.run_id.as_str()).collect();
    for warning in due.lost_untold(&plan.export_name, |run| {
        !staged.contains(run.run_id.as_str())
    }) {
        log::warn!(target: "rivet::load::lost_runs", "{warning}");
    }
    let lost: Vec<&PromisedRun> = due
        .stands
        .iter()
        .filter(|run| !staged.contains(run.run_id.as_str()))
        .collect();
    if seeded!("load-passes-over-a-lost-run", true, lost.is_empty()) {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::LOAD_RUN_NOT_LOADABLE,
        "{}",
        lost_runs_refusal(plan, &lost)
    )
}
