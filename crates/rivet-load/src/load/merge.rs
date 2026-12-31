//! The load of a target that keeps no change log: the pending runs are merged by key into `<table>` itself, in one commit.

use anyhow::Result;

use crate::load::cdc::CompactOrder;
use crate::load::orchestrate::{
    LoadInputs, LoadJob, cdc_done_line, execute_load, is_baseline_leg, split_runs, uris_to_write,
};
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::reconcile::{Keyed, latest_baseline_generation, reconcile};
use crate::load::{
    CdcLoadReport, ChangelogTarget, ObjectKind, TargetLoader, before_write, check_staged_rows,
};

/// Merging changes by key into `<table>`, on a target that keeps no change log.
pub trait MergeControl {
    /// Whether the table itself says rivet made it, so that a ledger row a killed load never wrote is not missed.
    fn is_rivets(&self) -> Result<bool>;

    /// Put `change` into `table` in one commit; a part the table already holds is not put in twice.
    fn merge(&self, table: &str, change: &Merge<'_>) -> Result<Merged>;
}

/// What one load brings to a table.
#[derive(Debug)]
pub struct Merge<'a> {
    /// The parts that take the table's place before the changes apply; left alone when the table holds them.
    pub whole: Option<Vec<String>>,
    /// The parts of each run of changes, the earliest run first.
    pub changes: Vec<Vec<String>>,
    pub pk: &'a [String],
    pub order: &'a CompactOrder,
    /// The rows the runs declare over all the parts.
    pub expected_rows: u64,
}

/// What a merge did, counted from the files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Merged {
    /// The rows of the parts given.
    pub rows: u64,
    /// The rows this merge took out of what readers see: older versions and deleted keys.
    pub hidden: u64,
}

/// Which pending runs a merge reads.
struct Selected {
    whole: Option<Keyed>,
    changes: Keyed,
    superseded: Vec<String>,
}

/// Whether the changes of `stream` are all older than the baseline that starts with `baseline`.
fn ended_before(stream: &crate::manifest::RunManifest, baseline: &Keyed) -> bool {
    let at = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    let begun = baseline.iter().map(|(_, m)| at(&m.started_at)).min();
    match (at(&stream.finished_at), begun.flatten()) {
        (Some(ended), Some(begun)) => ended < begun,
        (None, _) | (_, None) => false,
    }
}

/// The runs of a change stream: the newest baseline, and the changes that are not older than it.
fn select_stream(runs: Keyed) -> Result<Selected> {
    let (baseline, stream): (Vec<_>, Vec<_>) =
        runs.into_iter().partition(|(_, m)| is_baseline_leg(m));
    let (baseline, mut superseded) = latest_baseline_generation(baseline)?;
    let (old, changes): (Vec<_>, Vec<_>) = stream
        .into_iter()
        .partition(|(_, m)| ended_before(m, &baseline));
    superseded.extend(old.into_iter().map(|(_, m)| m.run_id));
    Ok(Selected {
        whole: (!baseline.is_empty()).then_some(baseline),
        changes,
        superseded,
    })
}

/// The runs of an incremental export: a whole-table run makes the table only where there is none.
fn select_incremental(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    runs: &Keyed,
) -> Result<Selected> {
    let mut split = split_runs(runs, plan.layout);
    if loader.object_kind(&plan.table)? != ObjectKind::Absent {
        split.whole_table_run_joins_the_log();
    }
    Ok(Selected {
        whole: split.first_pass.map(|run| vec![run]),
        changes: split.deltas,
        superseded: split.superseded,
    })
}

/// Merge the pending runs of `inputs` into the table.
fn merge_leg(
    plan: &LoadPlan,
    (loader, store, inputs): (
        &dyn TargetLoader,
        &crate::destination::gcs::GcsStore,
        &LoadInputs,
    ),
    (pk, order): (&[String], &CompactOrder),
    allow_source_drift: bool,
) -> Result<(u64, CdcLoadReport)> {
    let Some(control) = loader.merges() else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "`{}`: a load by merge reached a target that has none",
            plan.table
        );
    };
    let selected = before_write(match plan.mode {
        LoadMode::Cdc => select_stream(inputs.runs.clone()),
        LoadMode::Incremental | LoadMode::Full => select_incremental(plan, loader, &inputs.runs),
    })?;
    for id in &selected.superseded {
        eprintln!(
            "  note: run {id} is older than the latest run that read the whole table — recorded \
             as loaded, its files are not read"
        );
    }
    let used = selected.whole.iter().flatten().chain(&selected.changes);
    let manifests: Vec<_> = used.map(|(_, m)| m.clone()).collect();
    let expected_rows = before_write(reconcile(&manifests, allow_source_drift))?.file_rows;
    let uris = |runs: &[_]| match runs {
        [] => Ok(Vec::new()),
        [_, ..] => uris_to_write(store, plan, runs),
    };
    let change = Merge {
        whole: selected.whole.as_deref().map(uris).transpose()?,
        changes: selected
            .changes
            .iter()
            .map(|run| uris(std::slice::from_ref(run)))
            .collect::<Result<_>>()?,
        pk,
        order,
        expected_rows,
    };
    let done = control.merge(&plan.table, &change)?;
    let table = loader.fqtn(&plan.table);
    check_staged_rows(&table, done.rows, Some(expected_rows), || ())?;
    crate::load::after_append();
    eprintln!(
        "  merge → `{table}`: {} row(s) in the new files, {} older version(s) and deleted row(s) \
         taken out",
        done.rows, done.hidden
    );
    let report = CdcLoadReport {
        rows_appended: done.rows,
        changes_table: table.clone(),
        target: table,
        target_kind: ChangelogTarget::Table,
        source_cleaned: false,
        baseline: None,
    };
    Ok((done.rows, report))
}

/// Load a table by merging its pending runs into it.
pub(crate) fn load_by_merge(
    job: LoadJob<'_>,
    pk: &[String],
    order: &CompactOrder,
    allow_source_drift: bool,
) -> Result<Option<CdcLoadReport>> {
    let plan = job.plan;
    execute_load(
        job,
        |inputs| {
            eprintln!(
                "  merge load {} → {} | pk={} manifests={} parquet_files={} rows={}",
                plan.table,
                plan.load.target.name(),
                pk.join(","),
                inputs.integrity.manifests,
                inputs.uris.len(),
                inputs.integrity.file_rows,
            );
        },
        |loader, store, inputs, _legs| {
            let on = (loader, store, inputs);
            merge_leg(plan, on, (pk, order), allow_source_drift)
        },
        |inputs, report, cleaned| {
            report.source_cleaned = cleaned;
            eprintln!("{}", cdc_done_line(&inputs.integrity, report));
        },
    )
}
