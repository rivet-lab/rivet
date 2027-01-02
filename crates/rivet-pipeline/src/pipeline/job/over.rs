//! An interrupted `keyset_incremental` run that had delivered: it is over, so the next run starts after it and adds nothing to it.

use crate::error::Result;
use crate::manifest::destination_uri_for_manifest;
use crate::pipeline::finalize::{
    destination_of_run, may_replace_the_manifest, published_manifest, seal_an_unmarked_run,
};
use crate::pipeline::job::gates::validate_run_gate;
use crate::pipeline::job::metrics::OwedRow;
use crate::pipeline::single::commit_incremental_cursor;
use crate::pipeline::summary::RunSummary;
use crate::pipeline::{finalize, manifest_writer::Delivery};
use crate::plan::{ExtractionStrategy, KeysetPlan, ResolvedRunPlan};
use crate::state::{ProgressClaim, ReadRange, StateStore};

/// Where a run that had delivered ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Delivered {
    /// The last key it delivered; `None` when it delivered no row or no record names it.
    high: Option<String>,
    /// Whether its manifest still stands at the destination.
    published: bool,
}

/// The keyset plan of an export that goes on past its stored key.
fn continued_keyset(plan: &ResolvedRunPlan) -> Option<&KeysetPlan> {
    match &plan.strategy {
        ExtractionStrategy::Keyset(kp) if kp.checkpoint && kp.incremental => Some(kp),
        ExtractionStrategy::Keyset(_)
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => None,
    }
}

/// The last key the state records for `run`: its last page, or the end of its last range.
fn recorded_high(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    run: &str,
) -> Result<Option<String>> {
    if let Some(high) = state.parts().last_committed_cursor_high(run)? {
        return Ok(Some(high));
    }
    let ranges =
        state
            .keyset_ranges()
            .load_keyset_ranges(&plan.export_name, run, &kp.cursor_identity())?;
    Ok(ranges.last().and_then(|r| r.hi.clone()))
}

/// What the interrupted `run` of a continued keyset export delivered: its success manifest stands, or a load took it, whose cleanup may have removed that manifest; `None` while it can still be continued.
pub(crate) fn delivered(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
    run: &str,
) -> Result<Option<Delivered>> {
    let Some(kp) = continued_keyset(plan) else {
        return Ok(None);
    };
    let dest = destination_of_run(state, plan, family, run)?;
    let (high, published) = match published_manifest(&dest, run)? {
        Some(m) => (m.source.extraction.and_then(|e| e.cursor_high), true),
        None if state.loads().is_loaded(run)? => (None, false),
        None => return Ok(None),
    };
    let high = match high {
        Some(high) => Some(high),
        None => recorded_high(state, plan, kp, run)?,
    };
    Ok(Some(Delivered { high, published }))
}

/// Whether the published run `summary` stands for passes the `--validate` this run asks for.
fn passes_validation(
    warehouses: crate::load::target::Warehouses,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
) -> bool {
    if plan.validate {
        summary.validated = Some(true);
        finalize::finalize_validate_manifest(warehouses, plan, summary, "export");
    }
    validate_run_gate(summary).is_ok()
}

/// Close the interrupted run of `plan` that had delivered: its cursor is stored, its ledger row ends and its resume point goes, so this run opens one of its own.
pub(super) fn close_a_delivered_run(
    warehouses: crate::load::target::Warehouses,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
    progress: &ProgressClaim<'_>,
) -> Result<()> {
    if continued_keyset(plan).is_none() {
        return Ok(());
    }
    let Some(run) = progress.resume_run_id()? else {
        return Ok(());
    };
    let Some(ended) = delivered(state, plan, family, &run)? else {
        return Ok(());
    };
    let (export, source) = (&plan.export_name, plan.source.state_key());
    let own = ResolvedRunPlan {
        destination: destination_of_run(state, plan, family, &run)?,
        ..plan.clone()
    };
    let (_owed, mut summary) = OwedRow::opened(&own);
    summary.run_id.clone_from(&run);
    summary.cursor_high = ended.high;
    summary.cursor_low = state.cursors().get(export, &source)?.last_cursor_value;
    let stored_already = summary.cursor_low.is_some() && summary.cursor_low == summary.cursor_high;
    if ended.published && !passes_validation(warehouses, &own, &mut summary) {
        log::warn!(
            "export '{export}': interrupted run {run} had published its manifest and does not pass \
             `--validate`, so this run reads its rows again"
        );
        summary.cursor_high = None;
    } else {
        if ended.published {
            let sealed = seal_an_unmarked_run(&own.destination, &run);
            may_replace_the_manifest(export, &sealed.err().unwrap_or(Delivery::nothing_owed()))?;
        }
        log::info!(
            "export '{export}': interrupted run {run} had delivered its rows; this run starts after them"
        );
    }
    commit_incremental_cursor(state, plan, &summary)?;
    let now = chrono::Utc::now().to_rfc3339();
    let low = summary.cursor_low.as_deref();
    let range = match stored_already {
        true => ReadRange::default(),
        false => ReadRange {
            low,
            high: summary.cursor_high.as_deref().or(low),
            schema_fingerprint: None,
        },
    };
    state.metrics().keep_range(&run, &range)?;
    state.runs().finish_run(&run, "success", &now)?;
    state.keyset_ranges().clear_keyset_ranges(export, &source)?;
    state.cursors().clear_resume_run_id(export, &source)
}

/// `plan` over the folder of the interrupted keyset run it goes on with, where that is not the one `plan` resolves now: the pages that run delivered are there, and a run has one manifest.
pub(super) fn in_its_own_folder(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
    progress: &ProgressClaim<'_>,
) -> Result<Option<ResolvedRunPlan>> {
    if continued_keyset(plan).is_none() {
        return Ok(None);
    }
    let Some(run) = progress.resume_run_id()? else {
        return Ok(None);
    };
    let destination = destination_of_run(state, plan, family, &run)?;
    let uri = destination_uri_for_manifest(&destination);
    if uri == destination_uri_for_manifest(&plan.destination) {
        return Ok(None);
    }
    log::warn!(
        "export '{}': interrupted run {run} is finished where it began, at `{uri}`; the next run \
         writes to the folder of its own day",
        plan.export_name
    );
    Ok(Some(ResolvedRunPlan {
        destination,
        ..plan.clone()
    }))
}

#[cfg(test)]
mod tests {
    use crate::manifest::{ManifestStatus, RunManifest, run_unique_manifest_name};
    use crate::pipeline::finalize::tests::split_unit_success;
    use crate::pipeline::job::over::{Delivered, close_a_delivered_run, delivered};
    use crate::pipeline::job::test_support::{anchored_state, claimed, keyset_plan};
    use crate::pipeline::test_warehouse::TEST_WAREHOUSES;
    use crate::plan::ResolvedRunPlan;
    use crate::state::FinishOutcome;
    use crate::state::LoadRecord;
    use crate::state::StateStore;

    /// A continued keyset plan that writes into `dir`.
    fn plan_into(dir: &std::path::Path) -> ResolvedRunPlan {
        let mut plan = keyset_plan(true);
        plan.destination = crate::config::DestinationConfig {
            path: Some(dir.to_string_lossy().into_owned()),
            ..Default::default()
        };
        plan
    }

    /// The manifest of `run`, ending at `high`, as `name` in `dir`.
    fn publish(dir: &std::path::Path, name: &str, run: &str, high: Option<&str>, ok: bool) {
        let mut m: RunManifest = split_unit_success(run, "orders");
        (m.row_count, m.part_count) = (3, 1);
        m.parts.push(crate::manifest::ManifestPart {
            part_id: 1,
            path: "p0".into(),
            rows: 3,
            size_bytes: 1,
            content_fingerprint: "xxh3:0000000000000001".into(),
            content_md5: String::new(),
            status: crate::manifest::PartStatus::Committed,
        });
        if !ok {
            m.status = ManifestStatus::Failed;
        }
        m.source.extraction = high.map(|h| crate::manifest::ExtractionMetadata {
            strategy: "keyset".into(),
            cursor_column: Some("id".into()),
            cursor_type: None,
            cursor_low: None,
            cursor_high: Some(h.into()),
            from_first_key: None,
            source_row_count: None,
        });
        std::fs::write(dir.join(name), serde_json::to_vec(&m).unwrap()).unwrap();
    }

    /// Record that a load took run `r1`.
    fn loaded(st: &StateStore) {
        let load = LoadRecord {
            load_id: "l1".into(),
            export_name: "orders".into(),
            target: "d.orders".into(),
            warehouse: "clickhouse".into(),
            mode: "incremental".into(),
            source_run_ids: vec!["r1".into()],
            rows_loaded: 3,
            status: "success".into(),
            finished_at: "2026-03-05T10:00:00Z".into(),
            source_ident: String::new(),
        };
        st.loads().store_load(&load).unwrap();
    }

    /// Where run `r1` of the shared state ended, by what `at_rest` leaves in its prefix and its state.
    fn ended(
        plan: impl Fn(&mut ResolvedRunPlan),
        at_rest: impl Fn(&std::path::Path, &StateStore),
    ) -> Option<(Option<String>, bool)> {
        let dir = tempfile::tempdir().unwrap();
        let mut p = plan_into(dir.path());
        let st = anchored_state(&p);
        plan(&mut p);
        at_rest(dir.path(), &st);
        delivered(&st, &p, "orders", "r1")
            .unwrap()
            .map(|Delivered { high, published }| (high, published))
    }

    /// A run is over once its success manifest stands or a load took it; any other run is still continued.
    #[test]
    fn a_run_is_over_once_it_was_published_or_loaded() {
        let own = |_: &mut ResolvedRunPlan| {};
        let at = |high: &str, published| Some((Some(high.to_string()), published));
        let copy = run_unique_manifest_name("r1");
        assert_eq!(ended(own, |_, _| {}), None, "nothing published");
        assert_eq!(
            ended(own, |d, _| publish(
                d,
                "manifest.json",
                "r1",
                Some("7"),
                true
            )),
            at("7", true)
        );
        assert_eq!(
            ended(own, |d, _| {
                publish(d, "manifest.json", "r2", Some("9"), true);
                publish(d, &copy, "r1", Some("7"), true);
            }),
            at("7", true),
            "a later run replaced manifest.json"
        );
        assert_eq!(
            ended(own, |d, _| publish(
                d,
                "manifest.json",
                "r2",
                Some("9"),
                true
            )),
            None,
            "another run's manifest"
        );
        assert_eq!(
            ended(own, |d, _| publish(
                d,
                "manifest.json",
                "r1",
                Some("7"),
                false
            )),
            None,
            "a failed manifest"
        );
        assert_eq!(
            ended(own, |d, _| publish(d, "manifest.json", "r1", None, true)),
            at("3", true),
            "the state names the key the manifest does not"
        );
        assert_eq!(ended(own, |_, st| loaded(st)), at("3", false));
        assert_eq!(
            ended(
                |p| p.strategy = keyset_plan(false).strategy,
                |d, _| publish(d, "manifest.json", "r1", Some("7"), true)
            ),
            None,
            "an export that starts over"
        );
        assert_eq!(
            ended(
                |p| p.destination.destination_type = crate::config::DestinationType::Stdout,
                |_, _| {}
            ),
            None,
            "a stream keeps nothing"
        );
    }

    /// The end of the last range stands for a run that logged no page key.
    #[test]
    fn the_end_of_the_last_range_is_the_last_key_of_a_run_that_logged_none() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let st = StateStore::open_in_memory().unwrap();
        let key = plan.progress_key();
        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        let ranges = [
            (None, Some("5".into())),
            (Some("5".into()), Some("8".into())),
        ];
        st.keyset_ranges()
            .persist_keyset_ranges("orders", &key.source, "r1", "id", &ranges)
            .unwrap();
        loaded(&st);
        let ended = delivered(&st, &plan, "orders", "r1").unwrap().unwrap();
        assert_eq!(ended.high.as_deref(), Some("8"));
    }

    /// The cursor, the ledger row of `r1` and the resume point after a run of `plan` closed what it found.
    fn closed(plan: &ResolvedRunPlan, st: &StateStore) -> (Option<String>, String, Option<String>) {
        let source = plan.source.state_key();
        st.runs()
            .begin_run("r1", "orders", "file:///x", "2026-03-05T09:00:00+00:00")
            .unwrap();
        close_a_delivered_run(TEST_WAREHOUSES, st, plan, "orders", &claimed(st, plan)).unwrap();
        let row = match (st
            .runs()
            .finish_run_checked("r1", "2026-03-05T10:00:00+00:00"))
        .unwrap()
        {
            FinishOutcome::AlreadyTerminal(status) => status,
            other @ (FinishOutcome::Stamped | FinishOutcome::NotFound) => format!("{other:?}"),
        };
        (
            st.cursors()
                .get("orders", &source)
                .unwrap()
                .last_cursor_value,
            row,
            st.cursors().get_resume_run_id("orders", &source).unwrap(),
        )
    }

    /// A run that had delivered is closed at its last key and marked, and one that had not is left to be continued.
    #[test]
    fn a_delivered_run_is_closed_and_another_is_left_to_be_continued() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = plan_into(dir.path());
        let kept = (None, "Stamped".to_string(), Some("r1".to_string()));
        assert_eq!(closed(&plan, &anchored_state(&plan)), kept);

        publish(dir.path(), "manifest.json", "r1", Some("7"), true);
        let st = anchored_state(&plan);
        assert_eq!(
            closed(&plan, &st),
            (Some("7".into()), "success".into(), None)
        );
        let ranges = st.keyset_ranges().load_keyset_ranges("orders", "r1", "id");
        assert_eq!(ranges.unwrap().len(), 0);
        for name in ["_SUCCESS", &run_unique_manifest_name("r1")] {
            assert!(dir.path().join(name).is_file(), "{name} was owed");
        }

        plan.validate = true;
        assert_eq!(
            closed(&plan, &anchored_state(&plan)),
            (None, "success".into(), None),
            "a run whose part is gone does not pass `--validate`: its rows are read again"
        );
    }

    /// A closed run keeps the key it started after and its last one, as far as the stored key still tells them.
    #[test]
    fn a_closed_run_keeps_the_range_it_read() {
        let range = |stored: Option<&str>, validate: bool| {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = plan_into(dir.path());
            plan.validate = validate;
            publish(dir.path(), "manifest.json", "r1", Some("7"), true);
            let st = anchored_state(&plan);
            if let Some(key) = stored {
                let at = plan.progress_key();
                st.cursors().update_with_column(&at, key).unwrap();
            }
            st.runs()
                .begin_run("r1", "orders", "file:///x", "2026-03-05T09:00:00+00:00")
                .unwrap();
            let source = plan.source.state_key();
            st.runs().record_run_source("r1", &source).unwrap();
            st.metrics()
                .project_running_aggregate("r1", "orders", "keyset", "parquet")
                .unwrap();
            close_a_delivered_run(TEST_WAREHOUSES, &st, &plan, "orders", &claimed(&st, &plan))
                .unwrap();
            let scope = crate::state::RunScope::new("orders", &source);
            let due = st.history(scope).promise().unwrap().due().stands.pop();
            due.map(|run| [run.cursor_low, run.cursor_high])
        };
        let of = |low: Option<&str>, high: Option<&str>| {
            Some([low, high].map(|v| v.map(str::to_string)))
        };
        assert_eq!(range(Some("4"), false), of(Some("4"), Some("7")));
        assert_eq!(range(None, false), of(None, Some("7")));
        let told = "its own last key was stored: where it started is not told";
        assert_eq!(range(Some("7"), false), of(None, None), "{told}");
        let again = "its rows are read again";
        assert_eq!(range(Some("4"), true), None, "{again}");
    }

    /// A published run whose copy the store refuses stops the next run, which would replace the only record of it.
    #[test]
    fn a_published_run_that_cannot_be_marked_stops_the_next_run() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        publish(dir.path(), "manifest.json", "r1", Some("7"), true);
        std::fs::create_dir_all(dir.path().join(run_unique_manifest_name("r1")).join("x")).unwrap();
        let st = anchored_state(&plan);
        let stop =
            close_a_delivered_run(TEST_WAREHOUSES, &st, &plan, "orders", &claimed(&st, &plan))
                .unwrap_err();
        crate::error::assert_coded(&stop, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
    }

    /// A run published under the prefix of its own day is found and marked there by a run of a later day.
    #[test]
    fn a_run_published_under_an_earlier_day_is_closed_and_marked_there() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let [day, today] = ["2026-03-05", "2026-03-06"].map(|d| dir.path().join(d));
        for at in [&day, &today] {
            std::fs::create_dir_all(at).unwrap();
        }
        let mut plan = plan_into(&today);
        plan.destination_written = Some(format!("file://{root}/{{date}}"));
        publish(&day, "manifest.json", "r1", Some("7"), true);
        let st = anchored_state(&plan);
        let uri = format!("file://{}", day.display());
        st.runs()
            .begin_run("r1", "orders", &uri, "2026-03-05T23:00:00+00:00")
            .unwrap();
        close_a_delivered_run(TEST_WAREHOUSES, &st, &plan, "orders", &claimed(&st, &plan)).unwrap();
        assert!(day.join("_SUCCESS").is_file());
        assert_eq!(std::fs::read_dir(&today).unwrap().count(), 0);
        let source = plan.source.state_key();
        let kept = st.cursors().get("orders", &source).unwrap();
        assert_eq!(kept.last_cursor_value.as_deref(), Some("7"));
    }

    /// `check` lets a parallel run start after a published sequential run and refuses it over one that was not.
    #[test]
    fn a_parallel_run_may_follow_a_published_sequential_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = plan_into(dir.path());
        let st = anchored_state(&plan);
        let source = plan.source.state_key();
        st.keyset_ranges()
            .clear_keyset_ranges("orders", &source)
            .unwrap();
        if let crate::plan::ExtractionStrategy::Keyset(kp) = &mut plan.strategy {
            kp.parallel = 3;
        }
        let checked = || {
            let progress = claimed(&st, &plan);
            crate::pipeline::keyset::anchor::refuse_unresumable_anchor(&st, &plan, &progress)
        };
        let refused = checked().unwrap_err();
        crate::error::assert_coded(
            &refused,
            "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
            5,
        );
        publish(dir.path(), "manifest.json", "r1", Some("7"), true);
        checked().unwrap();
    }
}
