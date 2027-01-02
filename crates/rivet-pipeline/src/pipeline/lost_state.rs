//! An export the state database knows nothing of, over a destination that still holds what it delivered.

use crate::error::{Outage, Result};
use crate::pipeline::finalize;
use crate::plan::ResolvedRunPlan;
use crate::state::{ProgressKey, StateStore};

/// How far an earlier run of the export delivered, read from its manifest.
struct Delivered {
    run_id: String,
    cursor: String,
    column: Option<String>,
    finished_at: String,
}

/// The newest successful run of `plan`'s export that left a cursor in a manifest at its destination.
fn newest_delivery(plan: &ResolvedRunPlan) -> Result<Option<Delivered>> {
    let found = finalize::success_manifests(&plan.destination, &plan.export_name)?;
    Ok(found
        .into_iter()
        .filter_map(|m| {
            let extraction = m.source.extraction?;
            Some(Delivered {
                run_id: m.run_id,
                cursor: extraction.cursor_high?,
                column: extraction.cursor_column,
                finished_at: m.finished_at,
            })
        })
        .max_by(|a, b| a.finished_at.cmp(&b.finished_at)))
}

/// What the destination holds of an export that continues from a stored cursor and that `state` has no record of, neither a delivery nor the run that made it; `None` for the state database is one that does not exist, and `read` decides what an unreadable destination means.
fn unrecorded_delivery(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    read: impl FnOnce(Result<Option<Delivered>>) -> Result<Option<Delivered>>,
) -> Result<Option<Delivered>> {
    if !plan.strategy.continues_stored_cursor() {
        return Ok(None);
    }
    if let Some(state) = state
        && state.cursors().recorded_a_delivery(&plan.export_name)?
    {
        return Ok(None);
    }
    let Some(was) = read(newest_delivery(plan))? else {
        return Ok(None);
    };
    let knows_the_run = state.map_or(Ok(None), |s| s.runs().run_status_of(&was.run_id))?;
    Ok(seeded!(
        "known-run-taken-for-lost-state",
        true,
        knows_the_run.is_none()
    )
    .then_some(was))
}

/// The refusal of `plan`'s export over what `was` delivered; `loaded` when its config has a `load:` block, whose ledger was lost with the cursor.
fn lost_error(plan: &ResolvedRunPlan, was: &Delivered, loaded: bool) -> anyhow::Error {
    let (export, Delivered { run_id, cursor, .. }) = (&plan.export_name, was);
    let place = crate::manifest::destination_uri_for_manifest(&plan.destination);
    let way_on = if accepts_the_manifest(plan, loaded) {
        format!(
            "If it is gone, `rivet state accept -c <config> --export {export}` takes cursor \
             `{cursor}` from that manifest and the next run continues from it. To start over \
             with a full pass, empty `{place}` first or give the export a destination of its own."
        )
    } else {
        let warehouse = if loaded {
            "; `rivet load` then refuses the warehouse table it has no record of, and loads the \
             whole table again once that one is dropped"
        } else {
            ""
        };
        format!(
            "If it is gone, start over with a full pass: empty `{place}` first or give the \
             export a destination of its own{warehouse}."
        )
    };
    crate::error::coded(
        crate::error::codes::STATE_PROGRESS_LOST,
        format!(
            "export '{export}': the state database has no record of it, but the manifest of run \
             {run_id} at `{place}` says it was delivered there up to cursor `{cursor}` — a run \
             would read the whole table again and deliver it beside those rows; nothing was read \
             or written.\n  \
             Hint: put back the state database that run wrote (the `.rivet_state.db` beside the \
             config, or the one `RIVET_STATE_URL` names). {way_on}"
        ),
    )
}

/// Whether `rivet state accept` may take the cursor of `plan`'s export from its manifest: not for a partition, whose progress it does not hold, nor for a loaded export, whose warehouse table the lost load ledger vouched for.
fn accepts_the_manifest(plan: &ResolvedRunPlan, loaded: bool) -> bool {
    plan.catalog_query.is_none() && !loaded
}

/// Refuse to read a table from the start when its export's manifest says it was delivered up to a cursor the state database knows nothing of; `outage` is for a destination that does not answer.
pub(super) fn refuse_lost_state(
    state: Option<&StateStore>,
    plan: &ResolvedRunPlan,
    loaded: bool,
    outage: Outage,
) -> Result<()> {
    let read = |found| {
        let what = format!(
            "export '{}': the state database has no record of it, and looking for an earlier delivery at the destination",
            plan.export_name
        );
        crate::error::or_unguarded(&what, found, outage).map(Option::flatten)
    };
    match unrecorded_delivery(state, plan, read)?
        .filter(|_| seeded!("lost-state-reads-from-the-start", false, true))
    {
        Some(was) => Err(lost_error(plan, &was, loaded)),
        None => Ok(()),
    }
}

/// Store the cursor the export's manifest names under `key`, on the operator's word: what was kept, `None` when there is nothing to take or the state has a record of the export.
pub(super) fn accept_from_the_manifest(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    key: &ProgressKey,
    loaded: bool,
) -> Result<Option<String>> {
    let Some(was) = unrecorded_delivery(Some(state), plan, |found| found)? else {
        return Ok(None);
    };
    if !accepts_the_manifest(plan, loaded) {
        return Err(lost_error(plan, &was, loaded));
    }
    if let (Some(wrote), Some(reads)) = (&was.column, &key.column)
        && wrote != reads
    {
        crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_OWNER_MISMATCH,
            "export '{}': run {} delivered it up to `{}` of `{wrote}`, but the export now \
             progresses on `{reads}`; nothing was changed.\n  \
             Hint: restore the previous cursor (`{wrote}`), or give the export a destination of \
             its own for a full pass.",
            plan.export_name,
            was.run_id,
            was.cursor,
        );
    }
    state.cursors().update_with_column(key, &was.cursor)?;
    Ok(Some(format!(
        "cursor `{}` is taken from the manifest of run {} by `rivet state accept`",
        was.cursor, was.run_id
    )))
}

#[cfg(test)]
mod tests {
    use crate::error::Outage;
    use crate::pipeline::lost_state::{accept_from_the_manifest, refuse_lost_state};
    use crate::pipeline::single::refuse_past_the_manifest;
    use crate::plan::ResolvedRunPlan;
    use crate::state::{ProgressKey, StateStore};

    /// An incremental plan of `orders` on column `id` delivering to `dir`.
    fn plan(dir: &std::path::Path) -> ResolvedRunPlan {
        let mut plan = crate::plan::test_support::test_plan();
        plan.export_name = "orders".into();
        plan.strategy =
            crate::plan::ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode: Default::default(),
                settle: None,
            });
        plan.destination.path = Some(dir.to_string_lossy().into_owned());
        plan
    }

    /// Write the manifest `name` of a run of `export` that ended at `at` with `status`, up to `high` of `id`.
    fn manifest(
        dir: &std::path::Path,
        name: &str,
        (export, status, at): (&str, &str, &str),
        high: Option<&str>,
    ) {
        let range = high.map_or(String::new(), |h| {
            format!(r#", "cursor_column": "id", "cursor_high": "{h}""#)
        });
        std::fs::write(
            dir.join(name),
            format!(
                r#"{{"manifest_version": 1, "run_id": "r{at}", "export_name": "{export}",
                "export_family": "{export}", "mode": "incremental", "started_at": "",
                "finished_at": "{at}", "status": "{status}",
                "source": {{"engine": "postgres", "extraction": {{"strategy": "incremental"{range}}}}},
                "destination": {{"kind": "local", "uri": "x"}}, "format": "parquet",
                "compression": "zstd", "schema_fingerprint": "", "row_count": 0,
                "part_count": 0, "parts": []}}"#
            ),
        )
        .unwrap();
    }

    fn state() -> StateStore {
        StateStore::open_in_memory().unwrap()
    }

    /// The text of the refusal of `plan` over `state`, checked for its code and exit; `None` when it passes.
    fn said(state: Option<&StateStore>, plan: &ResolvedRunPlan, loaded: bool) -> Option<String> {
        let e = refuse_lost_state(state, plan, loaded, Outage::Stops).err()?;
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_PROGRESS_LOST")
        );
        assert_eq!(crate::error::classify_exit(&e), 5);
        Some(format!("{e:#}"))
    }

    #[test]
    fn a_delivery_the_state_has_no_record_of_stops_the_run_and_names_its_newest_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let (plan, state) = (plan(dir.path()), state());
        assert_eq!(said(Some(&state), &plan, false), None, "an empty place");
        let at = |n| ("orders", "success", n);
        manifest(dir.path(), "manifest-r1.json", at("1"), Some("40"));
        manifest(dir.path(), "manifest-r2.json", at("2"), Some("55"));
        manifest(dir.path(), "manifest-r3.json", at("3"), None);
        manifest(dir.path(), "manifest.json", at("3"), None);
        for state in [Some(&state), None] {
            let said = said(state, &plan, false).expect("refused");
            for want in [
                "run r2",
                "cursor `55`",
                "`rivet state accept -c <config> --export orders` takes cursor `55`",
                "nothing was read or written",
            ] {
                assert!(said.contains(want), "{want}\n{said}");
            }
        }
    }

    /// A bucket that answers every request with `status`, and the plan that delivers to it.
    fn bucket_answering(
        kind: crate::config::DestinationType,
        status: u16,
    ) -> (crate::test_stub::http::Stand, ResolvedRunPlan) {
        let stand = crate::test_stub::http::Stand::start(move |_, _| (status, String::new()));
        let mut plan = plan(std::path::Path::new("unused"));
        plan.destination = crate::config::DestinationConfig {
            destination_type: kind,
            bucket: Some("b".into()),
            region: Some("us-east-1".into()),
            allow_anonymous: true,
            endpoint: Some(stand.endpoint().into()),
            ..Default::default()
        };
        (stand, plan)
    }

    #[test]
    fn a_destination_that_may_not_be_read_is_told_and_one_that_fails_for_now_stops_the_run() {
        use crate::config::DestinationType::{Gcs, S3};
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let ask = |plan: &ResolvedRunPlan, outage| {
            [
                refuse_lost_state(Some(&state()), plan, false, outage),
                refuse_past_the_manifest(plan, Some("40".into()), outage),
            ]
        };
        for (kind, export) in [(Gcs, "orders_unread_gcs"), (S3, "orders_unread_s3")] {
            let told = || captured_warnings_mentioning(export).len();
            let (_closed, mut plan) = bucket_answering(kind, 403);
            plan.export_name = export.into();
            assert!(ask(&plan, Outage::Stops).iter().all(Result::is_ok));
            assert_eq!(told(), 2, "{export}");
            let accept = accept_from_the_manifest(&state(), &plan, &plan.progress_key(), false);
            assert!(accept.is_err(), "nothing is accepted unread");

            let (_busy, mut plan) = bucket_answering(kind, 503);
            plan.export_name = export.into();
            assert!(ask(&plan, Outage::Stops).iter().all(Result::is_err));
            assert_eq!(told(), 2, "{export}");
            assert!(ask(&plan, Outage::IsTold).iter().all(Result::is_ok));
            assert_eq!(told(), 4, "{export}");
        }
    }

    /// One damaged manifest hides neither the others nor itself.
    #[test]
    fn a_damaged_manifest_beside_a_readable_one_is_passed_over_and_alone_it_is_told() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("manifest-r0.json"), "{").unwrap();
        let mut plan = plan(dir.path());
        plan.export_name = "orders_damaged".into();
        let told = || captured_warnings_mentioning("orders_damaged").len();
        assert_eq!(said(Some(&state()), &plan, false), None);
        assert_eq!(told(), 1);
        let at = ("orders_damaged", "success", "1");
        manifest(dir.path(), "manifest-r1.json", at, Some("40"));
        assert!(said(Some(&state()), &plan, false).is_some());
        assert_eq!(told(), 2);
    }

    #[test]
    fn only_a_successful_run_of_this_export_with_a_cursor_is_a_delivery() {
        for (export, status, high) in [
            ("users", "success", Some("40")),
            ("orders", "failed", Some("40")),
            ("orders", "running", Some("40")),
            ("orders", "success", None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            manifest(dir.path(), "manifest.json", (export, status, "1"), high);
            let verdict = said(Some(&state()), &plan(dir.path()), false);
            assert_eq!(verdict, None, "{export} {status} {high:?}");
        }
    }

    #[test]
    fn a_mode_that_reads_everything_and_a_state_that_knows_the_export_pass() {
        let dir = tempfile::tempdir().unwrap();
        manifest(
            dir.path(),
            "manifest.json",
            ("orders", "success", "1"),
            Some("40"),
        );
        let mut full = plan(dir.path());
        full.strategy = crate::plan::ExtractionStrategy::Snapshot;
        assert_eq!(said(Some(&state()), &full, false), None);
        let plan = plan(dir.path());
        let part = state();
        part.parts()
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "p0",
                rows: 3,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        assert_eq!(said(Some(&part), &plan, false), None, "after a state reset");
        let cursor = state();
        cursor
            .cursors()
            .update_with_column(&plan.progress_key(), "40")
            .unwrap();
        assert_eq!(said(Some(&cursor), &plan, false), None, "its own cursor");
    }

    /// A state that took the start of the run and nothing after it is not a lost one: the next run goes on without the operator.
    #[test]
    fn a_state_that_knows_the_run_of_the_manifest_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let at = ("orders", "success", "1");
        manifest(dir.path(), "manifest.json", at, Some("40"));
        let (plan, state) = (plan(dir.path()), state());
        let begin = |run_id: &str| {
            let source = plan.source.state_key();
            let started = "2026-01-01T00:00:00Z";
            let runs = state.runs();
            runs.begin_run_under_lease(run_id, "orders", &source, "x", started)
        };
        begin("another").unwrap();
        assert!(said(Some(&state), &plan, false).is_some());
        begin("r1").unwrap();
        assert_eq!(said(Some(&state), &plan, false), None);
    }

    #[test]
    fn accept_takes_the_cursor_of_the_manifest_once() {
        let dir = tempfile::tempdir().unwrap();
        manifest(
            dir.path(),
            "manifest.json",
            ("orders", "success", "1"),
            Some("40"),
        );
        let (plan, state) = (plan(dir.path()), state());
        let accept = || accept_from_the_manifest(&state, &plan, &plan.progress_key(), false);
        let kept = accept().unwrap().expect("taken");
        assert!(
            kept.contains("cursor `40`") && kept.contains("run r1"),
            "{kept}"
        );
        assert_eq!(said(Some(&state), &plan, false), None);
        let claim = state.progress().claim(plan.progress_key()).unwrap();
        let stored = claim.cursor().unwrap().last_cursor_value;
        assert_eq!(stored.as_deref(), Some("40"));
        assert_eq!(accept().unwrap(), None, "the state has a record now");
    }

    #[test]
    fn accept_refuses_another_cursor_column_a_loaded_export_and_a_partition() {
        let dir = tempfile::tempdir().unwrap();
        manifest(
            dir.path(),
            "manifest.json",
            ("orders", "success", "1"),
            Some("40"),
        );
        let state = state();
        let mut plan = plan(dir.path());
        let code = |plan: &ResolvedRunPlan, column: &str, loaded| {
            let key = ProgressKey {
                column: Some(column.into()),
                ..plan.progress_key()
            };
            let e = accept_from_the_manifest(&state, plan, &key, loaded).expect_err("refused");
            crate::error::error_code(&e).unwrap().to_string()
        };
        assert_eq!(
            code(&plan, "seen_at", false),
            "RIVET_STATE_CURSOR_OWNER_MISMATCH"
        );
        assert_eq!(code(&plan, "id", true), "RIVET_STATE_PROGRESS_LOST");
        let loaded = said(Some(&state), &plan, true).expect("refused");
        assert!(
            loaded.contains("`rivet load` then refuses") && !loaded.contains("state accept"),
            "{loaded}"
        );
        plan.catalog_query = Some(crate::sql::Statement::in_test("SELECT 1"));
        assert_eq!(code(&plan, "id", false), "RIVET_STATE_PROGRESS_LOST");
        let partition = said(Some(&state), &plan, false).expect("refused");
        assert!(
            !partition.contains("state accept") && !partition.contains("rivet load"),
            "{partition}"
        );
    }
}
