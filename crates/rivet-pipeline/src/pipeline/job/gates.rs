//! The verdicts a run is graded by once its rows are written: validation, reconcile, the marker.

use crate::config::ExportConfig;
use crate::error::Result;
use crate::journal::RunEvent;
use crate::manifest::{ManifestPart, PartStatus, RunManifest};
use crate::pipeline::finalize;
use crate::pipeline::finalize::finalize_validate_manifest;
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::job::status::mark_failed;
use crate::pipeline::manifest_writer::Delivery;
use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
use crate::plan::ResolvedRunPlan;

/// Count the export query's rows on the source and compare with exported rows.
pub(super) fn resolve_final_result<const N: usize>(
    failed: bool,
    run_result: crate::error::Result<()>,
    delivery: &Delivery,
    gates: [crate::error::Result<()>; N],
) -> crate::error::Result<()> {
    if failed {
        return run_result;
    }
    if delivery.not_delivered().is_some() {
        return delivery.stop();
    }
    gates.into_iter().collect::<crate::error::Result<()>>()?;
    delivery.stop()
}

/// Run `--validate`, then release the held `_SUCCESS` when its verdict passed; the delivery as it then stands.
pub(super) fn validate_then_publish_marker(
    warehouses: crate::load::target::Warehouses,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    delivery: Delivery,
    kind: &str,
) -> Delivery {
    if !plan.validate {
        return delivery;
    }
    finalize_validate_manifest(warehouses, plan, summary, kind);
    let pass = validate_run_gate(summary).is_ok();
    finalize::release_held_marker(plan, summary, delivery, pass, kind)
}

/// Exit gate for `run --validate`.
pub(super) fn validate_run_gate(summary: &RunSummary) -> crate::error::Result<()> {
    use crate::error::codes::{VALIDATE_FAILED, VALIDATE_UNVERIFIED};
    if summary.validated != Some(false) {
        return Ok(());
    }
    let verdict = summary.manifest_verification.as_ref();
    let why = verdict.map_or_else(
        || "no verdict was recorded".to_string(),
        |v| {
            let fatal = v.failures.iter().filter(|f| f.is_fatal());
            fatal
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        },
    );
    let code = if verdict.is_none_or(|v| v.has_verified_wrong_failure()) {
        VALIDATE_FAILED
    } else {
        VALIDATE_UNVERIFIED
    };
    crate::rivet_bail!(
        code,
        "`--validate` did not pass for '{}': {why}. The export completed and its manifest is \
         written; `rivet validate` re-checks the prefix part by part.",
        summary.export_name
    )
}

pub(super) fn reconcile_run_gate(
    summary: &RunSummary,
    could_not_verify: Option<&str>,
) -> crate::error::Result<()> {
    if summary.reconciled == Some(false) {
        return Err(crate::error::coded(
            crate::error::codes::RUN_RECONCILE_MISMATCH,
            format!(
                "reconcile MISMATCH for '{}': the exported dataset disagrees with the source \
             count {} — see the reconcile log above",
                summary.export_name,
                summary.source_count.unwrap_or(-1),
            ),
        ));
    }
    if let Some(reason) = could_not_verify {
        crate::rivet_bail!(
            crate::error::codes::RUN_RECONCILE_UNVERIFIED,
            "reconcile could not be verified for '{}': {reason}. The parts are at the destination, \
             but the run is recorded failed, so `rivet load` does not read them; run the export \
             again, or drop `--reconcile`.",
            summary.export_name
        );
    }
    Ok(())
}

/// Whether `--reconcile` counts the source of this run: not for a stream's snapshot leg, whose table is written while it is read.
pub(super) fn reconcile_counts(export: &ExportConfig) -> bool {
    seeded!(
        "cdc-baseline-graded-by-a-later-count",
        true,
        export.snapshot_parent.is_none()
    )
}

/// Count the source for `--reconcile`, journal the verdict and record a run that did not pass it as failed.
pub(super) fn judge_reconcile(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
    kind: &str,
) -> crate::error::Result<()> {
    let could_not_verify = reconcile_source_count(plan, summary, meta);
    if let (Some(source_count), Some(matched)) = (summary.source_count, summary.reconciled) {
        summary.journal.record(RunEvent::ReconciliationResult {
            source_count,
            exported_rows: summary.total_rows,
            matched,
        });
    }
    let gate = reconcile_run_gate(summary, could_not_verify.as_deref());
    if let Err(e) = &gate
        && seeded!("failed-reconcile-recorded-as-success", false, true)
    {
        mark_failed(summary, kind, e);
        summary.failed_after_delivery = Some(FailedAfterDelivery::Reconcile);
    }
    gate
}

/// Run the reconcile COUNT(*) and record `source_count` / `reconciled` on the summary; a source with no SQL dialect is counted in the Postgres spelling its `query_scalar` reads.
fn reconcile_source_count(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
) -> Option<String> {
    if let Some(reason) = plan.strategy.reconcile_subset_skip() {
        log::info!(target: "rivet_pipeline::pipeline::job",
            "reconcile: skipping full-count for '{}' ({reason})",
            plan.export_name
        );
        return None;
    }

    let engine = crate::sql::dialect::spelled_dialect(plan.source.source_type);
    let count_sql = crate::sql::select_over(
        engine,
        &crate::sql::count_expr(engine, None),
        &plan.base_query,
        "_rivet_reconcile",
    );
    log::info!(target: "rivet_pipeline::pipeline::job",
        "reconcile: running source count query for '{}'",
        plan.export_name
    );

    let counted = match meta.get().map(|s| s.query_scalar(&count_sql)) {
        Some(Ok(v)) => Ok(v),
        _ => match meta.reopen() {
            Ok(s) => s.query_scalar(&count_sql),
            Err(e) => {
                log::warn!(target: "rivet_pipeline::pipeline::job", "reconcile: could not connect to source: {e:#}");
                return Some(format!(
                    "could not connect to the source to reconcile: {e:#}"
                ));
            }
        },
    };

    match counted {
        Ok(Some(val)) => {
            let Ok(count) = val.parse::<i64>() else {
                log::warn!(target: "rivet_pipeline::pipeline::job", "reconcile: could not parse count result '{val}' as integer");
                return Some(format!("source reconcile count '{val}' is not an integer"));
            };
            summary.source_count = Some(count);
            let exported_total = summary.exported_rows();
            summary.reconciled = Some(exported_total == count);
            if exported_total == count {
                log::info!(target: "rivet_pipeline::pipeline::job",
                    "reconcile MATCH for '{}': {}/{}",
                    plan.export_name,
                    exported_total,
                    count
                );
            } else {
                log::warn!(target: "rivet_pipeline::pipeline::job",
                    "reconcile MISMATCH for '{}': committed {} rows, source has {}",
                    plan.export_name,
                    exported_total,
                    count
                );
            }
            None
        }
        Ok(None) => {
            log::warn!(target: "rivet_pipeline::pipeline::job",
                "reconcile: COUNT(*) returned NULL for '{}'",
                plan.export_name
            );
            Some("source reconcile COUNT(*) returned NULL".to_string())
        }
        Err(e) => {
            log::warn!(target: "rivet_pipeline::pipeline::job",
                "reconcile: count query failed for '{}': {:#}",
                plan.export_name,
                e
            );
            Some(format!("source reconcile count query failed: {e:#}"))
        }
    }
}

/// Grade the delivery `manifest` describes once its gone parts were read again, before it is published: the `quality:` rules, and where `count` the source's count; the verdicts go to `summary`.
pub(super) fn grade_restored(
    plan: &ResolvedRunPlan,
    count: bool,
    manifest: &RunManifest,
    meta: &mut MetaConn<'_>,
    summary: &mut RunSummary,
) -> Result<()> {
    let committed = |p: &&ManifestPart| p.status == PartStatus::Committed;
    let parts: Vec<_> = manifest.parts.iter().filter(committed).cloned().collect();
    let not_kept = |why: &str| {
        format!(
            "export '{}': the gone part(s) of run {} were read again, but the delivery does not \
             pass with them, so nothing read again for this run was kept and its part(s) are still \
             gone: {why}",
            plan.export_name, manifest.run_id
        )
    };
    finalize::grade_delivery(plan, &parts, summary).map_err(|e| {
        let code = crate::error::codes::RUN_QUALITY_FAILED;
        crate::error::recoded(&e, code, not_kept(&format!("{e:#}")))
    })?;
    summary.manifest_parts = parts;
    if !count {
        return Ok(());
    }
    if let Some(reason) = reconcile_source_count(plan, summary, meta) {
        let why = format!("the source was not counted, {reason}");
        let code = crate::error::codes::RUN_RECONCILE_UNVERIFIED;
        return Err(crate::error::coded(code, not_kept(&why)));
    }
    if summary.reconciled == Some(false) {
        let why = format!(
            "it holds {} row(s) and the source {}, since rows were added or deleted after the run; \
             without `--reconcile` the delivery is completed as of that run",
            summary.exported_rows(),
            summary.source_count.unwrap_or_default()
        );
        let code = crate::error::codes::RUN_RECONCILE_MISMATCH;
        return Err(crate::error::coded(code, not_kept(&why)));
    }
    Ok(())
}

/// Does this run's reconcile leg run?
pub(super) fn should_reconcile(allow_reconcile: bool, plan_reconcile: bool, failed: bool) -> bool {
    allow_reconcile && plan_reconcile && !failed
}

/// [`validate_run_gate`] as the run's exit reads it.
pub(super) fn validation_gate(summary: &RunSummary) -> Result<()> {
    seeded!(
        "failed-validation-exits-zero",
        {
            crate::error::best_effort("the seeded validation", validate_run_gate(summary));
            Ok(())
        },
        validate_run_gate(summary)
    )
}

#[cfg(test)]
mod tests {
    use crate::pipeline::finalize::finalize_manifest;
    use crate::pipeline::job;
    use crate::pipeline::job::gates::{
        judge_reconcile, reconcile_run_gate, reconcile_source_count, resolve_final_result,
        validate_run_gate,
    };
    use crate::pipeline::job::test_support::{
        chunked_plan_with_quality, meta_holding, not_delivered, scripted, unreachable_source,
    };
    use crate::pipeline::manifest_writer::Delivery;
    use crate::pipeline::summary::RunSummary;
    use crate::pipeline::test_warehouse::TEST_WAREHOUSES;
    use crate::plan::test_support::test_plan;
    use crate::state::StateStore;

    /// A passing `--validate` publishes the held `_SUCCESS`, reports no gap and records the marker consistent.
    #[test]
    fn a_passing_validate_publishes_the_held_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.validate = true;
        plan.destination.path = Some(dir.path().display().to_string());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let mut summary = job::RunSummary::new(&plan);
        summary.status = "success".into();
        let done =
            crate::pipeline::finalize::finalize_manifest(&plan, "e", &state, &summary, "export");
        let marker = dir.path().join("_SUCCESS");
        assert!(!marker.exists(), "no _SUCCESS before the verdict");
        let after = job::gates::validate_then_publish_marker(
            TEST_WAREHOUSES,
            &plan,
            &mut summary,
            done.delivery,
            "export",
        );
        assert_eq!(
            after,
            Delivery::Delivered {
                marker: crate::pipeline::manifest_writer::Marker::Written
            }
        );
        assert!(marker.exists(), "the passing verdict publishes _SUCCESS");
        assert!(
            summary
                .manifest_verification
                .expect("the manifest pass left its verdict")
                .success_marker_consistent
        );
    }

    /// A restored delivery is graded over every committed part: its rows by the quality rules, and by the source's count only where asked.
    #[test]
    fn a_restored_delivery_is_graded_before_it_is_published() {
        use crate::manifest::{PartStatus, RunManifest};
        let mut plan = test_plan();
        let mut m = RunManifest::for_test("r1", &[("a", 2), ("b", 3), ("old", 9)]);
        m.parts[2].status = PartStatus::Superseded;
        let grade = |plan: &crate::plan::ResolvedRunPlan, count: Option<&str>| {
            let mut summary = RunSummary::new(plan);
            let answer = scripted(Ok(count.map(str::to_string)), Vec::new());
            let mut meta = meta_holding(&plan.source, answer);
            let graded =
                job::gates::grade_restored(plan, count.is_some(), &m, &mut meta, &mut summary);
            (graded.map_err(|e| format!("{e:#}")), summary)
        };
        let (graded, summary) = grade(&plan, None);
        assert_eq!(graded, Ok(()));
        assert_eq!((summary.exported_rows(), summary.reconciled), (5, None));
        assert_eq!(grade(&plan, Some("5")).1.reconciled, Some(true));
        let (graded, _) = grade(&plan, Some("6"));
        let why = graded.unwrap_err();
        assert!(why.contains("5 row(s) and the source 6"), "{why}");
        assert!(why.contains("nothing read again for this run was kept"));
        let (graded, _) = grade(&plan, Some("many"));
        assert!(graded.unwrap_err().contains("was not counted"));
        let rules = serde_json::json!({ "row_count_min": 6 });
        plan.quality = Some(serde_json::from_value(rules).unwrap());
        let (graded, _) = grade(&plan, None);
        assert!(graded.unwrap_err().contains("quality"));
    }

    #[test]
    fn run_reconcile_gate_fails_on_mismatch_matches_subcommand() {
        let mut s = RunSummary {
            export_name: "orders".into(),
            source_count: Some(1033),
            reconciled: Some(false),
            ..Default::default()
        };
        let err = reconcile_run_gate(&s, None).unwrap_err();
        assert!(
            crate::error::code_of(&err) == Some(crate::error::codes::RUN_RECONCILE_MISMATCH),
            "a reconcile mismatch must carry the data-integrity marker"
        );
        assert_eq!(
            crate::error::classify_exit(&err),
            3,
            "a reconcile mismatch must classify as exit 3"
        );

        s.reconciled = Some(true);
        assert!(reconcile_run_gate(&s, None).is_ok());
        s.reconciled = None;
        assert!(reconcile_run_gate(&s, None).is_ok());

        let err = reconcile_run_gate(&s, Some("could not connect to the source"))
            .expect_err("a could-not-verify reconcile must gate non-zero");
        assert!(
            crate::error::code_of(&err) != Some(crate::error::codes::RUN_RECONCILE_MISMATCH),
            "could-not-verify must NOT be data-integrity (exit 3)"
        );
        assert_eq!(
            crate::error::classify_exit(&err),
            1,
            "a could-not-verify reconcile must classify as operational exit 1"
        );
        s.reconciled = Some(false);
        let err = reconcile_run_gate(&s, Some("noise")).unwrap_err();
        assert_eq!(crate::error::classify_exit(&err), 3);
    }

    #[test]
    fn should_reconcile_requires_permission_request_and_success() {
        use crate::pipeline::job::gates::should_reconcile;
        assert!(should_reconcile(true, true, false));

        assert!(
            !should_reconcile(false, true, false),
            "apply does not allow a reconcile leg — a sealed artifact has no flag"
        );
        assert!(
            !should_reconcile(true, false, false),
            "the plan did not ask for one"
        );
        assert!(
            !should_reconcile(true, true, true),
            "a FAILED export must not reconcile: comparing a partial write against \
             the source reports a mismatch that is not one"
        );

        for (a, r, f) in [
            (false, false, false),
            (false, false, true),
            (false, true, true),
            (true, false, true),
        ] {
            assert!(
                !should_reconcile(a, r, f),
                "({a},{r},{f}) must not reconcile"
            );
        }
    }

    /// Three green gates.
    fn green() -> [crate::error::Result<()>; 4] {
        [Ok(()), Ok(()), Ok(()), Ok(())]
    }

    #[test]
    fn resolve_final_result_surfaces_reconcile_mismatch_when_export_succeeded() {
        use crate::error::{coded, codes};
        let gate: crate::error::Result<()> = Err(coded(codes::RUN_RECONCILE_MISMATCH, "mismatch"));
        let out = resolve_final_result(
            false,
            Ok(()),
            &Delivery::nothing_owed(),
            [Ok(()), gate, Ok(()), Ok(())],
        );
        assert!(
            out.is_err(),
            "a reconcile mismatch on a successful export must surface as the run result"
        );
        assert_eq!(crate::error::classify_exit(&out.unwrap_err()), 3);

        let qfail: crate::error::Result<()> = Err(coded(codes::RUN_QUALITY_FAILED, "quality"));
        let gate: crate::error::Result<()> = Err(test_anyhow!("a gate"));
        let out = resolve_final_result(
            true,
            qfail,
            &Delivery::nothing_owed(),
            [gate, Ok(()), Ok(()), Ok(())],
        )
        .unwrap_err();
        assert_eq!(out.to_string(), "quality");

        assert!(resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), green()).is_ok());
        let gap = resolve_final_result(false, Ok(()), &not_delivered(), green());
        assert!(
            gap.is_err(),
            "an unwritten manifest must fail the run — reporting success there is a claim the \
             artifacts do not support"
        );
    }

    #[test]
    fn every_gate_fails_the_run_and_the_first_one_names_it() {
        let gate = |n: usize| -> [crate::error::Result<()>; 4] {
            let mut gates = green();
            gates[n] = Err(test_anyhow!("gate {n}"));
            gates
        };
        for n in 0..4 {
            let err = resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), gate(n))
                .unwrap_err();
            assert_eq!(err.to_string(), format!("gate {n}"));
        }
        let all = [
            Err(test_anyhow!("validate")),
            Err(test_anyhow!("reconcile")),
            Err(test_anyhow!("cursor")),
        ];
        let err = resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), all).unwrap_err();
        assert_eq!(err.to_string(), "validate");
        let gap = resolve_final_result(false, Ok(()), &not_delivered(), gate(0));
        assert_eq!(gap.unwrap_err().to_string(), "the manifest write FAILED");
    }

    /// A verdict holding `failures`, as the manifest pass leaves it on the summary.
    fn verdict(
        failures: Vec<crate::pipeline::validate_manifest::Failure>,
    ) -> crate::pipeline::validate_manifest::ManifestVerification {
        crate::pipeline::validate_manifest::ManifestVerification {
            passed: false,
            manifest_found: true,
            legacy_run: false,
            parts_verified: 1,
            parts_md5_verified: 0,
            parts_failed: 0,
            success_marker_consistent: true,
            manifest_self_consistent: true,
            failures,
            depth_level: "full".into(),
        }
    }

    #[test]
    fn run_validate_gate_gives_the_exit_rivet_validate_gives() {
        use crate::pipeline::validate_manifest::Failure;
        let mut s = RunSummary {
            export_name: "orders".into(),
            ..Default::default()
        };
        assert!(validate_run_gate(&s).is_ok(), "no `--validate`, no gate");
        s.validated = Some(true);
        assert!(validate_run_gate(&s).is_ok(), "a pass is not a failure");

        s.validated = Some(false);
        s.manifest_verification = Some(verdict(vec![
            Failure::UntrackedObject {
                key: "stray.parquet".into(),
                size_bytes: 1,
            },
            Failure::ContentVerificationUnmet {
                size_only: 1,
                total: 1,
            },
        ]));
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_FAILED")
        );
        assert_eq!(crate::error::classify_exit(&err), 3);
        assert_eq!(
            err.to_string(),
            "`--validate` did not pass for 'orders': verify: content not met — 1 of 1 part(s) only \
             size-verified (no store checksum). GCS and Azure list an MD5 only for a part uploaded \
             in one request: raise `destination.oneshot_budget_mb` (default 64) above the size of \
             the parts uploading at once, or lower `max_file_size`, and run the export again; or \
             set `verify: size`. The export completed and its manifest is written; `rivet validate` \
             re-checks the prefix part by part."
        );

        s.manifest_verification = Some(verdict(vec![Failure::ManifestReadError {
            detail: "permission denied".into(),
        }]));
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_UNVERIFIED")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);

        s.manifest_verification = None;
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_FAILED")
        );
        assert!(
            err.to_string()
                .contains("'orders': no verdict was recorded. "),
            "{err}"
        );
    }

    /// The count is read on the held connection and compared with the committed parts' rows.
    #[test]
    fn the_reconcile_count_is_read_on_the_held_connection_and_compared_with_what_was_committed() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let source = unreachable_source();
        let reconciled = |export: &str,
                          count: std::result::Result<Option<&str>, &str>,
                          part_rows: &[i64],
                          total_rows: i64| {
            let mut plan = chunked_plan_with_quality(None);
            plan.export_name = export.into();
            let mut summary = RunSummary::stub_for_testing("run-reconcile", export);
            summary.total_rows = total_rows;
            for (i, rows) in part_rows.iter().enumerate() {
                summary.manifest_parts.push(crate::manifest::ManifestPart {
                    part_id: u32::try_from(i).unwrap(),
                    path: format!("part-{i}.parquet"),
                    rows: *rows,
                    size_bytes: 1,
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                    status: crate::manifest::PartStatus::Committed,
                });
            }
            let scripted = scripted(
                count.map(|v| v.map(str::to_string)).map_err(str::to_string),
                Vec::new(),
            );
            let mut meta = meta_holding(&source, scripted);
            let why = reconcile_source_count(&plan, &mut summary, &mut meta);
            (why, summary.source_count, summary.reconciled)
        };
        let mismatch_warnings = |export: &str| {
            captured_warnings_mentioning(&format!("reconcile MISMATCH for '{export}'"))
        };

        assert_eq!(
            reconciled("rec_resumed", Ok(Some("2500")), &[2000, 500], 500),
            (None, Some(2500), Some(true)),
            "a resumed run is compared by every committed part, not by the rows it re-ran"
        );
        assert_eq!(mismatch_warnings("rec_resumed"), Vec::<String>::new());
        assert_eq!(
            reconciled("rec_no_parts", Ok(Some("7")), &[], 7),
            (None, Some(7), Some(true)),
            "with no part recorded the run's own row count is what is compared"
        );
        assert_eq!(
            reconciled("rec_short", Ok(Some("2499")), &[2000, 500], 500),
            (None, Some(2499), Some(false))
        );
        let said = mismatch_warnings("rec_short");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].ends_with("committed 2500 rows, source has 2499"),
            "{said:?}"
        );

        assert_eq!(
            reconciled("rec_null", Ok(None), &[5], 5),
            (
                Some("source reconcile COUNT(*) returned NULL".to_string()),
                None,
                None
            )
        );
        assert_eq!(
            reconciled("rec_text", Ok(Some("n/a")), &[5], 5),
            (
                Some("source reconcile count 'n/a' is not an integer".to_string()),
                None,
                None
            )
        );
        let (why, counted, verdict) = reconciled("rec_dropped", Err("connection reset"), &[5], 5);
        assert!(
            why.as_deref()
                .is_some_and(|w| w.starts_with("could not connect to the source to reconcile: ")),
            "a count that failed on the held connection is asked again on a fresh one: {why:?}"
        );
        assert_eq!((counted, verdict), (None, None));
    }

    /// A count that differs, or could not be taken, records the run failed and writes no `_SUCCESS`; a matching one leaves it a success.
    #[test]
    fn a_run_that_does_not_pass_reconcile_is_recorded_failed() {
        let judged = |count: std::result::Result<Option<&str>, &str>| {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = chunked_plan_with_quality(None);
            plan.destination.path = Some(dir.path().display().to_string());
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::new(&plan);
            summary.status = "success".into();
            summary.total_rows = 5;
            let source = unreachable_source();
            let held = scripted(
                count.map(|v| v.map(str::to_string)).map_err(str::to_string),
                Vec::new(),
            );
            let mut meta = meta_holding(&source, held);
            let gate = judge_reconcile(&plan, &mut summary, &mut meta, "export");
            summary.total_rows = 0;
            finalize_manifest(&plan, "e", &state, &summary, "export");
            (
                gate.is_ok(),
                summary.status,
                summary.error_message.is_some(),
                dir.path().join("_SUCCESS").exists(),
            )
        };
        let failed = (false, "failed".to_string(), true, false);
        assert_eq!(judged(Ok(Some("5"))), (true, "success".into(), false, true));
        assert_eq!(judged(Ok(Some("4"))), failed);
        assert_eq!(judged(Ok(None)), failed);
        assert_eq!(judged(Err("connection reset")), failed);
    }
}
